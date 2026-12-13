"""Configuration, sérialisation et publication communes des deux flux Kafka."""

import json
import logging
import os
import re
from contextlib import closing
from datetime import datetime, timezone
from functools import partial

MARKET_DATA_TOPIC = "market-data"
FINANCIAL_NEWS_TOPIC = "financial-news"
MAX_RECORD_BYTES = 900_000
CSV_FIELD_LIMIT = 16 * 1024 * 1024
SYMBOL_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9.-]*")
DELIVERY_SECONDS = 60


def create_producer(topic):
    # Borner la file et attendre les acquittements du broker.
    from confluent_kafka import Producer

    return Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "client.id": topic,
        "enable.idempotence": True,
        "acks": "all",
        "queue.buffering.max.messages": 1000,
        "queue.buffering.max.kbytes": 16 * 1024,
        "message.timeout.ms": DELIVERY_SECONDS * 1000,
    })


def serialize_message(payload):
    # Normaliser uniquement la clé de transport, sans modifier les cellules source.
    symbol = payload.get("symbol")
    if not isinstance(symbol, str) or not SYMBOL_PATTERN.fullmatch(symbol.strip()):
        raise ValueError("Symbole boursier absent ou invalide.")
    if not isinstance(payload.get("raw_payload"), dict):
        raise ValueError("raw_payload doit être un objet JSON.")
    symbol = symbol.strip().upper()
    key = symbol.encode("utf-8")
    value = json.dumps(
        {**payload, "symbol": symbol},
        ensure_ascii=False, allow_nan=False, separators=(",", ":"),
    ).encode("utf-8")

    # Signaler un dépassement avant l'envoi, sans tronquer le message.
    size = len(key) + len(value)
    if size > MAX_RECORD_BYTES:
        raise ValueError(f"Message de {size} octets, limite de {MAX_RECORD_BYTES} octets.")
    return key, value


def publish(records, topic, dry_run):
    # La fermeture du générateur libère le fichier ou la réponse HTTP, même en cas d'arrêt.
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(levelname)s %(message)s")
    producer = None
    selected = queued = confirmed = failed = pending = 0
    exit_code = 0
    publishing_origin = None

    def delivery(origin, error, _message):
        # Un message est confirmé seulement si Kafka a répondu sans erreur.
        nonlocal confirmed, failed
        if error is None:
            confirmed += 1
        else:
            failed += 1
            logging.error("Livraison échouée %s : %s", origin, error.name())

    try:
        with closing(records):
            if not dry_run:
                producer = create_producer(topic)
            for origin, record in records:
                selected += 1
                timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
                record["ingestion_timestamp"] = timestamp.replace("+00:00", "Z")
                try:
                    key, value = serialize_message(record)
                except (ValueError, TypeError) as error:
                    raise ValueError(f"{origin} : {error}") from error

                # Le dry-run exerce la même sérialisation. Kafka regroupe les envois en mémoire.
                if producer is None:
                    continue
                publishing_origin = origin
                producer.poll(0)
                if failed:
                    raise RuntimeError(f"Arrêt avant la mise en file de {origin}.")
                try:
                    producer.produce(topic, key=key, value=value, on_delivery=partial(delivery, origin))
                except BufferError:
                    # Attendre les confirmations quand la file est pleine, puis reprendre cette ligne.
                    if producer.flush(DELIVERY_SECONDS) or failed:
                        raise RuntimeError(f"File Kafka bloquée avant {origin}.") from None
                    producer.produce(topic, key=key, value=value, on_delivery=partial(delivery, origin))
                queued += 1
                publishing_origin = None
    except KeyboardInterrupt:
        exit_code = 130
        logging.warning("Interruption demandée. Attente des confirmations Kafka.")
    except Exception as error:
        exit_code = 1
        context = f"{publishing_origin} : " if publishing_origin else ""
        logging.error("Arrêt du rejeu : %s%s", context, error)
    finally:
        # Vider la file même si la lecture ou la publication s'est interrompue.
        if producer is not None:
            try:
                pending = producer.flush(DELIVERY_SECONDS)
            except KeyboardInterrupt:
                pending = queued - confirmed - failed
                exit_code = 130
            except Exception as error:
                pending = queued - confirmed - failed
                exit_code = exit_code or 1
                logging.error("Confirmations Kafka incomplètes : %s", error)

    if failed or pending:
        exit_code = exit_code or 1
    log = logging.error if exit_code == 1 else logging.info
    log(
        "Bilan %s dry_run=%s sélectionnés=%d mis_en_file=%d confirmés=%d échecs=%d en_attente=%d",
        topic, dry_run, selected, queued, confirmed, failed, pending,
    )
    return exit_code
