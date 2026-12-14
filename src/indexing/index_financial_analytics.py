"""Publier un instantané Gold dans Elasticsearch par lots Bulk vérifiés."""

import argparse
import json
import re
from datetime import date, datetime, timezone
from http.client import IncompleteRead
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F

from src.processing.daily_sentiment import SYMBOL_PATTERN
from src.processing.financial_analytics import COUNTERS, NULLABLE, OUTPUT_TYPES, SENTIMENT_VALUES


CONTEXTS = ("development", "final", "demo")
METRICS = ("documents", "symbols", "with_news", "without_news", "news_count", "missing_return")
FIELDS = [name for name, _ in OUTPUT_TYPES]
SPARK_TO_ES = {
    "string": "keyword", "date": "date", "timestamp": "date", "double": "double",
    "bigint": "long", "int": "integer", "boolean": "boolean",
}
PROPERTIES = {name: {"type": SPARK_TO_ES[dtype]} for name, dtype in OUTPUT_TYPES}
PROPERTIES["date"]["format"] = "strict_date"
PROPERTIES["processing_timestamp"]["format"] = "strict_date_optional_time"
MAPPING = {"dynamic": "strict", "properties": PROPERTIES}
BASE_URL = "http://elasticsearch:9200"
OPENER = build_opener(ProxyHandler({}))
RETRYABLE = {408, 429, 500, 502, 503, 504}
MAX_RETRIES = 3
MAX_BULK_BYTES = 1024 * 1024


class ElasticsearchError(RuntimeError):
    """Conserver le code HTTP pour distinguer les erreurs transitoires."""

    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")


def request_json(method, path, body=None):
    # Utiliser le réseau Docker interne et donner une limite à chaque appel HTTP.
    bulk = isinstance(body, bytes)
    payload = body if bulk or body is None else json_bytes(body)
    content_type = "application/x-ndjson" if bulk else "application/json"
    request = Request(BASE_URL + path, data=payload, method=method, headers={"Content-Type": content_type})
    try:
        with OPENER.open(request, timeout=20) as response:
            return json.load(response)
    except HTTPError as error:
        with error:
            detail = error.read(600).decode("utf-8", errors="replace")
        raise ElasticsearchError(error.code, f"{method} {path} : HTTP {error.code} {detail}") from error


def gold_metrics(gold, expected_counts=None):
    # Vérifier la clé Gold, le modèle et la sémantique des valeurs manquantes avant tout Bulk.
    if tuple(gold.dtypes) != OUTPUT_TYPES:
        raise ValueError(f"Schéma financial_analytics incompatible : {gold.dtypes}")
    has_news = F.col("has_news")
    invalid = (
        ~F.coalesce(F.col("symbol").rlike(SYMBOL_PATTERN), F.lit(False))
        | ~F.col("year").eqNullSafe(F.year("date")) | ~F.col("month").eqNullSafe(F.month("date"))
        | ~has_news.eqNullSafe(F.col("news_count") > 0)
        | (sum(F.col(name) for name in COUNTERS[1:]) != F.col("news_count"))
    )
    for name in FIELDS:
        if name not in NULLABLE:
            invalid = invalid | F.col(name).isNull()
    for name in COUNTERS:
        invalid = invalid | (F.col(name) < 0)
    for name in SENTIMENT_VALUES:
        invalid = invalid | (has_news == F.col(name).isNull())

    stats = gold.agg(
        F.count("*").alias("documents"), F.countDistinct("symbol", "date").alias("keys"),
        F.countDistinct("symbol").alias("symbols"), F.count(F.when(has_news, 1)).alias("with_news"),
        F.count(F.when(~has_news, 1)).alias("without_news"), F.sum("news_count").alias("news_count"),
        F.count(F.when(F.col("daily_return_pct").isNull(), 1)).alias("missing_return"),
        F.countDistinct("model_version").alias("models"), F.min("model_version").alias("model_version"),
        F.count(F.when(invalid, 1)).alias("invalid_rows"),
    ).first()
    if stats.invalid_rows or not stats.documents or stats.documents != stats.keys or stats.models != 1:
        raise ValueError("Gold vide ou incohérent : vérifier les clés, les champs obligatoires et la version du modèle.")
    counts = {name: stats[name] for name in METRICS}
    if expected_counts is not None and tuple(counts.values()) != tuple(expected_counts):
        raise ValueError(f"Volumes Gold inattendus : {counts}, attendus {tuple(expected_counts)}.")
    return counts, stats.model_version


def gold_documents(gold):
    # Formater l'horodatage dans Spark avec la zone UTC et lire une seule partition à la fois.
    projected = gold.withColumn(
        "processing_timestamp", F.date_format("processing_timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
    )
    return (row.asDict() for row in projected.toLocalIterator(prefetchPartitions=False))


def document_id(symbol, session):
    """Construire une clé stable à partir du symbole normalisé et de la date."""
    if not isinstance(symbol, str) or not re.fullmatch(r"[A-Z0-9][A-Z0-9.-]*", symbol) or type(session) is not date:
        raise ValueError("Clé Gold (symbol, date) invalide.")
    return f"{symbol}_{session.isoformat()}"


def bulk_batches(documents, batch_size, max_bytes=MAX_BULK_BYTES):
    # Limiter à la fois le nombre de documents et la taille UTF-8 du NDJSON.
    batch, size = [], 0
    for document in documents:
        if document.keys() != PROPERTIES.keys():
            raise ValueError("Champs du document différents du mapping Gold.")
        identifier = document_id(document["symbol"], document["date"])
        source = json_bytes({**document, "date": document["date"].isoformat()}) + b"\n"
        action = json_bytes({"index": {"_id": identifier}}) + b"\n"
        size_of_document = len(action) + len(source)
        if size_of_document > max_bytes:
            raise ValueError(f"Document Gold trop volumineux pour Bulk : {identifier}.")
        if batch and (len(batch) == batch_size or size + size_of_document > max_bytes):
            yield batch
            batch, size = [], 0
        batch.append((identifier, action, source))
        size += size_of_document
    if batch:
        yield batch


def bulk_retry_items(response, batch, index):
    # Valider les acquittements individuels et isoler les seuls documents réessayables.
    items = response.get("items", [])
    if len(items) != len(batch):
        raise RuntimeError("Réponse Bulk incomplète : nombre d’acquittements inattendu.")
    retry = []
    for entry, item in zip(batch, items):
        result = item.get("index", {})
        if result.get("_id") != entry[0] or result.get("_index") != index:
            raise RuntimeError(f"Acquittement Bulk inattendu pour {entry[0]}.")
        status = result.get("status")
        if status in (200, 201) and "error" not in result:
            continue
        if status not in RETRYABLE:
            error = result.get("error", {})
            raise RuntimeError(f"Échec Bulk pour {entry[0]} : HTTP {status}, {error.get('type', 'erreur inconnue')}.")
        retry.append(entry)
    if response.get("errors") is not bool(retry):
        raise RuntimeError("Réponse Bulk incohérente : indicateur errors inattendu.")
    return retry


def send_bulk(request, index, batch):
    # Réessayer les erreurs passagères. Les mêmes identifiants rendent le rejeu HTTP sûr.
    pending = batch
    for attempt in range(MAX_RETRIES + 1):
        payload = b"".join(action + source for _, action, source in pending)
        try:
            response = request("POST", f"/{index}/_bulk", payload)
        except ElasticsearchError as error:
            if error.status not in RETRYABLE:
                raise
            failure = str(error)
        except (URLError, TimeoutError, ConnectionError, IncompleteRead) as error:
            failure = str(error)
        else:
            pending = bulk_retry_items(response, pending, index)
            failure = "erreurs transitoires dans les réponses individuelles"
        if not pending:
            return
        if attempt < MAX_RETRIES:
            sleep(2**attempt)
    raise RuntimeError(
        f"Échec Bulk après {MAX_RETRIES + 1} tentatives pour {len(pending)} document(s), "
        f"dont {pending[0][0]} : {failure}."
    )


def verify_batch(request, index, batch):
    # Relire le _source en temps réel pour vérifier les valeurs et les NULL explicites.
    response = request("POST", f"/{index}/_mget", {"ids": [identifier for identifier, _, _ in batch]})
    documents = response.get("docs", [])
    if len(documents) != len(batch):
        raise RuntimeError("Relecture _mget incomplète.")
    for (identifier, _, source), document in zip(batch, documents):
        expected, actual = json.loads(source), document.get("_source")
        if (
            document.get("found") is not True or document.get("_index") != index
            or document.get("_id") != identifier or actual != expected or actual["has_news"] is not expected["has_news"]
        ):
            raise RuntimeError(f"Document Elasticsearch différent de Gold : {identifier}.")


def alias_target(request, alias):
    # Refuser tout index concret, data stream ou alias hors des instantanés de ce contexte.
    try:
        targets = request("GET", f"/_alias/{alias}")
    except ElasticsearchError as error:
        if error.status != 404:
            raise
        try:
            request("GET", f"/_resolve/index/{alias}?expand_wildcards=all")
        except ElasticsearchError as resolved_error:
            if resolved_error.status == 404:
                return None
            raise
        raise RuntimeError(f"Le nom public {alias} est déjà réservé.")
    if len(targets) != 1:
        raise RuntimeError(f"Alias {alias} ambigu : une seule cible est autorisée.")
    index, info = next(iter(targets.items()))
    if not re.fullmatch(re.escape(alias) + r"-run-[0-9a-f]{32}", index) or info["aliases"][alias].get("is_write_index") is not True:
        raise RuntimeError(f"Alias {alias} hors des publications gérées par ce traitement.")
    return index


def publish_alias(request, alias, index, previous):
    # Basculer atomiquement l'alias. Une cible modifiée depuis le départ bloque la bascule.
    if alias_target(request, alias) != previous:
        raise RuntimeError(f"Alias {alias} modifié pendant l’indexation.")
    actions = []
    if previous:
        actions.append({"remove": {"index": previous, "alias": alias, "must_exist": True}})
    actions.append({"add": {"index": index, "alias": alias, "is_write_index": True}})
    response = request("POST", "/_aliases", {"actions": actions})
    if response.get("acknowledged") is not True or response.get("errors") is True or alias_target(request, alias) != index:
        raise RuntimeError(f"Publication de {alias} à vérifier auprès d’Elasticsearch.")


def verification_query(symbol_limit):
    # Compter exactement les documents et répartir les séances avec ou sans actualité.
    return {
        "size": 0, "track_total_hits": True,
        "aggs": {
            "symbols": {"terms": {"field": "symbol", "size": symbol_limit, "order": {"_key": "asc"}}},
            "with_news": {"filter": {"term": {"has_news": True}}},
            "without_news": {"filter": {"term": {"has_news": False}}},
            "news_count": {"sum": {"field": "news_count"}},
            "missing_return": {"missing": {"field": "daily_return_pct"}},
        },
    }


def verify_index(request, index, expected):
    # Contrôler les métadonnées et les totaux sur l'index bloqué en écriture.
    settings = request("GET", f"/{index}/_settings")[index]["settings"]["index"]
    if settings["number_of_shards"] != "1" or settings["number_of_replicas"] != "0" or settings.get("blocks", {}).get("write") != "true":
        raise RuntimeError("Settings Elasticsearch inattendus pour l’instantané Gold.")
    mapping = request("GET", f"/{index}/_mapping")[index]["mappings"]
    if mapping.get("dynamic") != "strict" or mapping.get("properties") != PROPERTIES:
        raise RuntimeError("Mapping Elasticsearch différent du contrat Gold.")
    response = request("POST", f"/{index}/_search?allow_partial_search_results=false", verification_query(expected["symbols"]))
    total, aggs = response["hits"]["total"], response["aggregations"]
    symbols = aggs["symbols"]
    if (
        total["relation"] != "eq" or response["_shards"]["failed"] or response.get("timed_out")
        or symbols["sum_other_doc_count"] or symbols["doc_count_error_upper_bound"]
    ):
        raise RuntimeError("Vérification Elasticsearch incomplète.")
    actual = {
        "documents": total["value"], "symbols": len(symbols["buckets"]),
        "with_news": aggs["with_news"]["doc_count"], "without_news": aggs["without_news"]["doc_count"],
        "news_count": aggs["news_count"]["value"], "missing_return": aggs["missing_return"]["doc_count"],
    }
    if actual != expected:
        raise RuntimeError(f"Volumes Elasticsearch incohérents : {actual}, attendus {expected}.")
    return actual


def index_snapshot(request, alias, documents, expected, batch_size):
    # Créer une génération distincte, même lors d'une relance sur le même lot.
    previous = alias_target(request, alias)
    index = f"{alias}-run-{uuid4().hex}"
    print(f"Index de préparation : {index}", flush=True)
    result = request("PUT", f"/{index}", {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "-1"},
        "mappings": MAPPING,
    })
    if result.get("acknowledged") is not True or result.get("shards_acknowledged") is not True:
        raise RuntimeError(f"Création non confirmée de {index}.")

    # Valider chaque lot avant de charger le suivant, sans conserver le corpus en mémoire.
    verified = 0
    for batch in bulk_batches(documents, batch_size):
        send_bulk(request, index, batch)
        verify_batch(request, index, batch)
        verified += len(batch)
    if verified != expected["documents"]:
        raise RuntimeError(f"Nombre de documents relus inattendu : {verified}.")

    # Bloquer les écritures, rendre les documents consultables, puis basculer après les contrôles.
    blocked = request("PUT", f"/{index}/_block/write")
    if blocked.get("acknowledged") is not True or blocked.get("shards_acknowledged") is not True:
        raise RuntimeError(f"Blocage des écritures non confirmé pour {index}.")
    refreshed = request("POST", f"/{index}/_refresh")
    if refreshed["_shards"]["failed"] or refreshed["_shards"]["successful"] != 1:
        raise RuntimeError(f"Rafraîchissement incomplet de {index}.")
    stats = verify_index(request, index, expected)
    publish_alias(request, alias, index, previous)
    return index, stats


def main():
    # Lier le chemin HDFS et le nom public à un contexte autorisé.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", choices=CONTEXTS, required=True)
    parser.add_argument("--batch-size", type=int, default=200)
    parser.add_argument("--expected-counts", nargs=6, type=int,
                        metavar=("DOCS", "SYMBOLES", "AVEC", "SANS", "NEWS", "RENDEMENTS_NULL"))
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 1000:
        parser.error("--batch-size doit être compris entre 1 et 1000.")
    if args.expected_counts is not None and any(count < 0 for count in args.expected_counts):
        parser.error("Les volumes attendus doivent être positifs ou nuls.")

    # Lire uniquement la table Gold, avec une taille limitée pour les partitions de lecture.
    alias = f"financial-daily-analysis-{args.context}"
    path = f"hdfs://namenode:9000/datalake/{args.context}/gold/financial_analytics"
    spark = (
        SparkSession.builder.appName("Financial Analytics - Indexation Elasticsearch")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "true")
        .config("spark.sql.files.maxPartitionBytes", "16m")
        .getOrCreate()
    )
    try:
        gold = spark.read.option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false").parquet(path)
        expected, version = gold_metrics(gold, args.expected_counts)
        print(f"Financial Analytics | Indexation Elasticsearch\nContexte : {args.context} | Modèle : {version}", flush=True)
        index, stats = index_snapshot(request_json, alias, gold_documents(gold), expected, args.batch_size)
        print(f"Alias publié et vérifié : {alias} -> {index}")
        print(f"Documents : {stats['documents']} | Symboles : {stats['symbols']}")
        print(f"Avec actualités : {stats['with_news']} | Sans actualité : {stats['without_news']}")
        print(f"Actualités conservées : {stats['news_count']} | Rendements NULL : {stats['missing_return']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
