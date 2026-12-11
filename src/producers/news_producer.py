"""Lire progressivement l'export historique External de FNSPID."""

import argparse
import csv
import logging
import re
from datetime import date, datetime

from .kafka_producer import CSV_FIELD_LIMIT, FINANCIAL_NEWS_TOPIC, SYMBOL_PATTERN, publish

DATASET = "https://huggingface.co/datasets/Zihan1004/FNSPID"
FILENAME = "All_external.csv"


def csv_lines(response):
    # Reconstituer les lignes physiques sans perdre leurs fins de ligne dans les champs cités.
    pending = bytearray()
    encoding = "utf-8-sig"
    for chunk in response.iter_content(chunk_size=64 * 1024):
        parts = chunk.split(b"\n")
        pending.extend(parts[0])
        if len(pending) > CSV_FIELD_LIMIT * 4:
            raise ValueError("Ligne CSV au-delà de la limite de lecture.")
        if len(parts) > 1:
            yield pending.decode(encoding) + "\n"
            encoding = "utf-8"
            for line in parts[1:-1]:
                yield line.decode(encoding) + "\n"
            pending = bytearray(parts[-1])
    if pending:
        yield pending.decode(encoding)

def read_news(args):
    # Épingler le contenu à une révision Hugging Face et ouvrir un flux HTTP borné.
    import requests

    url = f"{DATASET}/resolve/{args.revision}/Stock_news/{FILENAME}"
    rank = selected = undated = 0
    line = 1
    previous_limit = csv.field_size_limit(CSV_FIELD_LIMIT)
    try:
        with requests.get(url, stream=True, timeout=(10, 30)) as response:
            response.raise_for_status()
            if response.status_code != 200:
                raise ValueError(f"Réponse HTTP inattendue : {response.status_code}.")

            # Laisser le lecteur CSV assembler les enregistrements multilignes du flux.
            reader = csv.reader(csv_lines(response), strict=True)
            header = next(reader, [])
            # Vérifier la présence des colonnes, tout en conservant les cellules vides.
            columns = set(header)
            missing = {"Stock_symbol", "Date", "Article_title"} - columns
            if missing:
                raise ValueError(f"Colonnes External manquantes : {', '.join(sorted(missing))}.")
            if "" in columns or len(columns) != len(header):
                raise ValueError("En-tête External incompatible.")
            # Compter avant les filtres et s'arrêter avant de demander la ligne suivante.
            while args.max_source_records is None or rank < args.max_source_records:
                line = reader.line_num + 1
                cells = next(reader, None)
                if cells is None:
                    break
                rank += 1
                if len(cells) > len(header):
                    raise ValueError("Cellules sans colonne correspondante.")
                raw = dict(zip(header, cells))
                symbol = raw.get("Stock_symbol", "").strip()
                if not SYMBOL_PATTERN.fullmatch(symbol):
                    raise ValueError("Symbole source absent ou invalide.")
                if args.symbols and symbol.upper() not in args.symbols:
                    continue

                # Interpréter la date uniquement pour le filtre et garder la valeur d'origine.
                if args.start_date or args.end_date:
                    value = raw.get("Date", "").strip()
                    try:
                        day = datetime.fromisoformat(value.removesuffix(" UTC")).date()
                    except ValueError:
                        undated += 1
                    else:
                        if (args.start_date and day < args.start_date) or (
                            args.end_date and day > args.end_date
                        ):
                            continue

                # Le rang avant filtrage identifie la même ligne lors d'un rejeu.
                selected += 1
                yield f"{FILENAME}@{args.revision}:{rank}", {
                    "symbol": symbol, "source": "fnspid_external", "source_uri": DATASET,
                    "source_file": FILENAME, "source_revision": args.revision,
                    "source_record": rank, "source_line": line, "raw_payload": raw,
                }
                if selected == args.limit:
                    return

            # Signaler un lot incomplet quand une borne de lecture est demandée.
            if args.max_source_records is not None:
                logging.info("Lecture bornée : %d enregistrements lus, %d sélectionnés.", rank, selected)
                if args.limit is not None:
                    raise ValueError(f"Objectif incomplet : {selected}/{args.limit} actualités sélectionnées.")
    except (OSError, UnicodeError, csv.Error, ValueError) as error:
        raise ValueError(
            f"{FILENAME}@{args.revision}, ligne {line}, dernier rang lu {rank} : {error}"
        ) from error
    finally:
        csv.field_size_limit(previous_limit)
        logging.info("Actualités à date indéterminée sous filtre : %d", undated)


def main(argv=None):
    # Exiger un commit immuable pour que la provenance reste stable lors d'une reprise.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True, help="SHA du commit FNSPID (40 caractères).")
    parser.add_argument("--symbols", nargs="+", default=[])
    parser.add_argument("--start-date", type=date.fromisoformat)
    parser.add_argument("--end-date", type=date.fromisoformat)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--max-source-records", type=int, help="Nombre maximal de lignes lues avant filtrage.")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[0-9a-f]{40}", args.revision):
        parser.error("--revision doit être le SHA complet du commit FNSPID.")
    if args.limit is not None and args.limit < 1:
        parser.error("--limit doit être positif.")
    if args.max_source_records is not None and args.max_source_records < 1:
        parser.error("--max-source-records doit être positif.")
    if args.start_date and args.end_date and args.start_date > args.end_date:
        parser.error("La date de début doit précéder ou égaler la date de fin.")
    if any(not SYMBOL_PATTERN.fullmatch(symbol) for symbol in args.symbols):
        parser.error("Symbole de sélection invalide.")
    args.symbols = {symbol.upper() for symbol in args.symbols}
    return publish(read_news(args), FINANCIAL_NEWS_TOPIC, args.dry_run)


if __name__ == "__main__":
    raise SystemExit(main())
