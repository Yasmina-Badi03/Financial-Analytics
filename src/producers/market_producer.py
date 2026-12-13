"""Rejouer les prix journaliers des CSV locaux FNSPID."""

import argparse
import csv
import logging
from datetime import date
from pathlib import Path

from .kafka_producer import CSV_FIELD_LIMIT, MARKET_DATA_TOPIC, SYMBOL_PATTERN, publish

DEFAULT_DIR = Path("datasets/stock_price/full_history")
COLUMNS = {"date", "open", "high", "low", "close", "adj close", "volume"}


def read_prices(args):
    # Sélectionner les CSV par leur nom et garder un ordre stable de rejeu.
    files = sorted(
        (p for p in args.data_dir.iterdir() if p.is_file() and p.suffix.lower() == ".csv"),
        key=lambda p: (p.name.casefold(), p.name),
    )
    if args.symbols:
        missing = args.symbols - {p.stem.upper() for p in files}
        if missing:
            raise ValueError(f"CSV absents pour : {', '.join(sorted(missing))}")
        files = [p for p in files if p.stem.upper() in args.symbols]
    if not files:
        raise ValueError(f"Aucun CSV dans {args.data_dir}")

    selected = undated = 0
    previous_limit = csv.field_size_limit(CSV_FIELD_LIMIT)
    try:
        for path in files:
            origin = path.name
            try:
                # Lire par nom de colonne pour gérer les deux ordres observés.
                with path.open(encoding="utf-8-sig", newline="") as stream:
                    reader = csv.reader(stream, strict=True)
                    header = next(reader, [])
                    if len(header) != len(COLUMNS) or set(header) != COLUMNS:
                        raise ValueError("En-tête des prix incompatible.")
                    while True:
                        line = reader.line_num + 1
                        origin = f"{path.name}:{line}"
                        cells = next(reader, None)
                        if cells is None:
                            break
                        if len(cells) > len(header):
                            raise ValueError("Cellules sans colonne correspondante.")
                        raw = dict(zip(header, cells))

                        # Comparer les dates lisibles et conserver les dates indéterminées.
                        if args.start_date or args.end_date:
                            try:
                                raw_date = raw.get("date", "")
                                day = date.fromisoformat(raw_date)
                                if day.isoformat() != raw_date:
                                    raise ValueError("Format de date inattendu.")
                            except ValueError:
                                undated += 1
                            else:
                                if (args.start_date and day < args.start_date) or (
                                    args.end_date and day > args.end_date
                                ):
                                    continue

                        # Garder les chaînes CSV et une provenance stable sur le fichier local.
                        selected += 1
                        yield origin, {
                            "symbol": path.stem, "source": "fnspid",
                            "source_file": path.name, "source_line": line, "raw_payload": raw,
                        }
                        if selected == args.limit:
                            return
            except (OSError, UnicodeError, csv.Error, ValueError) as error:
                raise ValueError(f"{origin} : {error}") from error
    finally:
        csv.field_size_limit(previous_limit)
        logging.info("Prix à date indéterminée sous filtre : %d", undated)


def main(argv=None):
    # Vérifier les bornes et le périmètre du pilote avant d'ouvrir les CSV.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DIR)
    parser.add_argument("--symbols", nargs="+", default=[])
    parser.add_argument("--start-date", type=date.fromisoformat)
    parser.add_argument("--end-date", type=date.fromisoformat)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.limit is not None and args.limit < 1:
        parser.error("--limit doit être positif.")
    if args.start_date and args.end_date and args.start_date > args.end_date:
        parser.error("La date de début doit précéder ou égaler la date de fin.")
    if any(not SYMBOL_PATTERN.fullmatch(symbol) for symbol in args.symbols):
        parser.error("Symbole de sélection invalide.")
    args.symbols = {symbol.upper() for symbol in args.symbols}
    return publish(read_prices(args), MARKET_DATA_TOPIC, args.dry_run)


if __name__ == "__main__":
    raise SystemExit(main())
