"""Préparer Financial PhraseBank pour l'entraînement du modèle de sentiment."""

import argparse
import csv
import re
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


SENTIMENTS = ("neutral", "positive", "negative")
CONSENSUS_FILES = {
    50: "Sentences_50Agree.txt",
    66: "Sentences_66Agree.txt",
    75: "Sentences_75Agree.txt",
    100: "Sentences_AllAgree.txt",
}
SCHEMA = pa.schema([
    pa.field("text", pa.string(), nullable=False),
    pa.field("sentiment", pa.string(), nullable=False),
    pa.field("agreement_level", pa.int32(), nullable=False),
    pa.field("sample_weight", pa.float64(), nullable=False),
])


def text_key(text):
    # Reprendre la clé temporaire de l'EDA. La phrase exportée garde sa forme source.
    return re.sub(r"[^\x00-\x7F]", "_", " ".join(text.lower().split()))


def read_pairs(path):
    # Décoder les deux distributions en Latin-1. Le dernier @ porte le label de consensus.
    is_csv = path.suffix == ".csv"
    pairs = []
    originals = {}
    with path.open(encoding="latin-1", newline="") as stream:
        rows = csv.reader(stream, strict=True) if is_csv else (
            line.rstrip("\r\n").rsplit("@", 1) for line in stream
        )
        try:
            for number, row in enumerate(rows, start=1):
                location = f"{path.name}, enregistrement {number}"
                if len(row) != 2:
                    raise ValueError(f"{location} : deux champs attendus.")
                label, text = row if is_csv else reversed(row)
                sentiment = label.strip().lower()
                key = text_key(text)
                if not key or sentiment not in SENTIMENTS:
                    raise ValueError(f"{location} : texte vide ou sentiment invalide ({label!r}).")

                # Deux chaînes sources distinctes dans le même fichier rendent la clé ambiguë.
                previous_text, previous_number = originals.setdefault(key, (text, number))
                if text != previous_text:
                    raise ValueError(
                        f"{location} : collision de normalisation avec l'enregistrement {previous_number}."
                    )
                pairs.append((text, sentiment))
        except csv.Error as error:
            raise ValueError(f"{path.name}, ligne {rows.line_num} : CSV invalide ({error}).") from error
    if not pairs:
        raise ValueError(f"{path.name} : fichier vide.")
    return pairs


def prepare_training(source):
    # Garder la première occurrence de chaque paire exacte et sa position dans le CSV.
    source_rows = read_pairs(source / "all-data.csv")
    originals = {(text_key(text), sentiment): text for text, sentiment in source_rows}
    consensus_texts = {}
    previous_pairs = set()
    levels = {}
    input_counts = {}
    consensus_dir = source / "FinancialPhraseBank"

    # Contrôler la couverture CSV–50, puis l'inclusion exacte de chaque fichier de consensus.
    for level, filename in CONSENSUS_FILES.items():
        rows = read_pairs(consensus_dir / filename)
        input_counts[level] = len(rows)
        pairs = set(rows)
        keyed = {(text_key(text), sentiment): text for text, sentiment in rows}
        if level == 50:
            unmatched_source = originals.keys() - keyed.keys()
            unmatched_consensus = keyed.keys() - originals.keys()
            if unmatched_source or unmatched_consensus:
                raise ValueError(
                    f"all-data.csv ↔ {filename} : {len(unmatched_source)} paires CSV et "
                    f"{len(unmatched_consensus)} paires de consensus sans correspondance."
                )
            consensus_texts = {key: text for (key, _), text in keyed.items()}
            normalized_matches = sum(originals[pair] != text for pair, text in keyed.items())
        else:
            for (key, _), text in keyed.items():
                if key in consensus_texts and consensus_texts[key] != text:
                    raise ValueError(
                        f"{filename} : collision entre fichiers de consensus pour la clé {key!r}."
                    )
            if not pairs <= previous_pairs:
                raise ValueError(f"{filename} : {len(pairs - previous_pairs)} paires absentes du niveau précédent.")
        levels.update((pair, level) for pair in keyed)
        previous_pairs = pairs

    # Comparer les niveaux par phrase et isoler les égalités au niveau maximal.
    candidates = defaultdict(list)
    for (key, sentiment), level in levels.items():
        candidates[key].append((sentiment, level))
    excluded = set()
    ties = []
    conflict_count = 0
    lower_count = 0
    for key, annotations in candidates.items():
        if len(annotations) == 1:
            continue
        conflict_count += 1
        best = max(level for _, level in annotations)
        best_labels = sorted(sentiment for sentiment, level in annotations if level == best)
        lower = {(key, sentiment) for sentiment, level in annotations if level < best}
        lower_count += len(lower)
        excluded.update(lower)
        if len(best_labels) > 1:
            excluded.update((key, sentiment) for sentiment in best_labels)
            ties.append((originals[key, best_labels[0]], best, best_labels))

    # Construire uniquement les quatre colonnes du contrat, avec le texte exact du CSV.
    records = []
    for pair, text in originals.items():
        if pair not in excluded:
            level = levels[pair]
            records.append(dict(text=text, sentiment=pair[1], agreement_level=level, sample_weight=level / 100))
    if not records:
        raise ValueError("Aucune observation retenue après contrôle des annotations.")
    table = pa.Table.from_pylist(records, schema=SCHEMA)
    stats = {
        "initial": len(source_rows),
        "duplicates": len(source_rows) - len(originals),
        "input_counts": input_counts,
        "normalized_matches": normalized_matches,
        "conflicts": conflict_count,
        "lower": lower_count,
        "ties": ties,
    }
    return table, stats


def write_verified_parquet(table, output):
    # Préserver une sortie existante et relire schéma et valeurs avant d'annoncer un succès.
    output.parent.mkdir(parents=True, exist_ok=True)
    if not output.exists():
        with output.open("xb") as target:
            pq.write_table(table, target, compression="snappy")
    readback = pq.ParquetFile(output).read()
    if readback.schema != SCHEMA or not readback.equals(table):
        raise ValueError(f"{output} : le Parquet relu diffère du schéma ou du contenu attendu.")
    keys = {text_key(text) for text in readback["text"].to_pylist()}
    if len(keys) != readback.num_rows or any(column.null_count for column in readback.columns):
        raise ValueError(f"{output} : une clé est répétée ou une valeur obligatoire est manquante.")
    return readback


def print_report(table, stats, output):
    # Calculer le bilan à partir des observations et de la relecture Parquet.
    width = 74

    def count(value):
        return f"{value:,}".replace(",", " ")

    def section(number, title):
        print(f"\n{number}. {title}")
        print("-" * width)

    def print_table(headers, rows):
        # Aligner les titres et les valeurs sur la largeur réelle de chaque colonne.
        widths = [max(map(len, column)) for column in zip(headers, *rows)]
        for row in (headers, *rows):
            first, *remaining = row
            aligned = [first.ljust(widths[0])]
            aligned.extend(value.rjust(size) for value, size in zip(remaining, widths[1:]))
            print("  " + "   ".join(aligned))

    print("=" * width)
    print("Financial Analytics".center(width))
    print("Préparation de Financial PhraseBank".center(width))
    print("=" * width)

    # Distinguer les volumes sources des paires rapprochées via leur clé temporaire.
    section(1, "Chargement des données")
    print_table(("Fichier source", "Lignes lues"), [
        ("all-data.csv", count(stats["initial"])),
        *((CONSENSUS_FILES[level], count(rows)) for level, rows in stats["input_counts"].items()),
    ])
    print(f"  Paires rapprochées avec une représentation différente : {count(stats['normalized_matches'])}")

    # Détailler la déduplication et le sort des annotations conflictuelles.
    section(2, "Nettoyage et résolution des conflits")
    print_table(("Indicateur", "Effectif"), [
        ("Doublons exacts supprimés", count(stats["duplicates"])),
        ("Phrases avec des annotations conflictuelles", count(stats["conflicts"])),
        ("Annotations de consensus inférieur écartées", count(stats["lower"])),
        ("Phrases écartées pour égalité au niveau maximal", count(len(stats["ties"]))),
    ])
    for text, level, labels in stats["ties"]:
        print(f"  Niveau {level}, {', '.join(labels)} : {text!r}")

    # Afficher les classes et leurs parts dans les données relues.
    section(3, "Distribution des sentiments")
    sentiments = Counter(table["sentiment"].to_pylist())
    print_table(("Sentiment", "Effectif", "Pourcentage"), [
        (label, count(sentiments[label]), f"{sentiments[label] / table.num_rows:.2%}".replace(".", ",").replace("%", " %"))
        for label in SENTIMENTS
    ])

    # Afficher les poids associés aux niveaux réellement présents dans le Parquet.
    section(4, "Distribution des niveaux de consensus")
    levels = table["agreement_level"].to_pylist()
    agreements = Counter(levels)
    weights = dict(zip(levels, table["sample_weight"].to_pylist()))
    print_table(("Niveau", "Effectif", "Poids"), [
        (str(level), count(agreements[level]), f"{weights[level]:.2f}".replace(".", ","))
        for level in sorted(agreements)
    ])

    # Résumer les contrôles de qualité, le schéma et l'emplacement du fichier vérifié.
    section(5, "Contrôles qualité et export Parquet")
    missing = sum(column.null_count for column in table.columns)
    repeated = table.num_rows - len({text_key(text) for text in table["text"].to_pylist()})
    print(f"  Valeurs manquantes finales : {count(missing)}")
    print(f"  Clés texte répétées (doublons ou conflits résiduels) : {count(repeated)}")
    print("  Rapprochement vérifié : aucune collision ni paire sans correspondance.")
    print(f"\n  Dimensions : {count(table.num_rows)} lignes × {count(table.num_columns)} colonnes")
    print_table(("Colonne", "Type logique"), [(field.name, str(field.type)) for field in table.schema])
    print(f"\n  Parquet vérifié (schéma et contenu) : {output}")
    print("=" * width)


def main(argv=None):
    # Utiliser un répertoire de sortie distinct des fichiers sources.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("datasets/sentiment_training"))
    parser.add_argument("--output", type=Path, default=Path("datasets/prepared/sentiment_training.parquet"))
    args = parser.parse_args(argv)
    if args.output.suffix != ".parquet" or args.output.resolve().is_relative_to(args.input_dir.resolve()):
        parser.error("La sortie doit être un fichier .parquet hors du répertoire source.")
    try:
        table, stats = prepare_training(args.input_dir)
        verified = write_verified_parquet(table, args.output)
    except (OSError, ValueError, pa.ArrowException) as error:
        parser.exit(1, f"Préparation interrompue : {error}\n")
    print_report(verified, stats, args.output)


if __name__ == "__main__":
    main()
