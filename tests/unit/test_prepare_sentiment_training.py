import csv
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

from src.ml import prepare_sentiment_training as training


TEXT = '  Résultat @ "net", en hausse.  '
CONSENSUS_TEXT = TEXT.replace("é", "£")
CONFLICT = "Deux annotations départagées."
TIE = "Deux annotations au même niveau."
LOW = "Niveau cinquante."
MID = "Niveau soixante-quinze."


class PrepareSentimentTrainingTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "source"
        self.consensus = self.source / "FinancialPhraseBank"
        self.consensus.mkdir(parents=True)

        # Inclure un doublon, deux conflits et une variante d'encodage dans le corpus miniature.
        self.base = [
            (TEXT, "neutral"), (TEXT, "neutral"),
            (CONFLICT, "neutral"), (CONFLICT, "positive"),
            (TIE, "neutral"), (TIE, "negative"),
            (LOW, "positive"), (MID, "negative"),
        ]
        self.write_base(self.base)
        anchor = (CONSENSUS_TEXT, "neutral")
        self.write_consensus(50, [(CONSENSUS_TEXT if text == TEXT else text, label) for text, label in self.base])
        self.write_consensus(66, [anchor, (CONFLICT, "positive"), (MID, "negative")])
        self.write_consensus(75, [anchor, (MID, "negative")])
        self.write_consensus(100, [anchor])

    def write_base(self, pairs):
        # Produire le CSV avec des guillemets et un encodage identiques au format attendu.
        with (self.source / "all-data.csv").open("w", encoding="latin-1", newline="") as stream:
            csv.writer(stream).writerows((label, text) for text, label in pairs)

    def write_consensus(self, level, pairs):
        path = self.consensus / training.CONSENSUS_FILES[level]
        path.write_bytes("".join(f"{text}@{label}\n" for text, label in pairs).encode("latin-1"))

    def test_prepare_preserves_original_text_and_selects_highest_levels(self):
        table, stats = training.prepare_training(self.source)
        self.assertEqual(table.schema, training.SCHEMA)
        self.assertEqual(table.to_pylist(), [
            {"text": TEXT, "sentiment": "neutral", "agreement_level": 100, "sample_weight": 1.0},
            {"text": CONFLICT, "sentiment": "positive", "agreement_level": 66, "sample_weight": 0.66},
            {"text": LOW, "sentiment": "positive", "agreement_level": 50, "sample_weight": 0.5},
            {"text": MID, "sentiment": "negative", "agreement_level": 75, "sample_weight": 0.75},
        ])
        self.assertEqual(stats["initial"], 8)
        self.assertEqual(stats["duplicates"], 1)
        self.assertEqual(stats["normalized_matches"], 1)
        self.assertEqual(stats["conflicts"], 2)
        self.assertEqual(stats["lower"], 1)
        self.assertEqual(stats["ties"], [(TIE, 50, ["negative", "neutral"])])

    def test_rejects_collision_in_csv_even_with_distinct_labels(self):
        self.write_base(self.base + [(TEXT.replace("é", "ñ"), "positive")])
        with self.assertRaisesRegex(ValueError, "all-data.csv.*collision de normalisation"):
            training.prepare_training(self.source)

    def test_rejects_collision_in_one_consensus_file(self):
        self.write_consensus(100, [(CONSENSUS_TEXT, "neutral"), (TEXT, "neutral")])
        with self.assertRaisesRegex(ValueError, "Sentences_AllAgree.txt.*collision de normalisation"):
            training.prepare_training(self.source)

    def test_rejects_collision_across_consensus_files(self):
        self.write_consensus(100, [(TEXT, "neutral")])
        with self.assertRaisesRegex(ValueError, "collision entre fichiers de consensus"):
            training.prepare_training(self.source)

    def test_rejects_unmatched_pairs_in_either_direction(self):
        self.write_base(self.base + [("Une phrase hors liste.", "positive")])
        with self.assertRaisesRegex(ValueError, "1 paires CSV et 0 paires de consensus"):
            training.prepare_training(self.source)
        self.write_base([pair for pair in self.base if pair[0] != LOW])
        with self.assertRaisesRegex(ValueError, "0 paires CSV et 1 paires de consensus"):
            training.prepare_training(self.source)

    def test_rejects_a_pair_absent_from_previous_consensus_level(self):
        self.write_consensus(100, [(CONFLICT, "positive")])
        with self.assertRaisesRegex(ValueError, "paires absentes du niveau précédent"):
            training.prepare_training(self.source)

    def test_rejects_missing_text_and_invalid_sentiment(self):
        for text, label in [(" ", "neutral"), ("Texte", ""), ("Texte", "mixed")]:
            with self.subTest(text=text, label=label):
                self.write_base([(text, label)])
                with self.assertRaisesRegex(ValueError, "texte vide ou sentiment invalide"):
                    training.prepare_training(self.source)

    def test_verifies_parquet_round_trip_and_keeps_existing_output(self):
        # Relire les données réelles du fichier miniature et vérifier le comportement en relance.
        table, _ = training.prepare_training(self.source)
        output = self.root / "prepared" / "sentiment_training.parquet"
        self.assertEqual(training.write_verified_parquet(table, output), table)
        original_bytes = output.read_bytes()
        self.assertEqual(training.write_verified_parquet(table, output), table)
        with self.assertRaisesRegex(ValueError, "Parquet relu diffère"):
            training.write_verified_parquet(table.slice(1), output)
        self.assertEqual(output.read_bytes(), original_bytes)

    def test_report_formats_the_five_sections_with_calculated_counts(self):
        # Vérifier le bilan sur quatre observations, sans dépendre des effectifs de l'EDA.
        table, stats = training.prepare_training(self.source)
        output = self.root / "sentiment_training.parquet"
        stream = StringIO()
        with redirect_stdout(stream):
            training.print_report(table, stats, output)
        report = stream.getvalue()
        self.assertIn("Financial Analytics", report)
        self.assertEqual([line for line in report.splitlines() if line[:2] in {"1.", "2.", "3.", "4.", "5."}], [
            "1. Chargement des données",
            "2. Nettoyage et résolution des conflits",
            "3. Distribution des sentiments",
            "4. Distribution des niveaux de consensus",
            "5. Contrôles qualité et export Parquet",
        ])
        self.assertRegex(report, r"(?m)^  positive +2 +50,00 %$")
        self.assertRegex(report, r"(?m)^  66 +1 +0,66$")
        self.assertIn("Dimensions : 4 lignes × 4 colonnes", report)
        self.assertIn(f"Parquet vérifié (schéma et contenu) : {output}", report)
