"""Vérifier Gold sur de petits jeux synthétiques et des Parquet locaux."""

import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from src.processing import daily_sentiment as gold


MODEL = "finbert_sparkml_v1"
TIMESTAMP = datetime(2026, 12, 13, 20, tzinfo=timezone.utc)
PUBLICATION = date(2020, 1, 31)
SESSION = date(2020, 2, 3)


class DailySentimentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Isoler l'ensemble des tests dans Spark local et sur le système de fichiers local.
        cls.spark = (
            SparkSession.builder.master("local[1]").appName("Tests Gold Daily Sentiment")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def prediction(index, label="positive", confidence=0.9, symbol="A", session=SESSION, model=MODEL):
        return (f"{index:064x}", symbol, PUBLICATION, session, label, gold.SCORES.get(label), confidence, model)

    def predictions(self, rows):
        schema = ", ".join(f"{name} {kind}" for name, kind in gold.INPUT_TYPES.items())
        return self.spark.createDataFrame(rows, schema)

    def test_indicators_and_volume_for_one_version(self):
        # Une même clé dans une autre version reste hors du lot sélectionné.
        positive = self.prediction(1)
        rows = [
            positive, positive, self.prediction(2, "neutral", 0.6), self.prediction(3, "negative", 0.3),
            self.prediction(4, session=PUBLICATION), self.prediction(5, symbol="BRK.B"),
            self.prediction(6, session=None), self.prediction(1, "negative", model="historical"),
        ]
        eligible, counts = gold.prepare_predictions(self.predictions(rows), MODEL)
        self.assertEqual(counts, {
            "input_count": 8, "other_versions": 1, "duplicates": 1, "without_session": 1,
            "eligible_count": 5, "positive_count": 3, "neutral_count": 1, "negative_count": 1,
        })
        daily = gold.aggregate_daily(eligible, TIMESTAMP)
        summary = gold.validate_daily(daily, MODEL, counts)
        self.assertEqual((summary.daily_count, summary.symbols, summary.sessions, summary.news_count), (3, 2, 2, 5))
        self.assertEqual((summary.negative_groups, summary.zero_groups, summary.positive_groups), (0, 1, 2))
        a = daily.where((F.col("symbol") == "A") & (F.col("trading_date") == SESSION)).first()
        self.assertEqual((a.news_count, a.positive_count, a.neutral_count, a.negative_count), (3, 1, 1, 1))
        self.assertEqual((a.avg_sentiment_score, a.year, a.month), (0.0, 2020, 2))
        for ratio in (a.positive_ratio, a.neutral_ratio, a.negative_ratio):
            self.assertAlmostEqual(ratio, 1 / 3)
        self.assertAlmostEqual(a.avg_confidence, 0.6)

    def test_conflicting_duplicate_is_refused(self):
        rows = [self.prediction(1), self.prediction(1, "negative")]
        with self.assertRaisesRegex(ValueError, "contradictoires"):
            gold.prepare_predictions(self.predictions(rows), MODEL)

    def test_invalid_labels_dates_symbols_scores_and_confidences(self):
        # Les anomalies bloquent le lot même quand la séance est inconnue.
        rows = [
            self.prediction(1, "unknown", session=None), self.prediction(2, confidence=float("nan")),
            self.prediction(3, confidence=float("inf")), self.prediction(4, confidence=-0.1),
            self.prediction(5, symbol="bad symbol"), self.prediction(6, session=date(2020, 1, 30)),
            (*self.prediction(7)[:5], -1, 0.9, MODEL),
        ]
        with self.assertRaisesRegex(ValueError, "7 ligne"):
            gold.prepare_predictions(self.predictions(rows), MODEL)

    def test_missing_version_and_wrong_input_schema(self):
        rows = self.predictions([self.prediction(1)])
        with self.assertRaisesRegex(ValueError, "Aucune prédiction"):
            gold.prepare_predictions(rows, "missing")
        with self.assertRaisesRegex(ValueError, r"version\(s\) absente\(s\)"):
            gold.prepare_predictions(self.predictions([self.prediction(1, model=None)]), MODEL)
        with self.assertRaisesRegex(ValueError, "Schéma Silver incompatible"):
            gold.prepare_predictions(rows.withColumn("trading_date", F.col("trading_date").cast("string")), MODEL)

    def test_key_cardinality_and_invalid_ratios(self):
        eligible, counts = gold.prepare_predictions(self.predictions([self.prediction(1)]), MODEL)
        daily = gold.aggregate_daily(eligible, TIMESTAMP)
        with self.assertRaisesRegex(ValueError, "dupliquée"):
            gold.validate_daily(daily.unionByName(daily), MODEL, counts)
        with self.assertRaisesRegex(ValueError, "Cardinalité"):
            gold.validate_daily(daily, MODEL, {**counts, "positive_count": 0, "neutral_count": 1})
        ratios_switched = daily.withColumn("positive_ratio", F.lit(0.0)).withColumn("neutral_ratio", F.lit(1.0))
        with self.assertRaisesRegex(ValueError, "hors contrat"):
            gold.validate_daily(ratios_switched, MODEL, counts)
        with self.assertRaisesRegex(ValueError, "hors contrat"):
            gold.validate_daily(daily.withColumn("news_count", F.lit(0).cast("long")), MODEL, counts)

    def test_parquet_snappy_partition_and_collision(self):
        # Relire un dossier local promu par le même mécanisme FileContext que sur HDFS.
        eligible, counts = gold.prepare_predictions(self.predictions([self.prediction(1)]), MODEL)
        daily = gold.aggregate_daily(eligible, TIMESTAMP)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "gold" / "daily_sentiment"
            summary = gold.publish_daily(self.spark, daily, output.as_uri(), MODEL, counts)
            self.assertEqual(summary.news_count, 1)
            files = list(output.glob("year=2020/month=2/*.snappy.parquet"))
            self.assertTrue(files)
            with self.assertRaises(FileExistsError):
                gold.publish_daily(self.spark, daily, output.as_uri(), MODEL, counts)
            self.assertEqual(list(output.rglob("*.parquet")), files)

    def test_all_news_without_session_yield_typed_empty_parquet(self):
        eligible, counts = gold.prepare_predictions(self.predictions([self.prediction(1, session=None)]), MODEL)
        self.assertEqual((counts["without_session"], counts["eligible_count"]), (1, 0))
        daily = gold.aggregate_daily(eligible, TIMESTAMP)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "gold" / "daily_sentiment"
            summary = gold.publish_daily(self.spark, daily, output.as_uri(), MODEL, counts)
            self.assertEqual(summary.daily_count, 0)
            self.assertEqual(tuple(self.spark.read.parquet(output.as_uri()).dtypes), gold.OUTPUT_TYPES)


if __name__ == "__main__":
    unittest.main(verbosity=2)
