"""Vérifier les rendements et la jointure Gold avec Spark et Parquet locaux."""

import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from src.processing import daily_sentiment
from src.processing import financial_analytics as gold


MODEL = "finbert_sparkml_v1"
REFERENCE = date(2017, 12, 29)
JAN_2 = date(2018, 1, 2)
JAN_3 = date(2018, 1, 3)
JAN_5 = date(2018, 1, 5)
JAN_8 = date(2018, 1, 8)
TIMESTAMP = datetime(2026, 12, 14, 20, tzinfo=timezone.utc)


def price(symbol, session, close, opening=None, source="fnspid"):
    # Préparer un prix Silver typé avec des bornes OHLC cohérentes.
    opening = close if opening is None else opening
    return (symbol, session, opening, max(opening, close) + 2, min(opening, close) - 2, close, 30, None, source)


def daily_row(symbol, session, positive=0, neutral=1, negative=0, model=MODEL):
    news = positive + neutral + negative
    return (
        symbol, session, news, positive, neutral, negative, (positive - negative) / news,
        positive / news, neutral / news, negative / news, 0.8, model, TIMESTAMP, session.year, session.month,
    )


class FinancialAnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Utiliser un cœur, le système de fichiers local et le vrai calendrier de l'image Silver.
        cls.spark = (
            SparkSession.builder.master("local[1]").appName("Tests Financial Analytics Gold")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")
        cls.market, cls.market_stats = gold.prepare_market(cls.market_rows([
            price("A", REFERENCE, 100.0), price("A", JAN_2, 110.0, 100.0),
            price("A", JAN_3, 110.0), price("A", JAN_5, 115.0),
            price("A", JAN_8, 114.0, source="autre_source"),
            price("B", REFERENCE, 200.0), price("B", JAN_2, 180.0, 190.0),
        ]))
        cls.indicators = gold.add_financial_indicators(cls.market, cls.market_stats)
        cls.sentiment, cls.sentiment_stats = gold.prepare_sentiment(cls.daily_rows([
            daily_row("A", JAN_2), daily_row("B", JAN_2, positive=2, neutral=0),
            daily_row("A", JAN_2, neutral=8, model="historical"),
        ]), MODEL)
        cls.expected = (7, 2, 3)
        cls.enriched = gold.enrich_market(cls.indicators, cls.sentiment, MODEL, TIMESTAMP)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @classmethod
    def market_rows(cls, rows):
        schema = ", ".join(f"{name} {kind}" for name, kind in gold.MARKET_TYPES.items())
        return cls.spark.createDataFrame(rows, schema)

    @classmethod
    def daily_rows(cls, rows):
        schema = ", ".join(f"{name} {kind}" for name, kind in daily_sentiment.OUTPUT_TYPES)
        return cls.spark.createDataFrame(rows, schema)

    def test_returns_calendar_gap_and_reference(self):
        rows = {(row.symbol, row.date): row for row in self.indicators.collect()}
        for symbol in ("A", "B"):
            first = rows[(symbol, REFERENCE)]
            self.assertIsNone(first.previous_close)
            self.assertIsNone(first.daily_return_pct)
            self.assertIsNone(first.market_direction)
        a = rows[("A", JAN_2)]
        self.assertEqual((a.previous_close, a.daily_return_pct, a.intraday_return_pct), (100.0, 10.0, 10.0))
        self.assertEqual((a.price_range, a.market_direction), (14.0, "up"))
        b = rows[("B", JAN_2)]
        self.assertEqual((b.previous_close, b.daily_return_pct, b.market_direction), (200.0, -10.0, "down"))
        self.assertEqual(rows[("A", JAN_3)].market_direction, "stable")
        self.assertIsNone(rows[("A", JAN_5)].previous_close)
        self.assertIsNone(rows[("A", JAN_5)].daily_return_pct)
        self.assertEqual(rows[("A", JAN_8)].previous_close, 115.0)
        self.assertIsNone(rows[("A", JAN_8)].daily_return_pct)

    def test_left_join_keeps_no_news_distinct_from_neutral(self):
        rows = {(row.symbol, row.date): row for row in self.enriched.collect()}
        self.assertEqual(len(rows), 7)
        no_news = rows[("A", REFERENCE)]
        self.assertFalse(no_news.has_news)
        self.assertEqual([no_news[name] for name in gold.COUNTERS], [0, 0, 0, 0])
        self.assertTrue(all(no_news[name] is None for name in gold.SENTIMENT_VALUES))
        self.assertEqual(no_news.model_version, MODEL)
        neutral = rows[("A", JAN_2)]
        self.assertTrue(neutral.has_news)
        self.assertEqual((neutral.news_count, neutral.neutral_count, neutral.avg_sentiment_score, neutral.neutral_ratio),
                         (1, 1, 0.0, 1.0))
        self.assertEqual(rows[("B", JAN_2)].positive_count, 2)

    def test_invalid_prices_duplicates_and_outside_calendar(self):
        a = price("A", JAN_2, 110.0)
        with self.assertRaisesRegex(ValueError, "dupliquée"):
            gold.prepare_market(self.market_rows([a, a]))
        with self.assertRaisesRegex(ValueError, "hors contrat"):
            gold.prepare_market(self.market_rows([price("A", JAN_2, 110.0, 0.0)]))
        market, stats = gold.prepare_market(self.market_rows([price("A", date(2018, 1, 1), 110.0)]))
        with self.assertRaisesRegex(ValueError, "hors séance NYSE"):
            gold.add_financial_indicators(market, stats)

    def test_duplicate_sentiment_and_absent_version(self):
        row = daily_row("A", JAN_2)
        with self.assertRaisesRegex(ValueError, "dupliquée"):
            gold.prepare_sentiment(self.daily_rows([row, row]), MODEL)
        with self.assertRaisesRegex(ValueError, "Aucun agrégat"):
            gold.prepare_sentiment(self.daily_rows([row]), "absent")

    def test_reconcile_counts_and_reject_orphans(self):
        self.assertEqual(gold.check_coverage(self.market, self.sentiment, self.market_stats, self.sentiment_stats,
                                             self.expected), self.expected)
        with self.assertRaisesRegex(ValueError, "Volumes inattendus"):
            gold.check_coverage(self.market, self.sentiment, self.market_stats, self.sentiment_stats, (7, 2, 4))
        orphan, stats = gold.prepare_sentiment(self.daily_rows([daily_row("X", JAN_2)]), MODEL)
        with self.assertRaisesRegex(ValueError, "Sans prix correspondant : 1 agrégat"):
            gold.check_coverage(self.market, orphan, self.market_stats, stats)

    def test_corrupted_sentiment_and_false_neutral_are_detected(self):
        confidence = F.when(F.col("has_news"), 0.7).otherwise(F.col("avg_confidence"))
        with self.assertRaisesRegex(ValueError, "valeurs de sentiment"):
            gold.validate_analytics(self.enriched.withColumn("avg_confidence", confidence), self.market,
                                    self.sentiment, MODEL, self.expected)
        score = F.when(~F.col("has_news"), 0.0).otherwise(F.col("avg_sentiment_score"))
        with self.assertRaisesRegex(ValueError, "hors contrat"):
            gold.validate_analytics(self.enriched.withColumn("avg_sentiment_score", score), self.market,
                                    self.sentiment, MODEL, self.expected)

    def test_snappy_publication_keeps_reference_and_refuses_collision(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "gold" / "financial_analytics"
            stats = gold.publish_analytics(self.spark, self.enriched, target.as_uri(), self.market,
                                           self.sentiment, MODEL, self.expected)
            self.assertEqual((stats.market_count, stats.with_news, stats.news_count, stats.missing_return), (7, 2, 3, 4))
            self.assertTrue(list(target.glob("year=2017/month=12/*.snappy.parquet")))
            self.assertTrue(list(target.glob("year=2018/month=1/*.snappy.parquet")))
            with self.assertRaises(FileExistsError):
                gold.publish_analytics(self.spark, self.enriched, target.as_uri(), self.market,
                                       self.sentiment, MODEL, self.expected)


if __name__ == "__main__":
    unittest.main(verbosity=2)
