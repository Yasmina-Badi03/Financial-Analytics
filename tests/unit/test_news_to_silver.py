"""Tests unitaires locaux de Silver News, sans acces a HDFS reel."""

import json
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from src.processing import news_to_silver as NEWS
from src.processing import silver_publication as PUBLICATION


class NewsToSilverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-news-to-silver")
                     .config("spark.ui.enabled", "false")
                     .config("spark.hadoop.fs.defaultFS", "file:///")
                     .config("spark.sql.ansi.enabled", "true")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def bronze(self, payload, symbol="A", ingestion="2026-12-11T10:00:00Z", offset=1):
        data = [(
            "financial-news", 0, offset, symbol.encode(),
            json.dumps({"symbol": symbol, "source": "fnspid_external", "ingestion_timestamp": ingestion,
                         "raw_payload": payload}).encode("utf-8"), datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc),
            json.dumps(payload), True, "fnspid_external", "All_external.csv", "2",
            "https://huggingface.co/datasets/Zihan1004/FNSPID", "revision-test", "1",
            datetime(2026, 12, 11, tzinfo=timezone.utc), date(2026, 12, 11),
        )]
        schema = T.StructType([
            T.StructField("topic", T.StringType()), T.StructField("partition", T.IntegerType()),
            T.StructField("offset", T.LongType()), T.StructField("kafka_key", T.BinaryType()),
            T.StructField("kafka_value", T.BinaryType()), T.StructField("kafka_timestamp", T.TimestampType()),
            T.StructField("raw_payload", T.StringType()), T.StructField("raw_payload_extracted", T.BooleanType()),
            T.StructField("source", T.StringType()), T.StructField("source_file", T.StringType()),
            T.StructField("source_line", T.StringType()), T.StructField("source_uri", T.StringType()),
            T.StructField("source_revision", T.StringType()), T.StructField("source_record", T.StringType()),
            T.StructField("bronze_ingested_at", T.TimestampType()), T.StructField("ingestion_date", T.DateType()),
        ])
        return self.spark.createDataFrame(data, schema)

    def schedule(self):
        return self.custom_schedule([
            (date(2020, 1, day), datetime(2020, 1, day, 14, 30), datetime(2020, 1, day, 21))
            for day in (2, 3, 6)
        ])

    def custom_schedule(self, values):
        # Donner un fuseau explicite aux heures de séance, comme le calendrier réel.
        sessions = [(day, start.replace(tzinfo=timezone.utc), end.replace(tzinfo=timezone.utc))
                    for day, start, end in values]
        return self.spark.createDataFrame(sessions, "session_date date, market_open timestamp, market_close timestamp")

    def test_valid_title_and_summary_priority(self):
        payload = {"Date": "2020-01-02 00:00:00 UTC", "Article_title": "  Not a loss  ", "Stock_symbol": "a",
                   "Url": " u ", "Publisher": "P", "Article": "", "Lsa_summary": "", "Luhn_summary": "Best summary",
                   "Textrank_summary": "Other", "Lexrank_summary": "Last"}
        rows = NEWS.load_bronze(self.spark, self.temp_path(payload))
        classified = NEWS.classify_rows(rows, self.schedule())
        winner, _, _ = NEWS.deduplicate_valid_rows(classified)
        result = NEWS.build_silver(winner).first()
        self.assertEqual(result.symbol, "A")
        self.assertEqual(result.title, "Not a loss")
        self.assertEqual(result.article, None)
        self.assertEqual(result.summary, "Best summary")
        self.assertEqual(result.trading_date, datetime(2020, 1, 2).date())
        self.assertIsNone(result.published_at)

    def test_article_empty_is_allowed(self):
        payload = {"Date": "2020-01-02", "Article_title": "Title", "Stock_symbol": "A", "Url": "u", "Publisher": "P", "Article": "", "Lsa_summary": "", "Luhn_summary": "", "Textrank_summary": "", "Lexrank_summary": ""}
        rows = NEWS.load_bronze(self.spark, self.temp_path(payload))
        classified = NEWS.classify_rows(rows, self.schedule())
        self.assertEqual(classified.where("_required_valid").count(), 1)
        self.assertEqual(classified.where("_article is null").count(), 1)

    def test_invalid_title_is_rejected(self):
        payload = {"Date": "2020-01-02", "Article_title": "", "Stock_symbol": "A", "Url": "u", "Publisher": "P", "Article": "", "Lsa_summary": "", "Luhn_summary": "", "Textrank_summary": "", "Lexrank_summary": ""}
        rows = NEWS.load_bronze(self.spark, self.temp_path(payload))
        classified = NEWS.classify_rows(rows, self.schedule())
        self.assertEqual(classified.where("_required_valid").count(), 0)

    def test_weekend_is_counted_and_aligned_to_next_session(self):
        payload = {"Date": "2020-01-04 12:00:00 UTC", "Article_title": "Weekend news", "Stock_symbol": "A", "Url": "u", "Publisher": "P", "Article": "", "Lsa_summary": "", "Luhn_summary": "", "Textrank_summary": "", "Lexrank_summary": ""}
        rows = NEWS.load_bronze(self.spark, self.temp_path(payload))
        classified = NEWS.classify_rows(rows, self.schedule())
        row = classified.first()
        self.assertTrue(row._outside_session)
        self.assertEqual(row._trading_date, datetime(2020, 1, 6).date())

    def test_deduplication_is_deterministic(self):
        payload = {"Date": "2020-01-02", "Article_title": "Same title", "Stock_symbol": "A", "Url": "u", "Publisher": "P", "Article": "", "Lsa_summary": "", "Luhn_summary": "", "Textrank_summary": "", "Lexrank_summary": ""}
        first = NEWS.load_bronze(self.spark, self.temp_path(payload, ingestion="2026-12-11T10:00:00Z", offset=1))
        second = NEWS.load_bronze(self.spark, self.temp_path(dict(payload, Publisher="New P"), ingestion="2026-12-11T11:00:00Z", offset=2))
        rows = NEWS.classify_rows(first.unionByName(second), self.schedule())
        winners, duplicates, _ = NEWS.deduplicate_valid_rows(rows)
        self.assertEqual(winners.count(), 1)
        self.assertEqual(duplicates.count(), 1)
        self.assertEqual(winners.first()._publisher, "New P")

    def test_after_close_uses_next_session_and_is_counted(self):
        schedule = self.custom_schedule([
            (datetime(2020, 11, 27).date(), datetime(2020, 11, 27, 14, 30), datetime(2020, 11, 27, 18, 0)),
            (datetime(2020, 11, 30).date(), datetime(2020, 11, 30, 14, 30), datetime(2020, 11, 30, 21, 0)),
        ])
        payload = {"Date": "2020-11-27 19:00:00 UTC", "Article_title": "After close", "Stock_symbol": "A", "Url": "u-close", "Publisher": "P", "Article": "", "Lsa_summary": "", "Luhn_summary": "", "Textrank_summary": "", "Lexrank_summary": ""}
        classified = NEWS.classify_rows(NEWS.load_bronze(self.spark, self.temp_path(payload)), schedule)
        row = classified.first()
        self.assertTrue(row._outside_session)
        self.assertEqual(row._trading_date, datetime(2020, 11, 30).date())

    def test_timestamps_use_new_york_date_and_actual_close(self):
        schedule = self.custom_schedule([
            (date(2020, 11, 27), datetime(2020, 11, 27, 14, 30), datetime(2020, 11, 27, 18)),
            (date(2020, 11, 30), datetime(2020, 11, 30, 14, 30), datetime(2020, 11, 30, 21)),
        ])
        values = (
            ("2020-11-27T13:00:00-05:00", date(2020, 11, 27)),
            ("2020-11-27T18:00:01Z", date(2020, 11, 30)),
            ("2020-11-28 00:30:00 UTC", date(2020, 11, 30)),
        )
        data = self.bronze({"Date": values[0][0], "Article_title": "At close"}, offset=1)
        for offset, (stamp, _) in enumerate(values[1:], start=2):
            data = data.unionByName(self.bronze({"Date": stamp, "Article_title": "After close"}, offset=offset))
        rows = NEWS.classify_rows(NEWS.load_bronze(self.spark, self.write_bronze(data)), schedule)
        result = rows.orderBy("offset").collect()
        self.assertEqual([row._publication_date for row in result], [date(2020, 11, 27)] * 3)
        self.assertEqual([row._trading_date for row in result], [expected for _, expected in values])
        self.assertTrue(all(row._required_valid for row in result))

    def test_invalid_clock_or_missing_zone_goes_to_rejections(self):
        values = (
            ("2020-01-02 28:30:00 UTC", "invalid_publication_time"),
            ("2020-01-02 09:30:00", "invalid_publication_time"),
            ("2020-02-30 09:30:00 UTC", "invalid_date"),
            ("2020-01-04 00:00:00 UTC", None),
        )
        data = self.bronze({"Date": values[0][0], "Article_title": "Time check"}, offset=1)
        for offset, (stamp, _) in enumerate(values[1:], start=2):
            data = data.unionByName(self.bronze({"Date": stamp, "Article_title": "Time check"}, offset=offset))
        rows = NEWS.classify_rows(NEWS.load_bronze(self.spark, self.write_bronze(data)), self.schedule())
        result = rows.orderBy("offset").collect()
        for row, (_, reason) in zip(result[:3], values):
            self.assertFalse(row._required_valid)
            self.assertIn(reason, row._reason)
        self.assertTrue(result[3]._required_valid)
        self.assertIsNone(result[3]._published_at)
        self.assertEqual(result[3]._trading_date, date(2020, 1, 6))

    def test_nyse_calendar_excludes_observed_holiday(self):
        schedule = NEWS.get_nyse_calendar().schedule("2020-07-03", "2020-07-06")
        sessions = {index.date() for index in schedule.index}
        self.assertNotIn(datetime(2020, 7, 3).date(), sessions)
        self.assertIn(datetime(2020, 7, 6).date(), sessions)
        self.assertEqual(
            schedule.iloc[0].market_close.to_pydatetime(),
            datetime(2020, 7, 6, 20, tzinfo=timezone.utc),
        )

    def test_business_keys_are_distinct_rules(self):
        first = {"symbol": "A", "published_at": None, "publication_date": datetime(2020, 1, 2).date(), "trading_date": datetime(2020, 1, 2).date(), "title": "Title", "url": "same", "publisher": "P", "article": None, "summary": None, "source": "s", "ingestion_timestamp": datetime(2026, 1, 1), "year": 2020, "month": 1}
        second = dict(first, publication_date=datetime(2020, 1, 3).date(), year=2020)
        keyed = NEWS.add_business_key(self.silver_rows([first, second]))
        self.assertEqual(keyed.select("_business_key").distinct().count(), 1)

        no_url = [dict(first, url=None), dict(first, url=None, title="Title", publication_date=datetime(2020, 1, 3).date())]
        keyed = NEWS.add_business_key(self.silver_rows(no_url))
        self.assertEqual(keyed.select("_business_key").distinct().count(), 2)
        # Une URL contenant le séparateur historique ne collisionne pas avec la clé de repli.
        url_with_separator = dict(first, url="title||2020-01-02")
        keyed = NEWS.add_business_key(self.silver_rows([url_with_separator, no_url[0]]))
        self.assertEqual(keyed.select("_business_key").distinct().count(), 2)

    def test_conflicts_include_dates_and_null_positions(self):
        payload = {"Date": "2020-01-02", "Url": "same", "Article_title": "Same title"}
        data = self.bronze(dict(payload, Publisher="body"), offset=1)
        data = data.unionByName(self.bronze(dict(payload, Article="body"), offset=2))
        data = data.unionByName(self.bronze(dict(payload, Publisher="body", Date="2020-01-03"), offset=3))
        rows = NEWS.classify_rows(NEWS.load_bronze(self.spark, self.write_bronze(data)), self.schedule())
        winners, duplicates, groups = NEWS.deduplicate_valid_rows(rows)
        self.assertEqual(groups.first()._distinct_values, 3)
        self.assertEqual(winners.first().offset, 3)
        self.assertEqual(duplicates.where("_reason LIKE '%contradictory_duplicate_group%'").count(), 2)

    def test_quality_contains_missing_rates_source_counts_and_unmatched_market(self):
        payload = {"Date": "2020-01-07", "Article_title": "Quality", "Url": "quality"}
        data = self.bronze(payload).unionByName(self.bronze(dict(payload, Article_title=""), offset=2))
        rows = NEWS.classify_rows(NEWS.load_bronze(self.spark, self.write_bronze(data)), self.schedule())
        winners, duplicates, groups = NEWS.deduplicate_valid_rows(rows)
        market = self.spark.createDataFrame([], "symbol string, trading_date date")
        quality = NEWS.metrics_dataframe(self.spark, rows, winners, duplicates, groups, market, "run")
        global_row = quality.where("scope = 'global'").first()
        source_row = quality.where("scope = 'source'").first()
        self.assertEqual(global_row.received_records, 2)
        self.assertEqual(global_row.valid_records, 1)
        self.assertEqual(global_row.missing_rate_trading_date, 1.0)
        self.assertEqual(global_row.unmatched_market_records, 1)
        self.assertEqual(global_row.missing_rate_article, 1.0)
        self.assertEqual(source_row.news_count, 2)

    def test_market_must_be_published_before_news(self):
        with patch.object(NEWS, "hdfs_filesystem") as fs:
            fs.return_value.exists.return_value = False
            with patch.object(NEWS, "hdfs_path", side_effect=lambda spark, value: value):
                with self.assertRaisesRegex(FileNotFoundError, "Silver Market doit être publié"):
                    NEWS.load_market_keys(self.spark, "hdfs://namenode:9000/datalake/development/silver/market_data")
            fs.return_value.exists.assert_called_once_with(
                "hdfs://namenode:9000/datalake/development/silver/market_data/_SUCCESS"
            )

    def test_market_keys_expose_trading_date(self):
        # Utiliser le marqueur Spark du Parquet local et le schéma métier Market.
        market = self.spark.createDataFrame([("A", date(2020, 1, 2))], "symbol string, date date")
        path = self.write_bronze(market)
        keys = NEWS.load_market_keys(self.spark, path)
        self.assertEqual(keys.dtypes, [("symbol", "string"), ("trading_date", "date")])
        self.assertEqual(keys.first().trading_date, date(2020, 1, 2))

    def test_silver_schema_has_contract_columns_and_partitions(self):
        payload = {"Date": "2020-01-02", "Article_title": "Schema", "Stock_symbol": "A", "Url": "schema", "Publisher": "P", "Article": "", "Lsa_summary": "", "Luhn_summary": "", "Textrank_summary": "", "Lexrank_summary": ""}
        rows = NEWS.classify_rows(NEWS.load_bronze(self.spark, self.temp_path(payload)), self.schedule())
        winners, _, _ = NEWS.deduplicate_valid_rows(rows)
        silver = NEWS.build_silver(winners)
        self.assertEqual(tuple(silver.columns), NEWS.SILVER_COLUMNS)
        self.assertEqual(silver.first().title, "Schema")

    def silver_rows(self, values):
        schema = T.StructType([
            T.StructField("symbol", T.StringType()), T.StructField("published_at", T.TimestampType()),
            T.StructField("publication_date", T.DateType()), T.StructField("trading_date", T.DateType()),
            T.StructField("title", T.StringType()), T.StructField("url", T.StringType()),
            T.StructField("publisher", T.StringType()), T.StructField("article", T.StringType()),
            T.StructField("summary", T.StringType()), T.StructField("source", T.StringType()),
            T.StructField("ingestion_timestamp", T.TimestampType()), T.StructField("year", T.IntegerType()),
            T.StructField("month", T.IntegerType()),
        ])
        return self.spark.createDataFrame([tuple(value[field] for field in NEWS.SILVER_COLUMNS) for value in values], schema)

    def test_existing_outputs_are_refused_without_overwrite(self):
        class FakePath:
            def __init__(self, value): self.value = value
            def __str__(self): return self.value

        class FakeFs:
            def exists(self, path): return str(path).endswith("/silver/financial_news")

        paths = {"silver": "file:///tmp/silver/financial_news", "rejected": "file:///tmp/silver/rejected/financial_news", "quality": "file:///tmp/silver/_quality/financial_news"}
        with patch.object(PUBLICATION, "hdfs_filesystem", return_value=FakeFs()), patch.object(
            PUBLICATION, "hdfs_path", side_effect=lambda spark, value: FakePath(value)
        ):
            with self.assertRaises(FileExistsError):
                NEWS.assert_outputs_available(object(), paths, overwrite=False)

    def test_partial_publication_moves_published_output_to_failed_area(self):
        class FakePath:
            def __init__(self, value): self.value = value
            def __str__(self): return self.value
            def toString(self): return self.value

        class FakeFs:
            def __init__(self):
                self.paths = {"file:///tmp/staging/silver", "file:///tmp/staging/rejected", "file:///tmp/staging/quality"}
            def mkdirs(self, path):
                self.paths.add(str(path)); return True
            def exists(self, path): return str(path) in self.paths
            def rename(self, source, target):
                source, target = str(source), str(target)
                if source.endswith("/staging/rejected"):
                    raise RuntimeError("Panne de renommage")
                if source not in self.paths:
                    raise FileNotFoundError(source)
                if target in self.paths:
                    raise FileExistsError(target)
                self.paths.remove(source); self.paths.add(target); return True

        fs = FakeFs()
        paths = {"silver": "file:///tmp/silver/financial_news", "rejected": "file:///tmp/silver/rejected/financial_news", "quality": "file:///tmp/silver/_quality/financial_news"}
        staged = {"silver": "file:///tmp/staging/silver", "rejected": "file:///tmp/staging/rejected", "quality": "file:///tmp/staging/quality"}
        with patch.object(PUBLICATION, "hdfs_filesystem", return_value=fs), patch.object(
            PUBLICATION, "hdfs_path", side_effect=lambda spark, value: FakePath(value)
        ), patch.object(PUBLICATION, "rename_without_overwrite", side_effect=lambda spark, src, dst: fs.rename(src, dst)):
            with self.assertRaises(RuntimeError):
                NEWS.publish_outputs(object(), paths, staged, "run", overwrite=False)
        self.assertNotIn(paths["silver"], fs.paths)
        self.assertIn("file:///tmp/silver/_failed/financial_news/run/silver", fs.paths)

    def temp_path(self, payload, **kwargs):
        return self.write_bronze(self.bronze(payload, **kwargs))

    def write_bronze(self, data):
        # Rejouer la lecture de Bronze depuis un Parquet temporaire nettoyé par unittest.
        temporary = tempfile.TemporaryDirectory(prefix="news-bronze-")
        self.addCleanup(temporary.cleanup)
        path = (Path(temporary.name) / "bronze").as_uri()
        data.write.parquet(path)
        return path


if __name__ == "__main__":
    unittest.main()
