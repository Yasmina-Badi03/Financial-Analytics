"""Tests unitaires unittest avec Spark local et uniquement des fichiers temporaires."""

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from pyspark.sql import SparkSession, types as T
from pyspark.sql import functions as F

from src.processing import market_to_silver as MODULE
from src.processing import silver_publication as PUBLICATION


class FakePath:
    """Chemin minimal pour tester la publication sans Hadoop."""

    def __init__(self, value):
        self.value = value

    def toString(self):
        return self.value

    def __str__(self):
        return self.value


class FakeFileSystem:
    """Etat HDFS minimal avec une panne volontaire de renommage."""

    def __init__(self, paths, failing_path=None, failure=None):
        self.paths = set(paths)
        self.failing_path = failing_path
        self.failure = failure if failure is not None else RuntimeError("Panne de renommage")
        self.failure_triggered = False

    def exists(self, path):
        return path.value in self.paths

    def mkdirs(self, path):
        self.paths.add(path.value)
        return True

    def rename(self, source, destination):
        if self.failing_path == source.value and not self.failure_triggered:
            self.failure_triggered = True
            raise self.failure
        if source.value not in self.paths:
            raise FileNotFoundError(source.value)
        if destination.value in self.paths:
            raise FileExistsError(destination.value)
        self.paths.remove(source.value)
        self.paths.add(destination.value)

    def create(self, path, overwrite):
        if path.value in self.paths and not overwrite:
            raise FileExistsError(path.value)
        self.paths.add(path.value)
        return Mock()

    def delete(self, path, recursive):
        self.paths.remove(path.value)
        return True


class MarketToSilverTests(unittest.TestCase):
    """Verifier les conversions, regles qualite et protections de publication."""

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("Market Silver unit tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def bronze_schema():
        return T.StructType(
            [
                T.StructField("topic", T.StringType()),
                T.StructField("partition", T.IntegerType()),
                T.StructField("offset", T.LongType()),
                T.StructField("kafka_key", T.BinaryType()),
                T.StructField("kafka_value", T.BinaryType()),
                T.StructField("kafka_timestamp", T.TimestampType()),
                T.StructField("raw_payload", T.StringType()),
                T.StructField("raw_payload_extracted", T.BooleanType()),
                T.StructField("source", T.StringType()),
                T.StructField("source_file", T.StringType()),
                T.StructField("source_line", T.StringType()),
                T.StructField("source_uri", T.StringType()),
                T.StructField("source_revision", T.StringType()),
                T.StructField("source_record", T.StringType()),
                T.StructField("bronze_ingested_at", T.TimestampType()),
                T.StructField("ingestion_date", T.DateType()),
            ]
        )

    @staticmethod
    def bronze_record(payload, offset=1, partition=0, ingestion="2020-01-03T10:00:00Z"):
        envelope = {
            "symbol": payload.get("symbol", "A"),
            "source": "fnspid",
            "ingestion_timestamp": ingestion,
            "raw_payload": payload,
        }
        raw = dict(payload)
        raw.pop("symbol", None)
        return (
            "market-data",
            partition,
            offset,
            b"A",
            json.dumps(envelope).encode("utf-8"),
            datetime(2020, 1, 3, 10, 0, tzinfo=timezone.utc),
            json.dumps(raw),
            True,
            "fnspid",
            "A.csv",
            "2",
            None,
            None,
            None,
            datetime(2020, 1, 3, 10, 0, tzinfo=timezone.utc),
            datetime(2020, 1, 3).date(),
        )

    def write_bronze(self, records):
        temporary = tempfile.TemporaryDirectory()
        path = Path(temporary.name) / "bronze"
        data = self.spark.createDataFrame(records, self.bronze_schema())
        data.write.parquet(path.as_uri())
        return temporary, path.as_uri()

    def valid_payload(self, **changes):
        payload = {
            "date": "2020-01-02",
            "open": "1.0",
            "high": "2.0",
            "low": "0.5",
            "close": "1.5",
            "adj close": "1.5",
            "volume": "10",
        }
        payload.update(changes)
        return payload

    def test_bronze_extraction_is_strict_for_date_and_volume(self):
        records = [
            self.bronze_record(self.valid_payload()),
            self.bronze_record(self.valid_payload(date="2020-01-02 UTC"), offset=2),
            self.bronze_record(self.valid_payload(volume="10.5"), offset=3),
            self.bronze_record(self.valid_payload(date="2020-02-30"), offset=4),
            self.bronze_record(self.valid_payload(volume="9223372036854775808"), offset=5),
        ]
        temporary, path = self.write_bronze(records)
        try:
            extracted = MODULE.load_bronze(self.spark, path).orderBy("offset").collect()
            self.assertEqual(extracted[0]["_date"].isoformat(), "2020-01-02")
            self.assertIsNone(extracted[1]["_date"])
            self.assertIsNone(extracted[2]["_volume"])
            self.assertEqual(extracted[2]["_volume_raw"], "10.5")
            self.assertIsNone(extracted[3]["_date"])
            self.assertIsNone(extracted[4]["_volume"])
        finally:
            temporary.cleanup()

    def test_invalid_values_are_rejected_and_zero_volume_is_kept(self):
        records = [
            self.bronze_record(self.valid_payload(open="0"), offset=1),
            self.bronze_record(self.valid_payload(high="-1"), offset=2),
            self.bronze_record(self.valid_payload(close="NaN"), offset=3),
            self.bronze_record(self.valid_payload(low="Infinity"), offset=4),
            self.bronze_record(self.valid_payload(volume="-1"), offset=5),
            self.bronze_record(self.valid_payload(volume="0"), offset=6),
            self.bronze_record(self.valid_payload(high="1.1"), offset=7),
            self.bronze_record(self.valid_payload(close="non numérique"), offset=8),
        ]
        temporary, path = self.write_bronze(records)
        try:
            rows = MODULE.load_bronze(self.spark, path)
            calendar = self.spark.createDataFrame([("A", datetime(2020, 1, 2).date())], ["symbol", "date"])
            classified = MODULE.classify_rows(rows, calendar)
            self.assertEqual(classified.where("_required_valid").count(), 1)
            self.assertEqual(classified.where("_volume = 0").count(), 1)
            reasons = [row["_reason"] for row in classified.where("NOT _required_valid").collect()]
            self.assertTrue(any("invalid_open" in reason for reason in reasons))
            self.assertTrue(any("invalid_volume" in reason for reason in reasons))
            self.assertTrue(any("inconsistent_ohlc" in reason for reason in reasons))
        finally:
            temporary.cleanup()

    def test_adjusted_close_absent_or_invalid_becomes_null_in_silver(self):
        records = [
            self.bronze_record(self.valid_payload(**{"adj close": ""}), offset=1),
            self.bronze_record(self.valid_payload(**{"adj close": "0"}), offset=2),
        ]
        temporary, path = self.write_bronze(records)
        try:
            rows = MODULE.load_bronze(self.spark, path)
            calendar = self.spark.createDataFrame([("A", datetime(2020, 1, 2).date())], ["symbol", "date"])
            classified = MODULE.classify_rows(rows, calendar)
            winners, _, _ = MODULE.deduplicate_valid_rows(classified)
            silver = MODULE.build_silver(winners).collect()
            self.assertEqual(len(silver), 1)
            self.assertIsNone(silver[0]["adjusted_close"])
            self.assertEqual(classified.where("_adjusted_close_invalid").count(), 1)
        finally:
            temporary.cleanup()

    def prepared_rows(self):
        schema = T.StructType(
            [
                T.StructField("_symbol", T.StringType()),
                T.StructField("_date", T.DateType()),
                T.StructField("_ingestion_timestamp", T.TimestampType()),
                T.StructField("kafka_timestamp", T.TimestampType()),
                T.StructField("partition", T.IntegerType()),
                T.StructField("offset", T.LongType()),
                T.StructField("_required_valid", T.BooleanType()),
                T.StructField("_open", T.DoubleType()),
                T.StructField("_high", T.DoubleType()),
                T.StructField("_low", T.DoubleType()),
                T.StructField("_close", T.DoubleType()),
                T.StructField("_volume", T.LongType()),
                T.StructField("_adjusted_close", T.DoubleType()),
                T.StructField("_adjusted_close_invalid", T.BooleanType()),
                T.StructField("_adjusted_close_raw", T.StringType()),
                T.StructField("_source", T.StringType()),
                T.StructField("_mandatory_missing", T.BooleanType()),
                T.StructField("_date_invalid", T.BooleanType()),
                T.StructField("_ohlc_inconsistent", T.BooleanType()),
                T.StructField("_outside_nyse_session", T.BooleanType()),
            ]
        )
        rows = [
            ("A", datetime(2020, 1, 2).date(), datetime(2020, 1, 3), datetime(2020, 1, 3), 0, 1, True, 1.0, 2.0, 0.5, 1.5, 10, 1.5, False, "1.5", "fnspid", False, False, False, False),
            ("A", datetime(2020, 1, 2).date(), datetime(2020, 1, 4), datetime(2020, 1, 4), 0, 2, True, 1.1, 2.1, 0.6, 1.6, 11, 1.6, False, "1.6", "fnspid", False, False, False, False),
            ("A", datetime(2020, 1, 2).date(), datetime(2020, 1, 4), datetime(2020, 1, 4), 0, 3, False, 0.0, 10.0, 8.0, 9.5, 20, 9.5, False, "9.5", "fnspid", False, False, False, False),
            ("A", datetime(2020, 1, 3).date(), datetime(2020, 1, 5), datetime(2020, 1, 5), 0, 4, False, 1.0, 2.0, 0.5, 1.5, 10, 1.5, False, "1.5", "fnspid", True, False, False, False),
        ]
        return self.spark.createDataFrame(rows, schema)

    def test_valid_observation_wins_over_invalid_newer_observation(self):
        data = self.prepared_rows()
        winners, duplicates, groups = MODULE.deduplicate_valid_rows(data)
        self.assertEqual(winners.count(), 1)
        self.assertEqual(winners.first()["offset"], 2)
        self.assertEqual(duplicates.count(), 1)
        self.assertEqual(groups.where("_group_rows > 1").count(), 1)

    def test_tie_breaking_uses_kafka_timestamp_partition_and_offset(self):
        # Une égalité côté producteur oblige Spark à consulter la provenance Kafka.
        data = self.prepared_rows().where("offset IN (1, 2)").withColumn(
            "_ingestion_timestamp", F.lit("2020-01-03T00:00:00Z").cast("timestamp")
        )
        cases = (
            (data.withColumn("partition", F.lit(2) - F.col("offset")), 2),
            (data.withColumn("kafka_timestamp", F.col("_ingestion_timestamp"))
             .withColumn("partition", F.lit(2) - F.col("offset")), 1),
            (data.withColumn("kafka_timestamp", F.col("_ingestion_timestamp")), 2),
        )
        for rows, expected in cases:
            winners, _, _ = MODULE.deduplicate_valid_rows(rows)
            self.assertEqual(winners.first()["offset"], expected)

    def test_duplicate_reason_and_contradiction_are_explicit(self):
        _, duplicates, groups = MODULE.deduplicate_valid_rows(self.prepared_rows())
        self.assertEqual(groups.where("_distinct_values > 1").count(), 1)
        self.assertIn("duplicate_business_key", duplicates.first()["_reason"])

    def test_metrics_include_global_and_per_symbol_session_counters(self):
        data = self.prepared_rows()
        calendar = self.spark.createDataFrame(
            [("A", datetime(2020, 1, 2).date()), ("A", datetime(2020, 1, 3).date())],
            ["symbol", "date"],
        )
        winners, duplicates, groups = MODULE.deduplicate_valid_rows(data)
        metrics = MODULE.metrics_dataframe(self.spark, data, winners, duplicates, groups, calendar, 0, "run")
        global_row = metrics.where("scope = 'global'").first()
        self.assertEqual(global_row["received_records"], 4)
        self.assertEqual(global_row["rejected_records"] + global_row["deduplicated_records"] + global_row["conserved_records"], 4)
        self.assertEqual(global_row["expected_sessions"], global_row["observed_sessions"] + global_row["missing_sessions"])
        self.assertEqual(metrics.where("scope = 'symbol'").count(), 1)

    def test_calendar_excludes_weekend_and_holiday_sessions(self):
        rows = self.spark.createDataFrame(
            [("A", datetime(2020, 1, 1).date()), ("A", datetime(2020, 1, 2).date()), ("A", datetime(2020, 1, 4).date())],
            ["_symbol", "_date"],
        )

        class FakeSchedule:
            index = [datetime(2020, 1, 2)]

        class FakeCalendar:
            def schedule(self, start_date, end_date):
                return FakeSchedule()

        with patch.object(MODULE, "get_nyse_calendar", return_value=FakeCalendar()):
            sessions = MODULE.build_nyse_calendar(self.spark, rows).collect()
        self.assertEqual([(row.symbol, row.date.isoformat()) for row in sessions], [("A", "2020-01-02")])

    def test_price_outside_nyse_session_is_kept_in_rejections(self):
        records = [self.bronze_record(self.valid_payload(date="2020-01-04"), offset=6)]
        temporary, path = self.write_bronze(records)
        self.addCleanup(temporary.cleanup)
        calendar = self.spark.createDataFrame([], "symbol string, date date")
        rows = MODULE.classify_rows(MODULE.load_bronze(self.spark, path), calendar)
        rejected = rows.first()
        self.assertFalse(rejected._required_valid)
        self.assertIn("outside_nyse_session", rejected._reason)
        self.assertEqual(rejected.offset, 6)

    def test_empty_partitioned_result_is_readable_with_expected_types(self):
        with tempfile.TemporaryDirectory() as directory:
            path = (Path(directory) / "silver").as_uri()
            empty = MODULE.build_silver(self.prepared_rows().limit(0))
            PUBLICATION.write_silver(empty, path)
            result = self.spark.read.parquet(path)
            self.assertEqual(tuple(result.dtypes), MODULE.SILVER_TYPES)
            self.assertTrue(result.isEmpty())

    def test_silver_schema_excludes_technical_metadata(self):
        silver = MODULE.build_silver(self.prepared_rows().where("offset = 2"))
        self.assertEqual(
            silver.columns,
            ["symbol", "date", "open", "high", "low", "close", "volume", "adjusted_close", "source", "ingestion_timestamp", "year", "month"],
        )
        self.assertNotIn("offset", silver.columns)
        self.assertNotIn("raw_payload", silver.columns)

    def test_root_rejects_pilots_dot_and_dotdot(self):
        for suffix in (".", ".."):
            with self.assertRaises(ValueError):
                MODULE.validate_root(f"hdfs://namenode:9000/datalake/pilots/{suffix}")

    def test_existing_outputs_are_refused_without_overwrite(self):
        paths = MODULE.context_paths("hdfs://namenode:9000/datalake/development")
        fake_fs = FakeFileSystem(paths.values())
        with patch.object(PUBLICATION, "hdfs_filesystem", return_value=fake_fs), patch.object(PUBLICATION, "hdfs_path", side_effect=lambda spark, value: FakePath(value)):
            with self.assertRaises(FileExistsError):
                MODULE.assert_outputs_available(self.spark, paths, overwrite=False)

    def test_reexecution_keeps_one_business_key(self):
        winners_first, _, _ = MODULE.deduplicate_valid_rows(self.prepared_rows())
        winners_second, _, _ = MODULE.deduplicate_valid_rows(self.prepared_rows())
        self.assertEqual(winners_first.select("_symbol", "_date").dropDuplicates().count(), 1)
        self.assertEqual(winners_first.select("offset").collect(), winners_second.select("offset").collect())

    def test_partial_publication_restores_previous_outputs(self):
        paths = MODULE.context_paths("hdfs://namenode:9000/datalake/development")
        staged = {name: f"/staging/{name}" for name in ("silver", "rejected", "quality")}
        fake_fs = FakeFileSystem(
            list(paths.values()) + list(staged.values()), failing_path="/staging/rejected"
        )
        with patch.object(PUBLICATION, "hdfs_filesystem", return_value=fake_fs), patch.object(PUBLICATION, "hdfs_path", side_effect=lambda spark, value: FakePath(value)), patch.object(
            PUBLICATION, "rename_without_overwrite", side_effect=lambda spark, src, dst: fake_fs.rename(src, dst)
        ):
            with self.assertRaises(RuntimeError):
                MODULE.publish_outputs(self.spark, paths, staged, "run", overwrite=True)
        self.assertTrue(all(path in fake_fs.paths for path in paths.values()))

    def test_interruption_during_publication_restores_and_releases_lock(self):
        paths = MODULE.context_paths("hdfs://namenode:9000/datalake/development")
        staged = {name: f"/staging/{name}" for name in PUBLICATION.OUTPUTS}
        fake_fs = FakeFileSystem(list(staged.values()), "/staging/rejected", KeyboardInterrupt())
        with patch.object(PUBLICATION, "hdfs_filesystem", return_value=fake_fs), patch.object(
            PUBLICATION, "hdfs_path", side_effect=lambda spark, value: FakePath(value)
        ), patch.object(PUBLICATION, "rename_without_overwrite", side_effect=lambda spark, src, dst: fake_fs.rename(src, dst)):
            with self.assertRaises(KeyboardInterrupt), PUBLICATION.lock_context(self.spark, paths, "run"):
                PUBLICATION.publish_outputs(self.spark, paths, staged, "run", overwrite=False)
        self.assertTrue(all(paths[name] not in fake_fs.paths for name in PUBLICATION.OUTPUTS))
        self.assertFalse(any(path.endswith("/silver.lock") for path in fake_fs.paths))

    def test_lock_blocks_concurrent_job_and_survives_incomplete_recovery(self):
        paths = MODULE.context_paths("hdfs://namenode:9000/datalake/development")
        fake_fs = FakeFileSystem([])
        with patch.object(PUBLICATION, "hdfs_filesystem", return_value=fake_fs), patch.object(
            PUBLICATION, "hdfs_path", side_effect=lambda spark, value: FakePath(value)
        ):
            with self.assertRaises(PUBLICATION.RecoveryRequired), PUBLICATION.lock_context(self.spark, paths, "first"):
                with self.assertRaises(FileExistsError), PUBLICATION.lock_context(self.spark, paths, "second"):
                    self.fail("Deux jobs ont pris le même verrou.")
                raise PUBLICATION.RecoveryRequired("Restauration incomplète")
        self.assertTrue(any(path.endswith("/silver.lock") for path in fake_fs.paths))

    def test_collision_during_publication_preserves_the_existing_destination(self):
        paths = MODULE.context_paths("hdfs://namenode:9000/datalake/development")
        staged = {name: f"/staging/{name}" for name in PUBLICATION.OUTPUTS}
        fake_fs = FakeFileSystem(staged.values())

        def rename_with_collision(spark, source, dest):
            if source.value == staged["rejected"]:
                fake_fs.paths.add(paths["rejected"])
            fake_fs.rename(source, dest)

        with patch.object(PUBLICATION, "hdfs_filesystem", return_value=fake_fs), patch.object(
            PUBLICATION, "hdfs_path", side_effect=lambda spark, value: FakePath(value)
        ), patch.object(PUBLICATION, "rename_without_overwrite", side_effect=rename_with_collision):
            with self.assertRaises(PUBLICATION.RecoveryRequired):
                PUBLICATION.publish_outputs(self.spark, paths, staged, "run", overwrite=False)
        self.assertIn(paths["rejected"], fake_fs.paths)
        self.assertIn(staged["rejected"], fake_fs.paths)
        self.assertNotIn(paths["silver"], fake_fs.paths)


if __name__ == "__main__":
    unittest.main()
