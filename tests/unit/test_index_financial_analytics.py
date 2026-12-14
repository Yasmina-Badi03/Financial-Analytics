"""Tester l'indexation avec un Elasticsearch simulé et un Gold synthétique."""

import json
import unittest
from datetime import date, datetime, timezone
from unittest.mock import Mock, patch

from pyspark.sql import SparkSession

from src.indexing import index_financial_analytics as job


ALIAS = "financial-daily-analysis-development"
INDEX = ALIAS + "-run-" + "a" * 32
PREVIOUS = ALIAS + "-run-" + "b" * 32
DAY = date(2017, 12, 29)
EXPECTED = {"documents": 2, "symbols": 1, "with_news": 1, "without_news": 1, "news_count": 1, "missing_return": 1}


def document(day=DAY, has_news=False):
    # Construire les 28 champs Gold, y compris tous les champs à NULL.
    return {
        "symbol": "A", "date": day, "open": 99.0, "high": 101.0, "low": 98.0, "close": 100.0,
        "adjusted_close": None, "volume": 3_000_000_000, "previous_close": 100.0 if has_news else None,
        "daily_return_pct": 0.0 if has_news else None, "intraday_return_pct": 1.01, "price_range": 3.0,
        "market_direction": "stable" if has_news else None, "news_count": int(has_news), "positive_count": 0,
        "neutral_count": int(has_news), "negative_count": 0, "avg_sentiment_score": 0.0 if has_news else None,
        "positive_ratio": 0.0 if has_news else None, "neutral_ratio": 1.0 if has_news else None,
        "negative_ratio": 0.0 if has_news else None, "avg_confidence": 0.8 if has_news else None,
        "has_news": has_news, "market_source": "fnspid", "model_version": "finbert_sparkml_v1",
        "processing_timestamp": "2026-12-14T12:30:00.123456Z", "year": day.year, "month": day.month,
    }


def bulk_response(batch, statuses):
    items = []
    for (identifier, _, _), status in zip(batch, statuses):
        item = {"_id": identifier, "_index": INDEX, "status": status}
        if status >= 300:
            item["error"] = {"type": "erreur_simulee"}
        items.append({"index": item})
    return {"items": items, "errors": any(status >= 300 for status in statuses)}


class IndexingTests(unittest.TestCase):
    def setUp(self):
        self.documents = [document(), document(date(2018, 1, 2), has_news=True)]
        self.batch = next(job.bulk_batches(self.documents, 10))

    def test_mapping_follows_all_gold_fields(self):
        self.assertEqual(job.MAPPING["dynamic"], "strict")
        self.assertEqual(list(job.PROPERTIES), [name for name, _ in job.OUTPUT_TYPES])
        self.assertEqual(len(job.PROPERTIES), 28)
        self.assertEqual(job.PROPERTIES["date"], {"type": "date", "format": "strict_date"})
        self.assertEqual(job.PROPERTIES["processing_timestamp"], {"type": "date", "format": "strict_date_optional_time"})
        for name in job.COUNTERS + ["volume"]:
            self.assertEqual(job.PROPERTIES[name], {"type": "long"})
        self.assertEqual(job.PROPERTIES["market_direction"], {"type": "keyword"})
        self.assertEqual(job.PROPERTIES["avg_sentiment_score"], {"type": "double"})
        self.assertEqual(job.PROPERTIES["has_news"], {"type": "boolean"})

    def test_identifier_and_json_keep_null_distinct_from_zero(self):
        identifier, header, source = self.batch[0]
        self.assertEqual(identifier, "A_2017-12-29")
        self.assertEqual(json.loads(header), {"index": {"_id": identifier}})
        saved = json.loads(source)
        self.assertEqual(saved["date"], "2017-12-29")
        self.assertEqual(saved["news_count"], 0)
        self.assertEqual(saved["volume"], 3_000_000_000)
        self.assertIsNone(saved["avg_sentiment_score"])
        self.assertIsNone(saved["daily_return_pct"])
        self.assertEqual(json.loads(self.batch[1][2])["avg_sentiment_score"], 0.0)
        self.assertTrue(header.endswith(b"\n") and source.endswith(b"\n"))
        with self.assertRaises(ValueError):
            job.document_id("A_X", DAY)
        with self.assertRaises(ValueError):
            list(job.bulk_batches([{**document(), "open": float("nan")}], 1))
        with self.assertRaises(ValueError):
            list(job.bulk_batches([{**document(), "unexpected": None}], 1))

    def test_batch_limits_by_count_and_bytes(self):
        first_size = sum(map(len, self.batch[0][1:]))
        second_size = sum(map(len, self.batch[1][1:]))
        self.assertEqual([len(batch) for batch in job.bulk_batches(self.documents, 1)], [1, 1])
        self.assertEqual([len(batch) for batch in job.bulk_batches(self.documents, 10, max(first_size, second_size))], [1, 1])
        with self.assertRaisesRegex(ValueError, "volumineux"):
            list(job.bulk_batches(self.documents, 10, first_size - 1))

    @patch.object(job, "sleep")
    def test_partial_bulk_retries_only_transient_item(self, delay):
        request = Mock(side_effect=[bulk_response(self.batch, [201, 429]), bulk_response(self.batch[1:], [201])])
        job.send_bulk(request, INDEX, self.batch)
        self.assertEqual(request.call_count, 2)
        self.assertEqual(request.call_args.args[2], b"".join(self.batch[1][1:]))
        delay.assert_called_once_with(1)

    @patch.object(job, "sleep")
    def test_http_retry_replays_same_body_and_stops_after_budget(self, delay):
        request = Mock(side_effect=job.ElasticsearchError(503, "indisponible"))
        with self.assertRaisesRegex(RuntimeError, "4 tentatives"):
            job.send_bulk(request, INDEX, self.batch)
        self.assertEqual(request.call_count, 4)
        self.assertEqual(len({call.args[2] for call in request.call_args_list}), 1)
        self.assertEqual([call.args[0] for call in delay.call_args_list], [1, 2, 4])

    def test_bulk_refuses_permanent_errors_and_incomplete_responses(self):
        with self.assertRaisesRegex(RuntimeError, "HTTP 400"):
            job.send_bulk(Mock(return_value=bulk_response(self.batch, [201, 400])), INDEX, self.batch)
        with self.assertRaisesRegex(RuntimeError, "incomplète"):
            job.send_bulk(Mock(return_value=bulk_response(self.batch[:1], [201])), INDEX, self.batch)
        request = Mock(side_effect=job.ElasticsearchError(413, "lot trop gros"))
        with self.assertRaises(job.ElasticsearchError):
            job.send_bulk(request, INDEX, self.batch)
        request.assert_called_once()

    def test_mget_requires_explicit_null_and_exact_source(self):
        docs = [{"_id": identifier, "_index": INDEX, "found": True, "_source": json.loads(source)}
                for identifier, _, source in self.batch]
        request = Mock(return_value={"docs": docs})
        job.verify_batch(request, INDEX, self.batch)
        del docs[0]["_source"]["avg_sentiment_score"]
        with self.assertRaisesRegex(RuntimeError, "différent de Gold"):
            job.verify_batch(request, INDEX, self.batch)

    def test_index_checks_counts_and_refuses_partial_search(self):
        settings = {"number_of_shards": "1", "number_of_replicas": "0", "blocks": {"write": "true"}}
        response = {
            "_shards": {"failed": 0}, "hits": {"total": {"value": 2, "relation": "eq"}},
            "aggregations": {
                "symbols": {"buckets": [{"key": "A"}], "sum_other_doc_count": 0, "doc_count_error_upper_bound": 0},
                "with_news": {"doc_count": 1}, "without_news": {"doc_count": 1},
                "news_count": {"value": 1.0}, "missing_return": {"doc_count": 1},
            },
        }
        def mocked_request():
            return Mock(side_effect=[{INDEX: {"settings": {"index": settings}}}, {INDEX: {"mappings": job.MAPPING}}, response])
        self.assertEqual(job.verify_index(mocked_request(), INDEX, EXPECTED), EXPECTED)
        with self.assertRaisesRegex(RuntimeError, "incohérents"):
            job.verify_index(mocked_request(), INDEX, {**EXPECTED, "documents": 3})
        response["_shards"]["failed"] = 1
        with self.assertRaisesRegex(RuntimeError, "incomplète"):
            job.verify_index(mocked_request(), INDEX, EXPECTED)

    def test_alias_switch_uses_exact_remove_and_refuses_an_occupied_name(self):
        before = {PREVIOUS: {"aliases": {ALIAS: {"is_write_index": True}}}}
        after = {INDEX: {"aliases": {ALIAS: {"is_write_index": True}}}}
        request = Mock(side_effect=[before, {"acknowledged": True}, after])
        job.publish_alias(request, ALIAS, INDEX, PREVIOUS)
        self.assertEqual(request.call_args_list[1].args, ("POST", "/_aliases", {"actions": [
            {"remove": {"index": PREVIOUS, "alias": ALIAS, "must_exist": True}},
            {"add": {"index": INDEX, "alias": ALIAS, "is_write_index": True}},
        ]}))
        occupied = Mock(side_effect=[job.ElasticsearchError(404, "alias absent"), {"indices": [{"name": ALIAS}]}])
        with self.assertRaisesRegex(RuntimeError, "déjà réservé"):
            job.alias_target(occupied, ALIAS)
        concurrent = Mock(return_value=after)
        with self.assertRaisesRegex(RuntimeError, "modifié pendant"):
            job.publish_alias(concurrent, ALIAS, INDEX, PREVIOUS)
        concurrent.assert_called_once_with("GET", f"/_alias/{ALIAS}")

    def test_failed_snapshot_never_swaps_alias(self):
        missing = job.ElasticsearchError(404, "absent")
        request = Mock(side_effect=[missing, missing, {"acknowledged": True, "shards_acknowledged": True},
                                    job.ElasticsearchError(400, "erreur Bulk")])
        with self.assertRaises(job.ElasticsearchError):
            job.index_snapshot(request, ALIAS, self.documents, EXPECTED, 200)
        self.assertTrue(request.call_args.args[1].endswith("/_bulk"))
        self.assertFalse(any(call.args[:2] == ("POST", "/_aliases") for call in request.call_args_list))

    def test_snapshot_publishes_only_after_reconciliation(self):
        # Simuler les appels dans leur ordre de publication, sans contacter Elasticsearch.
        missing = job.ElasticsearchError(404, "absent")
        ready = {"acknowledged": True, "shards_acknowledged": True}
        docs = [{"_id": identifier, "_index": INDEX, "found": True, "_source": json.loads(source)}
                for identifier, _, source in self.batch]
        request = Mock(side_effect=[
            missing, missing, ready, bulk_response(self.batch, [201, 201]), {"docs": docs},
            ready, {"_shards": {"successful": 1, "failed": 0}}, missing, missing,
            {"acknowledged": True}, {INDEX: {"aliases": {ALIAS: {"is_write_index": True}}}},
        ])
        with patch.object(job, "uuid4") as uuid, patch.object(job, "verify_index", return_value=EXPECTED) as checks:
            uuid.return_value.hex = "a" * 32
            self.assertEqual(job.index_snapshot(request, ALIAS, self.documents, EXPECTED, 200), (INDEX, EXPECTED))
        checks.assert_called_once_with(request, INDEX, EXPECTED)
        self.assertEqual(request.call_args_list[-2].args, ("POST", "/_aliases", {"actions": [
            {"add": {"index": INDEX, "alias": ALIAS, "is_write_index": True}},
        ]}))


class GoldInputTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Vérifier la vraie projection PySpark en mémoire, avec un système de fichiers local.
        cls.spark = (
            SparkSession.builder.master("local[1]").appName("Tests indexation Gold")
            .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false").config("spark.hadoop.fs.defaultFS", "file:///")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_source_cardinality_and_utc_projection(self):
        values = [document(), document(date(2018, 1, 2), has_news=True)]
        for item in values:
            item["processing_timestamp"] = datetime(2026, 12, 14, 12, 30, 0, 123456, tzinfo=timezone.utc)
        schema = ", ".join(f"{name} {kind}" for name, kind in job.OUTPUT_TYPES)
        frame = self.spark.createDataFrame(values, schema)
        counts, version = job.gold_metrics(frame, expected_counts=EXPECTED.values())
        self.assertEqual((counts, version), (EXPECTED, "finbert_sparkml_v1"))
        self.assertEqual(next(job.gold_documents(frame))["processing_timestamp"], "2026-12-14T12:30:00.123456Z")
        with self.assertRaisesRegex(ValueError, "clés"):
            job.gold_metrics(frame.unionByName(frame))


if __name__ == "__main__":
    unittest.main(verbosity=2)
