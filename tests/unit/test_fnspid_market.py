"""Tester la sélection et la conservation des cellules des CSV de prix."""

from contextlib import closing
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from src.producers.kafka_producer import serialize_message
from src.producers.market_producer import main


class MarketTests(unittest.TestCase):
    def setUp(self):
        # Préparer des CSV isolés du dataset local.
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def write(self, name, text):
        (self.root / name).write_text(text, encoding="utf-8")

    def test_both_headers_and_selection(self):
        self.write("AAPL.csv", "date,open,high,low,close,adj close,volume\n"
                   "2023-12-25,1,2,3,4,5,6\n"
                   "inconnue, 1 ,NaN,3,4,,6\n"
                   "2023-12-28,1,2,3,4,5,6\n")
        self.write("MSFT.csv", "volume,date,open,high,low,close,adj close\n"
                   "12,2023-12-28,1,2,3,4,5\n")
        rows = []

        def collect(records, topic, dry_run):
            with closing(records):
                rows.extend(records)
            self.assertEqual(topic, "market-data")
            return 0

        # Capturer les messages à la frontière Kafka.
        with patch("src.producers.market_producer.publish", side_effect=collect):
            self.assertEqual(main(["--data-dir", str(self.root), "--symbols", "AAPL", "MSFT",
                                   "--start-date", "2023-12-26", "--limit", "3"]), 0)
        self.assertEqual([r[0] for r in rows], ["AAPL.csv:3", "AAPL.csv:4", "MSFT.csv:2"])
        first = rows[0][1]
        self.assertEqual(serialize_message(first)[0], b"AAPL")
        raw = json.loads(serialize_message(first)[1])["raw_payload"]
        self.assertEqual((raw["open"], raw["high"], raw["adj close"]), (" 1 ", "NaN", ""))
        self.assertEqual(rows[-1][1]["raw_payload"]["volume"], "12")

    def test_bad_row_is_reported_without_kafka(self):
        self.write("AAPL.csv", "date,open,high,low,close,adj close,volume\n"
                   "2023-12-28,1,2,3,4,5,6,extra\n")
        with patch("src.producers.kafka_producer.create_producer") as producer:
            with self.assertLogs(level="ERROR") as logs:
                self.assertEqual(main(["--data-dir", str(self.root), "--dry-run"]), 1)
        producer.assert_not_called()
        self.assertIn("AAPL.csv:2", logs.output[0])

    def test_missing_selected_file(self):
        with self.assertLogs(level="ERROR") as logs:
            self.assertEqual(main(["--data-dir", str(self.root), "--symbols", "AAPL",
                                   "--dry-run"]), 1)
        self.assertIn("AAPL", logs.output[0])
