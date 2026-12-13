"""Exercer les confirmations Kafka sans serveur ni bibliothèque native."""

import unittest
from unittest.mock import Mock, patch

from src.producers.kafka_producer import publish


def one_record():
    yield "AAPL.csv:2", {"symbol": "AAPL", "raw_payload": {}}


class PublishTests(unittest.TestCase):
    def setUp(self):
        # Simuler un client dont le flush remet les confirmations à l'appelant.
        self.client = Mock()
        factory = patch("src.producers.kafka_producer.create_producer", return_value=self.client)
        factory.start()
        self.addCleanup(factory.stop)

    def flush_with(self, error=None):
        def flush(_timeout):
            self.client.produce.call_args.kwargs["on_delivery"](error, None)
            return 0
        self.client.flush.side_effect = flush

    def test_confirmed_delivery(self):
        self.flush_with()
        with self.assertLogs(level="INFO") as logs:
            self.assertEqual(publish(one_record(), "market-data", False), 0)
        self.assertIn("mis_en_file=1 confirmés=1", logs.output[-1])

    def test_failed_delivery_is_not_counted_as_confirmed(self):
        error = Mock()
        error.name.return_value = "ERR"
        self.flush_with(error)
        with self.assertLogs(level="ERROR") as logs:
            self.assertEqual(publish(one_record(), "market-data", False), 1)
        self.assertIn("AAPL.csv:2", logs.output[0])
        self.assertIn("confirmés=0", logs.output[-1])

    def test_unconfirmed_deliveries_return_failure(self):
        self.client.flush.return_value = 1
        with self.assertLogs(level="ERROR") as logs:
            self.assertEqual(publish(one_record(), "market-data", False), 1)
        self.assertIn("en_attente=1", logs.output[-1])

    def test_interruption_still_flushes_queued_messages(self):
        def records():
            yield from one_record()
            raise KeyboardInterrupt

        self.flush_with()
        with self.assertLogs(level="INFO") as logs:
            self.assertEqual(publish(records(), "market-data", False), 130)
        self.client.flush.assert_called_once()
        self.assertIn("confirmés=1", logs.output[-1])

    def test_immediate_publication_error_identifies_record(self):
        self.client.produce.side_effect = RuntimeError("Broker inaccessible")
        self.client.flush.return_value = 0
        with self.assertLogs(level="ERROR") as logs:
            self.assertEqual(publish(one_record(), "market-data", False), 1)
        self.assertIn("AAPL.csv:2", logs.output[0])
