"""Vérifier le format des enregistrements transmis à Kafka sans broker."""

import json
import unittest

from src.producers.kafka_producer import MAX_RECORD_BYTES, serialize_message


class SerializeMessageTests(unittest.TestCase):
    def test_json_utf8_and_symbol_key(self):
        payload = {
            "symbol": " brk.b ",
            "title": "Marché haussier",
            "raw_payload": {
                "Stock_symbol": "brk.b",
                "Article": "Texte intégral",
                "Lsa_summary": "Premier résumé",
                "Luhn_summary": "Second résumé",
            },
        }

        key, value = serialize_message(payload)

        self.assertEqual(key, b"BRK.B")
        self.assertIn("Marché haussier".encode(), value)
        self.assertEqual(json.loads(value), {**payload, "symbol": "BRK.B"})
        self.assertEqual(payload["symbol"], " brk.b ")

    def test_null_values(self):
        _, value = serialize_message({
            "symbol": "AAPL",
            "adjusted_close": None,
            "raw_payload": {"open": "123.45", "volume": None},
        })

        record = json.loads(value)
        self.assertIsNone(record["adjusted_close"])
        self.assertEqual(record["raw_payload"]["open"], "123.45")
        self.assertIsNone(record["raw_payload"]["volume"])

    def test_invalid_symbols(self):
        for symbol in (None, "", "   ", "BRK B", "AAPL/US", "ß", 42):
            with self.subTest(symbol=symbol), self.assertRaisesRegex(ValueError, "[Ss]ymbole"):
                serialize_message({"symbol": symbol, "raw_payload": {}})

        with self.assertRaisesRegex(ValueError, "[Ss]ymbole"):
            serialize_message({"raw_payload": {}})

    def test_non_finite_numbers_at_any_depth(self):
        for number in (float("nan"), float("inf"), float("-inf")):
            for fields in ({"close": number}, {"raw_payload": {"close": number}}):
                with self.subTest(fields=fields), self.assertRaises(ValueError):
                    serialize_message({"symbol": "AAPL", "raw_payload": {}, **fields})

    def test_raw_payload_requires_an_object(self):
        for payload in ({}, {"raw_payload": None}, {"raw_payload": "article"}):
            with self.subTest(payload=payload), self.assertRaisesRegex(ValueError, "raw_payload"):
                serialize_message({"symbol": "AAPL", **payload})

    def test_size_limit_uses_bytes_including_key(self):
        key, value = serialize_message({"symbol": "AAPL", "raw_payload": {"Article": ""}})
        available = MAX_RECORD_BYTES - len(key) - len(value)
        payload = {"symbol": "AAPL", "raw_payload": {"Article": "a" * available}}
        key, value = serialize_message(payload)

        self.assertEqual(len(key) + len(value), MAX_RECORD_BYTES)
        payload["raw_payload"]["Article"] = "é" + payload["raw_payload"]["Article"][1:]
        with self.assertRaisesRegex(ValueError, str(MAX_RECORD_BYTES + 1)):
            serialize_message(payload)


if __name__ == "__main__":
    unittest.main()
