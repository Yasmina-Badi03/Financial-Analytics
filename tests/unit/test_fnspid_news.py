"""Vérifier la lecture HTTP progressive sans joindre Hugging Face."""

import argparse
import sys
import unittest
from datetime import date
from unittest.mock import MagicMock, Mock, patch

from src.producers.news_producer import DATASET, FILENAME, main, read_news

REVISION = "a" * 40
CSV = (
    '\ufeffDate,Stock_symbol,"Article_title",Article\r\n'
    '2023-12-27,MSFT,Autre,Texte\r\n'
    'inconnue,aapl,"Titre, cité","Café\r\nsuite"\r\n'
    '2023-12-28,AAPL,Titre,Texte'
).encode("utf-8")


class NewsTests(unittest.TestCase):
    def setUp(self):
        # Simuler une réponse en tronçons qui coupent aussi les caractères UTF-8.
        self.response = MagicMock()
        self.response.__enter__.return_value = self.response
        self.response.status_code = 200
        self.response.iter_content.return_value = (CSV[i:i + 1] for i in range(len(CSV)))
        self.requests = Mock(get=Mock(return_value=self.response))
        modules = patch.dict(sys.modules, {"requests": self.requests})
        modules.start()
        self.addCleanup(modules.stop)

    def test_provenance_before_filter_and_original_multiline_value(self):
        args = argparse.Namespace(revision=REVISION, symbols={"AAPL"}, start_date=date(2023, 12, 28),
                                  end_date=None, limit=None, max_source_records=None)
        rows = [record for _, record in read_news(args)]
        self.requests.get.assert_called_once_with(
            f"{DATASET}/resolve/{REVISION}/Stock_news/{FILENAME}",
            stream=True, timeout=(10, 30),
        )
        self.assertEqual([r["source_record"] for r in rows], [2, 3])
        self.assertEqual([r["source_line"] for r in rows], [3, 5])
        self.assertEqual(rows[0]["source_revision"], REVISION)
        self.assertEqual(rows[0]["raw_payload"]["Article"], "Café\r\nsuite")
        self.assertEqual(rows[0]["raw_payload"]["Stock_symbol"], "aapl")

    def test_pilot_closes_response_and_does_not_read_past_limit(self):
        def chunks():
            yield b"Date,Stock_symbol,Article_title\n2023-12-28,AAPL,\n"
            self.fail("Le pilote doit fermer le flux avant le tronçon suivant.")

        self.response.iter_content.return_value = chunks()
        with patch("src.producers.kafka_producer.create_producer") as producer:
            self.assertEqual(main(["--revision", REVISION, "--limit", "1", "--dry-run"]), 0)
        producer.assert_not_called()
        self.response.__exit__.assert_called_once()

    def test_source_limit_counts_filtered_records_and_closes_stream(self):
        # Une ligne filtrée occupe une place dans le préfixe, sans être sélectionnée.
        def chunks():
            yield (b"Date,Stock_symbol,Article_title\n"
                   b"2019-12-30,MSFT,Autre\n"
                   b"2019-12-31,AAPL,Article retenu\n")
            self.fail("Le flux doit être fermé à la borne source.")

        for target, expected in ((1, 0), (2, 1)):
            with self.subTest(target=target):
                self.response.reset_mock()
                self.response.iter_content.return_value = chunks()
                with self.assertLogs(level="INFO") as logs:
                    result = main(["--revision", REVISION, "--symbols", "AAPL",
                                   "--limit", str(target), "--max-source-records", "2", "--dry-run"])
                self.assertEqual(result, expected)
                self.response.__exit__.assert_called_once()
                if expected:
                    self.assertTrue(any("Objectif incomplet : 1/2" in line for line in logs.output))

    def test_source_limit_must_be_positive(self):
        # Rejeter une borne incohérente avant d'ouvrir la réponse HTTP.
        with patch("sys.stderr"):
            with self.assertRaises(SystemExit) as error:
                main(["--revision", REVISION, "--max-source-records", "0", "--dry-run"])
        self.assertEqual(error.exception.code, 2)
        self.requests.get.assert_not_called()

    def test_interrupted_stream_preserves_error_context(self):
        def chunks():
            yield b"Date,Stock_symbol,Article_title\n2023-12-28,AAPL,\n"
            raise OSError("Flux interrompu")

        self.response.iter_content.return_value = chunks()
        with self.assertLogs(level="ERROR") as logs:
            self.assertEqual(main(["--revision", REVISION, "--dry-run"]), 1)
        self.assertIn("dernier rang lu 1", logs.output[0])
        self.response.__exit__.assert_called_once()

    def test_required_header_columns(self):
        for column in ("Date", "Article_title"):
            with self.subTest(column=column):
                header = [name for name in ("Date", "Stock_symbol", "Article_title") if name != column]
                self.response.iter_content.return_value = iter([(",".join(header) + "\n").encode()])
                with self.assertLogs(level="ERROR") as logs:
                    self.assertEqual(main(["--revision", REVISION, "--dry-run"]), 1)
                self.assertIn(f"Colonnes External manquantes : {column}", logs.output[0])

    def test_partial_response_is_rejected(self):
        self.response.status_code = 206
        with self.assertLogs(level="ERROR"):
            self.assertEqual(main(["--revision", REVISION, "--dry-run"]), 1)
        self.response.iter_content.assert_not_called()
