import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.rag import dense
from src.rag.answer import answer, CLARIFY, UNKNOWN
from src.rag.benchmark import cases, metrics
from src.rag.index import build, load


class Reliability(unittest.TestCase):
    def test_scoring(self):
        values = metrics([1, 2, 0, 5])
        self.assertEqual(values["recall@3"], .5)
        self.assertAlmostEqual(values["precision@3"], 1/6)
        self.assertAlmostEqual(values["mrr@5"], .425)

    def test_reference_set(self):
        with tempfile.TemporaryDirectory() as folder:
            questions = [q for q, _ in cases(load(True, Path(folder)/"index.json"))]
            self.assertEqual(len(set(questions)), 54)

    def test_order_changes_digest(self):
        docs = {"a": "original document", "b": "second document"}
        self.assertNotEqual(build(docs)["digest"], build(dict(reversed(docs.items())))["digest"])

    def test_interrupted_write(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/"index.json"
            original = load(True, path)
            with patch("src.rag.index.os.replace", side_effect=OSError("interrupted")):
                with self.assertRaises(OSError):
                    load(True, path)
            self.assertEqual(load(path=path), original)
            self.assertEqual(list(path.parent.iterdir()), [path])

    @patch("src.rag.answer.generate")
    def test_ambiguous(self, generate):
        self.assertEqual(answer("What is the failure rate?", [], "local"), CLARIFY)
        generate.assert_not_called()

    @patch("src.rag.answer.generate", return_value="invalid")
    def test_invalid_json(self, generate):
        self.assertEqual(answer("test", [dict(score=.85, text="support")], "local"), UNKNOWN)

    @patch("src.rag.dense.ollama", side_effect=ConnectionRefusedError)
    def test_model_outage(self, call):
        with self.assertRaises(ConnectionRefusedError):
            dense.retrieve({}, "equipment", 3, True)

    @patch("src.rag.dense.snapshot", return_value="test")
    @patch("src.rag.dense.embed", return_value=["vector"])
    @patch("src.rag.dense.connect", side_effect=ConnectionRefusedError)
    def test_database_outage(self, *mocks):
        with self.assertRaises(ConnectionRefusedError):
            dense.retrieve({}, "equipment", 3, True)
