import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.rag.answer import UNKNOWN, answer
from src.rag.index import ROOT, SOURCES, build, load, search


class Retrieval(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.index = build({s: (ROOT/s).read_text(encoding="utf-8-sig") for s in SOURCES})

    def test_top_passages(self):
        for question, expected in [
            ("How is mechanical power calculated?", "60,000"),
            ("What is the failure rate for edition 1?", "3.29%"),
            ("What is the operational reference failure rate?", "3.39%"),
            ("How many messages were rejected in edition 1?", "rejected seven"),
            ("How many Power BI pages?", "5/5"),
            ("What is the Kafka dead letter topic name?", "nexusai.equipment.dlq.v1"),
            ("How does Airflow retry landing?", "attempt succeeded"),
            ("What are the seven separate imports?", "Every query requests edition 1"),
        ]:
            with self.subTest(question=question):
                hits = search(self.index, question, 1)
                self.assertIn(expected, answer(question, hits))

    def test_no_evidence(self):
        for question in ("", "the and for", "What is the capital of France?",
                         "What is the failure rate for edition 999?"):
            self.assertEqual(answer(question, search(self.index, question)), UNKNOWN)

    def test_provenance(self):
        lines = {s: (ROOT/s).read_text(encoding="utf-8-sig").splitlines() for s in SOURCES}
        for row in self.index["rows"]:
            excerpt = lines[row["source"]][row["start"]-1:row["end"]]
            self.assertEqual(row["text"], " ".join(line.strip() for line in excerpt))

    def test_fenced_code(self):
        index = build({"example.md": "# Title\n~~~\nprivate snippet\n~~~\nvisible content"})
        self.assertEqual(search(index, "private snippet"), [])
        self.assertEqual(search(index, "visible content")[0]["start"], 5)

    def test_rebuild_and_stale(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/"index.json"
            with self.assertRaisesRegex(ValueError, "Missing"):
                load(path=path)
            saved = load(True, path)
            self.assertEqual(saved, load(path=path))
            with patch("src.rag.index.SOURCES", SOURCES[:-1]):
                with self.assertRaisesRegex(ValueError, "Stale"):
                    load(path=path)
            self.assertEqual(load(True, path), saved)

    @patch("src.rag.answer.generate")
    def test_generation_contract(self, generate):
        question = "What is the failure rate for edition 1?"
        hits = search(self.index, question)
        quote = "The edition 1 batch failure rate is 3.29%."
        valid = dict(answer="The rate is 3.29%.", source=1, quote=quote)
        generate.return_value = json.dumps(valid)
        self.assertIn("3.29%. [1]", answer(question, hits, "local"))
        self.assertIn(quote, generate.call_args.args[1])
        for change in (dict(source=9), dict(source=True), dict(quote="fabricated evidence"),
                       dict(answer="one sentence"), dict(answer="The rate is 4.5%."),
                       dict(answer="False citation [7]")):
            generate.return_value = json.dumps(valid | change)
            self.assertEqual(answer(question, hits, "local"), UNKNOWN)

    @patch("src.rag.answer.generate")
    def test_abstain_before_generation(self, generate):
        self.assertEqual(answer("unrelated", [], "local"), UNKNOWN)
        generate.assert_not_called()
