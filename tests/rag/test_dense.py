import unittest
from unittest.mock import patch

from src.rag.answer import UNKNOWN, answer
from src.rag.dense import embed, rank, retrieve
from src.rag.index import build


class DenseTests(unittest.TestCase):
    def setUp(self):
        self.index = build({"example.md": "Edition 1 failure rate is 3.29%.\n\nEdition 2 is 4%."})

    def test_isolate_editions(self):
        for hybrid in (True, False):
            hits = rank(self.index, "edition 1 failure rate", [(0, .75), (1, .99)], 3, hybrid)
            self.assertEqual(len(hits), 1)
            self.assertIn("3.29%", hits[0]["text"])
            self.assertFalse(rank(self.index, "edition 999", [(0, .99)], 1, hybrid))

    def test_semantic_only(self):
        hits = rank(self.index, "malfunction frequency", [(0, .86), (1, .1)], 3, True)
        self.assertEqual(len(hits), 1)
        self.assertGreater(hits[0]["score"], .45)

    def test_empty_query(self):
        self.assertEqual(retrieve(self.index, "the and", 3, True), [])

    @patch("src.rag.dense.ollama")
    def test_invalid_embedding(self, ollama):
        for vectors in ([], [[1]], [[0]*768], [[float("nan")]*768]):
            ollama.return_value = {"embeddings": vectors}
            with self.assertRaises(ValueError):
                embed(["test"])

    @patch("src.rag.answer.generate")
    def test_rate_cannot_be_an_edition_number(self, generate):
        generate.return_value = '{"source":1,"answer":"1","quote":"Edition 1 failure rate"}'
        hits = [dict(text="Edition 1 failure rate is 3.29%.", score=.8)]
        self.assertEqual(answer("Edition 1 failure rate?", hits, "local"), UNKNOWN)
