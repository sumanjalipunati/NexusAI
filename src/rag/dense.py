"""Optional local Nomic embeddings and pgvector cosine search."""
import json
import math
import re
from http.client import HTTPConnection

from .index import ROOT, digest, search, tokens

MODEL = "nomic-embed-text:latest"


def connect():
    try:
        import psycopg
    except ImportError as exc:
        raise ValueError("Install requirements-wp8.txt") from exc
    secret = (ROOT / ".env.wp8").read_text().strip().removeprefix("WP8_PASSWORD=")
    try:
        return psycopg.connect(host="127.0.0.1", port=15432, dbname="wp8", user="wp8",
                               password=secret, connect_timeout=5)
    except psycopg.OperationalError as exc:
        raise ValueError("Check the WP8 container on port 15432 and .env.wp8") from exc


def ollama(path, data=None):
    client = HTTPConnection("127.0.0.1", 11434, timeout=180)
    try:
        client.request("POST" if data else "GET", "/api/" + path,
                       json.dumps(data) if data else None, {"Content-Type": "application/json"})
        response = client.getresponse()
        if response.status != 200:
            raise ValueError(f"Ollama {path} failed with HTTP {response.status}")
        return json.loads(response.read())
    finally:
        client.close()


def embed(texts):
    vectors = ollama("embed", dict(model=MODEL, input=texts, truncate=False))["embeddings"]
    if len(vectors) != len(texts) or any(
        len(v) != 768 or not all(map(math.isfinite, v)) or not any(v) for v in vectors
    ):
        raise ValueError("Invalid Nomic embedding batch")
    return [json.dumps(v) for v in vectors]


def snapshot(index):
    for model in ollama("tags")["models"]:
        if model["name"] == MODEL:
            return digest([index["version"], index["digest"], model["digest"], 1])
    raise ValueError("Run ollama pull nomic-embed-text")


def publish(index):
    key = snapshot(index)
    rows = index["rows"]
    with connect() as db:
        db.execute("CREATE EXTENSION IF NOT EXISTS vector")
        db.execute("""CREATE TABLE IF NOT EXISTS wp8_passages (
            position integer PRIMARY KEY, snapshot text NOT NULL, embedding vector(768) NOT NULL)""")
        db.execute("LOCK TABLE wp8_passages IN SHARE ROW EXCLUSIVE MODE")
        positions = db.execute("SELECT position FROM wp8_passages WHERE snapshot=%s ORDER BY position",
                               (key,)).fetchall()
        if positions == [(i,) for i in range(len(rows))]:
            return
        db.execute("DELETE FROM wp8_passages")
        for start in range(0, len(rows), 16):
            batch = rows[start:start+16]
            texts = [f"search_document: {r['section']} {r['text']}" for r in batch]
            db.cursor().executemany("INSERT INTO wp8_passages VALUES (%s,%s,%s::vector)",
                                    [(i, key, v) for i, v in enumerate(embed(texts), start)])
            if start % 160 == 0:
                print(f"Embedded {start+len(batch)}/{len(rows)}", flush=True)
        if key != snapshot(index):
            raise ValueError("Model changed during build")


def rank(index, question, scores, k, hybrid):
    editions = set(re.findall(r"\bedition\s+(\d+)\b", question.lower()))
    lexical = {}
    if hybrid:
        lexical = {(r["source"], r["start"]): r["score"]
                   for r in search(index, question, len(index["rows"]))}
    results = []
    for pos, similarity in scores:
        row = index["rows"][pos]
        if editions and not editions <= set(re.findall(r"\bedition\s+(\d+)\b", row["text"].lower())):
            continue
        sparse = lexical.get((row["source"], row["start"]), 0)
        if similarity < 0.55 and not sparse:
            continue
        score = similarity
        if hybrid:
            score = 0.6 * sparse + 0.4 * similarity if sparse else 0.68 * similarity
        results.append({**{key: v for key, v in row.items() if key != "vector"}, "score": score})
    return sorted(results, key=lambda x: -x["score"])[:k]


def retrieve(index, question, k, hybrid):
    if not tokens(question):
        return []
    key = snapshot(index)
    vector = embed(["search_query: " + question])[0]
    with connect() as db:
        if not db.execute("SELECT to_regclass('wp8_passages')").fetchone()[0]:
            raise ValueError("Missing vectors. Run python -m src.rag build --dense")
        scores = db.execute("""SELECT position, 1 - (embedding <=> %s::vector)
                               FROM wp8_passages WHERE snapshot=%s ORDER BY position""",
                            (vector, key)).fetchall()
    if [p for p, _ in scores] != list(range(len(index["rows"]))):
        raise ValueError("Missing or stale vectors. Run python -m src.rag build --dense")
    return rank(index, question, scores, k, hybrid)
