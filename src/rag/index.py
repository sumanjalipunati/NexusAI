"""Sparse TF-IDF vectors and exact cosine retrieval for a small local corpus."""
import hashlib
import json
import math
import os
import re
import tempfile
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
INDEX = ROOT / "data/reports/wp8/index.json"
SOURCES = (
    "docs/reporting-definitions.md",
    "README.md", "powerbi/README.md", "docs/wp7-handbook.md",
    "docs/verification/wp7-5-intermediate.md", "docs/verification/wp7-6-dimensional.md",
    "docs/verification/wp7-final.md",
    *(f"infrastructure/{name}/README.md" for name in ("airflow", "kafka", "spark", "lakehouse")),
)
VERSION = 2
STOP = set("a an and are as at be by can do does for from has how i in is it of on or many "
           "that the this to was were what when where which who why with you".split())


def tokens(text):
    return [t for t in re.findall(r"[a-z0-9]+", text.lower()) if t not in STOP]


def passages(source, text):
    """Keep contiguous line references and skip fenced code."""
    heading, lines, fenced = "", [], False
    raw = text.splitlines() + ['']
    for number, line in enumerate(raw, 1):
        title = re.match(r"^#{1,6} +(.*)", line)
        fence = line.lstrip().startswith(("```", "~~~"))
        if fenced:
            if fence:
                fenced = False
            continue
        if lines and not line.strip() and lines[-1].endswith(":") and (
                number < len(raw) and raw[number].startswith('- ')):
            lines.append("")
            continue
        if lines and (title or fence or not line.strip() or line.startswith("|") or
                      sum(map(len, lines)) + len(line) > 720):
            body = " ".join(lines)
            if tokens(body) and not body.endswith(":"):
                yield dict(source=source, section=heading, start=number-len(lines),
                           end=number-1, text=body)
            lines = []
        if fence:
            fenced = True
        elif title:
            heading = title[1]
        elif line.strip():
            lines.append(line.strip())


def vector(words, idf):
    weights = {t: (1 + math.log(n)) * idf[t] for t, n in Counter(words).items() if t in idf}
    norm = math.sqrt(sum(w*w for w in weights.values()))
    return {t: w/norm for t, w in weights.items()}


def build(documents):
    rows = [row for name, body in documents.items() for row in passages(name, body)]
    if not rows:
        raise ValueError("No searchable text")
    words = [tokens(Path(r["source"]).parent.name + " " + r["section"] + " " + r["text"]) for r in rows]
    df = Counter(term for terms in words for term in set(terms))
    idf = {t: 1 + math.log((1+len(rows))/(1+n)) for t, n in sorted(df.items())}
    for row, terms in zip(rows, words):
        row["vector"] = vector(terms, idf)
    return dict(version=VERSION, digest=digest(list(documents.items())), rows=rows, idf=idf)


def digest(documents):
    return hashlib.sha256(json.dumps(documents, sort_keys=True).encode()).hexdigest()


def load(rebuild=False, path=INDEX):
    documents = {name: (ROOT/name).read_text(encoding="utf-8-sig") for name in SOURCES}
    if not rebuild:
        if not path.exists():
            raise ValueError("Missing index. Run python -m src.rag build")
        index = json.loads(path.read_text(encoding="utf-8"))
        if index["version"] != VERSION or index["digest"] != digest(list(documents.items())):
            raise ValueError("Stale index. Run python -m src.rag build")
        return index
    index = build(documents)
    path.parent.mkdir(parents=True, exist_ok=True)
    f = tempfile.NamedTemporaryFile(dir=path.parent, delete=False, mode="w")
    temp = Path(f.name)
    try:
        with f:
            json.dump(index, f)
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)
    return index


def search(index, question, k=3):
    terms = tokens(question)
    query = vector(terms, index["idf"])
    if not query or len(query) < len(set(terms)) * 0.5:
        return []
    editions = set(re.findall(r"\bedition\s+(\d+)\b", question.lower()))
    hits = []
    for row in index["rows"]:
        if editions and not editions <= set(re.findall(r"\bedition\s+(\d+)\b", row["text"].lower())):
            continue
        score = sum(w * row["vector"].get(t, 0) for t, w in query.items())
        overlap = query.keys() & row["vector"].keys()
        if score >= 0.12 and len(overlap) >= min(2, len(query)):
            coverage = len(overlap) / len(set(terms))
            hits.append({**{key: v for key, v in row.items() if key != "vector"},
                         "score": 0.5 * (score + coverage)})
    return sorted(hits, key=lambda x: -x["score"])[:k]
