"""Single-reference retrieval benchmark over the checked-in WP8 questions."""
import json
from statistics import mean, median
from time import perf_counter

from .dense import retrieve
from .index import INDEX, ROOT, load, search


def cases(index):
    labels = json.loads((ROOT / "tests/rag/relevance.json").read_text())
    for item in labels:
        matches = [r for r in index["rows"] if r["source"] == item["source"]
                   and r["text"].startswith(item["anchor"])]
        if len(matches) != 1:
            raise ValueError(f"Review missing or ambiguous label: {item['question']}")
        yield item["question"], (item["source"], matches[0]["start"])


def metrics(ranks):
    """Rank zero denotes no match in the first five. Missing slots count as misses."""
    result = {}
    for k in (1, 3, 5):
        recall = mean(0 < rank <= k for rank in ranks)
        result[f"recall@{k}"] = recall
        result[f"precision@{k}"] = recall / k
    result["mrr@5"] = mean(1 / rank if 0 < rank <= 5 else 0 for rank in ranks)
    return result


def main():
    index = load()
    labels = list(cases(index))
    report = {"digest": index["digest"], "count": len(labels)}
    for mode in ("sparse", "dense", "hybrid"):
        results = []
        for question, target in labels:
            start = perf_counter()
            hits = (search(index, question, 5) if mode == "sparse" else
                    retrieve(index, question, 5, mode == "hybrid"))
            elapsed = (perf_counter() - start) * 1000
            refs = [(r["source"], r["start"]) for r in hits]
            rank = refs.index(target) + 1 if target in refs else 0
            results.append(dict(question=question, rank=rank, ms=elapsed, refs=refs))
        summary = metrics([r["rank"] for r in results])
        times = sorted(r["ms"] for r in results)
        summary.update(median_ms=median(times), p95_ms=times[-1-len(times)//20])
        print(mode, summary, flush=True)
        report[mode] = dict(summary=summary, results=results)
    INDEX.with_name("evaluation.json").write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
