"""Run after the dense build with python -m src.rag.evaluate."""
from .index import load, search
from .dense import retrieve

CASES = (
    ("How is mechanical power calculated?", "60,000"),
    ("What is the failure rate for edition 1?", "3.29%"),
    ("What is the operational reference failure rate?", "3.39%"),
    ("How many messages were rejected in edition 1?", "rejected seven"),
    ("How many Power BI pages?", "5/5"),
    ("What is the Kafka dead letter topic name?", "nexusai.equipment.dlq.v1"),
    ("How does Airflow retry landing?", "attempt succeeded"),
    ("What are the seven separate imports?", "Every query requests edition 1"),
    ("How do I convert torque and rpm to shaft output?", "60,000"),
    ("Where do invalid or conflicting events go?", "dead-letter"),
    ("What percentage of the published batch failed in edition 1?", "3.29%"),
    ("How many readings are in the operational reference population?", "10,000"),
)


def main():
    index = load()
    for mode in ("sparse", "dense", "hybrid"):
        first = top3 = 0
        for question, term in CASES:
            hits = (search(index, question) if mode == "sparse" else
                    retrieve(index, question, 3, mode == "hybrid"))
            matches = [term.lower() in r["text"].lower() for r in hits]
            first += any(matches[:1])
            top3 += any(matches)
            if not any(matches[:1]):
                print(mode, "miss", question, hits[0]["text"][:65] if hits else "-")
        print(mode, "first", first, "top three", top3, "of", len(CASES))


if __name__ == "__main__":
    main()
