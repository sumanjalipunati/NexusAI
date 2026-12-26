"""Run seven end-to-end hybrid checks with the local Qwen model."""
from time import perf_counter
from .index import load
from .dense import retrieve
from .answer import answer, UNKNOWN, CLARIFY

CHECKS = [
    ("What is the failure rate for edition 1?", "3.29%"),
    ("What is the operational reference failure rate?", "3.39%"),
    ("What is the Kafka dead letter topic name?", "nexusai.equipment.dlq.v1"),
    ("What is the failure rate?", CLARIFY),
    ("What is the failure rate for edition 999?", UNKNOWN),
    ("What is the capital of France?", UNKNOWN),
    ("What is the payroll budget for the Kafka team?", UNKNOWN),
]


def main():
    index = load()
    failed = []
    for question, target in CHECKS:
        start = perf_counter()
        reply = answer(question, retrieve(index, question, 3, True), "qwen2.5:3b")
        first = reply.splitlines()[0]
        if target in (UNKNOWN, CLARIFY):
            passed = reply == target
        else:
            passed = target in first and "Evidence: " in reply
        if not passed:
            failed.append(question)
        print(question, round(perf_counter()-start, 2), passed, reply, flush=True)
    if failed:
        raise SystemExit(f"Review failures: {failed}")


if __name__ == "__main__":
    main()
