"""Run with python -m src.rag."""
import argparse
import sys
from http.client import HTTPException

from .answer import answer
from .index import SOURCES, load, search


def main():
    parser = argparse.ArgumentParser(description="Search NexusAI documentation locally")
    commands = parser.add_subparsers(required=True, dest="command")
    commands.add_parser("build").add_argument("--dense", action="store_true")
    for action in ("search", "ask"):
        cmd = commands.add_parser(action)
        cmd.add_argument("question")
        cmd.add_argument("--mode", choices=("sparse", "dense", "hybrid"), default="sparse")
        cmd.add_argument("-k", type=int, choices=range(1, 11), default=3)
        if action == "ask":
            cmd.add_argument("--model", help="Installed local Ollama model name")
    args = parser.parse_args()
    try:
        index = load(args.command == "build")
        if args.command == "build":
            if args.dense:
                from .dense import publish
                publish(index)
            print(f"Indexed {len(index['rows'])} passages from {len(SOURCES)} documents")
            return
        if args.mode == "sparse":
            hits = search(index, args.question, args.k)
        else:
            from .dense import retrieve
            hits = retrieve(index, args.question, args.k, args.mode == "hybrid")
        if args.command == "ask":
            print(answer(args.question, hits, args.model))
        elif not hits:
            print("No matching passages.")
        for i, r in enumerate(hits, 1):
            print(f"[{i}] {r['source']}:{r['start']}-{r['end']}  {r['score']:.3f}")
            if args.command == "search":
                print(r["text"])
    except (OSError, ValueError, HTTPException, KeyError, TypeError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    sys.stdout.reconfigure(errors="replace")
    main()
