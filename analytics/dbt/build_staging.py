"""Rebuild staging, intermediate and dimensional views together."""
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys

from verify_baseline import PROJECT, dbt_environment
from verify_intermediate import verify_cases


def main():
    env = dbt_environment()
    env["PGOPTIONS"] = "-c lock_timeout=5000 -c statement_timeout=60000"
    dbt = Path(sys.executable).with_name("dbt.exe" if sys.platform == "win32" else "dbt")
    result = subprocess.run(
        [str(dbt), "build", "--profiles-dir", ".", "--no-partial-parse",
         "--select", "path:models", "path:tests", "--fail-fast"],
        cwd=PROJECT, env=env, capture_output=True, text=True, errors="replace"
    )
    if result.returncode:
        # Keep raw adapter diagnostics private. No publication after failure.
        raise SystemExit(f"dbt build exited {result.returncode}. Inspect local logs/dbt.log.")
    artifact = json.loads((PROJECT / "target/run_results.json").read_text(encoding="utf-8"))
    counts = Counter((r["unique_id"].split(".")[0], r["status"]) for r in artifact["results"])
    print(counts)
    if (counts["model", "success"] != 26 or counts["test", "pass"] < 204
            or set(counts) != {("model", "success"), ("test", "pass")}):
        raise SystemExit("Incomplete analytics build")
    verify_cases()


if __name__ == "__main__":
    main()
