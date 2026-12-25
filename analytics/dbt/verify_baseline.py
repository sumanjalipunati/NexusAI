"""Local WP7.2 connection and SQL smoke check. No models are materialized."""
import json
import os
from pathlib import Path
import subprocess
import sys

from dotenv import dotenv_values


ROOT = Path(__file__).resolve().parents[2]
PROJECT = Path(__file__).resolve().parent / "nexusai_analytics"


def dbt_environment():
    settings = dotenv_values(ROOT / ".env", interpolate=False)
    settings.update(dotenv_values(ROOT / ".env.wp7", interpolate=False))
    env = os.environ.copy()
    env.pop("POSTGRES_PASSWORD", None)
    env.pop("POSTGRES_USER", None)
    for key, target in {
        "POSTGRES_DB": "POSTGRES_DB",
        "POSTGRES_PORT": "POSTGRES_PORT",
        "WP7_DBT_PASSWORD": "DBT_ENV_SECRET_PGPASSWORD",
    }.items():
        if not settings.get(key):
            raise SystemExit(f"Missing local setting {key}")
        env[target] = settings[key]
    env.update(DBT_ENV_SECRET_PGUSER="nexusai_dbt",
               PGOPTIONS="-c default_transaction_read_only=on",
               DBT_SEND_ANONYMOUS_USAGE_STATS="false", DBT_USE_COLORS="false")
    return env


def main():
    env = dbt_environment()
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")

    def run(*args):
        result = subprocess.run(
            [str(dbt), *args, "--profiles-dir", "."], cwd=PROJECT, env=env,
            capture_output=True, text=True, encoding="utf-8", errors="replace"
        )
        if result.returncode:
            raise SystemExit(f"dbt {args[0]} failed ({result.returncode})")
        print(f"dbt {args[0]} passed")
        return result.stdout

    run("debug")
    run("parse", "--no-partial-parse")
    sql = (PROJECT / "analyses/operational_baseline.sql").read_text(encoding="utf-8")
    output = run("show", "--inline", sql, "--output", "json", "--quiet", "--limit", "2")
    try:
        rows = json.loads(output)["show"]
    except (ValueError, KeyError, TypeError):
        raise SystemExit("Unexpected dbt result format") from None
    if len(rows) != 1 or rows[0]["source_id"] != 1:
        raise SystemExit("Source population changed. Review the baseline.")
    if rows[0]["read_only"] != "on" or rows[0]["reconciled"] is not True:
        raise SystemExit("Read-only or metric check failed")
    print(rows[0])


if __name__ == "__main__":
    main()
