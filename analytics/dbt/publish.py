"""One local, bounded WP6-to-BI publication. No caller-supplied snapshot files."""
from collections import defaultdict
import json
import subprocess
from uuid import UUID

from psycopg2.extras import Json
from build_staging import main as build
from wp73_access import ROOT, DBT, EXPORT, BI, PUBLISH, connection, require

OUTPUTS = {
    "batch": {"equipment_kpis", "product_type_summary", "failure_category_summary"},
    "simulation": {"streaming_equipment_kpis", "streaming_equipment_summary", "streaming_quality_summary"},
}


def read():
    result = subprocess.run(["wsl.exe", "--", "bash", "-lc",
        "exec ~/nexusai-venv/bin/python -B analytics/dbt/read_published.py"],
        cwd=ROOT, capture_output=True, timeout=1200)
    if result.returncode:
        # Keep raw payloads and local connection details out of the scheduler logs.
        raise RuntimeError(f"WP6 read or recomputation failed (exit {result.returncode})")
    return json.loads(result.stdout)


def validate(bundle):
    require(set(bundle) == set(OUTPUTS), "Both populations required")
    for kind, p in bundle.items():
        UUID(p["run"])
        UUID(p["source"])
        require(p["version"] >= 0 and p["records"] >= 0 and
                set(p["outputs"]) == set(p["data"]) == OUTPUTS[kind]
                and all(v >= 0 for v in p["outputs"].values()), "Incomplete manifest")
        data = p["data"]
        stream = kind == "simulation"
        kpi, = data["streaming_equipment_kpis" if stream else "equipment_kpis"]
        groups = data["streaming_equipment_summary" if stream else "product_type_summary"]
        key = "equipment_id" if stream else "product_type"
        fail = "failure_observations" if stream else "total_failures"
        n = kpi["total_observations"]
        require(len({g[key] for g in groups}) == len(groups)
                and sum(g["total_observations"] for g in groups) == n
                and sum(g[fail] for g in groups) == kpi[fail], "Group mismatch")
        for group in [kpi, *groups]:
            count, failures = group["total_observations"], group[fail]
            pct = group["failure_rate_pct" if stream else "failure_rate_percent"]
            require(0 <= failures <= count and
                    (abs(pct - 100*failures/count) <= 0.005000001 if count else pct is None),
                    "Invalid failure rate")
        if stream:
            q, = data["streaming_quality_summary"]
            require(q["accepted_messages"] == n and q["total_messages"] == p["records"]
                    == n + q["duplicate_messages"] + q["rejected_messages"]
                    and q["rejected_messages"] == q["invalid_messages"] + q["conflicting_messages"]
                    and len(groups) == kpi["equipment_count"], "Message balance")
        else:
            codes = data["failure_category_summary"]
            require(n == p["records"] and len(codes) == 5 and
                    {c["failure_category"] for c in codes} == {"TWF","HDF","PWF","OSF","RNF"}
                    and all(c["total_observations"] == n and 0 <= c["failure_count"] <= n
                            for c in codes), "Batch totals")


def land(bundle):
    validate(bundle)
    with connection(EXPORT) as cur:
        for kind in sorted(bundle):
            p = bundle[kind]
            cur.execute("""INSERT INTO lakehouse_export.gold_candidates VALUES (%s,%s)
                           ON CONFLICT DO NOTHING""", (p["run"], Json(p)))
        cur.connection.commit()


def attest(bundle):
    with connection(PUBLISH) as cur:
        for kind, p in bundle.items():
            cur.execute("SELECT wp7_private.attest(%s,%s)", (kind, Json(p)))
        cur.connection.commit()


def reconcile(bundle):
    with connection(DBT) as cur:
        cur.execute("SET TRANSACTION READ ONLY")
        for kind, p in bundle.items():
            cur.execute("""SELECT dataset,output_version,row_number,metrics FROM
                dbt_marts.mart_checked_gold WHERE run_id=%s AND source_id=%s AND
                source_version=%s AND kind=%s AND source_records=%s AND is_synthetic
                ORDER BY dataset,row_number""",
                (p["run"],p["source"],p["version"],kind,p["records"]))
            observed = defaultdict(list)
            for name, version, position, row in cur:
                require(version == p["outputs"][name], "Output version mismatch")
                values = observed[name]
                if position:
                    require(position == len(values)+1, "Missing row")
                    values.append(row)
                else:
                    require(row is None and not p["data"][name], "Unknown placeholder")
            require(dict(observed) == p["data"], "dbt-to-Delta mismatch")


def visible(cur, edition, bundle):
    cur.execute("""SELECT kind,payload FROM bi.published_gold
                   WHERE edition=%s AND is_synthetic""", (edition,))
    require(dict(cur.fetchall()) == bundle, "Published snapshot mismatch")


def promote(bundle):
    reconcile(bundle)
    with connection(PUBLISH) as cur:
        cur.execute("SELECT wp7_private.promote(%s,%s)",
                    (bundle["batch"]["run"],bundle["simulation"]["run"]))
        edition = cur.fetchone()[0]
        cur.connection.commit()
    with connection(BI) as cur:
        visible(cur, edition, bundle)
    return edition


def main():
    bundle = read()
    land(bundle)
    attest(bundle)
    build()
    edition = promote(bundle)
    print("Verified edition", edition, flush=True)
    land(bundle)
    attest(bundle)
    require(promote(bundle) == edition, "Replay created another edition")
    print("Replay verified", edition)


if __name__ == "__main__":
    main()
