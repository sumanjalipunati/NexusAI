"""Rollback-only PostgreSQL integration checks. Run after a real edition exists."""
from copy import deepcopy
from uuid import uuid4

import psycopg2
from psycopg2.extras import Json
from publish import validate, visible
from wp73_access import BI, connection, require


def denied(cur, query, values, exception):
    cur.execute("SAVEPOINT rejection")
    try:
        cur.execute(query, values)
    except exception:
        cur.execute("ROLLBACK TO rejection")
        return
    raise AssertionError("Expected publication rejection")


def main():
    with connection(BI) as reader, connection() as cur:
        reader.execute("SELECT max(edition) FROM bi.published_gold")
        edition, = reader.fetchone()
        reader.execute("SELECT kind,payload FROM bi.published_gold WHERE edition=%s", (edition,))
        original = dict(reader.fetchall())
        validate(original)
        simulated = original["simulation"]["run"]
        batch = original["batch"]
        rid = batch["run"]
        new = dict(batch, version=batch["version"]+1, run=str(uuid4()))
        promote = "SELECT wp7_private.promote(%s,%s)"
        claim = "SELECT wp7_private.attest(%s,%s)"
        cur.execute("SET LOCAL ROLE nexusai_lakehouse_exporter")
        cur.execute("INSERT INTO lakehouse_export.gold_candidates VALUES (%s,%s)",
                    (new["run"], Json(new)))
        cur.execute("SET LOCAL ROLE nexusai_publisher")
        denied(cur, promote, (new["run"], simulated), psycopg2.errors.RaiseException)
        denied(cur, claim, ("batch", Json(dict(batch, records=1))), psycopg2.errors.RaiseException)
        cur.execute(claim, ("batch", Json(new)))
        visible(reader, edition, original)
        cur.execute(promote, (new["run"],simulated))
        trial, = cur.fetchone()
        require(trial > edition, "Expected newer test release")
        denied(cur, promote, (rid, simulated), psycopg2.errors.RaiseException)
        cur.execute(promote, (new["run"], simulated))
        require(cur.fetchone()[0] == trial, "Duplicate replay")
        reader.execute("SELECT max(edition) FROM bi.published_gold")
        require(reader.fetchone()[0] == edition, "Uncommitted rows leaked")
        cur.connection.rollback()
        visible(reader, edition, original)
        reader.execute("SELECT max(edition) FROM bi.published_gold")
        require(reader.fetchone()[0] == edition, "Interrupted release persisted")
        print("Incomplete, conflicting, stale, replay, uncommitted and rolled-back release checks passed")
        zero = deepcopy(original)
        s = zero["simulation"]
        s["records"] = 0
        s["data"]["streaming_equipment_summary"] = []
        s["data"]["streaming_equipment_kpis"] = [dict(total_observations=0, equipment_count=0,
            failure_observations=0, failure_rate_pct=None)]
        s["data"]["streaming_quality_summary"] = [dict.fromkeys(
            ["accepted_messages","duplicate_messages","rejected_messages","invalid_messages",
             "conflicting_messages","total_messages"], 0)]
        validate(zero)
        print("Zero accepted simulation fixture passed")
        for invalid in [{}, dict(original, batch=dict(batch, records=0))]:
            try:
                validate(invalid)
            except ValueError:
                continue
            except RuntimeError:
                continue
            raise AssertionError("Incomplete manifest accepted")
        print("Missing bundle and false zero rejected")


if __name__ == "__main__":
    main()
