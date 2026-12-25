"""WSL-only trusted read of the two explicit WP6 populations. stdout is JSON."""
from datetime import datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from delta.tables import DeltaTable
from src.lakehouse.session import create_delta_session
from src.lakehouse.storage import get_table_path
from src.lakehouse.gold_reader import read_published_gold
from src.lakehouse.streaming_gold_reader import read_published_streaming_gold
from src.lakehouse.streaming_gold import (read_accepted_events, build_equipment_kpis,
                                         build_equipment_summary, build_quality_summary)
from src.spark_processing.analytics import build_gold_datasets

STREAM = Path.home() / "nexusai-data/streaming_lakehouse_tests/2a7676a8-7e13-42eb-b31a-45794f1f007d"


def encode(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.isoformat() + "Z"
    raise TypeError(type(value).__name__)


def check(ok, label):
    if not ok:
        raise ValueError(label)


def snapshot(spark, stream):
    result = read_published_streaming_gold(spark, STREAM) if stream else read_published_gold(spark)
    path = STREAM / "silver/event_processing_outcomes" if stream else get_table_path("silver", "equipment_observations")
    table = DeltaTable.forPath(spark, str(path))
    identity = table.detail().first()["id"]
    version = result["source_table_version" if stream else "silver_version"]
    check(version is not None and version >= 0, "Invalid source version")
    frame = spark.read.format("delta").option("versionAsOf", version).load(str(path)).cache()
    try:
        n = frame.count()
        if stream:
            check(identity == result["source_table_id"], "Streaming source changed")
            registry = spark.read.format("delta").load(str(STREAM / "metadata/streaming_gold_publications"))
            manifest = registry.where(registry.gold_run_id == result["gold_run_id"]).collect()
            check(len(manifest) == 1 and manifest[0].status == "SUCCESS"
                  and manifest[0].source_records == n, "Streaming manifest count")
            events = read_accepted_events(frame)
            check(events.count() == manifest[0].accepted_records, "Event count")
            expected = {"streaming_equipment_kpis": build_equipment_kpis(events),
                        "streaming_equipment_summary": build_equipment_summary(events),
                        "streaming_quality_summary": build_quality_summary(frame)}
        else:
            check(n == result["source_records"] and frame.select("source_system","observation_id").distinct().count() == n,
                  "Silver identities")
            check(sorted(r[0] for r in frame.select("ingestion_run_id").distinct().collect())
                  == sorted(result["silver_run_ids"]), "Batch source lineage")
            expected = build_gold_datasets(frame)
        check(set(expected) == set(result["datasets"]), "Gold output set")
        data = {}
        for name, reference in expected.items():
            output = result["datasets"][name]
            rows = sorted(output.select(*reference.columns).collect())
            check(rows == sorted(reference.collect()), "Gold mismatch: " + name)
            data[name] = [row.asDict() for row in rows]
        check(table.detail().first()["id"] == identity, "Source replaced")
        return dict(run=result["gold_run_id"], source=identity, version=version,
                    outputs=result["output_versions"], records=n, data=data,
                    silver_runs=sorted(result.get("silver_run_ids", [])))
    finally:
        frame.unpersist()


if __name__ == "__main__":
    os.environ["TZ"] = "UTC"
    time.tzset()
    spark = create_delta_session("WP7VerifiedRead", master="local[2]")
    try:
        bundle = {kind: snapshot(spark, kind == "simulation") for kind in ("batch","simulation")}
    finally:
        spark.stop()
    print(json.dumps(bundle, default=encode, sort_keys=True, allow_nan=False))
