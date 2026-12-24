from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.streaming_gold_registry import PUBLICATION_SCHEMA
from src.lakehouse.streaming_gold_snapshot import select_publication_snapshot
from src.lakehouse.streaming_gold_writer import (
    OUTPUT_NAMES,
    write_gold_output,
)
from src.lakehouse.streaming_gold import (
    read_accepted_events,
    build_equipment_kpis,
    build_equipment_summary,
    build_quality_summary,
)


def refresh_streaming_gold(spark, root):
    snapshot = select_publication_snapshot(spark, root)

    registry = DeltaTable.forPath(
        spark, snapshot["registry_path"]
    )

    history = registry.toDF().collect()

    previous = max(
        history,
        key=lambda row: row.source_table_version,
        default=None,
    )

    previous_versions = (
        previous.output_versions if previous else {}
    )

    if previous:
        if set(previous_versions) != set(OUTPUT_NAMES):
            raise ValueError("Incomplete output version manifest")

        if set(previous.output_records) != set(OUTPUT_NAMES):
            raise ValueError("Incomplete output count manifest")

    for name in OUTPUT_NAMES:
        path = str(Path(root) / "gold" / name)

        actual_version = (
            DeltaTable.forPath(spark, path)
            .history(1).first().version
            if DeltaTable.isDeltaTable(spark, path)
            else None
        )

        if actual_version != previous_versions.get(name):
            raise ValueError(
                f"Unexpected physical Gold version: {name}"
            )

    if snapshot["status"] == "SKIPPED":
        return snapshot

    outcomes = (
        spark.read.format("delta")
        .option(
            "versionAsOf",
            snapshot["source_table_version"],
        )
        .load(snapshot["source_path"])
        .cache()
    )

    events = None
    registered = False
    run_id = str(uuid4())
    started_at = datetime.now(timezone.utc)

    try:
        source_count = outcomes.count()

        events = read_accepted_events(outcomes).cache()
        accepted_count = events.count()

        record = {
            "gold_run_id": run_id,
            "source_table_id": snapshot["source_table_id"],
            "source_table_version": snapshot["source_table_version"],
            "source_records": source_count,
            "accepted_records": accepted_count,
            "status": "RUNNING",
            "started_at_utc": started_at,
            "completed_at_utc": None,
            "output_versions": None,
            "output_records": None,
            "error_message": None,
        }

        spark.createDataFrame(
            [record], PUBLICATION_SCHEMA
        ).write.format("delta").mode("append").save(
            snapshot["registry_path"]
        )

        registered = True

        datasets = {
            "streaming_equipment_kpis":
                build_equipment_kpis(events),
            "streaming_equipment_summary":
                build_equipment_summary(events),
            "streaming_quality_summary":
                build_quality_summary(outcomes),
        }

        versions = {}
        counts = {}

        for name, dataframe in datasets.items():
            result = write_gold_output(
                spark,
                root,
                name,
                dataframe,
                snapshot,
                run_id,
                started_at,
                expected_previous_version=previous_versions.get(name),
            )

            versions[name] = result["version"]
            counts[name] = result["records"]

        def map_expression(values):
            expressions = []

            for key, value in values.items():
                expressions.extend([
                    F.lit(key),
                    F.lit(value).cast("long"),
                ])

            return F.create_map(*expressions)

        registry.update(
            condition=(
                (F.col("gold_run_id") == run_id)
                & (F.col("status") == "RUNNING")
            ),
            set={
                "status": F.lit("SUCCESS"),
                "completed_at_utc": F.current_timestamp(),
                "output_versions": map_expression(versions),
                "output_records": map_expression(counts),
            },
        )

        published = registry.toDF().filter(
            F.col("gold_run_id") == run_id
        ).collect()

        if (
            len(published) != 1
            or published[0].status != "SUCCESS"
            or published[0].output_versions != versions
            or published[0].output_records != counts
        ):
            raise RuntimeError("Publication verification failed")

        return {
            "status": "SUCCESS",
            "gold_run_id": run_id,
            "source_table_version": snapshot["source_table_version"],
            "source_records": source_count,
            "accepted_records": accepted_count,
            "output_versions": versions,
            "output_records": counts,
        }

    except Exception as exc:
        if registered:
            registry.update(
                condition=(
                    (F.col("gold_run_id") == run_id)
                    & (F.col("status") == "RUNNING")
                ),
                set={
                    "status": F.lit("FAILED"),
                    "completed_at_utc": F.current_timestamp(),
                    "error_message": F.lit(str(exc)[:2000]),
                },
            )

        raise

    finally:
        if events is not None:
            events.unpersist()

        outcomes.unpersist()
