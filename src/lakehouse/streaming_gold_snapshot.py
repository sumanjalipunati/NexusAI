from pathlib import Path

from delta.tables import DeltaTable

from src.lakehouse.streaming_gold_registry import (
    initialize_publication_registry,
)


def select_publication_snapshot(spark, root):
    source_path = str(
        Path(root) / "silver" / "event_processing_outcomes"
    )

    source = DeltaTable.forPath(spark, source_path)

    source_id = source.detail().first()["id"]
    source_version = source.history(1).first()["version"]

    registry_path = initialize_publication_registry(
        spark, root
    )

    history = (
        spark.read.format("delta")
        .load(registry_path)
        .collect()
    )

    run_ids = set()
    published_versions = set()

    for row in history:
        if not row.gold_run_id:
            raise ValueError("Missing publication run ID")

        if row.gold_run_id in run_ids:
            raise ValueError("Duplicate publication run ID")

        run_ids.add(row.gold_run_id)

        if row.source_table_id != source_id:
            raise ValueError("Source table identity mismatch")

        if row.status not in {"RUNNING", "SUCCESS", "FAILED"}:
            raise ValueError("Unknown publication status")

        if row.status != "SUCCESS":
            raise ValueError(
                "Unresolved publication requires reconciliation"
            )

        version = row.source_table_version

        if version is None or not 0 <= version <= source_version:
            raise ValueError("Invalid published source version")

        if version in published_versions:
            raise ValueError("Duplicate published source version")

        published_versions.add(version)

        if (
            row.source_records is None
            or row.accepted_records is None
            or not 0 <= row.accepted_records <= row.source_records
        ):
            raise ValueError("Invalid publication counts")

        if (
            not row.output_versions
            or not row.output_records
            or row.completed_at_utc is None
        ):
            raise ValueError("Incomplete publication manifest")

    status = (
        "SKIPPED"
        if source_version in published_versions
        else "READY"
    )

    return {
        "status": status,
        "source_path": source_path,
        "source_table_id": source_id,
        "source_table_version": source_version,
        "registry_path": registry_path,
        "previous_publications": len(history),
    }
