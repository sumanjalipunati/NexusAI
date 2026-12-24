from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path
from src.lakehouse.cdf_checkpoint import read_cdf_checkpoints
from src.lakehouse.cdf_reader import (
    CONSUMER_ID,
    read_pending_changes,
)
from src.lakehouse.cdf_audit import persist_changes


def consume_changes(spark, consumer_id=CONSUMER_ID):
    result = read_pending_changes(spark, consumer_id)

    if result["status"] == "NO_NEW_VERSIONS":
        return {
            "status": "SKIPPED",
            "last_processed_version": result["latest_version"],
            "changes_processed": 0,
            "inserted": 0,
            "skipped": 0,
        }

    checkpoint_path = str(get_table_path(
        "metadata", "cdf_consumer_checkpoints"
    ))

    rows = read_cdf_checkpoints(spark).filter(
        F.col("consumer_id") == consumer_id
    ).collect()

    if len(rows) != 1:
        raise RuntimeError("Invalid consumer checkpoint")

    previous = rows[0]

    if (
        previous["last_processed_version"]
        != result["last_processed_version"]
        or previous["source_table_id"]
        != result["source_table_id"]
    ):
        raise RuntimeError("Checkpoint changed during processing")

    persistence = persist_changes(spark, result)

    if persistence["status"] != "SUCCESS":
        raise RuntimeError("Audit persistence failed")

    if (
        persistence["inserted"] + persistence["skipped"]
        != result["change_count"]
    ):
        raise RuntimeError("Audit count reconciliation failed")

    total = (
        previous["total_changes_processed"]
        + result["change_count"]
    )

    checkpoint = DeltaTable.forPath(
        spark, checkpoint_path
    )

    condition = (
        (F.col("consumer_id") == consumer_id)
        & (
            F.col("source_table_id")
            == result["source_table_id"]
        )
        & (
            F.col("last_processed_version")
            == result["last_processed_version"]
        )
        & (
            F.col("total_changes_processed")
            == previous["total_changes_processed"]
        )
    )

    checkpoint.update(
        condition=condition,
        set={
            "last_processed_version": F.lit(
                result["end_version"]
            ).cast("long"),
            "total_changes_processed": F.lit(
                total
            ).cast("long"),
            "updated_at_utc": F.lit(
                datetime.now(timezone.utc)
            ),
        },
    )

    saved = read_cdf_checkpoints(spark).filter(
        F.col("consumer_id") == consumer_id
    ).collect()

    if len(saved) != 1:
        raise RuntimeError("Checkpoint verification failed")

    if (
        saved[0]["last_processed_version"]
        != result["end_version"]
        or saved[0]["total_changes_processed"] != total
        or saved[0]["source_table_id"]
        != result["source_table_id"]
    ):
        raise RuntimeError("Checkpoint advancement failed")

    return {
        "status": "SUCCESS",
        "start_version": result["start_version"],
        "end_version": result["end_version"],
        "changes_processed": result["change_count"],
        "inserted": persistence["inserted"],
        "skipped": persistence["skipped"],
        "total_changes_processed": total,
    }
