from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path
from src.lakehouse.cdf_checkpoint import read_cdf_checkpoints


CONSUMER_ID = "silver_change_audit_v1"

SOURCE_TABLE = "silver/equipment_observations"


def read_pending_changes(spark, consumer_id=CONSUMER_ID):
    path = str(get_table_path(
        "silver", "equipment_observations"
    ))

    source = DeltaTable.forPath(spark, path)

    detail = source.detail().first()

    latest_version = source.history(1).first()["version"]

    checkpoints = (
        read_cdf_checkpoints(spark)
        .filter(F.col("consumer_id") == consumer_id)
        .collect()
    )

    if len(checkpoints) != 1:
        raise RuntimeError(
            "Expected exactly one consumer checkpoint"
        )

    checkpoint = checkpoints[0]

    if checkpoint["source_table_id"] != detail["id"]:
        raise RuntimeError("Source table identity mismatch")

    if checkpoint["source_table"] != SOURCE_TABLE:
        raise RuntimeError("Source table name mismatch")

    if detail["properties"].get(
        "delta.enableChangeDataFeed"
    ) != "true":
        raise RuntimeError("Change Data Feed is disabled")

    baseline = checkpoint["baseline_version"]
    last_processed = checkpoint["last_processed_version"]
    total_processed = checkpoint["total_changes_processed"]

    if any(
        value is None
        for value in (baseline, last_processed, total_processed)
    ):
        raise RuntimeError("Incomplete checkpoint")

    if baseline < 0 or last_processed < baseline:
        raise RuntimeError("Invalid checkpoint version")

    if total_processed < 0:
        raise RuntimeError("Invalid processed change count")

    if last_processed > latest_version:
        raise RuntimeError(
            "Checkpoint is ahead of source table"
        )

    if last_processed == latest_version:
        return {
            "status": "NO_NEW_VERSIONS",
            "consumer_id": consumer_id,
            "source_table_id": detail["id"],
            "last_processed_version": last_processed,
            "latest_version": latest_version,
            "change_count": 0,
            "changes": None,
        }

    start_version = last_processed + 1
    end_version = latest_version

    changes = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start_version)
        .option("endingVersion", end_version)
        .load(path)
    )

    allowed_types = [
        "insert",
        "update_preimage",
        "update_postimage",
        "delete",
    ]

    invalid = changes.filter(
        F.col("_change_type").isNull()
        | ~F.col("_change_type").isin(allowed_types)
        | F.col("_commit_version").isNull()
        | (F.col("_commit_version") < start_version)
        | (F.col("_commit_version") > end_version)
        | F.col("_commit_timestamp").isNull()
    ).count()

    if invalid:
        raise RuntimeError("Invalid CDF metadata")

    return {
        "status": "CHANGES_READY",
        "consumer_id": consumer_id,
        "source_table_id": detail["id"],
        "last_processed_version": last_processed,
        "start_version": start_version,
        "end_version": end_version,
        "latest_version": latest_version,
        "change_count": changes.count(),
        "changes": changes,
    }
