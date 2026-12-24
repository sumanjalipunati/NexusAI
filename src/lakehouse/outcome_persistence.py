from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.streaming_outcomes import POSITION_COLUMNS
from src.lakehouse.source_positions import (
    validate_positions,
    select_unprocessed_messages,
)


def validate_accepted_events(dataframe):
    accepted = dataframe.filter(
        F.col("processing_status") == "ACCEPTED"
    )

    if accepted.filter(
        F.col("event_id").isNull()
    ).limit(1).count():
        raise ValueError("Missing accepted event identity")

    if (
        accepted.groupBy("event_id")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    ):
        raise ValueError("Duplicate accepted event identities")


def persist_outcomes(spark, path, records):
    delta = DeltaTable.forPath(spark, path)
    before = delta.history(1).first()["version"]

    history = (
        spark.read.format("delta")
        .option("versionAsOf", before)
        .load(path)
    )

    records = records.cache()

    try:
        incoming_count = records.count()

        validate_positions(records)
        validate_accepted_events(history)

        if records.schema.simpleString() != history.schema.simpleString():
            raise ValueError("Outcome schema mismatch")

        pending = select_unprocessed_messages(
            records, history
        )

        if pending.count() != incoming_count:
            raise ValueError(
                "Previously processed positions must be "
                "removed before classification"
            )

        if incoming_count == 0:
            return {
                "status": "SKIPPED",
                "inserted_records": 0,
                "version_before": before,
                "version_after": before,
            }

        expected = history.unionByName(records)
        validate_accepted_events(expected)

        if delta.history(1).first()["version"] != before:
            raise RuntimeError("Outcome table changed unexpectedly")

        condition = " AND ".join(
            f"target.{column} = source.{column}"
            for column in POSITION_COLUMNS
        )

        (
            delta.alias("target")
            .merge(records.alias("source"), condition)
            .whenNotMatchedInsertAll()
            .execute()
        )

        commit = delta.history(1).first()
        after = commit["version"]
        metrics = commit["operationMetrics"]

        if (
            after != before + 1
            or commit["operation"] != "MERGE"
            or int(metrics.get("numTargetRowsInserted", -1))
                != incoming_count
            or int(metrics.get("numTargetRowsUpdated", -1)) != 0
            or int(metrics.get("numTargetRowsDeleted", -1)) != 0
        ):
            raise RuntimeError(
                "Unexpected Delta transaction; reconciliation required"
            )

        persisted = (
            spark.read.format("delta")
            .option("versionAsOf", after)
            .load(path)
        )

        validate_positions(persisted)
        validate_accepted_events(persisted)

        if (
            expected.exceptAll(persisted).limit(1).count()
            or persisted.exceptAll(expected).limit(1).count()
        ):
            raise RuntimeError(
                "Persistence mismatch; reconciliation required"
            )

        return {
            "status": "SUCCESS",
            "inserted_records": incoming_count,
            "version_before": before,
            "version_after": after,
            "total_records": persisted.count(),
            "mismatches": 0,
        }

    finally:
        records.unpersist()
