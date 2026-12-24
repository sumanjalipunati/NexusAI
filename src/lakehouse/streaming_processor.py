from src.lakehouse.streaming_identity import validate_table_identity
from src.lakehouse.source_positions import validate_historical_completeness
from pathlib import Path

from delta.tables import DeltaTable

from src.lakehouse.streaming_outcomes import initialize_outcomes
from src.lakehouse.source_positions import select_unprocessed_messages
from src.lakehouse.streaming_classification import classify_bronze_records
from src.lakehouse.distributed_outcomes import (
    prepare_event_fingerprints,
    compare_with_history,
    resolve_batch_candidates,
)
from src.lakehouse.outcome_preparation import prepare_outcome_records
from src.lakehouse.outcome_persistence import persist_outcomes


def process_bronze_messages(spark, root):
    root = Path(root)
    bronze_path = str(root / "bronze" / "kafka_messages")
    outcome_path = str(
        root / "silver" / "event_processing_outcomes"
    )

    validate_table_identity(
        spark, root, bronze_path, outcome_path
    )

    outcome_path = initialize_outcomes(spark, root)

    bronze_version = DeltaTable.forPath(
        spark, bronze_path
    ).history(1).first()["version"]

    outcome_version = DeltaTable.forPath(
        spark, outcome_path
    ).history(1).first()["version"]

    bronze = (
        spark.read.format("delta")
        .option("versionAsOf", bronze_version)
        .load(bronze_path)
    )

    history = (
        spark.read.format("delta")
        .option("versionAsOf", outcome_version)
        .load(outcome_path)
    )

    validate_historical_completeness(bronze, history)

    pending = select_unprocessed_messages(
        bronze, history
    ).cache()

    prepared = None

    try:
        source_count = bronze.count()
        pending_count = pending.count()

        if pending_count == 0:
            return {
                "status": "SKIPPED",
                "bronze_version": bronze_version,
                "source_records": source_count,
                "new_records": 0,
                "replayed_records": source_count,
                "inserted_records": 0,
            }

        classified = classify_bronze_records(pending)
        fingerprints = prepare_event_fingerprints(classified)
        compared = compare_with_history(fingerprints, history)
        resolved = resolve_batch_candidates(compared)

        prepared = prepare_outcome_records(resolved).cache()

        counts = {
            "ACCEPTED": 0,
            "DUPLICATE": 0,
            "CONFLICT": 0,
            "INVALID": 0,
        }

        for row in prepared.groupBy("processing_status").count().collect():
            counts[row["processing_status"]] = row["count"]

        if sum(counts.values()) != pending_count:
            raise RuntimeError("Outcome reconciliation failed")

        current_version = DeltaTable.forPath(
            spark, outcome_path
        ).history(1).first()["version"]

        if current_version != outcome_version:
            raise RuntimeError("Outcome history changed during processing")

        result = persist_outcomes(
            spark, outcome_path, prepared
        )

        if result["inserted_records"] != pending_count:
            raise RuntimeError("Persistence reconciliation failed")

        return {
            **result,
            "bronze_version": bronze_version,
            "source_records": source_count,
            "new_records": pending_count,
            "replayed_records": source_count - pending_count,
            "accepted": counts["ACCEPTED"],
            "duplicates": counts["DUPLICATE"],
            "conflicts": counts["CONFLICT"],
            "invalid": counts["INVALID"],
        }

    finally:
        pending.unpersist()

        if prepared is not None:
            prepared.unpersist()
