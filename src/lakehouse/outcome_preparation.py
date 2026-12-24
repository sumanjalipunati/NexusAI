from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import functions as F

from src.lakehouse.streaming_outcomes import (
    OUTCOME_SCHEMA,
    ALLOWED_STATUSES,
)
from src.lakehouse.source_positions import validate_positions


def prepare_outcome_records(resolved):
    run_id = str(uuid4())
    processed_at = datetime.now(timezone.utc)

    records = (
        resolved
        .withColumn(
            "processing_reason",
            F.when(
                F.col("processing_status") == "ACCEPTED",
                F.lit("NEW_EVENT"),
            )
            .when(
                F.col("processing_status") == "DUPLICATE",
                F.lit("IDENTICAL_EVENT"),
            )
            .when(
                F.col("processing_status") == "CONFLICT",
                F.lit("EVENT_PAYLOAD_CONFLICT"),
            )
            .when(
                F.col("processing_status") == "INVALID",
                F.lit("VALIDATION_FAILED"),
            )
        )
        .withColumn(
            "processing_run_id",
            F.lit(run_id),
        )
        .withColumn(
            "processed_at_utc",
            F.lit(processed_at),
        )
        .select(*OUTCOME_SCHEMA.fieldNames())
    )

    validate_positions(records)

    for field in OUTCOME_SCHEMA:
        if not field.nullable:
            if records.filter(
                F.col(field.name).isNull()
            ).limit(1).count():
                raise ValueError(
                    f"Missing mandatory field: {field.name}"
                )

    if records.filter(
        ~F.col("processing_status").isin(*ALLOWED_STATUSES)
        | F.col("processing_reason").isNull()
    ).limit(1).count():
        raise ValueError("Invalid processing outcome")

    invalid = F.col("processing_status") == "INVALID"

    missing_identity = (
        F.col("event_id").isNull()
        | F.col("canonical_payload").isNull()
        | F.col("payload_hash").isNull()
    )

    if records.filter(
        (~invalid & missing_identity)
        | (invalid & (F.size("validation_errors") == 0))
        | (~invalid & (F.size("validation_errors") != 0))
    ).limit(1).count():
        raise ValueError("Inconsistent outcome content")

    expected = [
        (f.name, f.dataType.simpleString())
        for f in OUTCOME_SCHEMA
    ]

    actual = [
        (f.name, f.dataType.simpleString())
        for f in records.schema
    ]

    if actual != expected:
        raise ValueError("Outcome schema mismatch")

    return records
