from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import types as T


PIPELINE_ID = "streaming_outcome_processor_v1"

IDENTITY_SCHEMA = T.StructType([
    T.StructField("pipeline_id", T.StringType(), False),
    T.StructField("bronze_table_id", T.StringType(), False),
    T.StructField("outcome_table_id", T.StringType(), False),
    T.StructField("registered_at_utc", T.TimestampType(), False),
])


def validate_table_identity(
    spark, root, bronze_path, outcome_path,
    allow_registration=False,
):
    registry_path = str(
        Path(root) / "metadata" / "streaming_source_identity"
    )

    bronze_id = DeltaTable.forPath(
        spark, bronze_path
    ).detail().first()["id"]

    outcome_id = DeltaTable.forPath(
        spark, outcome_path
    ).detail().first()["id"]

    if not DeltaTable.isDeltaTable(spark, registry_path):
        if not allow_registration:
            raise ValueError(
                "Source identity registry is missing"
            )

        record = [(
            PIPELINE_ID,
            bronze_id,
            outcome_id,
            datetime.now(timezone.utc),
        )]

        (
            spark.createDataFrame(record, IDENTITY_SCHEMA)
            .write.format("delta")
            .mode("errorifexists")
            .save(registry_path)
        )

    records = (
        spark.read.format("delta")
        .load(registry_path)
        .collect()
    )

    if len(records) != 1:
        raise ValueError("Invalid source identity registry")

    registered = records[0]

    if registered.pipeline_id != PIPELINE_ID:
        raise ValueError("Pipeline identity mismatch")

    if registered.bronze_table_id != bronze_id:
        raise ValueError("Bronze table identity mismatch")

    if registered.outcome_table_id != outcome_id:
        raise ValueError("Outcome table identity mismatch")

    if registered.registered_at_utc is None:
        raise ValueError("Missing identity registration timestamp")

    return {
        "status": "VERIFIED",
        "bronze_table_id": bronze_id,
        "outcome_table_id": outcome_id,
        "registry_path": registry_path,
    }
