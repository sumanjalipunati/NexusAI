from pyspark.sql import types as T

from src.lakehouse.streaming_classification import ERROR_SCHEMA


POSITION_COLUMNS = (
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
)

ALLOWED_STATUSES = (
    "ACCEPTED",
    "INVALID",
    "DUPLICATE",
    "CONFLICT",
)

OUTCOME_SCHEMA = T.StructType([
    T.StructField("kafka_topic", T.StringType(), False),
    T.StructField("kafka_partition", T.IntegerType(), False),
    T.StructField("kafka_offset", T.LongType(), False),
    T.StructField("kafka_key", T.BinaryType(), True),
    T.StructField("kafka_value", T.BinaryType(), True),
    T.StructField("kafka_timestamp", T.TimestampType(), True),
    T.StructField("kafka_timestamp_type", T.IntegerType(), True),
    T.StructField("bronze_ingested_at_utc", T.TimestampType(), False),
    T.StructField("event_id", T.StringType(), True),
    T.StructField("canonical_payload", T.StringType(), True),
    T.StructField("payload_hash", T.StringType(), True),
    T.StructField("processing_status", T.StringType(), False),
    T.StructField(
        "validation_errors",
        T.ArrayType(ERROR_SCHEMA, False),
        False,
    ),
    T.StructField("processing_reason", T.StringType(), True),
    T.StructField("processing_run_id", T.StringType(), False),
    T.StructField("processed_at_utc", T.TimestampType(), False),
])


def initialize_outcomes(spark, root):
    from pathlib import Path
    from delta.tables import DeltaTable

    path = str(
        Path(root) / "silver" / "event_processing_outcomes"
    )

    if not DeltaTable.isDeltaTable(spark, path):
        (
            spark.createDataFrame([], OUTCOME_SCHEMA)
            .write.format("delta")
            .mode("errorifexists")
            .save(path)
        )

    dataframe = spark.read.format("delta").load(path)

    expected = [
        (f.name, f.dataType.simpleString())
        for f in OUTCOME_SCHEMA
    ]

    actual = [
        (f.name, f.dataType.simpleString())
        for f in dataframe.schema
    ]

    if actual != expected:
        raise ValueError("Processing outcome schema mismatch")

    return path
