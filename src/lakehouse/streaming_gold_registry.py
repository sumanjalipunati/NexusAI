from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import types as T


PUBLICATION_SCHEMA = T.StructType([
    T.StructField("gold_run_id", T.StringType(), False),
    T.StructField("source_table_id", T.StringType(), False),
    T.StructField("source_table_version", T.LongType(), False),
    T.StructField("source_records", T.LongType(), False),
    T.StructField("accepted_records", T.LongType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("started_at_utc", T.TimestampType(), False),
    T.StructField("completed_at_utc", T.TimestampType(), True),
    T.StructField(
        "output_versions",
        T.MapType(T.StringType(), T.LongType()),
        True,
    ),
    T.StructField(
        "output_records",
        T.MapType(T.StringType(), T.LongType()),
        True,
    ),
    T.StructField("error_message", T.StringType(), True),
])


def initialize_publication_registry(spark, root):
    path = str(
        Path(root) / "metadata" / "streaming_gold_publications"
    )

    if not DeltaTable.isDeltaTable(spark, path):
        (
            spark.createDataFrame([], PUBLICATION_SCHEMA)
            .write.format("delta")
            .mode("errorifexists")
            .save(path)
        )

    actual = spark.read.format("delta").load(path).schema

    expected_fields = [
        (f.name, f.dataType.simpleString())
        for f in PUBLICATION_SCHEMA
    ]

    actual_fields = [
        (f.name, f.dataType.simpleString())
        for f in actual
    ]

    if actual_fields != expected_fields:
        raise ValueError("Publication registry schema mismatch")

    return path
