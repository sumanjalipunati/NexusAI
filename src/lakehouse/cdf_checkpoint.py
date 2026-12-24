from delta.tables import DeltaTable

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
)

from src.lakehouse.storage import get_table_path


CDF_CHECKPOINT_SCHEMA = StructType([
    StructField("consumer_id", StringType(), False),
    StructField("source_table_id", StringType(), False),
    StructField("source_table", StringType(), False),
    StructField("baseline_version", LongType(), False),
    StructField("last_processed_version", LongType(), False),
    StructField("total_changes_processed", LongType(), False),
    StructField("created_at_utc", TimestampType(), False),
    StructField("updated_at_utc", TimestampType(), False),
])


def read_cdf_checkpoints(spark):
    path = get_table_path(
        "metadata", "cdf_consumer_checkpoints"
    )

    if not DeltaTable.isDeltaTable(spark, str(path)):
        raise RuntimeError("CDF checkpoint table not found")

    data = spark.read.format("delta").load(str(path))

    expected = [
        (field.name, field.dataType.simpleString())
        for field in CDF_CHECKPOINT_SCHEMA.fields
    ]

    actual = [
        (field.name, field.dataType.simpleString())
        for field in data.schema.fields
    ]

    if actual != expected:
        raise RuntimeError("CDF checkpoint schema mismatch")

    return data


def initialize_cdf_checkpoints(spark):
    path = get_table_path(
        "metadata", "cdf_consumer_checkpoints"
    )

    if not path.exists():
        spark.createDataFrame(
            [], CDF_CHECKPOINT_SCHEMA
        ).write.format("delta").mode(
            "errorifexists"
        ).save(str(path))

    return read_cdf_checkpoints(spark)
