from delta.tables import DeltaTable

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
    ArrayType,
    MapType,
)

from src.lakehouse.storage import get_table_path


GOLD_REFRESH_SCHEMA = StructType([
    StructField("gold_run_id", StringType(), False),
    StructField("silver_table_version", LongType(), False),
    StructField(
        "silver_run_ids",
        ArrayType(StringType(), False),
        False,
    ),
    StructField("source_records", LongType(), False),
    StructField("status", StringType(), False),
    StructField("started_at_utc", TimestampType(), False),
    StructField("completed_at_utc", TimestampType(), True),
    StructField(
        "output_versions",
        MapType(StringType(), LongType(), False),
        True,
    ),
    StructField(
        "output_records",
        MapType(StringType(), LongType(), False),
        True,
    ),
    StructField("error_message", StringType(), True),
])


def read_gold_registry(spark):
    path = get_table_path("metadata", "gold_refresh_runs")

    if not DeltaTable.isDeltaTable(spark, str(path)):
        raise ValueError("Gold refresh registry not found")

    data = spark.read.format("delta").load(str(path))

    actual = [
        (f.name, f.dataType.simpleString())
        for f in data.schema.fields
    ]

    expected = [
        (f.name, f.dataType.simpleString())
        for f in GOLD_REFRESH_SCHEMA.fields
    ]

    if actual != expected:
        raise ValueError("Gold registry schema mismatch")

    return data


def initialize_gold_registry(spark):
    path = get_table_path("metadata", "gold_refresh_runs")

    if path.exists():
        return read_gold_registry(spark)

    spark.createDataFrame(
        [],
        GOLD_REFRESH_SCHEMA,
    ).write.format("delta").mode(
        "errorifexists"
    ).save(str(path))

    return read_gold_registry(spark)
