from delta.tables import DeltaTable

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
)

from src.lakehouse.storage import (
    get_table_path,
    initialize_lakehouse,
)


INGESTION_SCHEMA = StructType([
    StructField("ingestion_run_id", StringType(), False),
    StructField("source_system", StringType(), False),
    StructField("source_file_name", StringType(), False),
    StructField("source_file_sha256", StringType(), False),
    StructField("source_file_size_bytes", LongType(), False),
    StructField("status", StringType(), False),
    StructField("started_at_utc", TimestampType(), False),
    StructField("completed_at_utc", TimestampType(), True),
    StructField("source_records", LongType(), True),
    StructField("bronze_records", LongType(), True),
    StructField("bronze_table_version", LongType(), True),
    StructField("error_message", StringType(), True),
])


def initialize_ingestion_registry(spark):

    initialize_lakehouse()

    path = get_table_path(
        "metadata",
        "ingestion_runs",
    )

    if path.exists():

        if not DeltaTable.isDeltaTable(
            spark,
            str(path),
        ):
            raise ValueError(
                f"Existing path is not a Delta table: {path}"
            )

        existing = (
            spark.read.format("delta")
            .load(str(path))
        )

        expected_fields = [
            (field.name, field.dataType)
            for field in INGESTION_SCHEMA.fields
        ]

        actual_fields = [
            (field.name, field.dataType)
            for field in existing.schema.fields
        ]

        if actual_fields != expected_fields:
            raise ValueError(
                "Ingestion registry schema mismatch"
            )

        return path

    empty = spark.createDataFrame(
        [],
        schema=INGESTION_SCHEMA,
    )

    empty.write.format("delta").mode(
        "errorifexists"
    ).save(str(path))

    if not DeltaTable.isDeltaTable(
        spark,
        str(path),
    ):
        raise RuntimeError(
            "Registry initialization failed"
        )

    return path


def read_ingestion_registry(spark):

    path = initialize_ingestion_registry(spark)

    return (
        spark.read.format("delta")
        .load(str(path))
    )
