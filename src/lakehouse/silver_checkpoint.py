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


SILVER_CHECKPOINT_SCHEMA = StructType([
    StructField("silver_run_id", StringType(), False),
    StructField("bronze_ingestion_run_id", StringType(), False),
    StructField("bronze_table_version", LongType(), False),
    StructField("status", StringType(), False),
    StructField("started_at_utc", TimestampType(), False),
    StructField("completed_at_utc", TimestampType(), True),
    StructField("source_records", LongType(), True),
    StructField("inserted_records", LongType(), True),
    StructField("identical_records", LongType(), True),
    StructField("conflicting_records", LongType(), True),
    StructField("invalid_records", LongType(), True),
    StructField("silver_version_before", LongType(), True),
    StructField("silver_version_after", LongType(), True),
    StructField("error_message", StringType(), True),
])


def initialize_silver_checkpoint(spark):

    initialize_lakehouse()

    path = get_table_path(
        "metadata",
        "silver_processing_runs",
    )

    if path.exists():

        if not DeltaTable.isDeltaTable(
            spark,
            str(path),
        ):
            raise ValueError(
                f"Checkpoint path is not a Delta table: {path}"
            )

        existing = (
            spark.read.format("delta")
            .load(str(path))
        )

        expected_fields = [
            (field.name, field.dataType)
            for field in SILVER_CHECKPOINT_SCHEMA.fields
        ]

        actual_fields = [
            (field.name, field.dataType)
            for field in existing.schema.fields
        ]

        if actual_fields != expected_fields:
            raise ValueError(
                "Silver checkpoint schema mismatch"
            )

        return path

    empty = spark.createDataFrame(
        [],
        schema=SILVER_CHECKPOINT_SCHEMA,
    )

    empty.write.format("delta").mode(
        "errorifexists"
    ).save(str(path))

    if not DeltaTable.isDeltaTable(
        spark,
        str(path),
    ):
        raise RuntimeError(
            "Silver checkpoint initialization failed"
        )

    return path


def read_silver_checkpoint(spark):

    path = initialize_silver_checkpoint(spark)

    return (
        spark.read.format("delta")
        .load(str(path))
    )


def discover_pending_batches(spark):

    from pyspark.sql import functions as F

    from src.lakehouse.metadata import (
        read_ingestion_registry,
    )

    checkpoint = read_silver_checkpoint(spark)

    registry = read_ingestion_registry(spark)

    if checkpoint.filter(
        F.col("status").isNull()
        | ~F.col("status").isin(
            "RUNNING",
            "SUCCESS",
            "FAILED",
        )
    ).limit(1).count():

        raise RuntimeError(
            "Unknown Silver checkpoint status"
        )

    for key in (
        "silver_run_id",
        "bronze_ingestion_run_id",
        "bronze_table_version",
    ):

        if checkpoint.filter(
            F.col(key).isNull()
        ).limit(1).count():

            raise RuntimeError(
                f"Null Silver checkpoint key: {key}"
            )

        if checkpoint.groupBy(key).count().filter(
            F.col("count") > 1
        ).limit(1).count():

            raise RuntimeError(
                f"Duplicate Silver checkpoint key: {key}"
            )

    unresolved = checkpoint.filter(
        F.col("status") != "SUCCESS"
    )

    if unresolved.limit(1).count():

        unresolved.show(truncate=False)

        raise RuntimeError(
            "Unresolved Silver executions require reconciliation"
        )

    successful_bronze = registry.filter(
        F.col("status") == "SUCCESS"
    )

    for key in (
        "ingestion_run_id",
        "bronze_table_version",
    ):

        if successful_bronze.filter(
            F.col(key).isNull()
        ).limit(1).count():

            raise RuntimeError(
                f"Null Bronze registry key: {key}"
            )

        if successful_bronze.groupBy(
            key
        ).count().filter(
            F.col("count") > 1
        ).limit(1).count():

            raise RuntimeError(
                f"Duplicate Bronze registry key: {key}"
            )

    completed = checkpoint.select(
        F.col("bronze_ingestion_run_id").alias(
            "ingestion_run_id"
        ),
        "bronze_table_version",
    )

    registered = successful_bronze.select(
        "ingestion_run_id",
        "bronze_table_version",
    )

    if completed.join(
        registered,
        on=[
            "ingestion_run_id",
            "bronze_table_version",
        ],
        how="left_anti",
    ).limit(1).count():

        raise RuntimeError(
            "Silver checkpoint has no matching Bronze registration"
        )

    count_columns = [
        "source_records",
        "inserted_records",
        "identical_records",
        "conflicting_records",
        "invalid_records",
    ]

    invalid_counts = F.lit(False)

    for column in count_columns:

        invalid_counts = (
            invalid_counts
            | F.col(column).isNull()
            | (F.col(column) < 0)
        )

    invalid_counts = invalid_counts | (
        F.col("source_records")
        != (
            F.col("inserted_records")
            + F.col("identical_records")
            + F.col("conflicting_records")
            + F.col("invalid_records")
        )
    )

    if checkpoint.filter(
        invalid_counts
    ).limit(1).count():

        raise RuntimeError(
            "Silver checkpoint count reconciliation failed"
        )

    pending = successful_bronze.join(
        completed,
        on=[
            "ingestion_run_id",
            "bronze_table_version",
        ],
        how="left_anti",
    ).orderBy(
        "bronze_table_version"
    )

    return pending
