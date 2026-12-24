from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path
from src.spark_processing.schema import REQUIRED_COLUMNS


def build_rejection_records(
    invalid,
    conflicts,
    silver_run_id,
    bronze_run,
    rejected_at=None,
):

    if rejected_at is None:
        rejected_at = datetime.now(timezone.utc)

    if rejected_at.tzinfo is None:
        raise ValueError(
            "Rejection timestamp must be timezone-aware"
        )

    invalid_records = invalid.select(
        *REQUIRED_COLUMNS,
        F.lit("INVALID").alias(
            "rejection_type"
        ),
        F.sort_array(
            F.col("validation_errors")
        ).alias("rejection_reasons"),
    )

    conflict_records = conflicts.select(
        *REQUIRED_COLUMNS,
        F.lit("CONFLICT").alias(
            "rejection_type"
        ),
        F.array(
            F.col("conflict_reason")
        ).alias("rejection_reasons"),
    )

    records = invalid_records.unionByName(
        conflict_records
    )

    records = (
        records
        .withColumn(
            "silver_run_id",
            F.lit(silver_run_id),
        )
        .withColumn(
            "bronze_ingestion_run_id",
            F.lit(bronze_run["ingestion_run_id"]),
        )
        .withColumn(
            "bronze_table_version",
            F.lit(
                bronze_run["bronze_table_version"]
            ).cast("long"),
        )
        .withColumn(
            "source_file_name",
            F.lit(bronze_run["source_file_name"]),
        )
        .withColumn(
            "source_file_sha256",
            F.lit(bronze_run["source_file_sha256"]),
        )
        .withColumn(
            "rejected_at_utc",
            F.lit(rejected_at),
        )
    )

    identity_columns = [
        "bronze_ingestion_run_id",
        "rejection_type",
        *REQUIRED_COLUMNS,
        "rejection_reasons",
    ]

    records = records.withColumn(
        "rejection_id",
        F.sha2(
            F.to_json(
                F.struct(
                    *[
                        F.col(f"`{column}`")
                        for column in identity_columns
                    ]
                ),
                options={
                    "ignoreNullFields": "false"
                },
            ),
            256,
        ),
    )

    return records.select(
        *REQUIRED_COLUMNS,
        "rejection_id",
        "rejection_type",
        "rejection_reasons",
        "silver_run_id",
        "bronze_ingestion_run_id",
        "bronze_table_version",
        "source_file_name",
        "source_file_sha256",
        "rejected_at_utc",
    )


def persist_rejections(
    spark,
    records,
    path=None,
):

    if path is None:
        path = get_table_path(
            "quarantine",
            "incremental_rejections",
        )

    path = str(path)

    records = records.cache()

    try:

        incoming_count = records.count()

        if incoming_count == 0:
            return {
                "status": "NO_REJECTIONS",
                "incoming_records": 0,
                "inserted_records": 0,
                "already_present": 0,
            }

        if records.filter(
            F.col("rejection_id").isNull()
        ).limit(1).count():

            raise ValueError(
                "Null rejection identifier"
            )

        if records.groupBy(
            "rejection_id"
        ).count().filter(
            F.col("count") > 1
        ).limit(1).count():

            raise ValueError(
                "Duplicate rejection identifiers"
            )

        if not DeltaTable.isDeltaTable(
            spark,
            path,
        ):

            (
                records.write.format("delta")
                .option(
                    "delta.columnMapping.mode",
                    "name",
                )
                .option(
                    "delta.minReaderVersion",
                    "2",
                )
                .option(
                    "delta.minWriterVersion",
                    "5",
                )
                .mode("errorifexists")
                .save(path)
            )

            inserted_count = incoming_count

        else:

            table = DeltaTable.forPath(
                spark,
                path,
            )

            existing = table.toDF()

            if existing.groupBy(
                "rejection_id"
            ).count().filter(
                F.col("count") > 1
            ).limit(1).count():

                raise ValueError(
                    "Duplicate stored rejection IDs"
                )

            new_records = records.join(
                existing.select("rejection_id"),
                on="rejection_id",
                how="left_anti",
            )

            inserted_count = new_records.count()

            if inserted_count:

                (
                    table.alias("target")
                    .merge(
                        new_records.alias("source"),
                        "target.rejection_id = source.rejection_id",
                    )
                    .whenNotMatchedInsertAll()
                    .execute()
                )

                metrics = (
                    table.history(1)
                    .first()["operationMetrics"]
                )

                if int(metrics.get(
                    "numTargetRowsInserted", -1
                )) != inserted_count:

                    raise RuntimeError(
                        "Rejection insertion mismatch"
                    )

        persisted = (
            spark.read.format("delta")
            .load(path)
        )

        comparison_columns = [
            column
            for column in records.columns
            if column not in {
                "silver_run_id",
                "rejected_at_utc",
            }
        ]

        matching = persisted.join(
            records.select("rejection_id"),
            on="rejection_id",
            how="inner",
        )

        if matching.count() != incoming_count:

            raise RuntimeError(
                "Persisted rejection count mismatch"
            )

        expected = records.select(
            *comparison_columns
        )

        actual = matching.select(
            *comparison_columns
        )

        if (
            expected.exceptAll(actual).count() != 0
            or actual.exceptAll(expected).count() != 0
        ):

            raise RuntimeError(
                "Rejection data reconciliation failed"
            )

        return {
            "status": "SUCCESS",
            "incoming_records": incoming_count,
            "inserted_records": inserted_count,
            "already_present": (
                incoming_count - inserted_count
            ),
            "data_mismatches": 0,
        }

    finally:
        records.unpersist()
