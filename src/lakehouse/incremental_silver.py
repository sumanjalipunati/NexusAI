from datetime import datetime, timezone
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path

from src.lakehouse.silver_checkpoint import (
    SILVER_CHECKPOINT_SCHEMA,
    initialize_silver_checkpoint,
    read_silver_checkpoint,
    discover_pending_batches,
)

from src.lakehouse.classification import classify_records

from src.lakehouse.silver_merge import (
    merge_new_observations,
)

from src.lakehouse.incremental_quarantine import (
    build_rejection_records,
    persist_rejections,
)

from src.spark_processing.schema import REQUIRED_COLUMNS
from src.spark_processing.validation import validate_rows
from src.spark_processing.transformation import transform_dataset


def process_bronze_batch(spark, run):

    bronze_path = get_table_path(
        "bronze", "equipment_observations"
    )

    silver_path = get_table_path(
        "silver", "equipment_observations"
    )

    checkpoint_path = initialize_silver_checkpoint(
        spark
    )

    checkpoint_table = DeltaTable.forPath(
        spark,
        str(checkpoint_path),
    )

    bronze_run_id = run["ingestion_run_id"]

    bronze_version = run["bronze_table_version"]

    pending = discover_pending_batches(
        spark
    ).limit(1).collect()

    if not pending or (
        pending[0]["ingestion_run_id"] != bronze_run_id
        or pending[0]["bronze_table_version"] != bronze_version
    ):
        raise RuntimeError(
            "Batch is not the next pending Bronze execution"
        )

    run = pending[0]

    silver_table = DeltaTable.forPath(
        spark,
        str(silver_path),
    )

    silver_version_before = (
        silver_table.history(1).first()["version"]
    )

    silver_run_id = str(uuid4())

    started = datetime.now(timezone.utc)

    checkpoint_record = (
        silver_run_id,
        bronze_run_id,
        bronze_version,
        "RUNNING",
        started,
        None,
        run["bronze_records"],
        None,
        None,
        None,
        None,
        silver_version_before,
        None,
        None,
    )

    spark.createDataFrame(
        [checkpoint_record],
        schema=SILVER_CHECKPOINT_SCHEMA,
    ).write.format("delta").mode(
        "append"
    ).save(str(checkpoint_path))

    condition = (
        (F.col("silver_run_id") == silver_run_id)
        & (F.col("status") == "RUNNING")
    )

    cached = []

    try:

        bronze = (
            spark.read.format("delta")
            .option("versionAsOf", bronze_version)
            .load(str(bronze_path))
            .filter(
                F.col("_ingestion_run_id")
                == bronze_run_id
            )
            .cache()
        )

        cached.append(bronze)

        source_count = bronze.count()

        if source_count != run["bronze_records"]:
            raise RuntimeError(
                "Bronze source count mismatch"
            )

        if source_count == 0:
            raise RuntimeError(
                "Unexpected empty Bronze batch"
            )

        lineage = bronze.select(
            "_ingestion_run_id",
            "_source_file_name",
            "_source_file_sha256",
            "_ingested_at_utc",
        ).distinct().collect()

        if len(lineage) != 1:
            raise RuntimeError(
                "Inconsistent Bronze lineage"
            )

        source = lineage[0]

        if (
            source["_ingestion_run_id"] != bronze_run_id
            or source["_source_file_name"] != run["source_file_name"]
            or source["_source_file_sha256"] != run["source_file_sha256"]
            or source["_ingested_at_utc"] is None
        ):
            raise RuntimeError(
                "Bronze lineage mismatch"
            )

        silver = (
            spark.read.format("delta")
            .option(
                "versionAsOf",
                silver_version_before,
            )
            .load(str(silver_path))
            .cache()
        )

        cached.append(silver)

        accepted, invalid, errors = validate_rows(
            bronze.select(*REQUIRED_COLUMNS)
        )

        accepted = accepted.cache()
        invalid = invalid.cache()

        cached.extend([accepted, invalid])

        new, identical, conflicts = classify_records(
            accepted,
            silver,
        )

        new = new.cache()
        identical = identical.cache()
        conflicts = conflicts.cache()

        cached.extend([
            new,
            identical,
            conflicts,
        ])

        new_count = new.count()
        identical_count = identical.count()
        conflict_count = conflicts.count()
        invalid_count = invalid.count()

        if source_count != (
            new_count
            + identical_count
            + conflict_count
            + invalid_count
        ):
            raise RuntimeError(
                "Batch classification reconciliation failed"
            )

        if new_count:

            transformed = transform_dataset(
                new,
                silver_run_id,
                started,
            )

            lineage_df = bronze.select(
                F.col("UDI").cast("long").alias(
                    "observation_id"
                ),
                F.col("_ingestion_run_id").alias(
                    "bronze_ingestion_run_id"
                ),
                F.col("_source_file_name").alias(
                    "source_file_name"
                ),
                F.col("_source_file_sha256").alias(
                    "source_file_sha256"
                ),
                F.col("_ingested_at_utc").alias(
                    "bronze_ingested_at_utc"
                ),
            )

            incoming = (
                transformed.join(
                    lineage_df,
                    on="observation_id",
                    how="inner",
                )
                .withColumn(
                    "bronze_table_version",
                    F.lit(bronze_version).cast("long"),
                )
                .select(*silver.columns)
            )

        else:

            incoming = silver.limit(0)

        if incoming.count() != new_count:
            raise RuntimeError(
                "Transformed record count mismatch"
            )

        rejection_records = build_rejection_records(
            invalid,
            conflicts,
            silver_run_id,
            run,
            started,
        )

        if rejection_records.count() != (
            conflict_count + invalid_count
        ):
            raise RuntimeError(
                "Rejection count mismatch"
            )

        quarantine_result = persist_rejections(
            spark,
            rejection_records,
        )

        if quarantine_result["inserted_records"] != (
            conflict_count + invalid_count
        ):
            raise RuntimeError(
                "Unexpected existing quarantine records"
            )

        if silver_table.history(1).first()["version"] != (
            silver_version_before
        ):
            raise RuntimeError(
                "Silver changed during processing"
            )

        merge_result = merge_new_observations(
            spark,
            silver_path,
            incoming,
        )

        if merge_result["inserted_records"] != new_count:
            raise RuntimeError(
                "Silver insertion count mismatch"
            )

        silver_version_after = (
            merge_result["silver_version_after"]
        )

        completed = datetime.now(timezone.utc)

        checkpoint_table.update(
            condition=condition,
            set={
                "status": F.lit("SUCCESS"),
                "completed_at_utc": F.lit(completed),
                "source_records": F.lit(source_count).cast("long"),
                "inserted_records": F.lit(new_count).cast("long"),
                "identical_records": F.lit(identical_count).cast("long"),
                "conflicting_records": F.lit(conflict_count).cast("long"),
                "invalid_records": F.lit(invalid_count).cast("long"),
                "silver_version_after": F.lit(
                    silver_version_after
                ).cast("long"),
                "error_message": F.lit(None).cast("string"),
            },
        )

        stored = read_silver_checkpoint(
            spark
        ).filter(
            F.col("silver_run_id") == silver_run_id
        ).collect()

        if len(stored) != 1:
            raise RuntimeError(
                "Checkpoint uniqueness verification failed"
            )

        expected = {
            "status": "SUCCESS",
            "source_records": source_count,
            "inserted_records": new_count,
            "identical_records": identical_count,
            "conflicting_records": conflict_count,
            "invalid_records": invalid_count,
            "silver_version_after": silver_version_after,
        }

        for key, value in expected.items():

            if stored[0][key] != value:
                raise RuntimeError(
                    f"Checkpoint verification failed: {key}"
                )

        return {
            "status": "SUCCESS",
            "silver_run_id": silver_run_id,
            "bronze_ingestion_run_id": bronze_run_id,
            "bronze_table_version": bronze_version,
            "source_file": run["source_file_name"],
            "source_records": source_count,
            "inserted_records": new_count,
            "identical_records": identical_count,
            "conflicting_records": conflict_count,
            "invalid_records": invalid_count,
            "silver_version_before": silver_version_before,
            "silver_version_after": silver_version_after,
            "silver_records_after": merge_result[
                "silver_records_after"
            ],
        }

    except Exception as error:

        try:

            checkpoint_table.update(
                condition=condition,
                set={
                    "status": F.lit("FAILED"),
                    "completed_at_utc": F.lit(
                        datetime.now(timezone.utc)
                    ),
                    "error_message": F.lit(
                        (
                            "RECONCILIATION REQUIRED: "
                            + str(error)
                        )[:2000]
                    ),
                },
            )

        except Exception as checkpoint_error:

            error.add_note(
                "Checkpoint failure: "
                + str(checkpoint_error)
            )

        raise

    finally:

        for dataframe in cached:
            dataframe.unpersist()


def run_incremental_silver(spark):

    pending = discover_pending_batches(
        spark
    ).collect()

    results = []

    for run in pending:

        result = process_bronze_batch(
            spark,
            run,
        )

        results.append(result)

    return {
        "status": "SUCCESS",
        "processed_batches": len(results),
        "source_records": sum(
            result["source_records"]
            for result in results
        ),
        "inserted_records": sum(
            result["inserted_records"]
            for result in results
        ),
        "identical_records": sum(
            result["identical_records"]
            for result in results
        ),
        "conflicting_records": sum(
            result["conflicting_records"]
            for result in results
        ),
        "invalid_records": sum(
            result["invalid_records"]
            for result in results
        ),
        "batches": results,
    }
