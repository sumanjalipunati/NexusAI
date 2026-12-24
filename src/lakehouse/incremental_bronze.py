from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.bronze import (
    fingerprint_file,
    SOURCE_SYSTEM,
)

from src.lakehouse.metadata import (
    INGESTION_SCHEMA,
    initialize_ingestion_registry,
    read_ingestion_registry,
)

from src.lakehouse.storage import get_table_path
from src.spark_processing.reader import read_source_csv


def ingest_incremental_bronze(spark, file_path):

    file_path = Path(file_path).resolve()

    if not file_path.is_file():
        raise FileNotFoundError(file_path)

    source_hash, source_size = fingerprint_file(
        file_path
    )

    if source_size == 0:
        raise ValueError("Source file is empty")

    registry_path = initialize_ingestion_registry(
        spark
    )

    bronze_path = get_table_path(
        "bronze",
        "equipment_observations",
    )

    bronze_table = DeltaTable.forPath(
        spark,
        str(bronze_path),
    )

    registry_table = DeltaTable.forPath(
        spark,
        str(registry_path),
    )

    matching_runs = (
        read_ingestion_registry(spark)
        .filter(
            (F.col("source_system") == SOURCE_SYSTEM)
            & (
                F.col("source_file_sha256")
                == source_hash
            )
        )
        .collect()
    )

    unresolved = [
        row for row in matching_runs
        if row["status"] != "SUCCESS"
    ]

    if unresolved:
        raise RuntimeError(
            "Previous execution requires reconciliation"
        )

    successful = [
        row for row in matching_runs
        if row["status"] == "SUCCESS"
    ]

    if len(successful) > 1:
        raise RuntimeError(
            "Duplicate successful registry entries"
        )

    if successful:

        return {
            "status": "SKIPPED_DUPLICATE_FILE",
            "source_file": file_path.name,
            "source_sha256": source_hash,
            "original_run_id": successful[0][
                "ingestion_run_id"
            ],
            "bronze_records_inserted": 0,
        }

    run_id = str(uuid4())

    started_at = datetime.now(timezone.utc)

    record = (
        run_id,
        SOURCE_SYSTEM,
        file_path.name,
        source_hash,
        source_size,
        "RUNNING",
        started_at,
        None,
        None,
        None,
        None,
        None,
    )

    spark.createDataFrame(
        [record],
        schema=INGESTION_SCHEMA,
    ).write.format("delta").mode(
        "append"
    ).save(str(registry_path))

    source = None
    write_attempted = False
    source_count = None

    try:

        source = read_source_csv(
            spark,
            file_path,
        ).cache()

        source_count = source.count()

        if source_count == 0:
            raise ValueError("No source records")

        bronze = (
            source
            .withColumn(
                "_source_system",
                F.lit(SOURCE_SYSTEM),
            )
            .withColumn(
                "_source_file_name",
                F.lit(file_path.name),
            )
            .withColumn(
                "_source_file_sha256",
                F.lit(source_hash),
            )
            .withColumn(
                "_source_file_size_bytes",
                F.lit(source_size).cast("long"),
            )
            .withColumn(
                "_ingestion_run_id",
                F.lit(run_id),
            )
            .withColumn(
                "_ingested_at_utc",
                F.lit(started_at),
            )
        )

        if fingerprint_file(file_path) != (
            source_hash,
            source_size,
        ):
            raise RuntimeError(
                "Source changed during ingestion"
            )

        previous_version = (
            bronze_table.history(1).first()["version"]
        )

        write_attempted = True

        bronze.write.format("delta").mode(
            "append"
        ).save(str(bronze_path))

        committed_version = (
            bronze_table.history(1).first()["version"]
        )

        if committed_version != previous_version + 1:
            raise RuntimeError(
                "Unexpected Bronze version change"
            )

        persisted = (
            spark.read.format("delta")
            .option("versionAsOf", committed_version)
            .load(str(bronze_path))
            .filter(
                F.col("_ingestion_run_id") == run_id
            )
        )

        persisted_count = persisted.count()

        if persisted_count != source_count:
            raise RuntimeError(
                "Bronze record count mismatch"
            )

        if (
            bronze.exceptAll(persisted).count() != 0
            or persisted.exceptAll(bronze).count() != 0
        ):
            raise RuntimeError(
                "Bronze data reconciliation failed"
            )

        completed_at = datetime.now(timezone.utc)

        registry_table.update(
            condition=(
                (F.col("ingestion_run_id") == run_id)
                & (F.col("status") == "RUNNING")
            ),
            set={
                "status": F.lit("SUCCESS"),
                "completed_at_utc": F.lit(completed_at),
                "source_records": F.lit(source_count),
                "bronze_records": F.lit(persisted_count),
                "bronze_table_version": F.lit(
                    committed_version
                ),
            },
        )

        registered = (
            read_ingestion_registry(spark)
            .filter(
                F.col("ingestion_run_id") == run_id
            )
            .collect()
        )

        if (
            len(registered) != 1
            or registered[0]["status"] != "SUCCESS"
            or registered[0]["bronze_records"]
            != persisted_count
            or registered[0]["bronze_table_version"]
            != committed_version
        ):
            raise RuntimeError(
                "Registry completion verification failed"
            )

        return {
            "status": "SUCCESS",
            "ingestion_run_id": run_id,
            "source_file": file_path.name,
            "source_sha256": source_hash,
            "source_records": source_count,
            "bronze_records_inserted": persisted_count,
            "previous_bronze_version": previous_version,
            "bronze_version": committed_version,
            "data_mismatches": 0,
        }

    except Exception as error:

        if not write_attempted:

            registry_table.update(
                condition=(
                    (F.col("ingestion_run_id") == run_id)
                    & (F.col("status") == "RUNNING")
                ),
                set={
                    "status": F.lit("FAILED"),
                    "completed_at_utc": F.lit(
                        datetime.now(timezone.utc)
                    ),
                    "source_records": F.lit(
                        source_count
                    ).cast("long"),
                    "error_message": F.lit(
                        str(error)[:2000]
                    ),
                },
            )

        else:

            registry_table.update(
                condition=(
                    (F.col("ingestion_run_id") == run_id)
                    & (F.col("status") == "RUNNING")
                ),
                set={
                    "error_message": F.lit(
                        (
                            "RECONCILIATION REQUIRED: "
                            + str(error)
                        )[:2000]
                    ),
                },
            )

        raise

    finally:

        if source is not None:
            source.unpersist()
