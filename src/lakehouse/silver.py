from datetime import datetime, timezone
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path
from src.spark_processing.schema import REQUIRED_COLUMNS
from src.spark_processing.validation import validate_rows
from src.spark_processing.transformation import transform_dataset


def build_silver(spark):

    bronze_path = get_table_path(
        "bronze",
        "equipment_observations",
    )

    silver_path = get_table_path(
        "silver",
        "equipment_observations",
    )

    quarantine_path = get_table_path(
        "quarantine",
        "equipment_observations",
    )

    errors_path = get_table_path(
        "quarantine",
        "validation_errors",
    )

    for path in [
        silver_path,
        quarantine_path,
        errors_path,
    ]:
        if path.exists():
            raise FileExistsError(path)

    if not DeltaTable.isDeltaTable(
        spark,
        str(bronze_path),
    ):
        raise ValueError("Bronze Delta table not found")

    bronze_table = DeltaTable.forPath(
        spark,
        str(bronze_path),
    )

    bronze_version = (
        bronze_table.history(1).first()["version"]
    )

    bronze = (
        spark.read.format("delta")
        .option("versionAsOf", bronze_version)
        .load(str(bronze_path))
    )

    lineage = bronze.select(
        "_ingestion_run_id",
        "_source_file_name",
        "_source_file_sha256",
        "_ingested_at_utc",
    ).distinct().limit(2).collect()

    if len(lineage) != 1:
        raise ValueError(
            "Initial Silver load requires one Bronze ingestion"
        )

    lineage = lineage[0]

    if any(value is None for value in lineage):
        raise ValueError("Missing Bronze lineage")

    run_id = str(uuid4())
    processed_at = datetime.now(timezone.utc)

    source = bronze.select(*REQUIRED_COLUMNS)

    accepted, quarantined, errors = validate_rows(
        source
    )

    accepted = accepted.cache()
    quarantined = quarantined.cache()
    errors = errors.cache()

    def attach_lineage(dataframe):

        return (
            dataframe
            .withColumn(
                "bronze_ingestion_run_id",
                F.lit(lineage["_ingestion_run_id"]),
            )
            .withColumn(
                "bronze_table_version",
                F.lit(bronze_version).cast("long"),
            )
            .withColumn(
                "source_file_name",
                F.lit(lineage["_source_file_name"]),
            )
            .withColumn(
                "source_file_sha256",
                F.lit(lineage["_source_file_sha256"]),
            )
            .withColumn(
                "bronze_ingested_at_utc",
                F.lit(lineage["_ingested_at_utc"]),
            )
        )

    def write_and_verify(dataframe, path, mapping=False):

        writer = (
            dataframe.write.format("delta")
            .mode("errorifexists")
        )

        if mapping:
            writer = (
                writer
                .option("delta.columnMapping.mode", "name")
                .option("delta.minReaderVersion", "2")
                .option("delta.minWriterVersion", "5")
            )

        writer.save(str(path))

        persisted = (
            spark.read.format("delta")
            .load(str(path))
        )

        if (
            dataframe.exceptAll(persisted).count() != 0
            or persisted.exceptAll(dataframe).count() != 0
        ):
            raise RuntimeError(
                f"Data reconciliation failed: {path}"
            )

        return persisted

    try:
        source_count = source.count()
        accepted_count = accepted.count()
        rejected_count = quarantined.count()
        error_count = errors.count()

        if source_count != accepted_count + rejected_count:
            raise RuntimeError("Record reconciliation failed")

        accounted = accepted.select(
            *REQUIRED_COLUMNS
        ).unionByName(
            quarantined.select(*REQUIRED_COLUMNS)
        )

        if (
            source.exceptAll(accounted).count() != 0
            or accounted.exceptAll(source).count() != 0
        ):
            raise RuntimeError("Validation data mismatch")

        quarantine_output = (
            attach_lineage(quarantined)
            .withColumn(
                "silver_run_id",
                F.lit(run_id),
            )
        )

        error_output = (
            attach_lineage(errors)
            .withColumn(
                "silver_run_id",
                F.lit(run_id),
            )
        )

        write_and_verify(
            quarantine_output,
            quarantine_path,
            mapping=True,
        )

        write_and_verify(
            error_output,
            errors_path,
            mapping=True,
        )

        if accepted_count == 0:
            raise ValueError(
                "No accepted records available for Silver"
            )

        transformed = transform_dataset(
            accepted,
            run_id,
            processed_at,
        )

        silver = attach_lineage(transformed)

        persisted = write_and_verify(
            silver,
            silver_path,
        )

        silver_count = persisted.count()

        if silver_count != accepted_count:
            raise RuntimeError("Silver record count mismatch")

        unique_ids = (
            persisted.select("observation_id")
            .distinct()
            .count()
        )

        if unique_ids != silver_count:
            raise RuntimeError("Duplicate Silver observation IDs")

        silver_table = DeltaTable.forPath(
            spark,
            str(silver_path),
        )

        return {
            "status": "SUCCESS",
            "silver_run_id": run_id,
            "bronze_version": bronze_version,
            "bronze_ingestion_run_id": lineage["_ingestion_run_id"],
            "source_records": source_count,
            "accepted_records": accepted_count,
            "quarantined_records": rejected_count,
            "validation_errors": error_count,
            "silver_records": silver_count,
            "silver_columns": len(persisted.columns),
            "unique_observation_ids": unique_ids,
            "machine_failures": persisted.filter(
                F.col("machine_failure") == True
            ).count(),
            "silver_version": silver_table.history(1).first()["version"],
            "silver_path": str(silver_path),
            "quarantine_path": str(quarantine_path),
            "errors_path": str(errors_path),
            "processed_at_utc": processed_at.isoformat(),
            "data_mismatches": 0,
        }

    finally:
        accepted.unpersist()
        quarantined.unpersist()
        errors.unpersist()
