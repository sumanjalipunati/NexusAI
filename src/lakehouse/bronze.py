import hashlib
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import (
    get_table_path,
    initialize_lakehouse,
)
from src.spark_processing.reader import read_source_csv


SOURCE_SYSTEM = "uci_ai4i_2020"

DEFAULT_SOURCE_FILE = (
    Path(__file__).resolve().parents[2]
    / "data"
    / "raw"
    / "ai4i2020.csv"
)

METADATA_COLUMNS = [
    "_source_system",
    "_source_file_name",
    "_source_file_sha256",
    "_source_file_size_bytes",
    "_ingestion_run_id",
    "_ingested_at_utc",
]


def fingerprint_file(file_path):

    digest = hashlib.sha256()
    size = 0

    with Path(file_path).open("rb") as source:

        for chunk in iter(
            lambda: source.read(1024 * 1024),
            b"",
        ):
            digest.update(chunk)
            size += len(chunk)

    return digest.hexdigest(), size


def ingest_bronze(spark, file_path=DEFAULT_SOURCE_FILE):

    source_path = Path(file_path).resolve()

    if not source_path.is_file():
        raise FileNotFoundError(source_path)

    source_hash, source_size = fingerprint_file(
        source_path
    )

    if source_size == 0:
        raise ValueError("Source file is empty")

    initialize_lakehouse()

    target_path = get_table_path(
        "bronze",
        "equipment_observations",
    )

    if target_path.exists():
        raise FileExistsError(
            f"Bronze target already exists: {target_path}"
        )

    run_id = str(uuid4())

    ingested_at = datetime.now(timezone.utc)

    source = read_source_csv(
        spark,
        source_path,
    ).cache()

    try:
        source_count = source.count()

        if source_count == 0:
            raise ValueError("Source contains no records")

        original_columns = source.columns

        bronze = (
            source
            .withColumn(
                "_source_system",
                F.lit(SOURCE_SYSTEM),
            )
            .withColumn(
                "_source_file_name",
                F.lit(source_path.name),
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
                F.lit(ingested_at),
            )
        )

        if fingerprint_file(source_path) != (
            source_hash,
            source_size,
        ):
            raise RuntimeError(
                "Source changed during ingestion"
            )

        (
            bronze.write.format("delta")
            .option("delta.columnMapping.mode", "name")
            .option("delta.minReaderVersion", "2")
            .option("delta.minWriterVersion", "5")
            .mode("errorifexists")
            .save(str(target_path))
        )

        if not DeltaTable.isDeltaTable(
            spark,
            str(target_path),
        ):
            raise RuntimeError(
                "Target is not a valid Delta table"
            )

        persisted = (
            spark.read.format("delta")
            .load(str(target_path))
        )

        persisted_count = persisted.count()

        if persisted_count != source_count:
            raise RuntimeError(
                "Source and Bronze counts differ"
            )

        persisted_source = persisted.select(
            *original_columns
        )

        if (
            source.exceptAll(
                persisted_source
            ).count() != 0
            or persisted_source.exceptAll(
                source
            ).count() != 0
        ):
            raise RuntimeError(
                "Source and Bronze data differ"
            )

        metadata = (
            persisted.select(*METADATA_COLUMNS)
            .distinct()
            .collect()
        )

        if len(metadata) != 1:
            raise RuntimeError(
                "Inconsistent ingestion metadata"
            )

        record = metadata[0]

        if (
            record["_source_file_sha256"] != source_hash
            or record["_ingestion_run_id"] != run_id
            or record["_source_file_size_bytes"] != source_size
            or record["_source_system"] != SOURCE_SYSTEM
            or record["_source_file_name"] != source_path.name
            or record["_ingested_at_utc"] is None
        ):
            raise RuntimeError(
                "Incorrect ingestion metadata"
            )

        table = DeltaTable.forPath(
            spark,
            str(target_path),
        )

        details = table.detail().first()

        version = table.history(1).first()["version"]

        return {
            "status": "SUCCESS",
            "ingestion_run_id": run_id,
            "source_system": SOURCE_SYSTEM,
            "source_file": source_path.name,
            "source_sha256": source_hash,
            "source_size_bytes": source_size,
            "source_records": source_count,
            "bronze_records": persisted_count,
            "source_columns": len(original_columns),
            "bronze_columns": len(persisted.columns),
            "metadata_columns": len(METADATA_COLUMNS),
            "machine_failures": persisted.filter(
                F.col("Machine failure") == 1
            ).count(),
            "delta_version": version,
            "active_data_files": details["numFiles"],
            "table_size_bytes": details["sizeInBytes"],
            "data_mismatches": 0,
            "bronze_path": str(target_path),
            "ingested_at_utc": ingested_at.isoformat(),
        }

    finally:
        source.unpersist()
