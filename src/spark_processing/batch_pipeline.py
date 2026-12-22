import sys
from pathlib import Path
from src.spark_processing.reader import DEFAULT_SOURCE_FILE
from src.spark_processing.run_metadata import (
    utc_now,
    save_run_metadata,
)

import json
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

from src.spark_processing.session import create_spark_session
from src.spark_processing.reader import read_source_csv
from src.spark_processing.validation import validate_rows
from src.spark_processing.transformation import transform_dataset
from src.spark_processing.storage import write_parquet, read_parquet


def _execute_batch_pipeline(
    spark, file_path, run_id, processed_at, started
):


    dataset = "equipment_observations"

    source = (
        read_source_csv(spark)
        if file_path is None
        else read_source_csv(spark, file_path)
    )

    bronze_path = write_parquet(
        source, "bronze", dataset, run_id
    )

    bronze = read_parquet(
        spark, "bronze", dataset, run_id
    )

    records_read = bronze.count()

    accepted, quarantined, errors = validate_rows(bronze)

    accepted = accepted.cache()
    quarantined = quarantined.cache()

    try:
        records_accepted = accepted.count()
        records_rejected = quarantined.count()

        assert records_read == (
            records_accepted + records_rejected
        ), "Validation reconciliation failed"

        quarantine_path = write_parquet(
            quarantined,
            "quarantine",
            dataset,
            run_id
        )

        report_path = write_parquet(
            errors,
            "reports",
            "validation_errors",
            run_id
        )

        if records_accepted == 0:
            raise ValueError("No accepted records")

        standardized = transform_dataset(
            accepted, run_id, processed_at
        )

        silver_path = write_parquet(
            standardized, "silver", dataset, run_id
        )

        silver = read_parquet(
            spark, "silver", dataset, run_id
        )

        records_written = silver.count()

        assert records_written == records_accepted, (
            "Silver record count mismatch"
        )

        assert standardized.dtypes == silver.dtypes, (
            "Silver data type mismatch"
        )

        assert standardized.exceptAll(silver).count() == 0, (
            "Missing or changed Silver records"
        )

        assert silver.exceptAll(standardized).count() == 0, (
            "Unexpected Silver records"
        )

        summary = {
            "run_id": run_id,
            "status": "SUCCESS",
            "processed_at_utc": processed_at.isoformat(),
            "records_read": records_read,
            "records_accepted": records_accepted,
            "records_rejected": records_rejected,
            "records_written": records_written,
            "source_columns": len(bronze.columns),
            "silver_columns": len(silver.columns),
            "validation_errors": errors.count(),
            "acceptance_rate_percent": round(
                records_accepted / records_read * 100, 2
            ),
            "bronze_path": str(bronze_path),
            "silver_path": str(silver_path),
            "quarantine_path": str(quarantine_path),
            "report_path": str(report_path),
            "duration_seconds": round(
                perf_counter() - started, 2
            ),
        }

        return summary

    finally:
        accepted.unpersist()
        quarantined.unpersist()



def run_batch_pipeline(spark, file_path=None):

    run_id = str(uuid4())
    processed_at = datetime.now(timezone.utc)
    started = perf_counter()

    source_path = (
        DEFAULT_SOURCE_FILE
        if file_path is None
        else Path(file_path).resolve()
    )

    metadata = {
        "run_id": run_id,
        "status": "RUNNING",
        "source_file": str(source_path),
        "started_at_utc": processed_at.isoformat(),
        "completed_at_utc": None,
        "error_message": None,
    }

    save_run_metadata(metadata)

    try:
        result = _execute_batch_pipeline(
            spark,
            source_path,
            run_id,
            processed_at,
            started
        )

    except Exception as error:

        metadata.update({
            "status": "FAILED",
            "completed_at_utc": utc_now(),
            "duration_seconds": round(
                perf_counter() - started, 2
            ),
            "error_type": type(error).__name__,
            "error_message": str(error)[:2000],
        })

        try:
            save_run_metadata(metadata)
        except Exception as metadata_error:
            print(
                "Could not persist failure metadata:",
                metadata_error,
                file=sys.stderr
            )

        raise

    metadata.update(result)
    metadata["completed_at_utc"] = utc_now()

    save_run_metadata(metadata)

    return metadata


if __name__ == "__main__":

    spark = create_spark_session(
        app_name="NexusAI-BatchPipeline"
    )

    try:
        spark.sparkContext.setLogLevel("ERROR")

        result = run_batch_pipeline(spark)

        print(json.dumps(result, indent=4))

    finally:
        spark.stop()
