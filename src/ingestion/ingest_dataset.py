import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

from sqlalchemy import text

from src.database.connection import create_database_engine

from src.ingestion.source_file import (
    DEFAULT_SOURCE_FILE,
    read_source_file,
)

from src.ingestion.run_manager import (
    start_ingestion_run,
    complete_ingestion_run,
    fail_ingestion_run,
)

from src.ingestion.staging_loader import load_staging
from src.ingestion.core_loader import load_core

from src.validation.row_validation import validate_rows

from src.transformation.transform_dataset import (
    transform_dataset,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_NAME = "uci_ai4i_2020"

LOGGER = logging.getLogger(__name__)


def save_quality_reports(
    run_id,
    quarantined,
    error_report,
):

    report_directory = (
        PROJECT_ROOT
        / "data"
        / "reports"
        / "ingestion"
        / str(run_id)
    )

    report_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    quarantined.to_csv(
        report_directory / "quarantined_records.csv",
        index=False,
    )

    error_report.to_csv(
        report_directory / "validation_errors.csv",
        index=False,
    )

    return report_directory


def ingest_dataset(file_path=DEFAULT_SOURCE_FILE):

    started = perf_counter()

    engine = create_database_engine()

    run_id = None

    records_accepted = 0
    records_rejected = 0

    try:

        # Step 1: Read source data.

        dataframe, file_metadata = read_source_file(
            file_path
        )

        records_read = len(dataframe)

        LOGGER.info(
            "Source file: %s",
            file_metadata["source_file_name"],
        )

        LOGGER.info(
            "Source hash: %s",
            file_metadata["source_file_hash"],
        )

        LOGGER.info(
            "Records read: %s",
            records_read,
        )

        # Step 2: Register ingestion execution.

        run_id, source_id = start_ingestion_run(
            engine,
            SOURCE_NAME,
            file_metadata,
        )

        LOGGER.info(
            "Ingestion run ID: %s",
            run_id,
        )

        # Step 3: Validate source records.

        accepted, quarantined, error_report = (
            validate_rows(dataframe)
        )

        records_accepted = len(accepted)
        records_rejected = len(quarantined)

        LOGGER.info(
            "Accepted records: %s",
            records_accepted,
        )

        LOGGER.info(
            "Rejected records: %s",
            records_rejected,
        )

        # Step 4: Reconcile validation results.

        if (
            records_accepted + records_rejected
            != records_read
        ):

            raise RuntimeError(
                "Validation reconciliation failed"
            )

        # Step 5: Save quality reports.

        report_directory = save_quality_reports(
            run_id,
            quarantined,
            error_report,
        )

        LOGGER.info(
            "Quality reports: %s",
            report_directory,
        )

        # Step 6: Prevent an empty successful load.

        if records_accepted == 0:

            raise ValueError(
                "No accepted records available for ingestion"
            )

        # Step 7: Transform accepted records.

        processed_at = datetime.now(timezone.utc)

        standardized = transform_dataset(
            accepted,
            run_id,
            processed_at,
        )

        if len(standardized) != records_accepted:

            raise RuntimeError(
                "Transformation reconciliation failed"
            )

        # Step 8: Begin atomic database loading.

        with engine.begin() as connection:

            # Lock the source before staging insertion.

            connection.execute(
                text(
                    """
                    SELECT source_id
                    FROM metadata.data_sources
                    WHERE source_id = :source_id
                    FOR UPDATE
                    """
                ),
                {"source_id": source_id},
            ).scalar_one()

            # Load standardized staging records.

            staged_records = load_staging(
                connection,
                standardized,
                source_id,
                run_id,
                SOURCE_NAME,
            )

            if staged_records != records_accepted:

                raise RuntimeError(
                    "Staging reconciliation failed"
                )

            # Promote staging records into core.

            core_result = load_core(
                connection,
                source_id,
                run_id,
            )

            records_inserted = (
                core_result["observations_inserted"]
            )

            records_skipped = (
                core_result["observations_skipped"]
            )

            if (
                records_inserted + records_skipped
                != records_accepted
            ):

                raise RuntimeError(
                    "Core record reconciliation failed"
                )

            # Mark execution successful.

            complete_ingestion_run(
                connection,
                run_id,
                records_read,
                records_accepted,
                records_rejected,
                records_inserted,
            )

        # Step 9: Database transaction committed.

        elapsed = round(
            perf_counter() - started,
            2,
        )

        result = {
            "status": "SUCCESS",
            "run_id": run_id,
            "source_id": source_id,
            "records_read": records_read,
            "records_accepted": records_accepted,
            "records_rejected": records_rejected,
            "records_staged": staged_records,
            "products_inserted": (
                core_result["products_inserted"]
            ),
            "observations_inserted": records_inserted,
            "observations_skipped": records_skipped,
            "matched_records": (
                core_result["matched_records"]
            ),
            "duration_seconds": elapsed,
        }

        return result

    except Exception as error:

        LOGGER.error(
            "Ingestion failed: %s",
            type(error).__name__,
        )

        if run_id is not None:

            try:

                fail_ingestion_run(
                    engine,
                    run_id,
                    (
                        f"{type(error).__name__}: {error}"
                        if isinstance(error, ValueError)
                        else type(error).__name__
                    ),
                    records_accepted=records_accepted,
                    records_rejected=records_rejected,
                )

            except Exception:

                LOGGER.error(
                    "Could not update failed run status: %s",
                    run_id,
                )

        raise

    finally:

        engine.dispose()


def main():

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | "
            "%(levelname)s | "
            "%(message)s"
        ),
    )

    parser = argparse.ArgumentParser(
        description="NexusAI batch ingestion pipeline"
    )

    parser.add_argument(
        "--file",
        type=Path,
        default=DEFAULT_SOURCE_FILE,
        help="Path to source CSV file",
    )

    arguments = parser.parse_args()

    result = ingest_dataset(arguments.file)

    print()
    print("=" * 60)
    print("NEXUSAI INGESTION SUMMARY")
    print("=" * 60)

    for key, value in result.items():

        print(f"{key}: {value}")

    print("=" * 60)


if __name__ == "__main__":
    main()