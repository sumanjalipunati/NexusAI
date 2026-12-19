import logging
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task, Param, get_current_context
from airflow.exceptions import AirflowFailException


@dag(
    dag_id="nexusai_data_ingestion",
    description="Orchestrate the NexusAI data ingestion pipeline",
    start_date=pendulum.datetime(2026, 12, 19, tz="UTC"),
    schedule="0 6 * * *",
    params={
        "scenario": Param(
            default="normal",
            type="string",
            enum=["normal", "invalid", "conflict", "empty", "missing"],
            description="Select an approved ingestion scenario.",
        )
    },
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["nexusai", "wp3", "data-engineering"],
)
def nexusai_data_ingestion():

    @task(execution_timeout=timedelta(seconds=30))
    def check_source_file():
        from src.ingestion.scenarios import resolve_source_file

        context = get_current_context()
        scenario = context["params"]["scenario"]
        source_file = resolve_source_file(scenario)

        logging.info("Selected scenario: %s", scenario)

        if not source_file.is_file():
            raise AirflowFailException("Source file does not exist.")

        file_size = source_file.stat().st_size

        if file_size == 0:
            raise AirflowFailException("Source file is empty.")

        logging.info("Source file: %s", source_file.name)
        logging.info("File size: %s bytes", file_size)

        return {
            "scenario": scenario,
            "file_name": source_file.name,
            "file_size_bytes": file_size,
        }

    @task(
        retries=2,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=1),
    )
    def check_database():
        from sqlalchemy import text
        from src.database.connection import create_database_engine

        engine = create_database_engine()

        try:
            with engine.connect() as connection:
                result = connection.execute(text("SELECT 1")).scalar_one()

                if result != 1:
                    raise RuntimeError("Database health check failed.")

            logging.info("PostgreSQL connectivity verified.")

        finally:
            engine.dispose()

    @task(
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )
    def run_ingestion(source_info):
        from src.ingestion.ingest_dataset import ingest_dataset

        from src.ingestion.scenarios import resolve_source_file

        scenario = source_info["scenario"]
        source_file = resolve_source_file(scenario)

        summary = ingest_dataset(file_path=source_file)
        summary["scenario"] = scenario

        if summary["status"] != "SUCCESS":
            raise AirflowFailException("Ingestion was not successful.")

        logging.info("Ingestion summary: %s", summary)

        return summary

    @task(execution_timeout=timedelta(minutes=1))
    def verify_ingestion(summary):
        from sqlalchemy import text
        from src.database.connection import create_database_engine

        engine = create_database_engine()

        try:
            with engine.connect() as connection:
                run = connection.execute(
                    text("""
                        SELECT status,
                               records_read,
                               records_accepted,
                               records_rejected,
                               records_inserted
                        FROM metadata.ingestion_runs
                        WHERE run_id = :run_id
                          AND source_id = :source_id
                    """),
                    {
                        "run_id": summary["run_id"],
                        "source_id": summary["source_id"],
                    },
                ).mappings().one()

                staged_count = connection.execute(
                    text("""
                        SELECT COUNT(*)
                        FROM staging.equipment_observations
                        WHERE ingestion_run_id = :run_id
                          AND source_id = :source_id
                    """),
                    {
                        "run_id": summary["run_id"],
                        "source_id": summary["source_id"],
                    },
                ).scalar_one()

                inserted_count = connection.execute(
                    text("""
                        SELECT COUNT(*)
                        FROM core.equipment_observations
                        WHERE ingestion_run_id = :run_id
                          AND source_id = :source_id
                    """),
                    {
                        "run_id": summary["run_id"],
                        "source_id": summary["source_id"],
                    },
                ).scalar_one()

            if run["status"] != "SUCCESS":
                raise AirflowFailException("Invalid ingestion status.")

            for field in (
                "records_read",
                "records_accepted",
                "records_rejected",
            ):
                if run[field] != summary[field]:
                    raise AirflowFailException(
                        f"Metadata mismatch: {field}"
                    )

            if run["records_read"] != (
                run["records_accepted"] + run["records_rejected"]
            ):
                raise AirflowFailException("Record reconciliation failed.")

            if staged_count != run["records_accepted"]:
                raise AirflowFailException("Staging count mismatch.")

            if inserted_count != run["records_inserted"]:
                raise AirflowFailException("Core insertion count mismatch.")

            if inserted_count != summary["observations_inserted"]:
                raise AirflowFailException("Ingestion summary mismatch.")

            if summary["matched_records"] != run["records_accepted"]:
                raise AirflowFailException("Core reconciliation failed.")

            logging.info("Database verification successful.")

            return {
                "run_id": summary["run_id"],
                "status": "VERIFIED",
                "staged_records": staged_count,
                "inserted_records": inserted_count,
            }

        finally:
            engine.dispose()

    @task
    def generate_summary(summary, verification):
        logging.info("NEXUSAI PIPELINE COMPLETED")
        logging.info("Scenario: %s", summary["scenario"])
        logging.info("Run ID: %s", summary["run_id"])
        logging.info("Records read: %s", summary["records_read"])
        logging.info("Records accepted: %s", summary["records_accepted"])
        logging.info("Records rejected: %s", summary["records_rejected"])
        logging.info("Records inserted: %s", summary["observations_inserted"])
        logging.info("Records skipped: %s", summary["observations_skipped"])
        logging.info("Verification: %s", verification["status"])

    source = check_source_file()
    database = check_database()
    ingestion = run_ingestion(source)
    verification = verify_ingestion(ingestion)

    source >> database >> ingestion

    generate_summary(ingestion, verification)


nexusai_data_ingestion()
