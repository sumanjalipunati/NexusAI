import logging
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="nexusai_retry_test",
    description="Verify automatic retry and recovery",
    start_date=pendulum.datetime(2026, 12, 19, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["nexusai", "wp3", "retry-test"],
)
def nexusai_retry_test():

    @task(
        retries=2,
        retry_delay=timedelta(seconds=15),
        execution_timeout=timedelta(minutes=1),
    )
    def test_temporary_failure():
        from sqlalchemy import text
        from src.database.connection import create_database_engine

        context = get_current_context()
        attempt = context["ti"].try_number

        logging.info("Current attempt: %s", attempt)

        if attempt == 1:
            raise ConnectionError(
                "Simulated temporary database connection failure."
            )

        engine = create_database_engine()

        try:
            with engine.connect() as connection:
                result = connection.execute(
                    text("SELECT 1")
                ).scalar_one()

                if result != 1:
                    raise RuntimeError(
                        "Database health check failed."
                    )

            logging.info("Database connectivity verified.")
            logging.info("AUTOMATIC RETRY RECOVERY SUCCESSFUL")

        finally:
            engine.dispose()

    test_temporary_failure()


nexusai_retry_test()
