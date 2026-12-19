import logging

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="nexusai_hello_airflow",
    description="Verify NexusAI Airflow task execution",
    start_date=pendulum.datetime(2026, 12, 19, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["nexusai", "wp3", "smoke-test"],
)
def nexusai_hello_airflow():

    @task
    def verify_execution():
        logging.info("NexusAI Airflow execution successful.")
        return "SUCCESS"

    verify_execution()


nexusai_hello_airflow()
