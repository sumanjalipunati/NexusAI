"""Manual local orchestration. Launch using analytics/dbt/airflow_run.py."""
from datetime import timedelta
import os
from pathlib import Path
import re
import time
from uuid import uuid4

import pendulum
from airflow.sdk import dag, task


@dag(dag_id="nexusai_analytics", schedule=None, catchup=False, max_active_runs=1,
     start_date=pendulum.datetime(2026, 12, 19, tz="UTC"), tags=["wp7", "analytics"])
def analytics():
    @task(retries=1, retry_delay=timedelta(seconds=10), execution_timeout=timedelta(minutes=25))
    def request(stage):
        token = os.environ.get("NEXUSAI_LOCAL_RUN", "")
        if not re.fullmatch("[0-9a-f]{32}", token):
            raise RuntimeError("Start this manual DAG from the WP7 local launcher")
        folder = Path("/opt/nexusai/data/reports/wp7") / token
        marker = folder / (stage + "-" + uuid4().hex)
        marker.with_suffix(".request").touch(exist_ok=False)
        for _ in range(1440):
            if marker.with_suffix(".ok").exists():
                print(stage, "verified by local worker")
                return
            if marker.with_suffix(".failed").exists():
                raise RuntimeError(stage + " failed on the local worker")
            time.sleep(1)
        raise TimeoutError("Local worker did not confirm " + stage)

    read = request.override(task_id="verify_delta")("read")
    land = request.override(task_id="attest_candidates")("land")
    build = request.override(task_id="build_and_test_dbt")("build")
    publish = request.override(task_id="publish_edition")("publish")
    verify = request.override(task_id="verify_reader_and_replay")("verify")
    read >> land >> build >> publish >> verify


analytics()
