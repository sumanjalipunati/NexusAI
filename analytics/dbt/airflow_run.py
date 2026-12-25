"""Bridge an actual local Airflow DAG test to Windows dbt and WSL Spark.

Only five fixed operations are supported. No serialized commands, credentials
or source rows pass through the shared directory.
"""
import argparse
from datetime import datetime, timezone
import json
import re
import subprocess
from threading import Thread
import time
from uuid import uuid4

from publish import read, land, attest, build, promote
from wp73_access import ROOT, require

STAGES = ["read","land","build","publish","verify"]


def run(probe=False):
    token = uuid4().hex
    folder = ROOT / "data/reports/wp7" / token
    folder.mkdir(parents=True)
    results = []
    cmd = ["docker","compose","-f","docker-compose.yml","-f","docker-compose.airflow.yml",
           "run","--rm","--no-deps","-e","NEXUSAI_LOCAL_RUN="+token,
           "airflow","airflow","dags","test","nexusai_analytics",
           datetime.now(timezone.utc).isoformat(),"-f","/opt/airflow/dags/nexusai_analytics.py"]
    process = subprocess.Popen(cmd,cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
                               text=True,encoding="utf-8",errors="replace")
    def monitor():
        for line in process.stdout:
            event = re.search(r"DAG run finished|DagRun Finished|UP_FOR_RETRY|Task failed|ERROR|Exception|unrecognized arguments",line,re.I)
            if event:
                # Only allow known event labels out of the container log.
                print("Airflow", event.group(0), flush=True)
    logger = Thread(target=monitor,daemon=True)
    logger.start()
    index = 0
    start = time.monotonic()
    while process.poll() is None:
        if time.monotonic()-start > 3600:
            raise TimeoutError("Inspect local Airflow run before retry")
        for marker in sorted(folder.glob("*.request")):
            if any(marker.with_suffix(ext).exists() for ext in (".ok",".failed")):
                continue
            stage = marker.stem.split("-")[0]
            if index >= len(STAGES) or stage != STAGES[index]:
                marker.with_suffix(".failed").touch()
                continue
            print("Starting",stage,flush=True)
            status = "ok"
            t = time.monotonic()
            try:
                if stage == "read":
                    bundle = read()
                elif stage == "land":
                    land(bundle)
                    if probe:
                        probe = False
                        raise InterruptedError("Controlled interruption after candidate commit")
                    attest(bundle)
                elif stage == "build":
                    build()
                elif stage == "publish":
                    edition = promote(bundle)
                else:
                    require(promote(bundle) == edition, "Edition drift")
                    print("Verified published edition",edition,flush=True)
                index += 1
            except Exception as exc:
                status = "failed"
                print(stage,type(exc).__name__,flush=True)
            results.append(dict(stage=stage,status=status,seconds=round(time.monotonic()-t,2)))
            marker.with_suffix("."+status).touch()
        time.sleep(1)
    logger.join(5)
    (folder/"outcome.json").write_text(json.dumps(results,indent=2),encoding="utf-8")
    print("DAG result",process.returncode,results,flush=True)
    require(process.returncode == 0 and index == len(STAGES),"Incomplete DAG")


if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--probe-retry",action="store_true")
    run(parser.parse_args().probe_retry)
