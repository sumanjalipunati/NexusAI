"""Compare operational batch SQL with WP1 and WP5 in the existing Ubuntu environment."""
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
METRICS = ["air_temperature_c", "process_temperature_c", "temperature_difference_k",
           "mechanical_power_kw"]
FIELDS = ["observation_id", "product_id", "air_temperature_k", "process_temperature_k",
          "torque_nm", "rotational_speed_rpm", "tool_wear_min", "machine_failure",
          "tool_wear_failure", "heat_dissipation_failure", "power_failure",
          "overstrain_failure", "random_failure", *METRICS]


def reference():
    import pandas as pd
    sys.path.insert(0, str(ROOT))
    from src.transformation.transform_dataset import transform_dataset as pandas_transform
    from src.spark_processing.transformation import transform_dataset as spark_transform
    from src.spark_processing.schema import SOURCE_SCHEMA
    from src.spark_processing.session import create_spark_session

    csv = ROOT / "data/raw/ai4i2020.csv"
    run, now = str(uuid4()), datetime.now(timezone.utc)
    frame = pandas_transform(pd.read_csv(csv), run, now)
    pandas_rows = frame[FIELDS].values.tolist()
    spark = create_spark_session("WP75Reference", master="local[1]")
    try:
        raw = spark.read.csv(str(csv), schema=SOURCE_SCHEMA, header=True, mode="FAILFAST")
        spark_rows = [list(r) for r in spark_transform(raw, run, now).select(*FIELDS).collect()]
    finally:
        spark.stop()
    print(json.dumps({"WP1": pandas_rows, "WP5": spark_rows}, allow_nan=False))


def compare():
    from wp73_access import DBT, connection, require
    # This comparison is scoped to the original synthetic CSV and its operational source.
    cmd = ["wsl.exe", "--", "bash", "-lc",
           "exec ~/nexusai-venv/bin/python -B analytics/dbt/compare_equipment.py --reference"]
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, timeout=360)
    require(result.returncode == 0, "Reference job failed")
    references = json.loads(result.stdout, parse_float=Decimal)
    with connection(DBT) as cur:
        cur.execute("SET TRANSACTION READ ONLY")
        cur.execute("SELECT " + ", ".join(FIELDS) +
                    " FROM dbt_intermediate.int_equipment_measurements WHERE source_id=1")
        actual = sorted([Decimal(str(x)) if isinstance(x, float) else x for x in row]
                        for row in cur)
    require(len(actual) == 10000, "Original CSV population changed")
    for engine, rows in references.items():
        require(len(rows) == len(actual), "Row count mismatch")
        pairs = list(zip(actual, sorted(rows)))
        require(all(a[:-4] == b[:-4] for a, b in pairs), "Source identities or inputs differ")
        mismatches = {name: sum(a[index] != b[index] for a, b in pairs)
                      for index, name in enumerate(METRICS, -4)}
        print(engine, len(rows), "rows, metric mismatches", mismatches)
        require(not any(mismatches.values()), "Investigate rounding or input differences")


if __name__ == "__main__":
    if sys.argv[1:] == ["--reference"]:
        reference()
    else:
        compare()
