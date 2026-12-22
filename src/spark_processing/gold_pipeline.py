import json
from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import functions as F

from src.spark_processing.session import create_spark_session
from src.spark_processing.storage import (
    read_parquet,
    write_parquet,
)
from src.spark_processing.analytics import build_gold_datasets
from src.spark_processing.run_metadata import read_run_metadata


def run_gold_pipeline(spark, source_run_id):

    metadata = read_run_metadata(source_run_id)

    if metadata["status"] != "SUCCESS":
        raise ValueError(
            "Gold requires a successful Silver run"
        )

    gold_run_id = str(uuid4())
    generated_at = datetime.now(timezone.utc)

    silver = read_parquet(
        spark,
        "silver",
        "equipment_observations",
        source_run_id
    )

    records = silver.count()

    if records == 0:
        raise ValueError("Silver dataset is empty")

    if records != metadata["records_written"]:
        raise ValueError("Silver record count mismatch")

    invalid_lineage = silver.filter(
        ~F.col("ingestion_run_id").eqNullSafe(
            source_run_id
        )
    ).count()

    if invalid_lineage:
        raise ValueError("Silver lineage mismatch")

    datasets = build_gold_datasets(silver)

    outputs = {}

    for name, dataframe in datasets.items():

        enriched = dataframe.withColumn(
            "source_run_id",
            F.lit(source_run_id)
        ).withColumn(
            "gold_run_id",
            F.lit(gold_run_id)
        ).withColumn(
            "generated_at_utc",
            F.lit(generated_at).cast("timestamp")
        )

        path = write_parquet(
            enriched,
            "gold",
            name,
            gold_run_id
        )

        stored = read_parquet(
            spark,
            "gold",
            name,
            gold_run_id
        )

        if enriched.dtypes != stored.dtypes:
            raise ValueError(
                f"Schema mismatch: {name}"
            )

        if (
            enriched.exceptAll(stored).count() != 0
            or stored.exceptAll(enriched).count() != 0
        ):
            raise ValueError(
                f"Content mismatch: {name}"
            )

        outputs[name] = {
            "records": stored.count(),
            "columns": len(stored.columns),
            "path": str(path),
        }

    return {
        "status": "SUCCESS",
        "source_run_id": source_run_id,
        "gold_run_id": gold_run_id,
        "generated_at_utc": generated_at.isoformat(),
        "source_records": records,
        "datasets": outputs,
    }
