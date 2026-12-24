from datetime import datetime, timezone
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path
from src.spark_processing.analytics import (
    equipment_kpis,
    product_type_summary,
    failure_category_summary,
)


def build_gold(spark):

    silver_path = get_table_path(
        "silver",
        "equipment_observations",
    )

    table_names = [
        "equipment_kpis",
        "product_type_summary",
        "failure_category_summary",
    ]

    target_paths = {
        name: get_table_path("gold", name)
        for name in table_names
    }

    for path in target_paths.values():

        if path.exists():
            raise FileExistsError(path)

    if not DeltaTable.isDeltaTable(
        spark,
        str(silver_path),
    ):
        raise ValueError("Silver Delta table not found")

    silver_table = DeltaTable.forPath(
        spark,
        str(silver_path),
    )

    silver_version = (
        silver_table.history(1).first()["version"]
    )

    silver = (
        spark.read.format("delta")
        .option("versionAsOf", silver_version)
        .load(str(silver_path))
        .cache()
    )

    try:
        source_count = silver.count()

        if source_count == 0:
            raise ValueError("Silver table is empty")

        lineage = (
            silver.select("ingestion_run_id")
            .distinct()
            .limit(2)
            .collect()
        )

        if len(lineage) != 1:
            raise ValueError(
                "Initial Gold load requires one Silver run"
            )

        silver_run_id = lineage[0]["ingestion_run_id"]

        if silver_run_id is None:
            raise ValueError("Missing Silver lineage")

        gold_run_id = str(uuid4())

        generated_at = datetime.now(timezone.utc)

        datasets = {
            "equipment_kpis": equipment_kpis(silver),
            "product_type_summary": product_type_summary(silver),
            "failure_category_summary": failure_category_summary(silver),
        }

        outputs = {}

        for name, dataframe in datasets.items():

            gold = (
                dataframe
                .withColumn(
                    "silver_table_version",
                    F.lit(silver_version).cast("long"),
                )
                .withColumn(
                    "silver_run_id",
                    F.lit(silver_run_id),
                )
                .withColumn(
                    "gold_run_id",
                    F.lit(gold_run_id),
                )
                .withColumn(
                    "generated_at_utc",
                    F.lit(generated_at),
                )
            )

            path = target_paths[name]

            gold.write.format("delta").mode(
                "errorifexists"
            ).save(str(path))

            persisted = (
                spark.read.format("delta")
                .load(str(path))
            )

            if (
                gold.exceptAll(persisted).count() != 0
                or persisted.exceptAll(gold).count() != 0
            ):
                raise RuntimeError(
                    f"Gold reconciliation failed: {name}"
                )

            table = DeltaTable.forPath(
                spark,
                str(path),
            )

            details = table.detail().first()

            outputs[name] = {
                "path": str(path),
                "records": persisted.count(),
                "columns": len(persisted.columns),
                "delta_version": table.history(1).first()["version"],
                "active_files": details["numFiles"],
                "size_bytes": details["sizeInBytes"],
                "data_mismatches": 0,
            }

        return {
            "status": "SUCCESS",
            "gold_run_id": gold_run_id,
            "silver_run_id": silver_run_id,
            "silver_version": silver_version,
            "source_records": source_count,
            "generated_at_utc": generated_at.isoformat(),
            "gold_tables": len(outputs),
            "outputs": outputs,
        }

    finally:
        silver.unpersist()
