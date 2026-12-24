from datetime import datetime, timezone
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path
from src.lakehouse.gold_registry import (
    GOLD_REFRESH_SCHEMA,
    read_gold_registry,
)
from src.spark_processing.analytics import (
    equipment_kpis,
    product_type_summary,
    failure_category_summary,
)

AGGREGATIONS = {
    "equipment_kpis": equipment_kpis,
    "product_type_summary": product_type_summary,
    "failure_category_summary": failure_category_summary,
}


def latest_version(spark, path):
    return DeltaTable.forPath(
        spark, str(path)
    ).history(1).first()["version"]


def refresh_gold(spark):
    registry_path = get_table_path(
        "metadata", "gold_refresh_runs"
    )

    registry = read_gold_registry(spark)

    rows = registry.collect()

    if not rows:
        raise RuntimeError("Gold registry is empty")

    if any(row["status"] != "SUCCESS" for row in rows):
        raise RuntimeError(
            "Unresolved Gold refresh requires reconciliation"
        )

    if len({r["gold_run_id"] for r in rows}) != len(rows):
        raise RuntimeError("Duplicate Gold execution IDs")

    if len({r["silver_table_version"] for r in rows}) != len(rows):
        raise RuntimeError("Duplicate published Silver versions")

    previous = max(
        rows,
        key=lambda r: r["silver_table_version"],
    )

    silver_path = get_table_path(
        "silver", "equipment_observations"
    )

    silver_version = latest_version(spark, silver_path)

    paths = {
        name: get_table_path("gold", name)
        for name in AGGREGATIONS
    }

    before = {
        name: latest_version(spark, path)
        for name, path in paths.items()
    }

    if before != previous["output_versions"]:
        raise RuntimeError(
            "Gold versions differ from published manifest"
        )

    if silver_version < previous["silver_table_version"]:
        raise RuntimeError("Silver version regression")

    if silver_version == previous["silver_table_version"]:
        return {
            "status": "SKIPPED",
            "reason": "Gold already current",
            "silver_version": silver_version,
            "output_versions": before,
        }

    silver = (
        spark.read.format("delta")
        .option("versionAsOf", silver_version)
        .load(str(silver_path))
        .cache()
    )

    run_id = str(uuid4())
    started = datetime.now(timezone.utc)
    registered = False

    try:
        source_count = silver.count()

        if source_count == 0:
            raise ValueError("Silver table is empty")

        lineage = [
            r[0]
            for r in silver.select(
                "ingestion_run_id"
            ).distinct().collect()
        ]

        if not lineage or None in lineage:
            raise ValueError("Missing Silver lineage")

        lineage = sorted(lineage)

        row = (
            run_id,
            silver_version,
            lineage,
            source_count,
            "RUNNING",
            started,
            None,
            None,
            None,
            None,
        )

        spark.createDataFrame(
            [row], GOLD_REFRESH_SCHEMA
        ).write.format("delta").mode(
            "append"
        ).save(str(registry_path))

        registered = True
        output_versions = {}
        output_records = {}

        for name, aggregate in AGGREGATIONS.items():
            path = paths[name]

            if latest_version(spark, path) != before[name]:
                raise RuntimeError(
                    f"Unexpected Gold version change: {name}"
                )

            gold = (
                aggregate(silver)
                .withColumn(
                    "silver_table_version",
                    F.lit(silver_version).cast("long"),
                )
                .withColumn(
                    "silver_run_id",
                    F.lit(
                        lineage[0] if len(lineage) == 1 else None
                    ).cast("string"),
                )
                .withColumn(
                    "gold_run_id", F.lit(run_id)
                )
                .withColumn(
                    "generated_at_utc", F.lit(started)
                )
            )

            gold.write.format("delta").mode(
                "overwrite"
            ).save(str(path))

            version = latest_version(spark, path)

            if version != before[name] + 1:
                raise RuntimeError(
                    f"Unexpected output version: {name}"
                )

            persisted = (
                spark.read.format("delta")
                .option("versionAsOf", version)
                .load(str(path))
            )

            if (
                gold.exceptAll(persisted).count() != 0
                or persisted.exceptAll(gold).count() != 0
            ):
                raise RuntimeError(
                    f"Gold reconciliation failed: {name}"
                )

            output_versions[name] = version
            output_records[name] = persisted.count()

            print(
                name,
                "| Version:", version,
                "| Records:", output_records[name],
                "| Verification: PASS",
            )

        current_versions = {
            name: latest_version(spark, path)
            for name, path in paths.items()
        }

        if current_versions != output_versions:
            raise RuntimeError("Output versions changed")

        def map_expression(values):
            return F.create_map(*[
                expression
                for key, value in sorted(values.items())
                for expression in (
                    F.lit(key),
                    F.lit(value).cast("long"),
                )
            ])

        table = DeltaTable.forPath(
            spark, str(registry_path)
        )

        condition = (
            (F.col("gold_run_id") == run_id)
            & (F.col("status") == "RUNNING")
        )

        table.update(
            condition=condition,
            set={
                "status": F.lit("SUCCESS"),
                "completed_at_utc": F.lit(
                    datetime.now(timezone.utc)
                ),
                "output_versions": map_expression(
                    output_versions
                ),
                "output_records": map_expression(
                    output_records
                ),
            },
        )

        published = read_gold_registry(spark).filter(
            F.col("gold_run_id") == run_id
        ).collect()

        if (
            len(published) != 1
            or published[0]["status"] != "SUCCESS"
            or published[0]["output_versions"] != output_versions
            or published[0]["output_records"] != output_records
        ):
            raise RuntimeError("Gold publication verification failed")

        return {
            "status": "SUCCESS",
            "gold_run_id": run_id,
            "silver_version": silver_version,
            "silver_run_ids": lineage,
            "source_records": source_count,
            "output_versions": output_versions,
            "output_records": output_records,
        }

    except Exception as error:
        if registered:
            try:
                DeltaTable.forPath(
                    spark, str(registry_path)
                ).update(
                    condition=(
                        (F.col("gold_run_id") == run_id)
                        & (F.col("status") == "RUNNING")
                    ),
                    set={
                        "status": F.lit("FAILED"),
                        "completed_at_utc": F.lit(
                            datetime.now(timezone.utc)
                        ),
                        "error_message": F.lit(
                            ("RECONCILIATION REQUIRED: "
                             + str(error))[:2000]
                        ),
                    },
                )
            except Exception as metadata_error:
                error.add_note(str(metadata_error))

        raise

    finally:
        silver.unpersist()
