from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F


OUTPUT_NAMES = (
    "streaming_equipment_kpis",
    "streaming_equipment_summary",
    "streaming_quality_summary",
)


def write_gold_output(
    spark,
    root,
    name,
    dataframe,
    snapshot,
    gold_run_id,
    generated_at,
    expected_previous_version=None,
):
    if name not in OUTPUT_NAMES:
        raise ValueError("Unknown Gold output")

    path = str(Path(root) / "gold" / name)

    exists = DeltaTable.isDeltaTable(spark, path)

    previous_version = (
        DeltaTable.forPath(spark, path)
        .history(1).first().version
        if exists else None
    )

    if previous_version != expected_previous_version:
        raise ValueError("Unexpected Gold table version")

    output = (
        dataframe
        .withColumn("gold_run_id", F.lit(gold_run_id))
        .withColumn(
            "source_table_id",
            F.lit(snapshot["source_table_id"]),
        )
        .withColumn(
            "source_table_version",
            F.lit(snapshot["source_table_version"]).cast("long"),
        )
        .withColumn(
            "generated_at_utc",
            F.lit(generated_at).cast("timestamp"),
        )
        .cache()
    )

    try:
        expected_count = output.count()

        mode = "overwrite" if exists else "errorifexists"

        output.write.format("delta").mode(mode).save(path)

        version = (
            DeltaTable.forPath(spark, path)
            .history(1).first().version
        )

        expected_version = (
            previous_version + 1
            if exists else 0
        )

        if version != expected_version:
            raise RuntimeError("Unexpected output commit version")

        actual = (
            spark.read.format("delta")
            .option("versionAsOf", version)
            .load(path)
        )

        if actual.count() != expected_count:
            raise RuntimeError("Gold record count mismatch")

        if actual.exceptAll(output).limit(1).count():
            raise RuntimeError("Unexpected Gold output records")

        if output.exceptAll(actual).limit(1).count():
            raise RuntimeError("Missing Gold output records")

        return {
            "name": name,
            "path": path,
            "version": version,
            "records": expected_count,
        }

    finally:
        output.unpersist()
