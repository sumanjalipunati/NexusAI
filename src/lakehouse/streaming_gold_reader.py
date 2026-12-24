from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.streaming_gold_writer import OUTPUT_NAMES


def read_published_streaming_gold(spark, root):
    registry_path = str(
        Path(root) / "metadata" / "streaming_gold_publications"
    )

    if not DeltaTable.isDeltaTable(spark, registry_path):
        raise ValueError("Publication registry does not exist")

    publications = (
        spark.read.format("delta")
        .load(registry_path)
        .filter(F.col("status") == "SUCCESS")
        .collect()
    )

    if not publications:
        raise ValueError("No successful Gold publication")

    versions = [
        row.source_table_version
        for row in publications
    ]

    if any(v is None or v < 0 for v in versions):
        raise ValueError("Invalid source version")

    if len(versions) != len(set(versions)):
        raise ValueError("Duplicate published source version")

    manifest = max(
        publications,
        key=lambda row: row.source_table_version,
    )

    if not manifest.gold_run_id or not manifest.source_table_id:
        raise ValueError("Missing publication identity")

    if manifest.completed_at_utc is None:
        raise ValueError("Missing publication completion time")

    if set(manifest.output_versions or {}) != set(OUTPUT_NAMES):
        raise ValueError("Incomplete output version manifest")

    if set(manifest.output_records or {}) != set(OUTPUT_NAMES):
        raise ValueError("Incomplete output count manifest")

    datasets = {}

    for name in OUTPUT_NAMES:
        path = str(Path(root) / "gold" / name)

        version = manifest.output_versions[name]
        expected_count = manifest.output_records[name]

        if version is None or version < 0:
            raise ValueError("Invalid Gold output version")

        if expected_count is None or expected_count < 0:
            raise ValueError("Invalid Gold output count")

        dataframe = (
            spark.read.format("delta")
            .option("versionAsOf", version)
            .load(path)
        )

        if dataframe.count() != expected_count:
            raise RuntimeError(
                f"Published record count mismatch: {name}"
            )

        correct_lineage = (
            F.col("gold_run_id").eqNullSafe(
                F.lit(manifest.gold_run_id)
            )
            & F.col("source_table_id").eqNullSafe(
                F.lit(manifest.source_table_id)
            )
            & F.col("source_table_version").eqNullSafe(
                F.lit(manifest.source_table_version)
            )
            & F.col("generated_at_utc").isNotNull()
        )

        if dataframe.filter(~correct_lineage).limit(1).count():
            raise RuntimeError(
                f"Published lineage mismatch: {name}"
            )

        datasets[name] = dataframe

    return {
        "gold_run_id": manifest.gold_run_id,
        "source_table_id": manifest.source_table_id,
        "source_table_version": manifest.source_table_version,
        "output_versions": manifest.output_versions,
        "output_records": manifest.output_records,
        "datasets": datasets,
    }
