from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path
from src.lakehouse.gold_registry import read_gold_registry


GOLD_TABLES = {
    "equipment_kpis",
    "product_type_summary",
    "failure_category_summary",
}


def read_published_gold(spark):
    registry = read_gold_registry(spark)

    published = (
        registry.filter(F.col("status") == "SUCCESS")
        .orderBy(F.col("silver_table_version").desc())
        .limit(2)
        .collect()
    )

    if not published:
        raise RuntimeError("No successful Gold publication")

    manifest = published[0]

    if (
        len(published) > 1
        and published[1]["silver_table_version"]
        == manifest["silver_table_version"]
    ):
        raise RuntimeError("Ambiguous Gold publication")

    versions = manifest["output_versions"]
    counts = manifest["output_records"]

    if not versions or set(versions) != GOLD_TABLES:
        raise RuntimeError("Invalid output version manifest")

    if not counts or set(counts) != GOLD_TABLES:
        raise RuntimeError("Invalid output count manifest")

    datasets = {}

    for name in sorted(GOLD_TABLES):
        path = get_table_path("gold", name)

        if versions[name] < 0 or counts[name] <= 0:
            raise RuntimeError(f"Invalid manifest entry: {name}")

        data = (
            spark.read.format("delta")
            .option("versionAsOf", versions[name])
            .load(str(path))
        )

        if data.count() != counts[name]:
            raise RuntimeError(f"Published count mismatch: {name}")

        identity = data.select(
            "gold_run_id",
            "silver_table_version",
        ).distinct().collect()

        if len(identity) != 1:
            raise RuntimeError(f"Mixed publication identity: {name}")

        if identity[0]["gold_run_id"] != manifest["gold_run_id"]:
            raise RuntimeError(f"Publication ID mismatch: {name}")

        if (
            identity[0]["silver_table_version"]
            != manifest["silver_table_version"]
        ):
            raise RuntimeError(f"Source version mismatch: {name}")

        datasets[name] = data

    return {
        "gold_run_id": manifest["gold_run_id"],
        "silver_version": manifest["silver_table_version"],
        "source_records": manifest["source_records"],
        "silver_run_ids": manifest["silver_run_ids"],
        "output_versions": versions,
        "datasets": datasets,
    }
