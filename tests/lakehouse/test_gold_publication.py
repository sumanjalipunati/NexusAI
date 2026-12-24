from datetime import datetime, timezone

import pytest

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.streaming_gold_registry import (
    PUBLICATION_SCHEMA,
)
from src.lakehouse.streaming_gold_writer import OUTPUT_NAMES
from src.lakehouse.streaming_gold_reader import (
    read_published_streaming_gold,
)


@pytest.fixture
def publication(delta_spark, tmp_path):
    now = datetime.now(timezone.utc)

    versions = {name: 0 for name in OUTPUT_NAMES}
    counts = {name: 1 for name in OUTPUT_NAMES}

    for name in OUTPUT_NAMES:
        path = str(tmp_path / "gold" / name)

        delta_spark.createDataFrame(
            [(100, "run-001", "source-001", 0, now)],
            """
            metric LONG,
            gold_run_id STRING,
            source_table_id STRING,
            source_table_version LONG,
            generated_at_utc TIMESTAMP
            """,
        ).write.format("delta").save(path)

    registry = str(
        tmp_path / "metadata" / "streaming_gold_publications"
    )

    delta_spark.createDataFrame(
        [(
            "run-001", "source-001", 0,
            10, 8, "SUCCESS", now, now,
            versions, counts, None,
        )],
        PUBLICATION_SCHEMA,
    ).write.format("delta").save(registry)

    return tmp_path, registry


def test_missing_registry(delta_spark, tmp_path):
    with pytest.raises(ValueError, match="registry does not exist"):
        read_published_streaming_gold(delta_spark, tmp_path)


def test_successful_publication(delta_spark, publication):
    root, registry = publication

    result = read_published_streaming_gold(delta_spark, root)

    assert result["gold_run_id"] == "run-001"
    assert result["source_table_version"] == 0
    assert set(result["datasets"]) == set(OUTPUT_NAMES)

    for dataframe in result["datasets"].values():
        assert dataframe.count() == 1
        assert dataframe.first().metric == 100


def test_unpublished_output_ignored(delta_spark, publication):
    root, registry = publication

    path = str(root / "gold" / OUTPUT_NAMES[0])

    table = DeltaTable.forPath(delta_spark, path)

    table.update(set={"metric": F.lit(999)})

    assert table.toDF().first().metric == 999

    result = read_published_streaming_gold(delta_spark, root)

    assert result["output_versions"][OUTPUT_NAMES[0]] == 0

    for dataframe in result["datasets"].values():
        assert dataframe.first().metric == 100


def test_failed_publication_ignored(delta_spark, publication):
    root, registry = publication
    now = datetime.now(timezone.utc)

    delta_spark.createDataFrame(
        [(
            "run-002", "source-001", 1,
            20, 18, "FAILED", now, now,
            None, None, "Simulated failure",
        )],
        PUBLICATION_SCHEMA,
    ).write.format("delta").mode("append").save(registry)

    result = read_published_streaming_gold(delta_spark, root)

    assert result["gold_run_id"] == "run-001"
    assert result["source_table_version"] == 0


def test_no_successful_publication(delta_spark, publication):
    root, registry = publication

    DeltaTable.forPath(delta_spark, registry).update(
        set={"status": F.lit("FAILED")}
    )

    with pytest.raises(ValueError, match="No successful"):
        read_published_streaming_gold(delta_spark, root)


def test_duplicate_publication(delta_spark, publication):
    root, registry = publication

    original = delta_spark.read.format("delta").load(registry)

    original.withColumn(
        "gold_run_id", F.lit("run-duplicate")
    ).write.format("delta").mode("append").save(registry)

    with pytest.raises(ValueError, match="Duplicate published"):
        read_published_streaming_gold(delta_spark, root)


def test_incorrect_record_count(delta_spark, publication):
    root, registry = publication

    DeltaTable.forPath(delta_spark, registry).update(
        set={
            "output_records": F.create_map(*[
                item
                for name in OUTPUT_NAMES
                for item in (F.lit(name), F.lit(999).cast("long"))
            ])
        }
    )

    with pytest.raises(RuntimeError, match="record count mismatch"):
        read_published_streaming_gold(delta_spark, root)


def test_incorrect_lineage(delta_spark, publication):
    root, registry = publication

    DeltaTable.forPath(delta_spark, registry).update(
        set={"gold_run_id": F.lit("incorrect-run")}
    )

    with pytest.raises(RuntimeError, match="lineage mismatch"):
        read_published_streaming_gold(delta_spark, root)
