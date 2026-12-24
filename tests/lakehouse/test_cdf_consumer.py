from datetime import datetime, timezone

import pytest
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path
from src.lakehouse.cdf_reader import SOURCE_TABLE
from src.lakehouse.cdf_checkpoint import (
    CDF_CHECKPOINT_SCHEMA,
    initialize_cdf_checkpoints,
    read_cdf_checkpoints,
)
from src.lakehouse.cdf_consumer import (
    consume_changes,
    CONSUMER_ID,
)


@pytest.fixture
def cdf_table(delta_spark, tmp_path, monkeypatch):
    monkeypatch.setenv(
        "NEXUSAI_LAKEHOUSE_ROOT", str(tmp_path)
    )

    path = str(get_table_path(
        "silver", "equipment_observations"
    ))

    delta_spark.createDataFrame(
        [(1, 40.0), (2, 42.0)],
        "observation_id LONG, torque_nm DOUBLE",
    ).write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).save(path)

    table = DeltaTable.forPath(delta_spark, path)
    source_id = table.detail().first()["id"]

    initialize_cdf_checkpoints(delta_spark)

    now = datetime.now(timezone.utc)

    checkpoint = delta_spark.createDataFrame(
        [(
            CONSUMER_ID,
            source_id,
            SOURCE_TABLE,
            0, 0, 0, now, now,
        )],
        CDF_CHECKPOINT_SCHEMA,
    )

    checkpoint.write.format("delta").mode(
        "append"
    ).save(str(get_table_path(
        "metadata", "cdf_consumer_checkpoints"
    )))

    return path, table


def test_no_new_versions(delta_spark, cdf_table):
    result = consume_changes(delta_spark)

    assert result["status"] == "SKIPPED"
    assert result["changes_processed"] == 0
    assert result["last_processed_version"] == 0


def test_changes_and_replay(delta_spark, cdf_table):
    path, table = cdf_table

    delta_spark.createDataFrame(
        [(3, 45.0)],
        "observation_id LONG, torque_nm DOUBLE",
    ).write.format("delta").mode("append").save(path)

    table.update(
        condition=F.col("observation_id") == 1,
        set={"torque_nm": F.lit(50.0)},
    )

    table.delete(F.col("observation_id") == 2)

    result = consume_changes(delta_spark)

    assert result["status"] == "SUCCESS"
    assert result["changes_processed"] == 4
    assert result["inserted"] == 4
    assert result["skipped"] == 0
    assert result["end_version"] == 3

    checkpoint = read_cdf_checkpoints(
        delta_spark
    ).first()

    assert checkpoint.last_processed_version == 3
    assert checkpoint.total_changes_processed == 4

    replay = consume_changes(delta_spark)

    assert replay["status"] == "SKIPPED"
    assert replay["changes_processed"] == 0


def test_metadata_only_change(delta_spark, cdf_table):
    path, table = cdf_table

    delta_spark.sql(
        f"ALTER TABLE delta.`{path}` "
        "SET TBLPROPERTIES ('nexusai.test' = 'true')"
    )

    result = consume_changes(delta_spark)

    assert result["status"] == "SUCCESS"
    assert result["changes_processed"] == 0
    assert result["end_version"] == 1

    checkpoint = read_cdf_checkpoints(
        delta_spark
    ).first()

    assert checkpoint.last_processed_version == 1
    assert checkpoint.total_changes_processed == 0


@pytest.mark.parametrize("column,value", [
    ("last_processed_version", 999),
    ("source_table_id", "incorrect-table-id"),
])
def test_invalid_checkpoint(
    delta_spark, cdf_table, column, value
):
    path = str(get_table_path(
        "metadata", "cdf_consumer_checkpoints"
    ))

    checkpoint = DeltaTable.forPath(
        delta_spark, path
    )

    checkpoint.update(
        set={column: F.lit(value)}
    )

    before = checkpoint.history(1).first().version

    with pytest.raises((ValueError, RuntimeError)):
        consume_changes(delta_spark)

    assert checkpoint.history(1).first().version == before
