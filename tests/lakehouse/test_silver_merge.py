import pytest

from delta.tables import DeltaTable
from src.lakehouse.silver_merge import merge_new_observations


@pytest.fixture
def merge_table(delta_spark, tmp_path):
    path = str(tmp_path / "silver")

    def build(rows):
        return delta_spark.createDataFrame(
            rows,
            "observation_id LONG, product_id STRING, torque_nm DOUBLE",
        )

    original = build([
        (1, "P001", 40.0),
        (2, "P002", 42.0),
    ])

    original.write.format("delta").save(path)

    return path, build


def test_insert_new_records(delta_spark, merge_table):
    path, build = merge_table

    incoming = build([
        (3, "P003", 45.0),
        (4, "P004", 46.0),
    ])

    merge_new_observations(delta_spark, path, incoming)

    rows = DeltaTable.forPath(
        delta_spark, path
    ).toDF().orderBy("observation_id").collect()

    assert len(rows) == 4
    assert [r.observation_id for r in rows] == [1, 2, 3, 4]
    assert rows[0].torque_nm == 40.0
    assert rows[1].torque_nm == 42.0
    assert rows[2].torque_nm == 45.0
    assert rows[3].torque_nm == 46.0


def test_empty_batch(delta_spark, merge_table):
    path, build = merge_table
    table = DeltaTable.forPath(delta_spark, path)

    before = table.history(1).first().version

    merge_new_observations(delta_spark, path, build([]))

    assert table.history(1).first().version == before
    assert table.toDF().count() == 2


@pytest.mark.parametrize("rows", [
    [(1, "P003", 50.0)],
    [(3, "P001", 50.0)],
    [(3, "P003", 50.0), (3, "P004", 51.0)],
    [(3, "P003", 50.0), (4, "P003", 51.0)],
    [(None, "P003", 50.0)],
    [(3, None, 50.0)],
])
def test_unsafe_merge_blocked(delta_spark, merge_table, rows):
    path, build = merge_table
    table = DeltaTable.forPath(delta_spark, path)

    before = table.history(1).first().version

    with pytest.raises(ValueError):
        merge_new_observations(
            delta_spark, path, build(rows)
        )

    assert table.history(1).first().version == before
    assert table.toDF().count() == 2

    original = table.toDF().orderBy(
        "observation_id"
    ).collect()

    assert original[0].torque_nm == 40.0
    assert original[1].torque_nm == 42.0
