from datetime import datetime
from uuid import uuid4

import pytest

from src.spark_processing.storage import (
    get_storage_root,
    get_dataset_path,
    write_parquet,
    read_parquet,
)

from src.spark_processing.run_metadata import (
    utc_now,
    get_run_metadata_path,
    save_run_metadata,
    read_run_metadata,
)


RUN_ID = "12345678-1234-4234-8234-123456789abc"


@pytest.fixture(autouse=True)
def isolated_storage(tmp_path, monkeypatch):
    monkeypatch.setenv(
        "NEXUSAI_STORAGE_ROOT",
        str(tmp_path),
    )
    return tmp_path


def test_storage_root(isolated_storage):
    assert get_storage_root() == isolated_storage.resolve()


@pytest.mark.parametrize(
    "layer",
    ["bronze", "silver", "gold", "quarantine", "reports"],
)
def test_valid_storage_layers(isolated_storage, layer):
    path = get_dataset_path(
        layer, "equipment", RUN_ID
    )

    assert path == (
        isolated_storage
        / layer
        / "equipment"
        / f"run_id={RUN_ID}"
    )


def test_invalid_layer():
    with pytest.raises(ValueError, match="Unsupported"):
        get_dataset_path(
            "invalid", "equipment", RUN_ID
        )


@pytest.mark.parametrize(
    "name",
    ["../escape", "/absolute", "Equipment", "a-b", ""],
)
def test_invalid_dataset_names(name):
    with pytest.raises(ValueError, match="Invalid dataset"):
        get_dataset_path(
            "bronze", name, RUN_ID
        )


def test_invalid_run_id():
    with pytest.raises(ValueError):
        get_dataset_path(
            "bronze", "equipment", "invalid"
        )


def test_normalized_uuid():
    path = get_dataset_path(
        "silver", "equipment", RUN_ID.upper()
    )

    assert path.name == f"run_id={RUN_ID}"


def test_independent_run_paths():
    first = get_dataset_path(
        "silver", "equipment", RUN_ID
    )

    second = get_dataset_path(
        "silver", "equipment", str(uuid4())
    )

    assert first != second


def test_parquet_roundtrip(spark):
    dataframe = spark.createDataFrame(
        [(1, "M", 42.8), (2, "L", 40.0)],
        ["observation_id", "product_type", "torque_nm"],
    )

    path = write_parquet(
        dataframe, "bronze", "equipment", RUN_ID
    )

    assert path.is_dir()
    assert path.name == f"run_id={RUN_ID}"
    assert list(path.glob("*.snappy.parquet"))

    restored = read_parquet(
        spark, "bronze", "equipment", RUN_ID
    )

    assert restored.schema == dataframe.schema
    assert restored.count() == 2

    assert dataframe.exceptAll(restored).count() == 0
    assert restored.exceptAll(dataframe).count() == 0


def test_prevent_parquet_overwrite(spark):
    original = spark.range(5)

    write_parquet(
        original, "silver", "equipment", RUN_ID
    )

    with pytest.raises(Exception, match="PATH_ALREADY_EXISTS"):
        write_parquet(
            spark.range(10),
            "silver",
            "equipment",
            RUN_ID,
        )

    restored = read_parquet(
        spark, "silver", "equipment", RUN_ID
    )

    assert restored.count() == 5


def test_missing_parquet(spark):
    with pytest.raises(FileNotFoundError):
        read_parquet(
            spark, "gold", "missing", RUN_ID
        )


def test_empty_parquet(spark):
    dataframe = spark.range(0)

    write_parquet(
        dataframe, "quarantine", "equipment", RUN_ID
    )

    restored = read_parquet(
        spark, "quarantine", "equipment", RUN_ID
    )

    assert restored.count() == 0
    assert restored.columns == dataframe.columns
    assert restored.dtypes == dataframe.dtypes


def test_utc_timestamp():
    timestamp = datetime.fromisoformat(utc_now())

    assert timestamp.tzinfo is not None
    assert timestamp.utcoffset().total_seconds() == 0


def test_metadata_path(isolated_storage):
    assert get_run_metadata_path(RUN_ID) == (
        isolated_storage
        / "reports"
        / "pipeline_runs"
        / f"{RUN_ID}.json"
    )


def test_metadata_creation():
    metadata = {
        "run_id": RUN_ID,
        "status": "RUNNING",
    }

    path = save_run_metadata(metadata)

    assert path.is_file()
    assert read_run_metadata(RUN_ID) == metadata


def test_metadata_status_update():
    save_run_metadata({
        "run_id": RUN_ID,
        "status": "RUNNING",
    })

    completed = {
        "run_id": RUN_ID,
        "status": "SUCCESS",
        "accepted_records": 100,
    }

    save_run_metadata(completed)

    assert read_run_metadata(RUN_ID) == completed


def test_independent_metadata_runs():
    second_id = str(uuid4())

    first = {
        "run_id": RUN_ID,
        "status": "SUCCESS",
    }

    second = {
        "run_id": second_id,
        "status": "FAILED",
    }

    save_run_metadata(first)
    save_run_metadata(second)

    assert read_run_metadata(RUN_ID) == first
    assert read_run_metadata(second_id) == second


def test_missing_metadata():
    with pytest.raises(FileNotFoundError):
        read_run_metadata(RUN_ID)


@pytest.mark.parametrize(
    "invalid_value",
    [float("nan"), float("inf"), object()],
)
def test_failed_metadata_update_preserves_original(
    invalid_value,
):
    original = {
        "run_id": RUN_ID,
        "status": "RUNNING",
    }

    path = save_run_metadata(original)

    with pytest.raises((ValueError, TypeError)):
        save_run_metadata({
            "run_id": RUN_ID,
            "status": "SUCCESS",
            "invalid": invalid_value,
        })

    assert read_run_metadata(RUN_ID) == original
    assert not list(path.parent.glob("*.tmp"))


def test_invalid_metadata_uuid():
    with pytest.raises(ValueError):
        get_run_metadata_path("invalid")
