import csv
from pathlib import Path
from uuid import UUID

import pytest

from src.spark_processing.schema import REQUIRED_COLUMNS
from src.spark_processing.batch_pipeline import run_batch_pipeline
from src.spark_processing.run_metadata import read_run_metadata
from src.spark_processing.storage import read_parquet, get_dataset_path


DATASET = "equipment_observations"


@pytest.fixture(autouse=True)
def isolated_storage(tmp_path, monkeypatch):
    root = tmp_path / "storage"

    monkeypatch.setenv(
        "NEXUSAI_STORAGE_ROOT",
        str(root),
    )

    return root


def make_row(udi, torque=42.8, speed=1551):
    return [
        udi, f"M{14860 + udi}", "M",
        298.1, 308.6, speed,
        torque, 0,
        0, 0, 0, 0, 0, 0,
    ]


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(REQUIRED_COLUMNS)
        writer.writerows(rows)

    return path


def get_failed_metadata(root):
    paths = list(
        (root / "reports" / "pipeline_runs").glob("*.json")
    )

    assert len(paths) == 1

    metadata = read_run_metadata(paths[0].stem)

    assert metadata["status"] == "FAILED"
    assert metadata["completed_at_utc"] is not None
    assert metadata["error_message"]

    return metadata


def test_successful_pipeline(spark, tmp_path):
    source = write_csv(
        tmp_path / "valid.csv",
        [make_row(1), make_row(2), make_row(3)],
    )

    result = run_batch_pipeline(spark, source)
    run_id = result["run_id"]

    assert str(UUID(run_id)) == run_id
    assert result["status"] == "SUCCESS"
    assert result["records_read"] == 3
    assert result["records_accepted"] == 3
    assert result["records_rejected"] == 0
    assert result["records_written"] == 3
    assert result["validation_errors"] == 0
    assert result["source_columns"] == 14
    assert result["silver_columns"] == 21
    assert result["acceptance_rate_percent"] == 100
    assert result["error_message"] is None

    for key in (
        "bronze_path",
        "silver_path",
        "quarantine_path",
        "report_path",
    ):
        assert Path(result[key]).is_dir()

    silver = read_parquet(
        spark, "silver", DATASET, run_id
    )

    assert {
        row["observation_id"]
        for row in silver.collect()
    } == {1, 2, 3}

    assert {
        row["ingestion_run_id"]
        for row in silver.collect()
    } == {run_id}

    assert read_run_metadata(run_id) == result


def test_partial_rejection(spark, tmp_path):
    source = write_csv(
        tmp_path / "partial.csv",
        [
            make_row(1),
            make_row(2, torque=-5.0),
            make_row(3, speed=-100),
            make_row(4),
        ],
    )

    result = run_batch_pipeline(spark, source)
    run_id = result["run_id"]

    assert result["status"] == "SUCCESS"
    assert result["records_read"] == 4
    assert result["records_accepted"] == 2
    assert result["records_rejected"] == 2
    assert result["records_written"] == 2
    assert result["validation_errors"] == 2
    assert result["acceptance_rate_percent"] == 50

    silver = read_parquet(
        spark, "silver", DATASET, run_id
    )

    quarantine = read_parquet(
        spark, "quarantine", DATASET, run_id
    )

    report = read_parquet(
        spark, "reports", "validation_errors", run_id
    )

    assert {
        row["observation_id"]
        for row in silver.collect()
    } == {1, 4}

    assert {
        row["UDI"]
        for row in quarantine.collect()
    } == {2, 3}

    assert {
        (row["UDI"], row["rule_id"])
        for row in report.collect()
    } == {(2, "DQ009"), (3, "DQ008")}

    assert read_run_metadata(run_id) == result


def test_all_invalid_records(
    spark, tmp_path, isolated_storage
):
    source = write_csv(
        tmp_path / "invalid.csv",
        [
            make_row(1, torque=-5.0),
            make_row(2, speed=-100),
        ],
    )

    with pytest.raises(ValueError, match="No accepted"):
        run_batch_pipeline(spark, source)

    metadata = get_failed_metadata(isolated_storage)
    run_id = metadata["run_id"]

    quarantine = read_parquet(
        spark, "quarantine", DATASET, run_id
    )

    assert quarantine.count() == 2

    assert not get_dataset_path(
        "silver", DATASET, run_id
    ).exists()

    assert metadata["error_type"] == "ValueError"


@pytest.mark.parametrize(
    "scenario,error_type",
    [
        ("missing", FileNotFoundError),
        ("empty", ValueError),
    ],
)
def test_source_failure(
    spark, tmp_path, isolated_storage,
    scenario, error_type,
):
    source = tmp_path / f"{scenario}.csv"

    if scenario == "empty":
        source.touch()

    with pytest.raises(error_type):
        run_batch_pipeline(spark, source)

    metadata = get_failed_metadata(isolated_storage)

    assert metadata["error_type"] == error_type.__name__

    assert not (
        isolated_storage / "silver"
    ).exists()

    assert not (
        isolated_storage / "bronze"
    ).exists()


def test_independent_pipeline_runs(spark, tmp_path):
    source = write_csv(
        tmp_path / "repeat.csv",
        [make_row(1), make_row(2)],
    )

    first = run_batch_pipeline(spark, source)
    second = run_batch_pipeline(spark, source)

    assert first["run_id"] != second["run_id"]
    assert first["silver_path"] != second["silver_path"]

    assert first["records_written"] == 2
    assert second["records_written"] == 2

    assert Path(first["silver_path"]).is_dir()
    assert Path(second["silver_path"]).is_dir()

    assert read_run_metadata(first["run_id"]) == first
    assert read_run_metadata(second["run_id"]) == second
