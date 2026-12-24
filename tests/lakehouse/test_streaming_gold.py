from datetime import datetime, timezone

import pytest

from src.lakehouse.streaming_gold import (
    build_equipment_kpis,
    build_equipment_summary,
    build_quality_summary,
)


@pytest.fixture
def events(delta_spark):
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)

    return delta_spark.createDataFrame(
        [
            ("E001", False, 20.0, 30.0, 1500, 40.0, 6.0, timestamp),
            ("E001", True, 30.0, 40.0, 1600, 50.0, 8.0, timestamp),
            ("E002", False, 25.0, 35.0, 1700, 60.0, 10.0, timestamp),
            ("E002", False, 25.0, 35.0, 1600, 50.0, 8.0, timestamp),
        ],
        """
        equipment_id STRING,
        machine_failure BOOLEAN,
        air_temperature_c DOUBLE,
        process_temperature_c DOUBLE,
        rotational_speed_rpm INT,
        torque_nm DOUBLE,
        mechanical_power_kw DOUBLE,
        event_timestamp TIMESTAMP
        """,
    )


def test_overall_kpis(events):
    row = build_equipment_kpis(events).first()

    assert row.total_observations == 4
    assert row.equipment_count == 2
    assert row.failure_observations == 1
    assert row.failure_rate_pct == 25.0
    assert float(row.avg_air_temperature_c) == 25.0
    assert float(row.avg_process_temperature_c) == 35.0
    assert float(row.avg_rotational_speed_rpm) == 1600.0
    assert float(row.avg_torque_nm) == 50.0
    assert float(row.avg_mechanical_power_kw) == 8.0
    assert row.max_mechanical_power_kw == 10.0


def test_equipment_summary(events):
    rows = {
        row.equipment_id: row
        for row in build_equipment_summary(events).collect()
    }

    assert len(rows) == 2
    assert rows["E001"].total_observations == 2
    assert rows["E001"].failure_observations == 1
    assert rows["E001"].failure_rate_pct == 50.0
    assert float(rows["E001"].avg_mechanical_power_kw) == 7.0

    assert rows["E002"].total_observations == 2
    assert rows["E002"].failure_observations == 0
    assert rows["E002"].failure_rate_pct == 0.0
    assert float(rows["E002"].avg_mechanical_power_kw) == 9.0


def test_empty_equipment_kpis(events):
    row = build_equipment_kpis(events.limit(0)).first()

    assert row.total_observations == 0
    assert row.equipment_count == 0
    assert row.failure_observations == 0
    assert row.failure_rate_pct is None
    assert row.avg_mechanical_power_kw is None


def test_empty_equipment_summary(events):
    assert build_equipment_summary(
        events.limit(0)
    ).count() == 0


def test_quality_summary(delta_spark):
    statuses = [
        "ACCEPTED", "ACCEPTED",
        "DUPLICATE", "CONFLICT", "INVALID",
    ]

    outcomes = delta_spark.createDataFrame(
        [(status,) for status in statuses],
        "processing_status STRING",
    )

    row = build_quality_summary(outcomes).first()

    assert row.total_messages == 5
    assert row.accepted_messages == 2
    assert row.duplicate_messages == 1
    assert row.conflicting_messages == 1
    assert row.invalid_messages == 1
    assert row.rejected_messages == 2

    assert float(row.accepted_rate_pct) == 40.0
    assert float(row.duplicate_rate_pct) == 20.0
    assert float(row.conflicting_rate_pct) == 20.0
    assert float(row.invalid_rate_pct) == 20.0
    assert float(row.rejection_rate_pct) == 40.0


def test_empty_quality_summary(delta_spark):
    outcomes = delta_spark.createDataFrame(
        [], "processing_status STRING"
    )

    row = build_quality_summary(outcomes).first()

    assert row.total_messages == 0
    assert row.accepted_messages == 0
    assert row.rejected_messages == 0
    assert row.accepted_rate_pct is None
    assert row.rejection_rate_pct is None


@pytest.mark.parametrize("status", ["UNKNOWN", None])
def test_invalid_status(delta_spark, status):
    outcomes = delta_spark.createDataFrame(
        [(status,)], "processing_status STRING"
    )

    with pytest.raises(ValueError, match="Unknown processing status"):
        build_quality_summary(outcomes)
