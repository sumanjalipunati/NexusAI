import json

import pytest

from src.spark_processing.streaming_schema import (
    EVENT_SCHEMA,
    EVENT_COLUMNS,
)

from src.spark_processing.streaming_validation import (
    parse_events,
    validate_events,
)


@pytest.fixture
def valid_event():
    return {
        "event_id": "12345678-1234-4234-8234-123456789abc",
        "event_type": "equipment.observation",
        "schema_version": 1,
        "event_time_utc": "2026-12-22T10:00:00Z",
        "produced_at_utc": "2026-12-22T10:00:01Z",
        "simulation_run_id": "87654321-4321-4321-8321-123456789abc",
        "is_simulated": True,
        "source_system": "uci_ai4i_2020",
        "source_observation_id": 1,
        "equipment_id": "EQ001",
        "product_id": "M14860",
        "product_type": "M",
        "air_temperature_k": 298.1,
        "process_temperature_k": 308.6,
        "rotational_speed_rpm": 1551,
        "torque_nm": 42.8,
        "tool_wear_min": 0,
        "machine_failure": False,
        "tool_wear_failure": False,
        "heat_dissipation_failure": False,
        "power_failure": False,
        "overstrain_failure": False,
        "random_failure": False,
    }


def classify(spark, raw_json, key="EQ001"):
    dataframe = spark.createDataFrame(
        [(key, raw_json)],
        "equipment_key string, raw_json string",
    )

    return validate_events(
        parse_events(dataframe)
    ).first()


def test_event_schema(valid_event):
    assert len(EVENT_COLUMNS) == 23
    assert set(EVENT_COLUMNS) == set(valid_event)
    assert EVENT_SCHEMA.fieldNames() == list(EVENT_COLUMNS)


def test_valid_event(spark, valid_event):
    result = classify(
        spark, json.dumps(valid_event)
    )

    assert result["is_valid"] is True
    assert result["validation_errors"] == []
    assert result["event_timestamp"] is not None
    assert result["produced_timestamp"] is not None
    assert result["torque_nm"] == 42.8


@pytest.mark.parametrize(
    "field,value,expected_rule",
    [
        ("machine_failure", None, "SV001"),
        ("event_type", "unknown", "SV002"),
        ("schema_version", 99, "SV002"),
        ("event_id", "invalid-uuid", "SV003"),
        ("simulation_run_id", "invalid", "SV003"),
        ("event_time_utc", "invalid-date", "SV004"),
        ("event_time_utc", "2026-12-22T10:00:00", "SV004"),
        ("produced_at_utc", "2026-12-22T09:00:00Z", "SV004"),
        ("is_simulated", False, "SV005"),
        ("source_system", "unknown", "SV005"),
        ("source_observation_id", 0, "SV006"),
        ("source_observation_id", -1, "SV006"),
        ("equipment_id", "", "SV007"),
        ("equipment_id", " EQ001", "SV007"),
        ("product_id", "M" * 101, "SV007"),
        ("product_type", "X", "SV008"),
        ("product_id", "L14860", "SV008"),
        ("air_temperature_k", 0.0, "SV009"),
        ("process_temperature_k", -1.0, "SV009"),
        ("rotational_speed_rpm", 0, "SV010"),
        ("rotational_speed_rpm", -100, "SV010"),
        ("torque_nm", -5.0, "SV011"),
        ("tool_wear_min", -1, "SV012"),
    ],
)
def test_invalid_fields(
    spark, valid_event, field, value, expected_rule
):
    valid_event[field] = value

    result = classify(
        spark, json.dumps(valid_event)
    )

    assert result["is_valid"] is False
    assert expected_rule in result["validation_errors"]


@pytest.mark.parametrize(
    "key",
    ["WRONG-EQUIPMENT", "", None],
)
def test_invalid_kafka_key(spark, valid_event, key):
    result = classify(
        spark, json.dumps(valid_event), key
    )

    assert result["is_valid"] is False
    assert "SV013" in result["validation_errors"]


@pytest.mark.parametrize(
    "raw_json",
    ["{invalid-json", "", "null", None],
)
def test_malformed_json(spark, raw_json):
    result = classify(spark, raw_json)

    assert result["is_valid"] is False
    assert "SV001" in result["validation_errors"]


@pytest.mark.parametrize(
    "field",
    [
        "machine_failure",
        "tool_wear_failure",
        "heat_dissipation_failure",
        "power_failure",
        "overstrain_failure",
        "random_failure",
    ],
)
def test_missing_failure_flag(spark, valid_event, field):
    del valid_event[field]

    result = classify(
        spark, json.dumps(valid_event)
    )

    assert result["is_valid"] is False
    assert "SV001" in result["validation_errors"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("torque_nm", "not-a-number"),
        ("machine_failure", 2),
        ("rotational_speed_rpm", "invalid"),
    ],
)
def test_invalid_json_types(
    spark, valid_event, field, value
):
    valid_event[field] = value

    result = classify(
        spark, json.dumps(valid_event)
    )

    assert result["is_valid"] is False
    assert "SV001" in result["validation_errors"]


def test_multiple_errors(spark, valid_event):
    valid_event["schema_version"] = 99
    valid_event["rotational_speed_rpm"] = -100
    valid_event["torque_nm"] = -5.0

    result = classify(
        spark, json.dumps(valid_event), "WRONG"
    )

    assert result["is_valid"] is False

    assert set(result["validation_errors"]) == {
        "SV002", "SV010", "SV011", "SV013"
    }


def test_valid_zero_measurements(spark, valid_event):
    valid_event["torque_nm"] = 0.0
    valid_event["tool_wear_min"] = 0

    result = classify(
        spark, json.dumps(valid_event)
    )

    assert result["is_valid"] is True


def test_mixed_event_classification(spark, valid_event):
    invalid_event = {
        **valid_event,
        "torque_nm": -5.0,
    }

    dataframe = spark.createDataFrame(
        [
            ("EQ001", json.dumps(valid_event)),
            ("EQ001", json.dumps(invalid_event)),
            ("EQ001", "{malformed"),
        ],
        "equipment_key string, raw_json string",
    )

    result = validate_events(
        parse_events(dataframe)
    )

    rows = result.collect()

    assert len(rows) == 3
    assert sum(row["is_valid"] for row in rows) == 1
    assert sum(not row["is_valid"] for row in rows) == 2

    assert all(
        row["raw_json"] is not None
        for row in rows
    )
