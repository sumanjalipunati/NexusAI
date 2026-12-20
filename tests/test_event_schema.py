import pytest

from src.streaming.event_schema import (
    REQUIRED_FIELDS,
    validate_event,
)


@pytest.fixture
def valid_event():
    return {
        "event_id": "550e8400-e29b-41d4-a716-446655440000",
        "event_type": "equipment.observation",
        "schema_version": 1,
        "event_time_utc": "2026-12-20T10:00:00Z",
        "produced_at_utc": "2026-12-20T10:00:01Z",
        "simulation_run_id": "550e8400-e29b-41d4-a716-446655440001",
        "is_simulated": True,
        "source_system": "uci_ai4i_2020",
        "source_observation_id": 1,
        "equipment_id": "SIM-EQUIPMENT-001",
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


def test_valid_event(valid_event):
    assert validate_event(valid_event) == []


def test_required_field_count():
    assert len(REQUIRED_FIELDS) == 23


@pytest.mark.parametrize("value", [
    None,
    [],
    "invalid",
    123,
])
def test_invalid_event_object(value):
    errors = validate_event(value)
    assert errors[0]["rule_id"] == "EV001"


@pytest.mark.parametrize("field", sorted(REQUIRED_FIELDS))
def test_missing_required_field(valid_event, field):
    del valid_event[field]

    errors = validate_event(valid_event)

    assert any(
        error["rule_id"] == "EV002"
        and error["field"] == field
        for error in errors
    )


def test_unexpected_field(valid_event):
    valid_event["unexpected"] = "value"

    assert any(
        error["rule_id"] == "EV003"
        for error in validate_event(valid_event)
    )


@pytest.mark.parametrize(
    "field,value,rule",
    [
        ("event_type", "unknown", "EV004"),
        ("schema_version", 2, "EV004"),
        ("schema_version", True, "EV004"),
        ("event_id", "invalid-uuid", "EV005"),
        ("simulation_run_id", None, "EV005"),
        ("event_time_utc", "invalid", "EV006"),
        ("event_time_utc", "2026-12-20T10:00:00", "EV006"),
        ("produced_at_utc", "2026-12-20T10:00:00+02:00", "EV006"),
        ("is_simulated", False, "EV007"),
        ("is_simulated", 1, "EV007"),
        ("source_system", "unknown", "EV008"),
        ("source_observation_id", 0, "EV009"),
        ("source_observation_id", -1, "EV009"),
        ("source_observation_id", True, "EV009"),
        ("source_observation_id", 2147483648, "EV009"),
        ("equipment_id", "", "EV010"),
        ("equipment_id", " machine ", "EV010"),
        ("equipment_id", "x" * 101, "EV010"),
        ("product_id", "", "EV010"),
        ("product_type", "X", "EV011"),
        ("product_type", "L", "EV011"),
        ("air_temperature_k", -1, "EV012"),
        ("air_temperature_k", 0, "EV012"),
        ("air_temperature_k", float("nan"), "EV012"),
        ("process_temperature_k", float("inf"), "EV012"),
        ("process_temperature_k", "308.6", "EV012"),
        ("rotational_speed_rpm", 0, "EV013"),
        ("rotational_speed_rpm", -100, "EV013"),
        ("rotational_speed_rpm", 1500.5, "EV013"),
        ("rotational_speed_rpm", True, "EV013"),
        ("rotational_speed_rpm", 2147483648, "EV013"),
        ("torque_nm", -5, "EV014"),
        ("torque_nm", float("nan"), "EV014"),
        ("torque_nm", float("inf"), "EV014"),
        ("torque_nm", "42.8", "EV014"),
        ("tool_wear_min", -1, "EV015"),
        ("tool_wear_min", 2.5, "EV015"),
        ("tool_wear_min", False, "EV015"),
        ("machine_failure", 1, "EV016"),
        ("tool_wear_failure", "false", "EV016"),
        ("heat_dissipation_failure", None, "EV016"),
        ("power_failure", 0, "EV016"),
        ("overstrain_failure", "true", "EV016"),
        ("random_failure", 1, "EV016"),
    ],
)
def test_invalid_field_values(
    valid_event, field, value, rule
):
    valid_event[field] = value

    errors = validate_event(valid_event)

    assert any(
        error["rule_id"] == rule
        for error in errors
    )


def test_zero_torque_is_valid(valid_event):
    valid_event["torque_nm"] = 0
    assert validate_event(valid_event) == []


def test_zero_tool_wear_is_valid(valid_event):
    valid_event["tool_wear_min"] = 0
    assert validate_event(valid_event) == []


def test_multiple_errors(valid_event):
    valid_event["rotational_speed_rpm"] = -100
    valid_event["torque_nm"] = -5
    valid_event["machine_failure"] = 2

    errors = validate_event(valid_event)

    rules = {
        error["rule_id"]
        for error in errors
    }

    assert rules == {
        "EV013",
        "EV014",
        "EV016",
    }


def test_validation_does_not_modify_event(valid_event):
    original = valid_event.copy()

    validate_event(valid_event)

    assert valid_event == original
