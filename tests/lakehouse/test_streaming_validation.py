import json
from uuid import UUID, uuid4, uuid5

import pytest

from src.streaming.event_schema import EVENT_TYPE, SCHEMA_VERSION

from src.lakehouse.streaming_validation import validate_message
from src.lakehouse.outcome_rules import classify_outcome
from src.streaming.persistence import (
    canonical_payload,
    calculate_payload_hash,
)


@pytest.fixture(scope="module")
def event():
    run_id = "12345678-1234-4234-8234-123456789abc"

    return {
        "event_id": str(uuid5(UUID(run_id), "1")),
        "event_type": EVENT_TYPE,
        "schema_version": SCHEMA_VERSION,
        "event_time_utc": "2026-01-01T10:00:00+00:00",
        "produced_at_utc": "2026-01-01T10:00:01+00:00",
        "simulation_run_id": run_id,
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


def encode(event):
    return (
        event["equipment_id"].encode(),
        json.dumps(event).encode(),
    )


def test_valid_message(event):
    result, errors = validate_message(*encode(event))
    assert result == event
    assert errors == []


@pytest.mark.parametrize("payload", [
    b"invalid json",
    b"\xff\xfe",
    b'{"a":1,"a":2}',
    b'{"value":NaN}',
    b"[" * 10000 + b"]" * 10000,
])
def test_invalid_payload(payload):
    result, errors = validate_message(b"equipment", payload)
    assert result is None
    assert errors[0]["rule_id"] == "EV017"


@pytest.mark.parametrize("field,value,rule", [
    ("rotational_speed_rpm", -100, "EV013"),
    ("rotational_speed_rpm", 2147483648, "EV013"),
    ("source_observation_id", 2147483648, "EV009"),
    ("tool_wear_min", 2147483648, "EV015"),
    ("torque_nm", 1e308, "EV022"),
    ("event_id", str(uuid4()), "EV019"),
    ("machine_failure", 1, "EV016"),
])
def test_invalid_fields(event, field, value, rule):
    modified = {**event, field: value}
    result, errors = validate_message(*encode(modified))

    assert result is None
    assert rule in {error["rule_id"] for error in errors}


def test_wrong_kafka_key(event):
    _, payload = encode(event)
    result, errors = validate_message(b"wrong-key", payload)
    assert result is None
    assert errors[0]["rule_id"] == "EV018"


def test_new_event(event):
    result = classify_outcome(*encode(event), {})
    assert result["processing_status"] == "ACCEPTED"


def test_invalid_outcome():
    result = classify_outcome(b"key", b"invalid", {})
    assert result["processing_status"] == "INVALID"


def test_payload_hash_consistency(event):
    reordered = dict(reversed(list(event.items())))
    assert canonical_payload(event) == canonical_payload(reordered)
    assert calculate_payload_hash(event) == calculate_payload_hash(reordered)


def test_payload_hash_detects_change(event):
    modified = {**event, "torque_nm": event["torque_nm"] + 5}
    assert calculate_payload_hash(event) != calculate_payload_hash(modified)
