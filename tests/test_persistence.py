import hashlib
import json
from unittest.mock import Mock
from uuid import uuid4

import pytest

from src.streaming import persistence as module
from src.streaming.simulator import generate_events


@pytest.fixture
def event():
    return next(generate_events(limit=1))


@pytest.fixture
def message():
    message = Mock()
    message.topic.return_value = "nexusai.equipment.events.v1"
    message.partition.return_value = 2
    message.offset.return_value = 100
    return message


def stored_record(event, message):
    return {
        "event_id": event["event_id"],
        "payload_hash": module.calculate_payload_hash(event),
        "raw_payload": dict(event),
        "kafka_topic": message.topic(),
        "kafka_partition": message.partition(),
        "kafka_offset": message.offset(),
    }


def conflict_connection(records):
    connection = Mock()

    insert_result = Mock()
    insert_result.scalar_one_or_none.return_value = None

    select_result = Mock()
    select_result.mappings.return_value.all.return_value = records

    connection.execute.side_effect = [
        insert_result,
        select_result,
    ]

    return connection


def test_identical_payload_hash(event):
    first = module.calculate_payload_hash(event)
    second = module.calculate_payload_hash(dict(event))

    assert first == second
    assert len(first) == 64

    expected = hashlib.sha256(
        module.canonical_payload(event).encode("utf-8")
    ).hexdigest()

    assert first == expected


def test_modified_payload_hash(event):
    modified = dict(event)
    modified["torque_nm"] += 1

    assert module.calculate_payload_hash(event) != (
        module.calculate_payload_hash(modified)
    )


def test_canonical_serialization(event):
    reversed_event = dict(reversed(list(event.items())))

    assert module.canonical_payload(event) == (
        module.canonical_payload(reversed_event)
    )

    assert json.loads(module.canonical_payload(event)) == event


def test_valid_event_identity(event):
    module.validate_persistence_event(event)


def test_incorrect_event_identity(event):
    event["event_id"] = str(uuid4())

    with pytest.raises(ValueError, match="simulation identity"):
        module.validate_persistence_event(event)


def test_incorrect_timestamp_order(event):
    event["event_time_utc"] = "2026-12-20T12:00:01+00:00"
    event["produced_at_utc"] = "2026-12-20T12:00:00+00:00"

    with pytest.raises(ValueError, match="timestamp precedes"):
        module.validate_persistence_event(event)


@pytest.mark.parametrize(
    "field,value",
    [
        ("torque_nm", -1),
        ("rotational_speed_rpm", 0),
        ("air_temperature_k", -100),
        ("machine_failure", 1),
    ],
)
def test_invalid_measurement(event, field, value):
    event[field] = value

    with pytest.raises(ValueError, match="Invalid streaming event"):
        module.validate_persistence_event(event)


def test_insert_new_event(event, message):
    connection = Mock()

    connection.execute.return_value.scalar_one_or_none.return_value = (
        event["event_id"]
    )

    result = module.persist_event(connection, event, message)

    assert result["status"] == "INSERTED"
    assert result["event_id"] == event["event_id"]

    connection.execute.assert_called_once()

    statement, parameters = connection.execute.call_args.args

    assert "ON CONFLICT DO NOTHING" in str(statement)
    assert parameters["kafka_partition"] == 2
    assert parameters["kafka_offset"] == 100
    assert parameters["payload_hash"] == (
        module.calculate_payload_hash(event)
    )
    assert json.loads(parameters["raw_payload"]) == event


def test_identical_duplicate(event, message):
    connection = conflict_connection([
        stored_record(event, message)
    ])

    result = module.persist_event(connection, event, message)

    assert result["status"] == "DUPLICATE_SKIPPED"
    assert result["event_id"] == event["event_id"]
    assert connection.execute.call_count == 2


def test_conflicting_payload(event, message):
    original = stored_record(event, message)

    modified = dict(event)
    modified["torque_nm"] += 1

    connection = conflict_connection([original])

    with pytest.raises(module.EventConflictError):
        module.persist_event(connection, modified, message)


def test_conflicting_event_identity(event, message):
    original = stored_record(event, message)
    original["event_id"] = str(uuid4())

    connection = conflict_connection([original])

    with pytest.raises(module.EventConflictError):
        module.persist_event(connection, event, message)


def test_multiple_conflicting_records(event, message):
    first = stored_record(event, message)
    second = dict(first)
    second["event_id"] = str(uuid4())

    connection = conflict_connection([first, second])

    with pytest.raises(
        module.EventConflictError,
        match="Conflicting streaming event identities",
    ):
        module.persist_event(connection, event, message)


def test_conflict_without_matching_record(event, message):
    connection = conflict_connection([])

    with pytest.raises(module.EventConflictError):
        module.persist_event(connection, event, message)


def test_matching_hash_but_different_payload(event, message):
    original = stored_record(event, message)
    original["raw_payload"]["torque_nm"] += 1

    connection = conflict_connection([original])

    with pytest.raises(module.EventConflictError):
        module.persist_event(connection, event, message)


def test_database_exception_propagated(event, message):
    connection = Mock()
    connection.execute.side_effect = RuntimeError(
        "Simulated database failure"
    )

    with pytest.raises(RuntimeError, match="database failure"):
        module.persist_event(connection, event, message)


def test_invalid_event_never_reaches_database(event, message):
    event["torque_nm"] = -10
    connection = Mock()

    with pytest.raises(ValueError):
        module.persist_event(connection, event, message)

    connection.execute.assert_not_called()
