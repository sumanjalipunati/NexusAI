import json

import pytest

from src.streaming.consumer import decode_message
from src.streaming.simulator import generate_events


class FakeMessage:

    def __init__(self, value, key=None):
        self._value = value
        self._key = key

    def value(self):
        return self._value

    def key(self):
        return self._key


@pytest.fixture
def valid_event():
    return next(generate_events(limit=1))


def make_message(event, key=None):
    if key is None:
        key = event["equipment_id"].encode("utf-8")

    return FakeMessage(
        json.dumps(event).encode("utf-8"),
        key,
    )


def test_valid_message(valid_event):
    event, errors = decode_message(
        make_message(valid_event)
    )

    assert event == valid_event
    assert errors == []


@pytest.mark.parametrize(
    "payload",
    [
        None,
        b"",
        b"invalid json",
        b'{"event_id":',
        b"\xff\xfe",
        b'{"value": NaN}',
        b'{"value": Infinity}',
        b'{"value": -Infinity}',
        b'{"event_id": "a", "event_id": "b"}',
        b'{"nested": {"x": 1, "x": 2}}',
    ],
)
def test_invalid_payload(payload):
    event, errors = decode_message(
        FakeMessage(payload)
    )

    assert event is None
    assert errors[0]["rule_id"] == "EV017"


@pytest.mark.parametrize(
    "payload",
    [
        b"null",
        b"[]",
        b"123",
        b'"text"',
        b"true",
    ],
)
def test_invalid_json_object(payload):
    _, errors = decode_message(
        FakeMessage(payload)
    )

    assert errors[0]["rule_id"] == "EV001"


def test_missing_required_field(valid_event):
    message = make_message(valid_event)

    event = json.loads(message.value())
    del event["torque_nm"]

    _, errors = decode_message(
        make_message(event)
    )

    assert any(
        error["rule_id"] == "EV002"
        and error["field"] == "torque_nm"
        for error in errors
    )


def test_incorrect_message_key(valid_event):
    _, errors = decode_message(
        make_message(
            valid_event,
            key=b"WRONG-EQUIPMENT",
        )
    )

    assert errors[0]["rule_id"] == "EV018"


def test_missing_message_key(valid_event):
    message = FakeMessage(
        json.dumps(valid_event).encode("utf-8"),
        None,
    )

    _, errors = decode_message(message)

    assert errors[0]["rule_id"] == "EV018"


def test_invalid_measurement(valid_event):
    valid_event["torque_nm"] = -5

    _, errors = decode_message(
        make_message(valid_event)
    )

    assert any(
        error["rule_id"] == "EV014"
        for error in errors
    )


def test_infrastructure_message():
    message = FakeMessage(
        b'{"event_type":"infrastructure_test",'
        b'"message":"NexusAI Kafka producer test"}'
    )

    _, errors = decode_message(message)

    assert len(errors) == 23

    assert {
        error["rule_id"]
        for error in errors
    } == {"EV002", "EV003"}
