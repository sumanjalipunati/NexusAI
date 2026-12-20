import base64
from uuid import UUID

import pytest

from src.streaming.dlq import (
    encode_bytes,
    build_dlq_record,
    publish_dlq_record,
)


class FakeMessage:

    def __init__(self, value=b"invalid", key=b"equipment"):
        self._value = value
        self._key = key

    def topic(self):
        return "nexusai.equipment.events.v1"

    def partition(self):
        return 2

    def offset(self):
        return 0

    def key(self):
        return self._key

    def value(self):
        return self._value


ERRORS = [{
    "rule_id": "EV017",
    "field": "payload",
    "reason": "Invalid payload",
}]


@pytest.mark.parametrize("value", [
    b"hello",
    b"",
    b"\xff\xfe",
    b'{"test":123}',
    bytes(range(256)),
])
def test_byte_recovery(value):
    encoded = encode_bytes(value)

    assert base64.b64decode(
        encoded,
        validate=True,
    ) == value


def test_null_bytes():
    assert encode_bytes(None) is None


def test_dlq_metadata():
    record = build_dlq_record(
        FakeMessage(),
        ERRORS,
        "test-group",
    )

    assert record["original_partition"] == 2
    assert record["original_offset"] == 0
    assert record["original_topic"] == (
        "nexusai.equipment.events.v1"
    )
    assert record["consumer_group"] == "test-group"
    assert record["dlq_schema_version"] == 1
    assert record["validation_errors"] == ERRORS
    assert str(UUID(record["dlq_id"])) == record["dlq_id"]


def test_deterministic_dlq_id():
    first = build_dlq_record(
        FakeMessage(), ERRORS, "test-group"
    )

    second = build_dlq_record(
        FakeMessage(), ERRORS, "test-group"
    )

    assert first["dlq_id"] == second["dlq_id"]


def test_different_consumer_groups():
    first = build_dlq_record(
        FakeMessage(), ERRORS, "group-a"
    )

    second = build_dlq_record(
        FakeMessage(), ERRORS, "group-b"
    )

    assert first["dlq_id"] != second["dlq_id"]


def test_missing_validation_errors():
    with pytest.raises(ValueError):
        build_dlq_record(
            FakeMessage(), [], "test-group"
        )


def test_null_original_key():
    record = build_dlq_record(
        FakeMessage(key=None),
        ERRORS,
        "test-group",
    )

    assert record["original_key_base64"] is None


def test_binary_payload_preserved():
    original = b"\xff\x00\xfe"

    record = build_dlq_record(
        FakeMessage(value=original),
        ERRORS,
        "test-group",
    )

    assert base64.b64decode(
        record["original_payload_base64"]
    ) == original


class FakeProducer:

    def __init__(self, mode):
        self.mode = mode

    def produce(self, **kwargs):
        self.callback = kwargs["on_delivery"]

    def flush(self, timeout):
        if self.mode == "pending":
            return 1

        if self.mode == "failed":
            self.callback("Delivery failed", None)

        elif self.mode == "success":
            self.callback(None, FakeMessage())

        return 0


def test_successful_delivery():
    record = build_dlq_record(
        FakeMessage(), ERRORS, "test-group"
    )

    result = publish_dlq_record(
        FakeProducer("success"),
        record,
    )

    assert result["confirmed"] is True
    assert result["error"] is None


@pytest.mark.parametrize("mode", [
    "pending",
    "failed",
    "unconfirmed",
])
def test_unsuccessful_delivery(mode):
    record = build_dlq_record(
        FakeMessage(), ERRORS, "test-group"
    )

    with pytest.raises(RuntimeError):
        publish_dlq_record(
            FakeProducer(mode),
            record,
        )
