import json
from unittest.mock import Mock, patch

import pytest

from src.streaming import producer as module
from src.streaming.simulator import generate_events


@pytest.fixture
def event():
    return next(generate_events(limit=1))


def mock_message():
    message = Mock()
    message.partition.return_value = 2
    message.topic.return_value = module.EQUIPMENT_TOPIC
    message.offset.return_value = 0
    return message


def successful_delivery(**kwargs):
    kwargs["on_delivery"](None, mock_message())


def test_producer_configuration():
    with patch.object(module, "Producer") as constructor:
        module.create_producer()

    config = constructor.call_args.args[0]

    assert config["acks"] == "all"
    assert config["enable.idempotence"] is True
    assert config["compression.type"] == "lz4"
    assert config["delivery.timeout.ms"] == 30000
    assert config["bootstrap.servers"] == (
        module.KAFKA_BOOTSTRAP_SERVERS
    )


def test_valid_serialization(event):
    payload = module.serialize_event(event)

    assert isinstance(payload, bytes)
    assert json.loads(payload.decode("utf-8")) == event


def test_deterministic_serialization(event):
    reversed_event = dict(reversed(list(event.items())))

    assert module.serialize_event(event) == (
        module.serialize_event(reversed_event)
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("rotational_speed_rpm", -1),
        ("torque_nm", -5),
        ("machine_failure", 2),
        ("schema_version", 99),
        ("event_id", "invalid"),
    ],
)
def test_invalid_event_rejected(event, field, value):
    event[field] = value

    with pytest.raises(ValueError, match="invalid event"):
        module.serialize_event(event)


@pytest.mark.parametrize(
    "rate",
    [-1, float("nan"), float("inf"), True, "10", None],
)
def test_invalid_rate(rate):
    with patch.object(module, "create_producer") as factory:
        with pytest.raises(ValueError, match="Rate"):
            module.publish_events(rate=rate)

        factory.assert_not_called()


def test_successful_delivery(event):
    producer = Mock()
    producer.produce.side_effect = successful_delivery
    producer.flush.return_value = 0

    with patch.object(
        module, "create_producer", return_value=producer
    ), patch.object(
        module, "generate_events", return_value=iter([event])
    ):
        result = module.publish_events(limit=1, rate=0)

    assert result["submitted"] == 1
    assert result["delivered"] == 1
    assert result["failed"] == 0
    assert result["partitions"] == {2: 1}
    assert result["status"] == "SUCCESS"
    assert result["simulation_run_id"] == event["simulation_run_id"]

    producer.flush.assert_called_once_with(35)


def test_equipment_partition_key(event):
    producer = Mock()
    producer.produce.side_effect = successful_delivery
    producer.flush.return_value = 0

    with patch.object(
        module, "create_producer", return_value=producer
    ), patch.object(
        module, "generate_events", return_value=iter([event])
    ):
        module.publish_events(limit=1, rate=0)

    arguments = producer.produce.call_args.kwargs

    assert arguments["topic"] == module.EQUIPMENT_TOPIC
    assert arguments["key"] == event["equipment_id"].encode("utf-8")
    assert json.loads(arguments["value"]) == event


def test_delivery_failure(event):
    producer = Mock()
    producer.flush.return_value = 0

    def failed_delivery(**kwargs):
        kwargs["on_delivery"]("Simulated delivery failure", None)

    producer.produce.side_effect = failed_delivery

    with patch.object(
        module, "create_producer", return_value=producer
    ), patch.object(
        module, "generate_events", return_value=iter([event])
    ):
        with pytest.raises(RuntimeError, match="delivery failure"):
            module.publish_events(limit=1, rate=0)

    producer.flush.assert_called_once_with(35)


def test_pending_messages_after_flush(event):
    producer = Mock()
    producer.flush.return_value = 1

    with patch.object(
        module, "create_producer", return_value=producer
    ), patch.object(
        module, "generate_events", return_value=iter([event])
    ):
        with pytest.raises(RuntimeError, match="reconciliation"):
            module.publish_events(limit=1, rate=0)


def test_missing_delivery_acknowledgment(event):
    producer = Mock()
    producer.flush.return_value = 0

    with patch.object(
        module, "create_producer", return_value=producer
    ), patch.object(
        module, "generate_events", return_value=iter([event])
    ):
        with pytest.raises(RuntimeError, match="reconciliation"):
            module.publish_events(limit=1, rate=0)


def test_temporarily_full_queue(event):
    producer = Mock()
    producer.flush.return_value = 0
    attempts = []

    def produce(**kwargs):
        attempts.append(kwargs)

        if len(attempts) == 1:
            raise BufferError("Queue full")

        successful_delivery(**kwargs)

    producer.produce.side_effect = produce

    with patch.object(
        module, "create_producer", return_value=producer
    ), patch.object(
        module, "generate_events", return_value=iter([event])
    ):
        result = module.publish_events(limit=1, rate=0)

    assert len(attempts) == 2
    assert attempts[0]["value"] == attempts[1]["value"]
    assert attempts[0]["key"] == attempts[1]["key"]
    assert result["submitted"] == 1
    assert result["delivered"] == 1

    producer.poll.assert_any_call(0.1)


def test_permanently_full_queue(event):
    producer = Mock()
    producer.flush.return_value = 0
    producer.produce.side_effect = BufferError("Queue full")

    with patch.object(
        module, "create_producer", return_value=producer
    ), patch.object(
        module, "generate_events", return_value=iter([event])
    ), patch.object(
        module.time, "monotonic", side_effect=[0, 31]
    ):
        with pytest.raises(TimeoutError, match="queue remained full"):
            module.publish_events(limit=1, rate=0)

    producer.flush.assert_called_once_with(35)
