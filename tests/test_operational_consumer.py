from contextlib import contextmanager
from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaException, KafkaError

from src.streaming import operational_consumer as module
from src.streaming.simulator import generate_events


@pytest.fixture
def environment(monkeypatch):
    event = next(generate_events(limit=1))

    consumer = Mock()
    producer = Mock()
    engine = Mock()
    connection = Mock()
    message = Mock()

    message.error.return_value = None
    consumer.poll.return_value = message

    actions = []

    @contextmanager
    def transaction():
        actions.append("transaction_started")

        try:
            yield connection
        except Exception:
            actions.append("transaction_rolled_back")
            raise
        else:
            actions.append("database_committed")

    engine.begin.side_effect = transaction

    def persist(*args):
        actions.append("event_persisted")

        return {
            "status": "INSERTED",
            "event_id": event["event_id"],
        }

    def commit(*args, **kwargs):
        actions.append("offset_committed")

    def dlq(*args, **kwargs):
        actions.append("dlq_delivered")

    persistence = Mock(side_effect=persist)
    commitment = Mock(side_effect=commit)
    dead_letter = Mock(side_effect=dlq)

    decoder = Mock(return_value=(event, []))

    monkeypatch.setattr(
        module, "create_consumer", Mock(return_value=consumer)
    )

    monkeypatch.setattr(
        module, "create_dlq_producer", Mock(return_value=producer)
    )

    monkeypatch.setattr(
        module, "create_database_engine", Mock(return_value=engine)
    )

    monkeypatch.setattr(module, "decode_message", decoder)
    monkeypatch.setattr(module, "persist_event", persistence)
    monkeypatch.setattr(module, "commit_message", commitment)
    monkeypatch.setattr(module, "route_to_dlq", dead_letter)

    return {
        "event": event,
        "consumer": consumer,
        "producer": producer,
        "engine": engine,
        "connection": connection,
        "message": message,
        "actions": actions,
        "persist": persistence,
        "commit": commitment,
        "dlq": dead_letter,
        "decoder": decoder,
    }


def test_valid_event(environment):
    result = module.process_events(limit=1)

    assert result["received"] == 1
    assert result["inserted"] == 1
    assert result["offsets_committed"] == 1
    assert result["status"] == "SUCCESS"

    assert environment["actions"] == [
        "transaction_started",
        "event_persisted",
        "database_committed",
        "offset_committed",
    ]


def test_duplicate_event(environment):
    environment["persist"].side_effect = None
    environment["persist"].return_value = {
        "status": "DUPLICATE_SKIPPED"
    }

    result = module.process_events(limit=1)

    assert result["inserted"] == 0
    assert result["duplicates_skipped"] == 1
    assert result["offsets_committed"] == 1

    assert environment["actions"] == [
        "transaction_started",
        "database_committed",
        "offset_committed",
    ]


def test_invalid_event(environment):
    environment["decoder"].return_value = (
        None,
        [{"rule_id": "EV017", "reason": "Invalid JSON"}],
    )

    result = module.process_events(limit=1)

    assert result["invalid"] == 1
    assert result["dlq_delivered"] == 1
    assert result["offsets_committed"] == 1

    assert environment["actions"] == [
        "dlq_delivered",
        "offset_committed",
    ]

    environment["persist"].assert_not_called()
    environment["engine"].begin.assert_not_called()


def test_conflicting_event(environment):
    environment["persist"].side_effect = (
        module.EventConflictError("Conflicting payload")
    )

    result = module.process_events(limit=1)

    assert result["conflicts"] == 1
    assert result["dlq_delivered"] == 1
    assert result["offsets_committed"] == 1

    assert environment["actions"] == [
        "transaction_started",
        "transaction_rolled_back",
        "dlq_delivered",
        "offset_committed",
    ]

    errors = environment["dlq"].call_args.args[2]

    assert errors[0]["rule_id"] == "EV020"


def test_database_failure(environment):
    environment["persist"].side_effect = RuntimeError(
        "Database unavailable"
    )

    with pytest.raises(RuntimeError, match="Database unavailable"):
        module.process_events(limit=1)

    environment["commit"].assert_not_called()
    environment["dlq"].assert_not_called()

    environment["consumer"].close.assert_called_once()
    environment["engine"].dispose.assert_called_once()


def test_database_commit_failure(environment):

    @contextmanager
    def failed_transaction():
        yield environment["connection"]
        raise RuntimeError("Database commit failed")

    environment["engine"].begin.side_effect = failed_transaction

    with pytest.raises(RuntimeError, match="Database commit failed"):
        module.process_events(limit=1)

    environment["persist"].assert_called_once()
    environment["commit"].assert_not_called()


def test_dlq_delivery_failure(environment):
    environment["decoder"].return_value = (
        None,
        [{"rule_id": "EV017", "reason": "Invalid JSON"}],
    )

    environment["dlq"].side_effect = RuntimeError(
        "DLQ delivery failed"
    )

    with pytest.raises(RuntimeError, match="DLQ delivery failed"):
        module.process_events(limit=1)

    environment["commit"].assert_not_called()
    environment["persist"].assert_not_called()


def test_conflict_dlq_failure(environment):
    environment["persist"].side_effect = (
        module.EventConflictError("Conflicting event")
    )

    environment["dlq"].side_effect = RuntimeError(
        "DLQ unavailable"
    )

    with pytest.raises(RuntimeError, match="DLQ unavailable"):
        module.process_events(limit=1)

    environment["commit"].assert_not_called()


def test_offset_commit_failure(environment):
    environment["commit"].side_effect = RuntimeError(
        "Offset commit failed"
    )

    with pytest.raises(RuntimeError, match="Offset commit failed"):
        module.process_events(limit=1)

    assert "database_committed" in environment["actions"]

    environment["consumer"].close.assert_called_once()
    environment["engine"].dispose.assert_called_once()


def test_invalid_event_identity(environment):
    environment["event"]["event_id"] = (
        "00000000-0000-0000-0000-000000000000"
    )

    result = module.process_events(limit=1)

    assert result["invalid"] == 1
    assert result["dlq_delivered"] == 1
    assert result["offsets_committed"] == 1

    errors = environment["dlq"].call_args.args[2]

    assert errors[0]["rule_id"] == "EV019"

    environment["persist"].assert_not_called()


def test_unexpected_persistence_status(environment):
    environment["persist"].side_effect = None
    environment["persist"].return_value = {
        "status": "UNKNOWN"
    }

    with pytest.raises(RuntimeError, match="Unexpected persistence"):
        module.process_events(limit=1)

    environment["commit"].assert_not_called()


def test_idle_timeout(environment, monkeypatch):
    environment["consumer"].poll.return_value = None

    monkeypatch.setattr(
        module.time,
        "monotonic",
        Mock(side_effect=[0, 30]),
    )

    result = module.process_events(limit=1, idle_timeout=20)

    assert result["status"] == "PARTIAL"
    assert result["received"] == 0
    assert result["offsets_committed"] == 0

    environment["commit"].assert_not_called()


@pytest.mark.parametrize(
    "limit,idle_timeout",
    [
        (0, 20),
        (-1, 20),
        (1, 0),
        (1, -1),
    ],
)
def test_invalid_configuration(limit, idle_timeout):
    with pytest.raises(ValueError, match="must be positive"):
        module.process_events(
            limit=limit,
            idle_timeout=idle_timeout,
        )


def test_successful_resource_cleanup(environment):
    module.process_events(limit=1)

    environment["consumer"].close.assert_called_once()
    environment["engine"].dispose.assert_called_once()


def test_kafka_poll_error(environment):
    environment["message"].error.return_value = KafkaError(
        KafkaError._TRANSPORT
    )

    with pytest.raises(KafkaException):
        module.process_events(limit=1)

    environment["commit"].assert_not_called()
    environment["persist"].assert_not_called()

    environment["consumer"].close.assert_called_once()
    environment["engine"].dispose.assert_called_once()


def test_commit_message_success():
    consumer = Mock()
    message = Mock()
    partition = Mock()

    partition.error = None
    consumer.commit.return_value = [partition]

    module.commit_message(consumer, message)

    consumer.commit.assert_called_once_with(
        message=message,
        asynchronous=False,
    )


@pytest.mark.parametrize("confirmation", [None, []])
def test_commit_without_confirmation(confirmation):
    consumer = Mock()
    consumer.commit.return_value = confirmation

    with pytest.raises(RuntimeError, match="not confirmed"):
        module.commit_message(consumer, Mock())


def test_commit_partition_error():
    consumer = Mock()
    partition = Mock()

    partition.error = KafkaError(KafkaError._TRANSPORT)

    consumer.commit.return_value = [partition]

    with pytest.raises(KafkaException):
        module.commit_message(consumer, Mock())
