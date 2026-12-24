from datetime import datetime, timezone

import pytest

from src.lakehouse.source_positions import (
    validate_positions,
    select_unprocessed_messages,
    validate_historical_completeness,
)


@pytest.fixture
def make_records(delta_spark):
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def build(offsets, payload=b"event", partition=0):
        rows = [
            (
                "test.events", partition, offset,
                b"equipment", payload,
                timestamp, 0, timestamp,
            )
            for offset in offsets
        ]

        return delta_spark.createDataFrame(
            rows,
            """
            kafka_topic STRING,
            kafka_partition INT,
            kafka_offset LONG,
            kafka_key BINARY,
            kafka_value BINARY,
            kafka_timestamp TIMESTAMP,
            kafka_timestamp_type INT,
            bronze_ingested_at_utc TIMESTAMP
            """,
        )

    return build


def test_new_positions(make_records):
    incoming = make_records([0, 1, 2])
    history = make_records([])

    assert select_unprocessed_messages(
        incoming, history
    ).count() == 3


def test_complete_replay(make_records):
    records = make_records([0, 1, 2])

    assert select_unprocessed_messages(
        records, records
    ).count() == 0


def test_partial_replay(make_records):
    incoming = make_records([0, 1, 2])
    history = make_records([0, 1])

    pending = select_unprocessed_messages(
        incoming, history
    )

    assert [r.kafka_offset for r in pending.collect()] == [2]


def test_modified_payload(make_records):
    incoming = make_records([0], payload=b"modified")
    history = make_records([0])

    with pytest.raises(ValueError, match="conflicting source data"):
        select_unprocessed_messages(incoming, history)


def test_missing_history(make_records):
    incoming = make_records([0])
    history = make_records([0, 1])

    with pytest.raises(ValueError, match="missing from Bronze"):
        validate_historical_completeness(incoming, history)


def test_complete_history(make_records):
    validate_historical_completeness(
        make_records([0, 1, 2]),
        make_records([0, 1]),
    )


@pytest.mark.parametrize("offsets,partition", [
    ([0, 0], 0),
    ([-1], 0),
    ([0], None),
])
def test_invalid_positions(make_records, offsets, partition):
    with pytest.raises(ValueError):
        validate_positions(
            make_records(offsets, partition=partition)
        )
