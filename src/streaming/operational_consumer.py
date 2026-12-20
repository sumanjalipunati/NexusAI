import argparse
import json
import time

from confluent_kafka import KafkaException

from src.database.connection import create_database_engine

from src.streaming.config import (
    EQUIPMENT_TOPIC,
    CONSUMER_GROUP_ID,
)

from src.streaming.consumer import (
    create_consumer,
    decode_message,
)

from src.streaming.dlq import (
    build_dlq_record,
    create_dlq_producer,
    publish_dlq_record,
)

from src.streaming.persistence import (
    persist_event,
    validate_persistence_event,
    EventConflictError,
)


def commit_message(consumer, message):
    result = consumer.commit(
        message=message,
        asynchronous=False,
    )

    if not result:
        raise RuntimeError(
            "Kafka offset commit was not confirmed"
        )

    for partition in result:
        if partition.error is not None:
            raise KafkaException(partition.error)


def route_to_dlq(producer, message, errors):
    record = build_dlq_record(
        message,
        errors,
        CONSUMER_GROUP_ID,
    )

    return publish_dlq_record(
        producer,
        record,
    )


def process_events(limit=11, idle_timeout=20):
    if limit <= 0 or idle_timeout <= 0:
        raise ValueError(
            "Limit and idle timeout must be positive"
        )

    consumer = create_consumer(CONSUMER_GROUP_ID)
    dlq_producer = create_dlq_producer()
    engine = create_database_engine()

    stats = {
        "consumer_group": CONSUMER_GROUP_ID,
        "received": 0,
        "inserted": 0,
        "duplicates_skipped": 0,
        "invalid": 0,
        "conflicts": 0,
        "dlq_delivered": 0,
        "offsets_committed": 0,
    }

    started = time.perf_counter()
    last_message = time.monotonic()

    try:
        consumer.subscribe([EQUIPMENT_TOPIC])

        while stats["received"] < limit:

            message = consumer.poll(1.0)

            if message is None:
                if (
                    time.monotonic() - last_message
                    >= idle_timeout
                ):
                    break

                continue

            if message.error():
                raise KafkaException(message.error())

            last_message = time.monotonic()
            stats["received"] += 1

            try:
                event, errors = decode_message(message)

                if not errors:
                    validate_persistence_event(event)

                    for field in (
                        "equipment_id",
                        "product_id",
                    ):
                        event[field].encode("utf-8")

            except (ValueError, UnicodeError) as error:
                errors = [{
                    "rule_id": "EV019",
                    "field": "event",
                    "reason": str(error),
                }]

            if errors:
                route_to_dlq(
                    dlq_producer,
                    message,
                    errors,
                )

                stats["invalid"] += 1
                stats["dlq_delivered"] += 1

                commit_message(consumer, message)
                stats["offsets_committed"] += 1

                continue

            try:
                with engine.begin() as connection:
                    result = persist_event(
                        connection,
                        event,
                        message,
                    )

            except EventConflictError as error:
                route_to_dlq(
                    dlq_producer,
                    message,
                    [{
                        "rule_id": "EV020",
                        "field": "event_id",
                        "reason": str(error),
                    }],
                )

                stats["conflicts"] += 1
                stats["dlq_delivered"] += 1

            else:
                if result["status"] == "INSERTED":
                    stats["inserted"] += 1

                elif result["status"] == "DUPLICATE_SKIPPED":
                    stats["duplicates_skipped"] += 1

                else:
                    raise RuntimeError(
                        "Unexpected persistence status"
                    )

            commit_message(consumer, message)
            stats["offsets_committed"] += 1

    finally:
        consumer.close()
        engine.dispose()

    stats["duration_seconds"] = round(
        time.perf_counter() - started,
        2,
    )

    assert stats["received"] == (
        stats["inserted"]
        + stats["duplicates_skipped"]
        + stats["invalid"]
        + stats["conflicts"]
    )

    assert stats["received"] == stats["offsets_committed"]

    stats["status"] = (
        "SUCCESS"
        if stats["received"] == limit
        else "PARTIAL"
    )

    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--limit",
        type=int,
        default=11,
    )

    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=20,
    )

    args = parser.parse_args()

    print(json.dumps(
        process_events(
            limit=args.limit,
            idle_timeout=args.idle_timeout,
        ),
        indent=2,
    ))
