import argparse
import json
import time
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException

from src.streaming.config import (
    EQUIPMENT_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
)
from src.streaming.event_schema import validate_event


def create_consumer(group_id):
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "session.timeout.ms": 45000,
        "max.poll.interval.ms": 300000,
    })


def reject_duplicate_keys(pairs):
    result = {}

    for key, value in pairs:
        if key in result:
            raise ValueError(
                f"Duplicate JSON key: {key}"
            )

        result[key] = value

    return result


def reject_json_constant(value):
    raise ValueError(
        f"Unsupported JSON constant: {value}"
    )


def decode_message(message):
    try:
        if message.value() is None:
            raise ValueError("Empty message payload")

        event = json.loads(
            message.value().decode("utf-8"),
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_json_constant,
        )

    except (UnicodeError, ValueError, RecursionError) as error:
        return None, [{
            "rule_id": "EV017",
            "field": "payload",
            "reason": str(error),
        }]

    errors = validate_event(event)

    if not errors:
        expected_key = event["equipment_id"].encode("utf-8")

        if message.key() != expected_key:
            errors.append({
                "rule_id": "EV018",
                "field": "message_key",
                "reason": "Message key does not match equipment ID",
            })

    return event, errors


def inspect_events(limit=11, idle_timeout=20):
    if limit < 1 or idle_timeout <= 0:
        raise ValueError(
            "Limit and idle timeout must be positive"
        )

    group_id = f"nexusai-inspection-{uuid4()}"

    consumer = create_consumer(group_id)

    stats = {
        "group_id": group_id,
        "received": 0,
        "valid": 0,
        "invalid": 0,
        "offsets_committed": 0,
        "partitions": {},
    }

    started = time.monotonic()
    last_message = started

    try:
        consumer.subscribe([EQUIPMENT_TOPIC])

        while stats["received"] < limit:
            message = consumer.poll(1.0)

            if message is None:
                if time.monotonic() - last_message >= idle_timeout:
                    break

                continue

            if message.error():
                raise KafkaException(message.error())

            last_message = time.monotonic()

            stats["received"] += 1

            partition = message.partition()

            stats["partitions"][partition] = (
                stats["partitions"].get(partition, 0) + 1
            )

            event, errors = decode_message(message)

            if errors:
                stats["invalid"] += 1

                print(json.dumps({
                    "status": "INVALID",
                    "partition": partition,
                    "offset": message.offset(),
                    "errors": errors,
                }))

            else:
                stats["valid"] += 1

                print(json.dumps({
                    "status": "VALID",
                    "partition": partition,
                    "offset": message.offset(),
                    "event_id": event["event_id"],
                    "equipment_id": event["equipment_id"],
                    "source_observation_id":
                        event["source_observation_id"],
                }))

    finally:
        consumer.close()

    stats["duration_seconds"] = round(
        time.monotonic() - started, 2
    )

    stats["status"] = (
        "SUCCESS"
        if stats["received"] == limit
        else "PARTIAL"
    )

    return stats


def main():
    parser = argparse.ArgumentParser(
        description="NexusAI read-only Kafka consumer"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=11,
    )

    args = parser.parse_args()

    summary = inspect_events(limit=args.limit)

    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
