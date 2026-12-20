import argparse
import json
import logging
import math
import time
from pathlib import Path

from confluent_kafka import Producer

from src.streaming.config import (
    DEFAULT_SOURCE_FILE,
    EQUIPMENT_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
)
from src.streaming.event_schema import validate_event
from src.streaming.simulator import generate_events


LOGGER = logging.getLogger(__name__)


def create_producer():
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "nexusai-equipment-producer",
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 5,
        "delivery.timeout.ms": 30000,
    })


def serialize_event(event):
    errors = validate_event(event)

    if errors:
        raise ValueError(
            f"Cannot publish invalid event: {errors}"
        )

    return json.dumps(
        event,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def publish_events(
    file_path=DEFAULT_SOURCE_FILE,
    limit=None,
    rate=10.0,
):
    if (
        type(rate) not in (int, float)
        or not math.isfinite(rate)
        or rate < 0
    ):
        raise ValueError(
            "Rate must be finite and nonnegative"
        )

    producer = create_producer()

    stats = {
        "submitted": 0,
        "delivered": 0,
        "failed": 0,
        "simulation_run_id": None,
        "partitions": {},
    }

    started = time.perf_counter()

    def delivery_report(error, message):
        if error is not None:
            stats["failed"] += 1

            LOGGER.error(
                "Delivery failed: %s",
                error,
            )
            return

        stats["delivered"] += 1

        partition = message.partition()

        stats["partitions"][partition] = (
            stats["partitions"].get(partition, 0) + 1
        )

        LOGGER.debug(
            "Delivered topic=%s partition=%s offset=%s",
            message.topic(),
            partition,
            message.offset(),
        )

    try:
        for event in generate_events(
            file_path=file_path,
            limit=limit,
        ):
            stats["simulation_run_id"] = (
                event["simulation_run_id"]
            )

            payload = serialize_event(event)

            key = event["equipment_id"].encode("utf-8")

            deadline = time.monotonic() + 30

            while True:
                try:
                    producer.produce(
                        topic=EQUIPMENT_TOPIC,
                        key=key,
                        value=payload,
                        on_delivery=delivery_report,
                    )

                    stats["submitted"] += 1
                    break

                except BufferError:
                    producer.poll(0.1)

                    if time.monotonic() >= deadline:
                        raise TimeoutError(
                            "Producer queue remained full"
                        )

            producer.poll(0)

            if stats["failed"]:
                raise RuntimeError(
                    "Kafka delivery failure detected"
                )

            if rate > 0:
                time.sleep(1.0 / rate)

    finally:
        remaining = producer.flush(35)

        LOGGER.info(
            "Submitted=%s Delivered=%s Failed=%s Pending=%s",
            stats["submitted"],
            stats["delivered"],
            stats["failed"],
            remaining,
        )

    if (
        remaining != 0
        or stats["failed"] != 0
        or stats["submitted"] != stats["delivered"]
    ):
        raise RuntimeError(
            f"Delivery reconciliation failed: {stats}"
        )

    duration = time.perf_counter() - started

    stats["duration_seconds"] = round(duration, 2)

    stats["throughput_events_per_second"] = round(
        stats["delivered"] / duration,
        2,
    ) if duration > 0 else 0

    stats["status"] = "SUCCESS"

    return stats


def main():
    parser = argparse.ArgumentParser(
        description="NexusAI equipment event producer"
    )

    parser.add_argument(
        "--file",
        type=Path,
        default=DEFAULT_SOURCE_FILE,
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=10.0,
        help="Events per second; 0 disables throttling",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    summary = publish_events(
        file_path=args.file,
        limit=args.limit,
        rate=args.rate,
    )

    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
