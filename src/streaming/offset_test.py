import argparse
import json
import time

from confluent_kafka import KafkaException

from src.streaming.config import EQUIPMENT_TOPIC
from src.streaming.consumer import create_consumer


TEST_GROUP_ID = "nexusai-offset-test-v1"


def run_offset_test(limit):
    if limit < 1:
        raise ValueError("Limit must be positive")

    consumer = create_consumer(TEST_GROUP_ID)

    processed = 0
    committed = 0
    positions = []

    last_message = time.monotonic()

    try:
        consumer.subscribe([EQUIPMENT_TOPIC])

        while processed < limit:
            message = consumer.poll(1.0)

            if message is None:
                if time.monotonic() - last_message >= 20:
                    break

                continue

            if message.error():
                raise KafkaException(message.error())

            last_message = time.monotonic()

            position = {
                "partition": message.partition(),
                "message_offset": message.offset(),
                "next_offset": message.offset() + 1,
            }

            processed += 1

            result = consumer.commit(
                message=message,
                asynchronous=False,
            )

            if not result:
                raise RuntimeError("No commit result returned")

            for partition in result:
                if partition.error is not None:
                    raise KafkaException(partition.error)

            committed += 1

            positions.append(position)

            print(json.dumps(position))

    finally:
        consumer.close()

    return {
        "group_id": TEST_GROUP_ID,
        "processed": processed,
        "committed": committed,
        "positions": positions,
        "status": (
            "SUCCESS"
            if processed == limit and committed == limit
            else "PARTIAL"
        ),
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--limit",
        type=int,
        default=5,
    )

    args = parser.parse_args()

    print(json.dumps(
        run_offset_test(args.limit),
        indent=2,
    ))


if __name__ == "__main__":
    main()
