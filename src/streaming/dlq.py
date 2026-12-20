import base64
import json
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

from confluent_kafka import Producer

from src.streaming.config import (
    DLQ_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
)


def encode_bytes(value):
    if value is None:
        return None

    return base64.b64encode(value).decode("ascii")


def build_dlq_record(message, errors, consumer_group):
    if not errors:
        raise ValueError(
            "DLQ record requires validation errors"
        )

    identity = json.dumps([
        consumer_group,
        message.topic(),
        message.partition(),
        message.offset(),
    ], separators=(",", ":"))

    return {
        "dlq_id": str(uuid5(NAMESPACE_URL, identity)),
        "dlq_schema_version": 1,
        "rejected_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "original_topic": message.topic(),
        "original_partition": message.partition(),
        "original_offset": message.offset(),
        "original_key_base64": encode_bytes(
            message.key()
        ),
        "original_payload_base64": encode_bytes(
            message.value()
        ),
        "consumer_group": consumer_group,
        "validation_errors": errors,
    }


def create_dlq_producer():
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "nexusai-dlq-producer",
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
    })


def publish_dlq_record(producer, record):
    delivery = {
        "confirmed": False,
        "error": None,
        "partition": None,
        "offset": None,
    }

    def delivery_report(error, message):
        if error is not None:
            delivery["error"] = str(error)
        else:
            delivery["confirmed"] = True
            delivery["partition"] = message.partition()
            delivery["offset"] = message.offset()

    payload = json.dumps(
        record,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")

    producer.produce(
        topic=DLQ_TOPIC,
        key=record["dlq_id"].encode("utf-8"),
        value=payload,
        on_delivery=delivery_report,
    )

    remaining = producer.flush(35)

    if remaining:
        raise RuntimeError(
            "DLQ delivery still pending"
        )

    if delivery["error"]:
        raise RuntimeError(delivery["error"])

    if not delivery["confirmed"]:
        raise RuntimeError(
            "DLQ delivery was not confirmed"
        )

    return delivery
