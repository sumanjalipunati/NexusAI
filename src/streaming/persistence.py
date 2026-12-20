import hashlib
import json
from datetime import datetime
from uuid import UUID, uuid5

from sqlalchemy import text

from src.streaming.event_schema import (
    REQUIRED_FIELDS,
    validate_event,
)


class EventConflictError(ValueError):
    pass


def canonical_payload(event):
    return json.dumps(
        event,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    )


def calculate_payload_hash(event):
    payload = canonical_payload(event)

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()


def validate_persistence_event(event):
    errors = validate_event(event)

    if errors:
        raise ValueError(
            f"Invalid streaming event: {errors}"
        )

    expected_id = str(uuid5(
        UUID(event["simulation_run_id"]),
        str(event["source_observation_id"]),
    ))

    if event["event_id"] != expected_id:
        raise ValueError(
            "Event ID does not match simulation identity"
        )

    event_time = datetime.fromisoformat(
        event["event_time_utc"].replace("Z", "+00:00")
    )

    produced_time = datetime.fromisoformat(
        event["produced_at_utc"].replace("Z", "+00:00")
    )

    if produced_time < event_time:
        raise ValueError(
            "Production timestamp precedes event timestamp"
        )


def persist_event(connection, event, message):
    validate_persistence_event(event)

    payload = canonical_payload(event)
    payload_hash = calculate_payload_hash(event)

    parameters = dict(event)

    parameters.update({
        "kafka_topic": message.topic(),
        "kafka_partition": message.partition(),
        "kafka_offset": message.offset(),
        "payload_hash": payload_hash,
        "raw_payload": payload,
    })

    event_columns = sorted(REQUIRED_FIELDS)

    columns = event_columns + [
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "payload_hash",
        "raw_payload",
    ]

    values = [
        "CAST(:raw_payload AS JSONB)"
        if column == "raw_payload"
        else f":{column}"
        for column in columns
    ]

    statement = text(f"""
        INSERT INTO streaming.equipment_events (
            {", ".join(columns)}
        )
        VALUES (
            {", ".join(values)}
        )
        ON CONFLICT DO NOTHING
        RETURNING event_id
    """)

    inserted = connection.execute(
        statement,
        parameters,
    ).scalar_one_or_none()

    if inserted is not None:
        return {
            "status": "INSERTED",
            "event_id": event["event_id"],
        }

    existing = connection.execute(
        text("""
            SELECT
                event_id,
                payload_hash,
                raw_payload,
                kafka_topic,
                kafka_partition,
                kafka_offset
            FROM streaming.equipment_events
            WHERE event_id = :event_id
               OR (
                   kafka_topic = :kafka_topic
                   AND kafka_partition = :kafka_partition
                   AND kafka_offset = :kafka_offset
               )
               OR (
                   simulation_run_id = :simulation_run_id
                   AND source_observation_id =
                       :source_observation_id
               )
        """),
        parameters,
    ).mappings().all()

    if len(existing) != 1:
        raise EventConflictError(
            "Conflicting streaming event identities"
        )

    stored = existing[0]

    if (
        str(stored["event_id"]) == event["event_id"]
        and stored["payload_hash"] == payload_hash
        and stored["raw_payload"] == event
    ):
        return {
            "status": "DUPLICATE_SKIPPED",
            "event_id": event["event_id"],
        }

    raise EventConflictError(
        "Existing event has conflicting identity or payload"
    )
