import math

import json
from datetime import datetime
from uuid import UUID, uuid5

from src.streaming.event_schema import validate_event


def reject_duplicate_keys(pairs):
    result = {}

    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key}")
        result[key] = value

    return result


def reject_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")


def error(rule_id, field, reason):
    return {
        "rule_id": rule_id,
        "field": field,
        "reason": reason,
    }


def validate_message(key, value):
    try:
        if value is None:
            raise ValueError("Missing message payload")

        text = bytes(value).decode("utf-8", errors="strict")

        event = json.loads(
            text,
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_constant,
        )

    except (UnicodeError, ValueError, TypeError, RecursionError) as exc:
        return None, [
            error("EV017", "payload", str(exc))
        ]

    errors = validate_event(event)

    if errors:
        return None, errors

    try:
        decoded_key = (
            bytes(key).decode("utf-8", errors="strict")
            if key is not None else None
        )
    except UnicodeError:
        decoded_key = None

    if decoded_key != event["equipment_id"]:
        errors.append(
            error(
                "EV018",
                "kafka_key",
                "Kafka key does not match equipment ID",
            )
        )

    expected_id = str(
        uuid5(
            UUID(event["simulation_run_id"]),
            str(event["source_observation_id"]),
        )
    )

    if event["event_id"] != expected_id:
        errors.append(
            error(
                "EV019",
                "event_id",
                "Event ID does not match source identity",
            )
        )

    if errors:
        return None, errors

    event_time = datetime.fromisoformat(
        event["event_time_utc"].replace("Z", "+00:00")
    )

    produced_time = datetime.fromisoformat(
        event["produced_at_utc"].replace("Z", "+00:00")
    )

    if produced_time < event_time:
        return None, [
            error(
                "EV020",
                "produced_at_utc",
                "Production timestamp precedes event timestamp",
            )
        ]

    power = (
        event["torque_nm"]
        * 2.0
        * math.pi
        * event["rotational_speed_rpm"]
        / 60000.0
    )

    if not math.isfinite(power):
        return None, [
            error(
                "EV022",
                "mechanical_power_kw",
                "Derived mechanical power is not finite",
            )
        ]

    return event, []
