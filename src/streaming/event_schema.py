import math
from datetime import datetime, timedelta
from uuid import UUID

from src.streaming.config import (
    EVENT_TYPE,
    SCHEMA_VERSION,
    SOURCE_SYSTEM,
)


FAILURE_FIELDS = (
    "machine_failure",
    "tool_wear_failure",
    "heat_dissipation_failure",
    "power_failure",
    "overstrain_failure",
    "random_failure",
)


REQUIRED_FIELDS = {
    "event_id",
    "event_type",
    "schema_version",
    "event_time_utc",
    "produced_at_utc",
    "simulation_run_id",
    "is_simulated",
    "source_system",
    "source_observation_id",
    "equipment_id",
    "product_id",
    "product_type",
    "air_temperature_k",
    "process_temperature_k",
    "rotational_speed_rpm",
    "torque_nm",
    "tool_wear_min",
    *FAILURE_FIELDS,
}


def valid_uuid(value):
    if not isinstance(value, str):
        return False

    try:
        return str(UUID(value)) == value
    except ValueError:
        return False


def valid_utc_timestamp(value):
    if not isinstance(value, str):
        return False

    try:
        timestamp = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        return (
            timestamp.tzinfo is not None
            and timestamp.utcoffset() == timedelta(0)
        )
    except (ValueError, OverflowError):
        return False


def valid_integer(value, minimum=0):
    return (
        type(value) is int
        and minimum <= value <= 2147483647
    )


def valid_number(value, minimum=0, strict=False):
    if type(value) not in (int, float):
        return False

    try:
        if not math.isfinite(value):
            return False
    except OverflowError:
        return False

    if strict:
        return value > minimum

    return value >= minimum


def valid_identifier(value):
    return (
        isinstance(value, str)
        and 0 < len(value) <= 100
        and value == value.strip()
        and "\x00" not in value
    )


def validate_event(event):
    errors = []

    def add_error(rule_id, field, reason):
        errors.append({
            "rule_id": rule_id,
            "field": field,
            "reason": reason,
        })

    if not isinstance(event, dict):
        add_error(
            "EV001", "event",
            "Event must be a JSON object"
        )
        return errors

    missing = REQUIRED_FIELDS - event.keys()

    for field in sorted(missing):
        add_error(
            "EV002", field,
            "Required field is missing"
        )

    unexpected = event.keys() - REQUIRED_FIELDS

    for field in sorted(unexpected):
        add_error(
            "EV003", field,
            "Unexpected field"
        )

    if missing:
        return errors

    if (
        event["event_type"] != EVENT_TYPE
        or type(event["schema_version"]) is not int
        or event["schema_version"] != SCHEMA_VERSION
    ):
        add_error(
            "EV004", "event_type/schema_version",
            "Unsupported event contract"
        )

    for field in ("event_id", "simulation_run_id"):
        if not valid_uuid(event[field]):
            add_error(
                "EV005", field,
                "Invalid canonical UUID"
            )

    for field in ("event_time_utc", "produced_at_utc"):
        if not valid_utc_timestamp(event[field]):
            add_error(
                "EV006", field,
                "Invalid UTC timestamp"
            )

    if event["is_simulated"] is not True:
        add_error(
            "EV007", "is_simulated",
            "This pipeline requires simulated events"
        )

    if event["source_system"] != SOURCE_SYSTEM:
        add_error(
            "EV008", "source_system",
            "Unsupported source system"
        )

    if not valid_integer(
        event["source_observation_id"], minimum=1
    ):
        add_error(
            "EV009", "source_observation_id",
            "Expected an integer between 1 and 2147483647"
        )

    for field in ("equipment_id", "product_id"):
        if not valid_identifier(event[field]):
            add_error(
                "EV010", field,
                "Invalid identifier"
            )

    product_type = event["product_type"]
    product_id = event["product_id"]

    if (
        product_type not in ("L", "M", "H")
        or not isinstance(product_id, str)
        or not product_id.startswith(product_type)
    ):
        add_error(
            "EV011", "product_type/product_id",
            "Invalid product classification or prefix"
        )

    for field in (
        "air_temperature_k",
        "process_temperature_k",
    ):
        if not valid_number(event[field], strict=True):
            add_error(
                "EV012", field,
                "Temperature must be finite and positive"
            )

    if not valid_integer(
        event["rotational_speed_rpm"], minimum=1
    ):
        add_error(
            "EV013", "rotational_speed_rpm",
            "Expected an integer between 1 and 2147483647"
        )

    if not valid_number(event["torque_nm"]):
        add_error(
            "EV014", "torque_nm",
            "Torque must be finite and nonnegative"
        )

    if not valid_integer(event["tool_wear_min"]):
        add_error(
            "EV015", "tool_wear_min",
            "Expected an integer between 0 and 2147483647"
        )

    for field in FAILURE_FIELDS:
        if type(event[field]) is not bool:
            add_error(
                "EV016", field,
                "Expected a Boolean value"
            )

    return errors
