from src.streaming.persistence import (
    canonical_payload,
    calculate_payload_hash,
)
from src.lakehouse.streaming_validation import validate_message


def classify_outcome(key, value, accepted_events):
    event, errors = validate_message(key, value)

    if errors:
        return {
            "event_id": None,
            "canonical_payload": None,
            "payload_hash": None,
            "processing_status": "INVALID",
            "validation_errors": errors,
            "processing_reason": "VALIDATION_FAILED",
        }

    event_id = event["event_id"]
    payload = canonical_payload(event)
    payload_hash = calculate_payload_hash(event)

    existing = accepted_events.get(event_id)

    if existing is None:
        status = "ACCEPTED"
        reason = "NEW_EVENT"

    elif (
        existing["payload_hash"] == payload_hash
        and existing["canonical_payload"] == payload
    ):
        status = "DUPLICATE"
        reason = "IDENTICAL_EVENT"

    else:
        status = "CONFLICT"
        reason = "EVENT_PAYLOAD_CONFLICT"

    return {
        "event_id": event_id,
        "canonical_payload": payload,
        "payload_hash": payload_hash,
        "processing_status": status,
        "validation_errors": [],
        "processing_reason": reason,
    }
