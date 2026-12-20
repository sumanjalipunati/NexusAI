from datetime import datetime, timezone
from uuid import UUID, uuid4, uuid5

from src.ingestion.source_file import read_source_file
from src.validation.row_validation import validate_rows
from src.streaming.config import (
    DEFAULT_SOURCE_FILE,
    EVENT_TYPE,
    SCHEMA_VERSION,
    SOURCE_SYSTEM,
)
from src.streaming.event_schema import validate_event


DEFAULT_EQUIPMENT_COUNT = 10


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def generate_equipment_id(
    observation_id,
    equipment_count=DEFAULT_EQUIPMENT_COUNT,
):
    if type(equipment_count) is not int or equipment_count < 1:
        raise ValueError("Equipment count must be positive")

    if type(observation_id) is not int or observation_id < 1:
        raise ValueError("Observation ID must be positive")

    equipment_number = (
        (observation_id - 1) % equipment_count
    ) + 1

    return f"SIM-EQUIPMENT-{equipment_number:03d}"


def build_event(
    row,
    simulation_run_id,
    equipment_count=DEFAULT_EQUIPMENT_COUNT,
):
    observation_id = int(row["UDI"])

    event_id = str(
        uuid5(
            UUID(simulation_run_id),
            str(observation_id),
        )
    )

    event = {
        "event_id": event_id,
        "event_type": EVENT_TYPE,
        "schema_version": SCHEMA_VERSION,
        "event_time_utc": utc_now(),
        "produced_at_utc": utc_now(),
        "simulation_run_id": simulation_run_id,
        "is_simulated": True,
        "source_system": SOURCE_SYSTEM,
        "source_observation_id": observation_id,
        "equipment_id": generate_equipment_id(
            observation_id,
            equipment_count,
        ),
        "product_id": str(row["Product ID"]),
        "product_type": str(row["Type"]),
        "air_temperature_k": float(
            row["Air temperature [K]"]
        ),
        "process_temperature_k": float(
            row["Process temperature [K]"]
        ),
        "rotational_speed_rpm": int(
            row["Rotational speed [rpm]"]
        ),
        "torque_nm": float(row["Torque [Nm]"]),
        "tool_wear_min": int(row["Tool wear [min]"]),
        "machine_failure": bool(
            int(row["Machine failure"])
        ),
        "tool_wear_failure": bool(int(row["TWF"])),
        "heat_dissipation_failure": bool(int(row["HDF"])),
        "power_failure": bool(int(row["PWF"])),
        "overstrain_failure": bool(int(row["OSF"])),
        "random_failure": bool(int(row["RNF"])),
    }

    errors = validate_event(event)

    if errors:
        raise ValueError(
            f"Generated event failed validation: {errors}"
        )

    return event


def generate_events(
    file_path=DEFAULT_SOURCE_FILE,
    limit=None,
    simulation_run_id=None,
    equipment_count=DEFAULT_EQUIPMENT_COUNT,
):
    if limit is not None and (
        type(limit) is not int or limit < 1
    ):
        raise ValueError("Limit must be a positive integer")

    if simulation_run_id is None:
        simulation_run_id = str(uuid4())
    else:
        simulation_run_id = str(UUID(simulation_run_id))

    dataframe, _ = read_source_file(file_path)

    accepted, quarantined, _ = validate_rows(dataframe)

    if not quarantined.empty:
        raise ValueError(
            "Simulation source contains invalid records"
        )

    if limit is not None:
        accepted = accepted.head(limit)

    for row in accepted.to_dict(orient="records"):
        yield build_event(
            row,
            simulation_run_id,
            equipment_count,
        )
