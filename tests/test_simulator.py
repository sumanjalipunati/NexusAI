import json
from collections import Counter
from uuid import uuid4

import pytest

from src.streaming.event_schema import validate_event
from src.streaming.simulator import (
    generate_equipment_id,
    generate_events,
)


@pytest.fixture(scope="module")
def all_events():
    return list(generate_events())


def test_total_events(all_events):
    assert len(all_events) == 10000


def test_unique_event_ids(all_events):
    ids = {event["event_id"] for event in all_events}
    assert len(ids) == 10000


def test_unique_source_observations(all_events):
    ids = {
        event["source_observation_id"]
        for event in all_events
    }
    assert ids == set(range(1, 10001))


def test_single_simulation_run(all_events):
    run_ids = {
        event["simulation_run_id"]
        for event in all_events
    }
    assert len(run_ids) == 1


def test_equipment_distribution(all_events):
    distribution = Counter(
        event["equipment_id"]
        for event in all_events
    )

    assert len(distribution) == 10
    assert all(
        count == 1000
        for count in distribution.values()
    )


def test_machine_failure_count(all_events):
    assert sum(
        event["machine_failure"]
        for event in all_events
    ) == 339


def test_all_events_are_valid(all_events):
    assert all(
        not validate_event(event)
        for event in all_events
    )


def test_simulation_flag(all_events):
    assert all(
        event["is_simulated"] is True
        for event in all_events
    )


def test_json_round_trip(all_events):
    event = all_events[0]

    serialized = json.dumps(
        event,
        allow_nan=False,
    )

    assert json.loads(serialized) == event


def test_first_observation_values(all_events):
    event = all_events[0]

    assert event["source_observation_id"] == 1
    assert event["product_id"] == "M14860"
    assert event["product_type"] == "M"
    assert event["air_temperature_k"] == 298.1
    assert event["process_temperature_k"] == 308.6
    assert event["rotational_speed_rpm"] == 1551
    assert event["torque_nm"] == 42.8
    assert event["tool_wear_min"] == 0


def test_event_limit():
    assert len(list(generate_events(limit=5))) == 5


def test_deterministic_event_identity():
    run_id = str(uuid4())

    first = next(generate_events(
        limit=1,
        simulation_run_id=run_id,
    ))

    second = next(generate_events(
        limit=1,
        simulation_run_id=run_id,
    ))

    assert first["event_id"] == second["event_id"]


def test_different_simulation_identity():
    first = next(generate_events(limit=1))
    second = next(generate_events(limit=1))

    assert first["simulation_run_id"] != second["simulation_run_id"]
    assert first["event_id"] != second["event_id"]


@pytest.mark.parametrize(
    "observation_id,expected",
    [
        (1, "SIM-EQUIPMENT-001"),
        (10, "SIM-EQUIPMENT-010"),
        (11, "SIM-EQUIPMENT-001"),
        (20, "SIM-EQUIPMENT-010"),
        (10000, "SIM-EQUIPMENT-010"),
    ],
)
def test_equipment_assignment(observation_id, expected):
    assert generate_equipment_id(observation_id) == expected


@pytest.mark.parametrize(
    "value",
    [0, -1, True, 1.5, "5"],
)
def test_invalid_observation_id(value):
    with pytest.raises(ValueError):
        generate_equipment_id(value)


@pytest.mark.parametrize(
    "value",
    [0, -1, True, 1.5, "10"],
)
def test_invalid_equipment_count(value):
    with pytest.raises(ValueError):
        generate_equipment_id(1, value)


@pytest.mark.parametrize(
    "value",
    [0, -1, True, 1.5, "5"],
)
def test_invalid_event_limit(value):
    with pytest.raises(ValueError):
        list(generate_events(limit=value))


def test_custom_equipment_count():
    assert generate_equipment_id(
        4, equipment_count=3
    ) == "SIM-EQUIPMENT-001"
