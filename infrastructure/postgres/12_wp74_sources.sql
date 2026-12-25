-- Explicit source projections. No blanket SELECT or reporting privileges.
GRANT USAGE ON SCHEMA metadata, streaming TO nexusai_dbt;
GRANT SELECT (
    source_id,
    source_name,
    source_type,
    is_active
) ON metadata.data_sources TO nexusai_dbt;

GRANT SELECT (
    run_id,
    source_id,
    status,
    started_at,
    completed_at,
    records_read,
    records_accepted,
    records_rejected,
    records_inserted
) ON metadata.ingestion_runs TO nexusai_dbt;

GRANT SELECT (
    source_id,
    product_id,
    product_type
) ON core.products TO nexusai_dbt;

GRANT SELECT (
    source_id,
    observation_id,
    product_id,
    ingestion_run_id,
    air_temperature_k,
    process_temperature_k,
    rotational_speed_rpm,
    torque_nm,
    tool_wear_min,
    machine_failure,
    tool_wear_failure,
    heat_dissipation_failure,
    power_failure,
    overstrain_failure,
    random_failure,
    processed_at_utc
) ON core.equipment_observations TO nexusai_dbt;

GRANT SELECT (
    event_id,
    simulation_run_id,
    is_simulated,
    source_system,
    source_observation_id,
    equipment_id,
    product_id,
    product_type,
    event_time_utc,
    produced_at_utc,
    air_temperature_k,
    process_temperature_k,
    rotational_speed_rpm,
    torque_nm,
    tool_wear_min,
    machine_failure,
    tool_wear_failure,
    heat_dissipation_failure,
    power_failure,
    overstrain_failure,
    random_failure,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    persisted_at_utc
) ON streaming.equipment_events TO nexusai_dbt;
