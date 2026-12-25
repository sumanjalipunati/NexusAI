-- One accepted synthetic observation per source and observation ID. Processing time is not event time.
select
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
    processed_at_utc,
    'synthetic_postgresql_batch'::text as population,
    true as is_synthetic
from {{ source('core', 'equipment_observations') }}
