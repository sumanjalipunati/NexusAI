BEGIN;

CREATE TABLE IF NOT EXISTS staging.equipment_observations (

    staging_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    ingestion_run_id UUID NOT NULL,

    source_system VARCHAR(150) NOT NULL,

    observation_id BIGINT NOT NULL,

    product_id VARCHAR(100) NOT NULL,

    product_type VARCHAR(30) NOT NULL,

    air_temperature_k DOUBLE PRECISION NOT NULL,

    process_temperature_k DOUBLE PRECISION NOT NULL,

    rotational_speed_rpm INTEGER NOT NULL,

    torque_nm DOUBLE PRECISION NOT NULL,

    tool_wear_min INTEGER NOT NULL,

    machine_failure BOOLEAN NOT NULL,

    tool_wear_failure BOOLEAN NOT NULL,

    heat_dissipation_failure BOOLEAN NOT NULL,

    power_failure BOOLEAN NOT NULL,

    overstrain_failure BOOLEAN NOT NULL,

    random_failure BOOLEAN NOT NULL,

    air_temperature_c DOUBLE PRECISION NOT NULL,

    process_temperature_c DOUBLE PRECISION NOT NULL,

    temperature_difference_k DOUBLE PRECISION NOT NULL,

    mechanical_power_kw DOUBLE PRECISION NOT NULL,

    processed_at_utc TIMESTAMPTZ NOT NULL,

    staged_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_staging_ingestion_run
        FOREIGN KEY (ingestion_run_id)
        REFERENCES metadata.ingestion_runs(run_id)

);


CREATE INDEX IF NOT EXISTS idx_staging_ingestion_run
    ON staging.equipment_observations(ingestion_run_id);


CREATE INDEX IF NOT EXISTS idx_staging_observation
    ON staging.equipment_observations(
        ingestion_run_id,
        observation_id
    );


COMMENT ON TABLE staging.equipment_observations IS
    'Intermediate storage for standardized equipment observations awaiting core loading';


COMMIT;