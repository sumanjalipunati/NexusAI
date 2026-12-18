BEGIN;

CREATE TABLE IF NOT EXISTS core.products (

    source_id BIGINT NOT NULL,

    product_id VARCHAR(100) NOT NULL,

    product_type VARCHAR(30) NOT NULL,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_products
        PRIMARY KEY (source_id, product_id),

    CONSTRAINT fk_product_source
        FOREIGN KEY (source_id)
        REFERENCES metadata.data_sources(source_id),

    CONSTRAINT chk_product_id
        CHECK (length(trim(product_id)) > 0),

    CONSTRAINT chk_product_type
        CHECK (length(trim(product_type)) > 0)

);


CREATE TABLE IF NOT EXISTS core.equipment_observations (

    source_id BIGINT NOT NULL,

    observation_id BIGINT NOT NULL,

    product_id VARCHAR(100) NOT NULL,

    ingestion_run_id UUID NOT NULL,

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

    processed_at_utc TIMESTAMPTZ NOT NULL,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_equipment_observations
        PRIMARY KEY (source_id, observation_id),

    CONSTRAINT fk_observation_product
        FOREIGN KEY (source_id, product_id)
        REFERENCES core.products(source_id, product_id),

    CONSTRAINT fk_observation_run
        FOREIGN KEY (ingestion_run_id)
        REFERENCES metadata.ingestion_runs(run_id),

    CONSTRAINT chk_observation_id
        CHECK (observation_id > 0),

    CONSTRAINT chk_air_temperature
        CHECK (
            air_temperature_k > 0
            AND air_temperature_k < 'Infinity'::DOUBLE PRECISION
        ),

    CONSTRAINT chk_process_temperature
        CHECK (
            process_temperature_k > 0
            AND process_temperature_k < 'Infinity'::DOUBLE PRECISION
        ),

    CONSTRAINT chk_rotational_speed
        CHECK (rotational_speed_rpm > 0),

    CONSTRAINT chk_torque
        CHECK (
            torque_nm >= 0
            AND torque_nm < 'Infinity'::DOUBLE PRECISION
        ),

    CONSTRAINT chk_tool_wear
        CHECK (tool_wear_min >= 0)

);


CREATE INDEX IF NOT EXISTS idx_observations_product
    ON core.equipment_observations(source_id, product_id);


CREATE INDEX IF NOT EXISTS idx_observations_run
    ON core.equipment_observations(ingestion_run_id);


COMMENT ON TABLE core.products IS
    'Product information associated with registered data sources';

COMMENT ON TABLE core.equipment_observations IS
    'Validated equipment measurements and failure indicators';


COMMIT;
