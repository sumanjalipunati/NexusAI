BEGIN;

CREATE SCHEMA IF NOT EXISTS streaming;

COMMENT ON SCHEMA streaming IS
'Validated streaming events and Kafka processing metadata';

CREATE TABLE IF NOT EXISTS streaming.equipment_events (

    event_id UUID PRIMARY KEY,

    event_type VARCHAR(100) NOT NULL
        CHECK (event_type = 'equipment.observation'),

    schema_version INTEGER NOT NULL
        CHECK (schema_version = 1),

    simulation_run_id UUID NOT NULL,

    is_simulated BOOLEAN NOT NULL
        CHECK (is_simulated = TRUE),

    source_system VARCHAR(100) NOT NULL
        CHECK (source_system = 'uci_ai4i_2020'),

    source_observation_id BIGINT NOT NULL
        CHECK (source_observation_id > 0),

    equipment_id VARCHAR(100) NOT NULL
        CHECK (length(trim(equipment_id)) > 0),

    product_id VARCHAR(100) NOT NULL
        CHECK (length(trim(product_id)) > 0),

    product_type VARCHAR(30) NOT NULL
        CHECK (product_type IN ('L', 'M', 'H')),

    event_time_utc TIMESTAMPTZ NOT NULL,

    produced_at_utc TIMESTAMPTZ NOT NULL,

    air_temperature_k DOUBLE PRECISION NOT NULL
        CHECK (
            air_temperature_k > 0
            AND air_temperature_k < 'Infinity'::DOUBLE PRECISION
        ),

    process_temperature_k DOUBLE PRECISION NOT NULL
        CHECK (
            process_temperature_k > 0
            AND process_temperature_k < 'Infinity'::DOUBLE PRECISION
        ),

    rotational_speed_rpm INTEGER NOT NULL
        CHECK (rotational_speed_rpm > 0),

    torque_nm DOUBLE PRECISION NOT NULL
        CHECK (
            torque_nm >= 0
            AND torque_nm < 'Infinity'::DOUBLE PRECISION
        ),

    tool_wear_min INTEGER NOT NULL
        CHECK (tool_wear_min >= 0),

    machine_failure BOOLEAN NOT NULL,

    tool_wear_failure BOOLEAN NOT NULL,

    heat_dissipation_failure BOOLEAN NOT NULL,

    power_failure BOOLEAN NOT NULL,

    overstrain_failure BOOLEAN NOT NULL,

    random_failure BOOLEAN NOT NULL,

    kafka_topic VARCHAR(249) NOT NULL,

    kafka_partition INTEGER NOT NULL
        CHECK (kafka_partition >= 0),

    kafka_offset BIGINT NOT NULL
        CHECK (kafka_offset >= 0),

    payload_hash VARCHAR(64) NOT NULL
        CHECK (payload_hash ~ '^[0-9a-f]{64}$'),

    raw_payload JSONB NOT NULL
        CHECK (jsonb_typeof(raw_payload) = 'object'),

    persisted_at_utc TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CONSTRAINT uq_streaming_kafka_position
        UNIQUE (kafka_topic, kafka_partition, kafka_offset),

    CONSTRAINT uq_streaming_simulation_observation
        UNIQUE (simulation_run_id, source_observation_id),

    CONSTRAINT ck_streaming_timestamp_order
        CHECK (produced_at_utc >= event_time_utc),

    CONSTRAINT ck_streaming_product_type
        CHECK (left(product_id, 1) = product_type)
);

CREATE INDEX IF NOT EXISTS idx_streaming_equipment_time
    ON streaming.equipment_events (
        equipment_id,
        event_time_utc
    );

CREATE INDEX IF NOT EXISTS idx_streaming_event_time
    ON streaming.equipment_events (
        event_time_utc
    );

CREATE INDEX IF NOT EXISTS idx_streaming_machine_failure
    ON streaming.equipment_events (
        event_time_utc
    )
    WHERE machine_failure = TRUE;

COMMENT ON TABLE streaming.equipment_events IS
'Validated simulated equipment events received through Kafka';

COMMIT;
