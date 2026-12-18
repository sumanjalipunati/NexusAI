BEGIN;


-- View 1: Detailed equipment observations

CREATE OR REPLACE VIEW analytics.v_equipment_observations AS

SELECT
    o.source_id,
    s.source_name AS source_system,
    o.observation_id,
    o.product_id,
    p.product_type,

    o.air_temperature_k,
    o.process_temperature_k,

    ROUND(
        (o.air_temperature_k - 273.15)::NUMERIC,
        2
    ) AS air_temperature_c,

    ROUND(
        (o.process_temperature_k - 273.15)::NUMERIC,
        2
    ) AS process_temperature_c,

    ROUND(
        (o.process_temperature_k -
         o.air_temperature_k)::NUMERIC,
        2
    ) AS temperature_difference_k,

    o.rotational_speed_rpm,
    o.torque_nm,
    o.tool_wear_min,

    ROUND(
        (
            o.torque_nm *
            2 * PI() *
            o.rotational_speed_rpm /
            60 / 1000
        )::NUMERIC,
        4
    ) AS mechanical_power_kw,

    o.machine_failure,
    o.tool_wear_failure,
    o.heat_dissipation_failure,
    o.power_failure,
    o.overstrain_failure,
    o.random_failure,

    o.ingestion_run_id,
    o.processed_at_utc,
    o.created_at

FROM core.equipment_observations o

JOIN core.products p
    ON o.source_id = p.source_id
    AND o.product_id = p.product_id

JOIN metadata.data_sources s
    ON o.source_id = s.source_id;



-- View 2: Product type summary

CREATE OR REPLACE VIEW analytics.v_product_type_summary AS

SELECT
    source_id,
    source_system,
    product_type,

    COUNT(*) AS total_observations,

    COUNT(*) FILTER (
        WHERE machine_failure
    ) AS failed_observations,

    ROUND(
        100.0 *
        COUNT(*) FILTER (WHERE machine_failure)
        / NULLIF(COUNT(*), 0),
        2
    ) AS failure_rate_pct,

    ROUND(
        AVG(air_temperature_c),
        2
    ) AS avg_air_temperature_c,

    ROUND(
        AVG(process_temperature_c),
        2
    ) AS avg_process_temperature_c,

    ROUND(
        AVG(torque_nm)::NUMERIC,
        2
    ) AS avg_torque_nm,

    ROUND(
        AVG(mechanical_power_kw),
        4
    ) AS avg_mechanical_power_kw

FROM analytics.v_equipment_observations

GROUP BY
    source_id,
    source_system,
    product_type;



-- View 3: Failure summary

CREATE OR REPLACE VIEW analytics.v_failure_summary AS

SELECT
    source_id,
    source_system,

    COUNT(*) AS total_observations,

    COUNT(*) FILTER (
        WHERE machine_failure
    ) AS machine_failures,

    COUNT(*) FILTER (
        WHERE tool_wear_failure
    ) AS tool_wear_failures,

    COUNT(*) FILTER (
        WHERE heat_dissipation_failure
    ) AS heat_dissipation_failures,

    COUNT(*) FILTER (
        WHERE power_failure
    ) AS power_failures,

    COUNT(*) FILTER (
        WHERE overstrain_failure
    ) AS overstrain_failures,

    COUNT(*) FILTER (
        WHERE random_failure
    ) AS random_failures,

    ROUND(
        100.0 *
        COUNT(*) FILTER (WHERE machine_failure)
        / NULLIF(COUNT(*), 0),
        2
    ) AS failure_rate_pct

FROM analytics.v_equipment_observations

GROUP BY
    source_id,
    source_system;



-- View 4: Ingestion monitoring

CREATE OR REPLACE VIEW analytics.v_ingestion_summary AS

SELECT
    r.run_id,
    r.source_id,
    s.source_name,
    r.source_file_name,
    r.status,
    r.started_at,
    r.completed_at,

    ROUND(
        EXTRACT(
            EPOCH FROM
            (r.completed_at - r.started_at)
        )::NUMERIC,
        2
    ) AS duration_seconds,

    r.records_read,
    r.records_accepted,
    r.records_rejected,
    r.records_inserted,

    ROUND(
        100.0 * r.records_accepted
        / NULLIF(r.records_read, 0),
        2
    ) AS acceptance_rate_pct,

    ROUND(
        100.0 * r.records_rejected
        / NULLIF(r.records_read, 0),
        2
    ) AS rejection_rate_pct,

    r.error_message

FROM metadata.ingestion_runs r

JOIN metadata.data_sources s
    ON r.source_id = s.source_id;


COMMIT;