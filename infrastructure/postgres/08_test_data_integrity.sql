BEGIN;

DO $$
DECLARE
    source_a BIGINT;
    source_b BIGINT;

    run_a UUID := gen_random_uuid();
    run_b UUID := gen_random_uuid();

    test_suffix TEXT := gen_random_uuid()::TEXT;
    failed_constraint TEXT;

BEGIN

    -- Create temporary test sources

    INSERT INTO metadata.data_sources (
        source_name,
        source_type
    )
    VALUES (
        'test_source_a_' || test_suffix,
        'CSV'
    )
    RETURNING source_id INTO source_a;


    INSERT INTO metadata.data_sources (
        source_name,
        source_type
    )
    VALUES (
        'test_source_b_' || test_suffix,
        'API'
    )
    RETURNING source_id INTO source_b;


    -- Create ingestion runs

    INSERT INTO metadata.ingestion_runs (
        run_id,
        source_id
    )
    VALUES
        (run_a, source_a),
        (run_b, source_b);


    -- Create a valid product

    INSERT INTO core.products (
        source_id,
        product_id,
        product_type
    )
    VALUES (
        source_a,
        'TEST001',
        'M'
    );


    -- DB001: Valid observation

    INSERT INTO core.equipment_observations (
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
    )
    VALUES (
        source_a,
        1,
        'TEST001',
        run_a,
        298.1,
        308.6,
        1551,
        42.8,
        0,
        FALSE,
        FALSE,
        FALSE,
        FALSE,
        FALSE,
        FALSE,
        CURRENT_TIMESTAMP
    );

    RAISE NOTICE 'DB001 PASS: Valid core record accepted';


    -- DB002: Incorrect core ingestion relationship

    BEGIN

        UPDATE core.equipment_observations
        SET ingestion_run_id = run_b
        WHERE source_id = source_a
          AND observation_id = 1;

        RAISE EXCEPTION
            'DB002 FAIL: Incorrect relationship accepted';

    EXCEPTION
        WHEN foreign_key_violation THEN

            GET STACKED DIAGNOSTICS
                failed_constraint = CONSTRAINT_NAME;

            IF failed_constraint <> 'fk_observation_run' THEN
                RAISE;
            END IF;

            RAISE NOTICE
                'DB002 PASS: Incorrect core relationship rejected';

    END;


    -- Create a valid staging observation

    INSERT INTO staging.equipment_observations (
        source_id,
        ingestion_run_id,
        source_system,
        observation_id,
        product_id,
        product_type,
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
        air_temperature_c,
        process_temperature_c,
        temperature_difference_k,
        mechanical_power_kw,
        processed_at_utc
    )
    VALUES (
        source_a,
        run_a,
        'test_source_a_' || test_suffix,
        1,
        'TEST001',
        'M',
        298.1,
        308.6,
        1551,
        42.8,
        0,
        FALSE,
        FALSE,
        FALSE,
        FALSE,
        FALSE,
        FALSE,
        24.95,
        35.45,
        10.5,
        6.9516,
        CURRENT_TIMESTAMP
    );

    RAISE NOTICE 'Valid staging record accepted';


    -- DB003: Incorrect staging ingestion relationship

    BEGIN

        UPDATE staging.equipment_observations
        SET ingestion_run_id = run_b
        WHERE source_id = source_a
          AND ingestion_run_id = run_a;

        RAISE EXCEPTION
            'DB003 FAIL: Incorrect staging run accepted';

    EXCEPTION
        WHEN foreign_key_violation THEN

            GET STACKED DIAGNOSTICS
                failed_constraint = CONSTRAINT_NAME;

            IF failed_constraint <> 'fk_staging_ingestion_run' THEN
                RAISE;
            END IF;

            RAISE NOTICE
                'DB003 PASS: Incorrect staging run rejected';

    END;


    -- DB004: Incorrect staging source name

    BEGIN

        UPDATE staging.equipment_observations
        SET source_system = 'test_source_b_' || test_suffix
        WHERE source_id = source_a
          AND ingestion_run_id = run_a;

        RAISE EXCEPTION
            'DB004 FAIL: Incorrect source name accepted';

    EXCEPTION
        WHEN foreign_key_violation THEN

            GET STACKED DIAGNOSTICS
                failed_constraint = CONSTRAINT_NAME;

            IF failed_constraint <> 'fk_staging_source' THEN
                RAISE;
            END IF;

            RAISE NOTICE
                'DB004 PASS: Incorrect source name rejected';

    END;


    -- DB005: Invalid rotational speed

    BEGIN

        UPDATE core.equipment_observations
        SET rotational_speed_rpm = -100
        WHERE source_id = source_a
          AND observation_id = 1;

        RAISE EXCEPTION
            'DB005 FAIL: Invalid speed accepted';

    EXCEPTION
        WHEN check_violation THEN

            GET STACKED DIAGNOSTICS
                failed_constraint = CONSTRAINT_NAME;

            IF failed_constraint <> 'chk_rotational_speed' THEN
                RAISE;
            END IF;

            RAISE NOTICE
                'DB005 PASS: Invalid speed rejected';

    END;


    RAISE NOTICE 'ALL FIVE DATABASE INTEGRITY TESTS PASSED';

END $$;

ROLLBACK;