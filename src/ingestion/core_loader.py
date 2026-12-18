from sqlalchemy import text


OBSERVATION_FIELDS = [
    "product_id",
    "air_temperature_k",
    "process_temperature_k",
    "rotational_speed_rpm",
    "torque_nm",
    "tool_wear_min",
    "machine_failure",
    "tool_wear_failure",
    "heat_dissipation_failure",
    "power_failure",
    "overstrain_failure",
    "random_failure",
]


def load_core(connection, source_id, run_id):

    parameters = {
        "source_id": source_id,
        "run_id": run_id,
    }

    # Serialize core loading for the same source.

    connection.execute(
        text(
            """
            SELECT source_id
            FROM metadata.data_sources
            WHERE source_id = :source_id
            FOR UPDATE
            """
        ),
        parameters,
    ).scalar_one()


    # Check staging record count.

    staged_records = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM staging.equipment_observations
            WHERE source_id = :source_id
              AND ingestion_run_id = :run_id
            """
        ),
        parameters,
    ).scalar_one()


    # Check duplicate observation identifiers.

    duplicate_observations = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM (
                SELECT observation_id
                FROM staging.equipment_observations
                WHERE source_id = :source_id
                  AND ingestion_run_id = :run_id
                GROUP BY observation_id
                HAVING COUNT(*) > 1
            ) duplicates
            """
        ),
        parameters,
    ).scalar_one()

    if duplicate_observations > 0:
        raise ValueError(
            "Duplicate observation IDs in staging"
        )


    # Check conflicting product types within staging.

    conflicting_staging_products = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM (
                SELECT product_id
                FROM staging.equipment_observations
                WHERE source_id = :source_id
                  AND ingestion_run_id = :run_id
                GROUP BY product_id
                HAVING COUNT(DISTINCT product_type) > 1
            ) conflicts
            """
        ),
        parameters,
    ).scalar_one()

    if conflicting_staging_products > 0:
        raise ValueError(
            "Conflicting product types in staging"
        )


    # Check existing product conflicts.

    product_conflicts = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM staging.equipment_observations s

            JOIN core.products p
              ON s.source_id = p.source_id
             AND s.product_id = p.product_id

            WHERE s.source_id = :source_id
              AND s.ingestion_run_id = :run_id
              AND s.product_type
                  IS DISTINCT FROM p.product_type
            """
        ),
        parameters,
    ).scalar_one()

    if product_conflicts > 0:
        raise ValueError(
            f"Conflicting existing products: "
            f"{product_conflicts}"
        )


    # Check existing observation conflicts.

    conflict_conditions = " OR ".join(
        f"s.{field} IS DISTINCT FROM o.{field}"
        for field in OBSERVATION_FIELDS
    )

    observation_conflicts = connection.execute(
        text(
            f"""
            SELECT COUNT(*)
            FROM staging.equipment_observations s

            JOIN core.equipment_observations o
              ON s.source_id = o.source_id
             AND s.observation_id = o.observation_id

            WHERE s.source_id = :source_id
              AND s.ingestion_run_id = :run_id
              AND ({conflict_conditions})
            """
        ),
        parameters,
    ).scalar_one()

    if observation_conflicts > 0:
        raise ValueError(
            f"Conflicting existing observations: "
            f"{observation_conflicts}"
        )


    # Insert new products.

    product_result = connection.execute(
        text(
            """
            INSERT INTO core.products (
                source_id,
                product_id,
                product_type
            )

            SELECT DISTINCT
                source_id,
                product_id,
                product_type

            FROM staging.equipment_observations

            WHERE source_id = :source_id
              AND ingestion_run_id = :run_id

            ON CONFLICT (source_id, product_id)
            DO NOTHING
            """
        ),
        parameters,
    )


    # Insert new equipment observations.

    observation_result = connection.execute(
        text(
            """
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

            SELECT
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

            FROM staging.equipment_observations

            WHERE source_id = :source_id
              AND ingestion_run_id = :run_id

            ON CONFLICT (source_id, observation_id)
            DO NOTHING
            """
        ),
        parameters,
    )


    # Reconcile staging and core observations.

    matched_records = connection.execute(
        text(
            f"""
            SELECT COUNT(*)
            FROM staging.equipment_observations s

            JOIN core.equipment_observations o
              ON s.source_id = o.source_id
             AND s.observation_id = o.observation_id

            JOIN core.products p
              ON s.source_id = p.source_id
             AND s.product_id = p.product_id

            WHERE s.source_id = :source_id
              AND s.ingestion_run_id = :run_id
              AND NOT ({conflict_conditions})
              AND s.product_type
                  IS NOT DISTINCT FROM p.product_type
            """
        ),
        parameters,
    ).scalar_one()

    if matched_records != staged_records:
        raise RuntimeError(
            "Core reconciliation failed: "
            f"expected {staged_records}, "
            f"matched {matched_records}"
        )


    return {
        "staged_records": staged_records,
        "products_inserted": product_result.rowcount,
        "observations_inserted": observation_result.rowcount,
        "observations_skipped": (
            staged_records - observation_result.rowcount
        ),
        "matched_records": matched_records,
    }