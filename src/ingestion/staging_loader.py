from sqlalchemy import text


STAGING_COLUMNS = [
    "source_id",
    "ingestion_run_id",
    "source_system",
    "observation_id",
    "product_id",
    "product_type",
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
    "air_temperature_c",
    "process_temperature_c",
    "temperature_difference_k",
    "mechanical_power_kw",
    "processed_at_utc",
]


def load_staging(
    connection,
    dataframe,
    source_id,
    run_id,
    source_name,
):

    staging_df = dataframe.copy()

    if staging_df.empty:
        return 0

    required_columns = [
        column
        for column in STAGING_COLUMNS
        if column != "source_id"
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in staging_df.columns
    ]

    if missing_columns:
        raise ValueError(
            "Missing staging columns: "
            + ", ".join(missing_columns)
        )

    if not staging_df["source_system"].eq(
        source_name
    ).fillna(False).all():

        raise ValueError(
            "Source system mismatch"
        )

    if not staging_df["ingestion_run_id"].astype(
        str
    ).eq(str(run_id)).all():

        raise ValueError(
            "Ingestion run ID mismatch"
        )

    staging_df["source_id"] = source_id

    staging_df = staging_df[STAGING_COLUMNS]

    existing_records = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM staging.equipment_observations
            WHERE ingestion_run_id = :run_id
            """
        ),
        {"run_id": run_id},
    ).scalar_one()

    if existing_records != 0:
        raise RuntimeError(
            "Staging records already exist for this run"
        )

    staging_df.to_sql(
        name="equipment_observations",
        con=connection,
        schema="staging",
        if_exists="append",
        index=False,
        chunksize=500,
        method="multi",
    )

    staged_records = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM staging.equipment_observations
            WHERE ingestion_run_id = :run_id
              AND source_id = :source_id
            """
        ),
        {
            "run_id": run_id,
            "source_id": source_id,
        },
    ).scalar_one()

    expected_records = len(staging_df)

    if staged_records != expected_records:
        raise RuntimeError(
            "Staging reconciliation failed: "
            f"expected {expected_records}, "
            f"found {staged_records}"
        )

    return staged_records