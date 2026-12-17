from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4

import numpy as np
import pandas as pd

from src.validation.validate_dataset import validate_dataset


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_PATH = (
    PROJECT_ROOT
    / "data/processed/accepted_records.csv"
)

OUTPUT_PATH = (
    PROJECT_ROOT
    / "data/processed/standardized_records.csv"
)


COLUMN_MAPPING = {
    "UDI": "observation_id",
    "Product ID": "product_id",
    "Type": "product_type",
    "Air temperature [K]": "air_temperature_k",
    "Process temperature [K]": "process_temperature_k",
    "Rotational speed [rpm]": "rotational_speed_rpm",
    "Torque [Nm]": "torque_nm",
    "Tool wear [min]": "tool_wear_min",
    "Machine failure": "machine_failure",
    "TWF": "tool_wear_failure",
    "HDF": "heat_dissipation_failure",
    "PWF": "power_failure",
    "OSF": "overstrain_failure",
    "RNF": "random_failure",
}


INTEGER_COLUMNS = [
    "observation_id",
    "rotational_speed_rpm",
    "tool_wear_min",
]


FLOAT_COLUMNS = [
    "air_temperature_k",
    "process_temperature_k",
    "torque_nm",
]


BOOLEAN_COLUMNS = [
    "machine_failure",
    "tool_wear_failure",
    "heat_dissipation_failure",
    "power_failure",
    "overstrain_failure",
    "random_failure",
]


def transform_dataset(df, run_id, processed_at):

    # Validate input before transformation

    results = validate_dataset(df)

    failed_rules = [
        result["rule_id"]
        for result in results
        if not result["passed"]
    ]

    if failed_rules:
        raise ValueError(
            f"Input validation failed: {failed_rules}"
        )

    # Preserve the original dataset

    transformed = df.copy()

    # Standardize column names

    transformed = transformed.rename(
        columns=COLUMN_MAPPING
    )

    # Enforce integer data types

    for column in INTEGER_COLUMNS:

        transformed[column] = pd.to_numeric(
            transformed[column],
            errors="raise",
        ).astype("int64")

    # Enforce float data types

    for column in FLOAT_COLUMNS:

        transformed[column] = pd.to_numeric(
            transformed[column],
            errors="raise",
        ).astype("float64")

    # Enforce string data types

    transformed["product_id"] = (
        transformed["product_id"].astype("string")
    )

    transformed["product_type"] = (
        transformed["product_type"].astype("string")
    )

    # Convert failure indicators to Boolean

    for column in BOOLEAN_COLUMNS:

        transformed[column] = (
            transformed[column].astype(bool)
        )

    # Convert Kelvin to Celsius

    transformed["air_temperature_c"] = (
        transformed["air_temperature_k"] - 273.15
    ).round(2)

    transformed["process_temperature_c"] = (
        transformed["process_temperature_k"] - 273.15
    ).round(2)

    # Calculate temperature difference

    transformed["temperature_difference_k"] = (
        transformed["process_temperature_k"]
        - transformed["air_temperature_k"]
    ).round(2)

    # Calculate mechanical power

    transformed["mechanical_power_kw"] = (
        transformed["torque_nm"]
        * 2
        * np.pi
        * transformed["rotational_speed_rpm"]
        / 60
        / 1000
    ).round(4)

    # Add processing metadata

    transformed["source_system"] = "uci_ai4i_2020"

    transformed["ingestion_run_id"] = run_id

    transformed["processed_at_utc"] = processed_at

    # Verify record reconciliation

    if len(transformed) != len(df):
        raise ValueError(
            "Record count changed during transformation"
        )

    return transformed


def main():

    df = pd.read_csv(INPUT_PATH)

    run_id = str(uuid4())

    processed_at = datetime.now(timezone.utc)

    transformed = transform_dataset(
        df,
        run_id,
        processed_at,
    )

    transformed.to_csv(
        OUTPUT_PATH,
        index=False,
    )

    print("\n===== DATA TRANSFORMATION REPORT =====")

    print(f"Input records: {len(df)}")

    print(f"Output records: {len(transformed)}")

    print(f"Input columns: {len(df.columns)}")

    print(f"Output columns: {len(transformed.columns)}")

    print(f"Run ID: {run_id}")

    print(f"Processed at: {processed_at}")

    print("\n===== DATA TYPES =====")

    print(transformed.dtypes)

    print("\n===== SAMPLE RECORDS =====")

    print(transformed.head(3).to_string(index=False))

    print("\nTransformation completed successfully.")

    print(f"Output: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()