from pathlib import Path

import numpy as np
import pandas as pd

from src.validation.validate_dataset import (
    REQUIRED_COLUMNS,
    FAILURE_COLUMNS,
    validate_dataset,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_PATH = PROJECT_ROOT / "data/raw/ai4i2020.csv"


def validate_rows(df):

    df = df.reset_index(drop=True).copy()

    errors = []

    invalid_rows = set()

    missing_columns = [
        col for col in REQUIRED_COLUMNS
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    if df.empty:
        raise ValueError("Dataset is empty")

    def record_errors(mask, rule_id, column, reason):

        for index in df.index[mask.fillna(True)]:

            invalid_rows.add(index)

            errors.append({
                "row_index": index,
                "UDI": df.at[index, "UDI"],
                "rule_id": rule_id,
                "column": column,
                "invalid_value": df.at[index, column],
                "reason": reason,
            })

    # DQ003: Missing required values

    for column in REQUIRED_COLUMNS:

        record_errors(
            df[column].isna(),
            "DQ003",
            column,
            "Required value is missing",
        )

    # DQ004: Duplicate UDI

    record_errors(
        df["UDI"].duplicated(keep=False),
        "DQ004",
        "UDI",
        "Duplicate observation identifier",
    )

    # DQ005: Duplicate Product ID

    record_errors(
        df["Product ID"].duplicated(keep=False),
        "DQ005",
        "Product ID",
        "Duplicate product identifier",
    )

    # DQ006: Invalid product category

    record_errors(
        ~df["Type"].isin(["L", "M", "H"]),
        "DQ006",
        "Type",
        "Product type must be L, M or H",
    )

    # Numerical validation helper

    def check_numeric(
        column,
        rule_id,
        strict=False,
        integer=False,
    ):

        values = pd.to_numeric(
            df[column],
            errors="coerce",
        )

        valid = values.notna() & np.isfinite(values)

        if strict:
            valid = valid & values.gt(0)
        else:
            valid = valid & values.ge(0)

        if integer:
            valid = valid & values.mod(1).eq(0)

        record_errors(
            ~valid,
            rule_id,
            column,
            "Invalid numerical value",
        )

    # DQ007: Temperature

    check_numeric(
        "Air temperature [K]",
        "DQ007",
        strict=True,
    )

    check_numeric(
        "Process temperature [K]",
        "DQ007",
        strict=True,
    )

    # DQ008: Rotational speed

    check_numeric(
        "Rotational speed [rpm]",
        "DQ008",
        strict=True,
        integer=True,
    )

    # DQ009: Torque

    check_numeric(
        "Torque [Nm]",
        "DQ009",
    )

    # DQ010: Tool wear

    check_numeric(
        "Tool wear [min]",
        "DQ010",
        integer=True,
    )

    # DQ011: Binary failure indicators

    for column in FAILURE_COLUMNS:

        record_errors(
            ~df[column].isin([0, 1]),
            "DQ011",
            column,
            "Failure indicator must be 0 or 1",
        )

    # DQ012: Product ID consistency

    prefix_matches = (
        df["Product ID"]
        .astype("string")
        .str[0]
        .eq(df["Type"])
        .fillna(False)
    )

    record_errors(
        ~prefix_matches,
        "DQ012",
        "Product ID",
        "Product ID prefix does not match type",
    )

    # DQ013: UDI format

    check_numeric(
        "UDI",
        "DQ013",
        strict=True,
        integer=True,
    )

    # Separate valid and invalid records

    invalid_mask = df.index.isin(invalid_rows)

    accepted = df.loc[~invalid_mask].copy()

    quarantined = df.loc[invalid_mask].copy()

    error_report = pd.DataFrame(
        errors,
        columns=[
            "row_index",
            "UDI",
            "rule_id",
            "column",
            "invalid_value",
            "reason",
        ],
    )

    # Verify that no records disappeared

    assert len(accepted) + len(quarantined) == len(df)

    # Confirm accepted records satisfy batch rules

    if not accepted.empty:

        results = validate_dataset(accepted)

        if not all(result["passed"] for result in results):
            raise ValueError(
                "Accepted records failed batch validation"
            )

    return accepted, quarantined, error_report


def main():

    df = pd.read_csv(DATA_PATH)

    accepted, quarantined, errors = validate_rows(df)

    accepted.to_csv(
        PROJECT_ROOT / "data/processed/accepted_records.csv",
        index=False,
    )

    quarantined.to_csv(
        PROJECT_ROOT / "data/quarantine/quarantined_records.csv",
        index=False,
    )

    errors.to_csv(
        PROJECT_ROOT / "data/reports/validation_errors.csv",
        index=False,
    )

    print("\n===== ROW-LEVEL VALIDATION =====")

    print(f"Input records: {len(df)}")

    print(f"Accepted records: {len(accepted)}")

    print(f"Quarantined records: {len(quarantined)}")

    print(f"Total violations: {len(errors)}")

    print(
        f"Acceptance rate: "
        f"{len(accepted) / len(df) * 100:.2f}%"
    )

    print("\nReports generated successfully.")


if __name__ == "__main__":
    main()