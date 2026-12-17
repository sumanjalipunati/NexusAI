from pathlib import Path

import numpy as np
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_PATH = PROJECT_ROOT / "data" / "raw" / "ai4i2020.csv"


REQUIRED_COLUMNS = [
    "UDI",
    "Product ID",
    "Type",
    "Air temperature [K]",
    "Process temperature [K]",
    "Rotational speed [rpm]",
    "Torque [Nm]",
    "Tool wear [min]",
    "Machine failure",
    "TWF",
    "HDF",
    "PWF",
    "OSF",
    "RNF",
]


FAILURE_COLUMNS = [
    "Machine failure",
    "TWF",
    "HDF",
    "PWF",
    "OSF",
    "RNF",
]


def valid_numeric(series, minimum=0, strict=False, integer=False):

    values = pd.to_numeric(series, errors="coerce")

    if not values.notna().all():
        return False

    if not np.isfinite(values).all():
        return False

    if strict:
        if not values.gt(minimum).all():
            return False
    else:
        if not values.ge(minimum).all():
            return False

    if integer:
        if not values.mod(1).eq(0).all():
            return False

    return True


def validate_dataset(df):

    results = []

    def check(rule_id, description, passed):

        results.append({
            "rule_id": rule_id,
            "description": description,
            "passed": bool(passed),
        })

    check(
        "DQ001",
        "All required columns exist",
        all(col in df.columns for col in REQUIRED_COLUMNS),
    )

    check(
        "DQ002",
        "Dataset is not empty",
        not df.empty,
    )

    if not all(result["passed"] for result in results):
        return results

    check(
        "DQ003",
        "No missing required values",
        df[REQUIRED_COLUMNS].notna().all().all(),
    )

    check(
        "DQ004",
        "UDI is unique",
        df["UDI"].is_unique,
    )

    check(
        "DQ005",
        "Product ID is unique",
        df["Product ID"].is_unique,
    )

    check(
        "DQ006",
        "Valid product categories",
        df["Type"].isin(["L", "M", "H"]).all(),
    )

    check(
        "DQ007",
        "Valid finite temperatures",
        valid_numeric(
            df["Air temperature [K]"],
            strict=True,
        )
        and valid_numeric(
            df["Process temperature [K]"],
            strict=True,
        ),
    )

    check(
        "DQ008",
        "Valid integer rotational speed",
        valid_numeric(
            df["Rotational speed [rpm]"],
            strict=True,
            integer=True,
        ),
    )

    check(
        "DQ009",
        "Valid finite torque",
        valid_numeric(df["Torque [Nm]"]),
    )

    check(
        "DQ010",
        "Valid integer tool wear",
        valid_numeric(
            df["Tool wear [min]"],
            integer=True,
        ),
    )

    check(
        "DQ011",
        "Valid binary failure indicators",
        df[FAILURE_COLUMNS].isin([0, 1]).all().all(),
    )

    check(
        "DQ012",
        "Product ID prefix matches product type",
        df["Product ID"].astype("string")
        .str[0].eq(df["Type"]).fillna(False).all(),
    )

    check(
        "DQ013",
        "UDI is a positive integer",
        valid_numeric(
            df["UDI"],
            strict=True,
            integer=True,
        ),
    )

    return results


def main():

    df = pd.read_csv(DATA_PATH)

    results = validate_dataset(df)

    print("\n===== DATA QUALITY REPORT =====")

    for result in results:

        status = "PASS" if result["passed"] else "FAIL"

        print(
            f'{result["rule_id"]} | '
            f'{status} | '
            f'{result["description"]}'
        )

    passed = sum(result["passed"] for result in results)

    failed = len(results) - passed

    print("\n===== SUMMARY =====")
    print(f"Records: {len(df)}")
    print(f"Checks executed: {len(results)}")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")

    if failed:
        print("Dataset status: REJECTED")
        raise SystemExit(1)

    print("Dataset status: ACCEPTED")


if __name__ == "__main__":
    main()