from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "ai4i2020.csv"
)

TEST_DIRECTORY = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "test_data"
)


def create_test_data():

    TEST_DIRECTORY.mkdir(
        parents=True,
        exist_ok=True,
    )

    original = pd.read_csv(SOURCE_FILE)

    # Scenario 1: Invalid source records.

    invalid = original.copy()

    invalid.loc[
        invalid["UDI"] == 1,
        "Rotational speed [rpm]"
    ] = -100

    invalid.loc[
        invalid["UDI"] == 2,
        "Torque [Nm]"
    ] = -5

    invalid.loc[
        invalid["UDI"] == 3,
        "Machine failure"
    ] = 2

    invalid_file = (
        TEST_DIRECTORY
        / "invalid_records.csv"
    )

    invalid.to_csv(
        invalid_file,
        index=False,
    )

    # Scenario 2: Valid but conflicting record.

    conflicting = original.copy()

    conflicting.loc[
        conflicting["UDI"] == 1,
        "Torque [Nm]"
    ] = 50.0

    conflict_file = (
        TEST_DIRECTORY
        / "conflicting_records.csv"
    )

    conflicting.to_csv(
        conflict_file,
        index=False,
    )

    print("TEST DATA GENERATION: SUCCESS")
    print(f"Invalid dataset: {invalid_file}")
    print(f"Conflict dataset: {conflict_file}")
    print(f"Records per dataset: {len(original)}")
    print("Original dataset remains unchanged")


if __name__ == "__main__":
    create_test_data()