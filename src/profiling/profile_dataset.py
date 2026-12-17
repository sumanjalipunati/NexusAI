from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_PATH = PROJECT_ROOT / "data" / "raw" / "ai4i2020.csv"


def profile_dataset():

    df = pd.read_csv(DATA_PATH)

    print("\n===== DATASET OVERVIEW =====")
    print(f"Total rows: {len(df)}")
    print(f"Total columns: {len(df.columns)}")

    print("\n===== FIRST FIVE RECORDS =====")
    print(df.head().to_string())

    print("\n===== COLUMN NAMES =====")
    print(df.columns.tolist())

    print("\n===== DATA TYPES =====")
    print(df.dtypes)

    print("\n===== MISSING VALUES =====")
    print(df.isnull().sum())

    print("\n===== DUPLICATE ROWS =====")
    print(df.duplicated().sum())

    print("\n===== UNIQUE VALUES =====")
    print(df.nunique())

    print("\n===== STATISTICAL SUMMARY =====")
    print(df.describe().to_string())


if __name__ == "__main__":
    profile_dataset()