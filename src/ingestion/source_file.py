import hashlib
from io import BytesIO
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_SOURCE_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "ai4i2020.csv"
)


def read_source_file(file_path):

    file_path = Path(file_path)

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Source file not found: {file_path}"
        )

    file_content = file_path.read_bytes()

    if not file_content:
        raise ValueError("Source file is empty")

    file_hash = hashlib.sha256(
        file_content
    ).hexdigest()

    dataframe = pd.read_csv(
        BytesIO(file_content)
    )

    metadata = {
        "source_file_name": file_path.name,
        "source_file_hash": file_hash,
        "file_size_bytes": len(file_content),
        "records_read": len(dataframe),
    }

    return dataframe, metadata


def inspect_source_file():

    dataframe, metadata = read_source_file(
        DEFAULT_SOURCE_FILE
    )

    print("SOURCE FILE INSPECTION: SUCCESS")

    for key, value in metadata.items():
        print(f"{key}: {value}")

    print(f"Columns: {len(dataframe.columns)}")


if __name__ == "__main__":
    inspect_source_file()