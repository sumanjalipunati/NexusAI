import csv
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.spark_processing.schema import (
    SOURCE_SCHEMA,
    REQUIRED_COLUMNS,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_SOURCE_FILE = (
    PROJECT_ROOT / "data" / "raw" / "ai4i2020.csv"
)


def read_source_csv(
    spark: SparkSession,
    file_path: str | Path = DEFAULT_SOURCE_FILE,
) -> DataFrame:

    source = Path(file_path).resolve()

    if not source.is_file():
        raise FileNotFoundError(
            f"Source file not found: {source}"
        )

    if source.stat().st_size == 0:
        raise ValueError(
            f"Source file is empty: {source}"
        )

    with source.open(
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:
        reader = csv.reader(file)
        header = next(reader, None)

    if tuple(header or []) != REQUIRED_COLUMNS:
        raise ValueError(
            "CSV header does not match the source schema"
        )

    dataframe = (
        spark.read
        .schema(SOURCE_SCHEMA)
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .csv(source.as_uri())
    )

    return dataframe
