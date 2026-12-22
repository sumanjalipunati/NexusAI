import csv

import pytest

from pyspark.sql.types import (
    IntegerType,
    DoubleType,
    StringType,
)

from src.spark_processing.schema import (
    SOURCE_SCHEMA,
    REQUIRED_COLUMNS,
    FAILURE_COLUMNS,
    ALLOWED_PRODUCT_TYPES,
)

from src.spark_processing.reader import read_source_csv


VALID_ROW = [
    1, "M14860", "M",
    298.1, 308.6, 1551,
    42.8, 0,
    0, 0, 0, 0, 0, 0,
]


def write_csv(path, header, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(header)
        writer.writerows(rows)

    return path


def test_schema_column_count():
    assert len(SOURCE_SCHEMA.fields) == 14


def test_schema_data_types():
    assert SOURCE_SCHEMA["UDI"].dataType == IntegerType()
    assert SOURCE_SCHEMA["Product ID"].dataType == StringType()
    assert SOURCE_SCHEMA["Type"].dataType == StringType()

    for column in (
        "Air temperature [K]",
        "Process temperature [K]",
        "Torque [Nm]",
    ):
        assert SOURCE_SCHEMA[column].dataType == DoubleType()

    for column in (
        "Rotational speed [rpm]",
        "Tool wear [min]",
        *FAILURE_COLUMNS,
    ):
        assert SOURCE_SCHEMA[column].dataType == IntegerType()


def test_allowed_product_types():
    assert ALLOWED_PRODUCT_TYPES == ("L", "M", "H")


def test_valid_csv(spark, tmp_path):
    path = write_csv(
        tmp_path / "valid.csv",
        REQUIRED_COLUMNS,
        [VALID_ROW],
    )

    dataframe = read_source_csv(spark, path)

    assert dataframe.count() == 1
    assert dataframe.schema == SOURCE_SCHEMA
    assert dataframe.columns == list(REQUIRED_COLUMNS)

    row = dataframe.first()

    assert row["UDI"] == 1
    assert row["Product ID"] == "M14860"
    assert row["Torque [Nm]"] == pytest.approx(42.8)


def test_missing_file(spark, tmp_path):
    with pytest.raises(FileNotFoundError):
        read_source_csv(
            spark,
            tmp_path / "missing.csv",
        )


def test_empty_file(spark, tmp_path):
    path = tmp_path / "empty.csv"
    path.touch()

    with pytest.raises(ValueError, match="empty"):
        read_source_csv(spark, path)


@pytest.mark.parametrize(
    "header",
    [
        REQUIRED_COLUMNS[:-1],
        REQUIRED_COLUMNS + ("Unexpected",),
        tuple(reversed(REQUIRED_COLUMNS)),
        ("Wrong UDI",) + REQUIRED_COLUMNS[1:],
    ],
)
def test_invalid_header(spark, tmp_path, header):
    path = write_csv(
        tmp_path / "invalid_header.csv",
        header,
        [],
    )

    with pytest.raises(ValueError, match="header"):
        read_source_csv(spark, path)


def test_invalid_numeric_value(spark, tmp_path):
    row = VALID_ROW.copy()
    row[5] = "invalid_speed"

    path = write_csv(
        tmp_path / "invalid_numeric.csv",
        REQUIRED_COLUMNS,
        [row],
    )

    dataframe = read_source_csv(spark, path)

    with pytest.raises(Exception, match="MALFORMED_RECORD_IN_PARSING"):
        dataframe.collect()


def test_header_only_csv(spark, tmp_path):
    path = write_csv(
        tmp_path / "header_only.csv",
        REQUIRED_COLUMNS,
        [],
    )

    dataframe = read_source_csv(spark, path)

    assert dataframe.count() == 0
    assert dataframe.schema == SOURCE_SCHEMA
