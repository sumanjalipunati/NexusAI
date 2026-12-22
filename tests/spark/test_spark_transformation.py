import math

from datetime import datetime, timezone, timedelta

import pytest

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    DoubleType,
    StringType,
    TimestampType,
)

from src.spark_processing.schema import SOURCE_SCHEMA

from src.spark_processing.transformation import (
    transform_dataset,
    BOOLEAN_COLUMNS,
    STANDARDIZED_COLUMNS,
)


RUN_ID = "12345678-1234-4234-8234-123456789abc"

PROCESSED_AT = datetime(
    2026, 12, 22, 10, 0, 0,
    tzinfo=timezone.utc,
)


@pytest.fixture
def source_dataframe(spark):
    return spark.createDataFrame(
        [
            (
                1, "M14860", "M",
                298.1, 308.6, 1551,
                42.8, 0,
                0, 0, 0, 0, 0, 0,
            ),
            (
                2, "L14861", "L",
                300.0, 310.0, 1500,
                40.0, 100,
                1, 1, 0, 1, 0, 1,
            ),
        ],
        SOURCE_SCHEMA,
    )


@pytest.fixture
def transformed(source_dataframe):
    return transform_dataset(
        source_dataframe,
        RUN_ID,
        PROCESSED_AT,
    )


def test_output_column_count(transformed):
    assert len(transformed.columns) == 21


def test_output_column_order(transformed):
    assert tuple(transformed.columns) == STANDARDIZED_COLUMNS


def test_record_count(source_dataframe, transformed):
    assert transformed.count() == source_dataframe.count()


def test_observation_ids(transformed):
    assert {
        row["observation_id"]
        for row in transformed.collect()
    } == {1, 2}


def test_standardized_values(transformed):
    row = transformed.filter(
        F.col("observation_id") == 1
    ).first()

    assert row["product_id"] == "M14860"
    assert row["product_type"] == "M"
    assert row["rotational_speed_rpm"] == 1551
    assert row["torque_nm"] == pytest.approx(42.8)


@pytest.mark.parametrize(
    "column",
    [
        "observation_id",
        "rotational_speed_rpm",
        "tool_wear_min",
    ],
)
def test_integer_types(transformed, column):
    assert transformed.schema[column].dataType == LongType()


@pytest.mark.parametrize("column", BOOLEAN_COLUMNS)
def test_boolean_types(transformed, column):
    assert transformed.schema[column].dataType == BooleanType()


def test_boolean_values(transformed):
    rows = {
        row["observation_id"]: row
        for row in transformed.collect()
    }

    assert all(
        rows[1][column] is False
        for column in BOOLEAN_COLUMNS
    )

    assert [
        rows[2][column]
        for column in BOOLEAN_COLUMNS
    ] == [True, True, False, True, False, True]


@pytest.mark.parametrize(
    "column,expected",
    [
        ("air_temperature_c", 24.95),
        ("process_temperature_c", 35.45),
        ("temperature_difference_k", 10.50),
    ],
)
def test_temperature_calculations(
    transformed, column, expected
):
    row = transformed.filter(
        F.col("observation_id") == 1
    ).first()

    assert row[column] == pytest.approx(expected)


def test_mechanical_power(transformed):
    rows = transformed.collect()

    for row in rows:
        expected = round(
            row["torque_nm"]
            * 2
            * math.pi
            * row["rotational_speed_rpm"]
            / 60000,
            4,
        )

        assert row["mechanical_power_kw"] == pytest.approx(
            expected, abs=1e-9
        )


@pytest.mark.parametrize(
    "column",
    [
        "air_temperature_c",
        "process_temperature_c",
        "temperature_difference_k",
        "mechanical_power_kw",
    ],
)
def test_derived_column_types(transformed, column):
    assert transformed.schema[column].dataType == DoubleType()


def test_source_system(transformed):
    assert {
        row["source_system"]
        for row in transformed.collect()
    } == {"uci_ai4i_2020"}

    assert (
        transformed.schema["source_system"].dataType
        == StringType()
    )


def test_run_id(transformed):
    assert {
        row["ingestion_run_id"]
        for row in transformed.collect()
    } == {RUN_ID}

    assert (
        transformed.schema["ingestion_run_id"].dataType
        == StringType()
    )


def test_processing_timestamp(transformed):
    assert (
        transformed.schema["processed_at_utc"].dataType
        == TimestampType()
    )

    expected = int(PROCESSED_AT.timestamp() * 1000000)

    actual = transformed.select(
        F.unix_micros("processed_at_utc").alias("micros")
    ).collect()

    assert all(
        row["micros"] == expected
        for row in actual
    )


def test_timezone_conversion(source_dataframe):
    local_time = datetime(
        2026, 12, 22, 11, 0, 0,
        tzinfo=timezone(timedelta(hours=1)),
    )

    result = transform_dataset(
        source_dataframe,
        RUN_ID,
        local_time,
    )

    actual = result.select(
        F.unix_micros("processed_at_utc").alias("micros")
    ).first()["micros"]

    assert actual == int(
        PROCESSED_AT.timestamp() * 1000000
    )


def test_invalid_run_id(source_dataframe):
    with pytest.raises(ValueError):
        transform_dataset(
            source_dataframe,
            "invalid-uuid",
            PROCESSED_AT,
        )


def test_naive_timestamp(source_dataframe):
    with pytest.raises(ValueError, match="timezone-aware"):
        transform_dataset(
            source_dataframe,
            RUN_ID,
            datetime(2026, 12, 22),
        )


def test_invalid_source_columns(source_dataframe):
    with pytest.raises(ValueError, match="Unexpected"):
        transform_dataset(
            source_dataframe.drop("RNF"),
            RUN_ID,
            PROCESSED_AT,
        )


def test_source_not_modified(source_dataframe):
    original_columns = source_dataframe.columns.copy()
    original_rows = source_dataframe.collect()

    result = transform_dataset(
        source_dataframe,
        RUN_ID,
        PROCESSED_AT,
    )

    assert result.count() == 2
    assert source_dataframe.columns == original_columns
    assert source_dataframe.collect() == original_rows
