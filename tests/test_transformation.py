from datetime import datetime, timezone

import pandas as pd
import pytest

from src.transformation.transform_dataset import (
    transform_dataset,
    COLUMN_MAPPING,
    INTEGER_COLUMNS,
    FLOAT_COLUMNS,
    BOOLEAN_COLUMNS,
)


RUN_ID = "test-run-001"

PROCESSED_AT = datetime(
    2026, 12, 17, 10, 0, 0,
    tzinfo=timezone.utc,
)


@pytest.fixture
def sample_dataset():

    return pd.DataFrame({
        "UDI": [1, 2],
        "Product ID": ["M10001", "L10002"],
        "Type": ["M", "L"],
        "Air temperature [K]": [298.1, 299.2],
        "Process temperature [K]": [308.6, 309.1],
        "Rotational speed [rpm]": [1551, 1408],
        "Torque [Nm]": [42.8, 46.3],
        "Tool wear [min]": [0, 3],
        "Machine failure": [0, 1],
        "TWF": [0, 1],
        "HDF": [0, 0],
        "PWF": [0, 0],
        "OSF": [0, 0],
        "RNF": [0, 0],
    })


@pytest.fixture
def transformed(sample_dataset):

    return transform_dataset(
        sample_dataset,
        RUN_ID,
        PROCESSED_AT,
    )


def test_record_count(sample_dataset, transformed):

    assert len(transformed) == len(sample_dataset)


def test_column_count(transformed):

    assert len(transformed.columns) == 21


def test_standardized_column_names(transformed):

    expected_columns = list(COLUMN_MAPPING.values()) + [
        "air_temperature_c",
        "process_temperature_c",
        "temperature_difference_k",
        "mechanical_power_kw",
        "source_system",
        "ingestion_run_id",
        "processed_at_utc",
    ]

    assert transformed.columns.tolist() == expected_columns


def test_integer_types(transformed):

    for column in INTEGER_COLUMNS:

        assert pd.api.types.is_integer_dtype(
            transformed[column]
        )


def test_float_types(transformed):

    for column in FLOAT_COLUMNS:

        assert pd.api.types.is_float_dtype(
            transformed[column]
        )


def test_boolean_conversion(transformed):

    for column in BOOLEAN_COLUMNS:

        assert pd.api.types.is_bool_dtype(
            transformed[column]
        )

    assert transformed["machine_failure"].tolist() == [
        False, True
    ]

    assert transformed["tool_wear_failure"].tolist() == [
        False, True
    ]


def test_celsius_conversion(transformed):

    assert transformed.loc[
        0, "air_temperature_c"
    ] == pytest.approx(24.95)

    assert transformed.loc[
        0, "process_temperature_c"
    ] == pytest.approx(35.45)


def test_temperature_difference(transformed):

    assert transformed.loc[
        0, "temperature_difference_k"
    ] == pytest.approx(10.5)


def test_mechanical_power(transformed):

    assert transformed.loc[
        0, "mechanical_power_kw"
    ] == pytest.approx(6.9516, abs=0.0001)


def test_source_system(transformed):

    assert (
        transformed["source_system"]
        == "uci_ai4i_2020"
    ).all()


def test_run_identifier(transformed):

    assert (
        transformed["ingestion_run_id"] == RUN_ID
    ).all()


def test_utc_timestamp(transformed):

    assert (
        transformed["processed_at_utc"]
        == PROCESSED_AT
    ).all()

    assert str(
        transformed["processed_at_utc"].dt.tz
    ) == "UTC"


def test_original_data_unchanged(sample_dataset):

    original = sample_dataset.copy(deep=True)

    transform_dataset(
        sample_dataset,
        RUN_ID,
        PROCESSED_AT,
    )

    pd.testing.assert_frame_equal(
        sample_dataset,
        original,
    )


def test_invalid_input_rejected(sample_dataset):

    sample_dataset.loc[0, "Torque [Nm]"] = -10

    with pytest.raises(
        ValueError,
        match="Input validation failed",
    ):

        transform_dataset(
            sample_dataset,
            RUN_ID,
            PROCESSED_AT,
        )


def test_deterministic_transformation(sample_dataset):

    first = transform_dataset(
        sample_dataset,
        RUN_ID,
        PROCESSED_AT,
    )

    second = transform_dataset(
        sample_dataset,
        RUN_ID,
        PROCESSED_AT,
    )

    pd.testing.assert_frame_equal(first, second)