import pandas as pd
import pytest

from src.validation.row_validation import validate_rows


@pytest.fixture
def sample_dataset():
    return pd.DataFrame({
        "UDI": [1, 2, 3, 4],
        "Product ID": ["M10001", "L10002", "H10003", "M10004"],
        "Type": ["M", "L", "H", "M"],
        "Air temperature [K]": [298.1, 299.2, 300.1, 301.2],
        "Process temperature [K]": [308.6, 309.1, 310.2, 311.1],
        "Rotational speed [rpm]": [1551, 1408, 1600, 1700],
        "Torque [Nm]": [42.8, 46.3, 40.1, 35.5],
        "Tool wear [min]": [0, 3, 5, 8],
        "Machine failure": [0, 0, 0, 0],
        "TWF": [0, 0, 0, 0],
        "HDF": [0, 0, 0, 0],
        "PWF": [0, 0, 0, 0],
        "OSF": [0, 0, 0, 0],
        "RNF": [0, 0, 0, 0],
    })


def test_all_valid_records(sample_dataset):
    accepted, quarantined, errors = validate_rows(sample_dataset)

    assert len(accepted) == 4
    assert len(quarantined) == 0
    assert len(errors) == 0


def test_single_invalid_record(sample_dataset):
    sample_dataset.loc[1, "Air temperature [K]"] = -50

    accepted, quarantined, errors = validate_rows(sample_dataset)

    assert len(accepted) == 3
    assert len(quarantined) == 1
    assert quarantined["UDI"].tolist() == [2]
    assert "DQ007" in errors["rule_id"].tolist()


def test_multiple_invalid_records(sample_dataset):
    sample_dataset.loc[1, "Air temperature [K]"] = -50
    sample_dataset.loc[2, "Torque [Nm]"] = -10

    accepted, quarantined, errors = validate_rows(sample_dataset)

    assert len(accepted) == 2
    assert len(quarantined) == 2
    assert len(errors) == 2


def test_multiple_errors_same_record(sample_dataset):
    sample_dataset.loc[1, "Air temperature [K]"] = -50
    sample_dataset.loc[1, "Torque [Nm]"] = -10

    accepted, quarantined, errors = validate_rows(sample_dataset)

    assert len(accepted) == 3
    assert len(quarantined) == 1
    assert len(errors) == 2


def test_duplicate_identifiers(sample_dataset):
    sample_dataset.loc[1, "UDI"] = 1

    accepted, quarantined, errors = validate_rows(sample_dataset)

    assert len(accepted) == 2
    assert len(quarantined) == 2
    assert quarantined["UDI"].tolist() == [1, 1]
    assert "DQ004" in errors["rule_id"].tolist()


def test_no_data_loss(sample_dataset):
    sample_dataset.loc[0, "Torque [Nm]"] = -10

    accepted, quarantined, errors = validate_rows(sample_dataset)

    assert len(accepted) + len(quarantined) == len(sample_dataset)


def test_missing_required_column(sample_dataset):
    df = sample_dataset.drop(columns=["Torque [Nm]"])

    with pytest.raises(ValueError, match="Missing required columns"):
        validate_rows(df)


def test_empty_dataset(sample_dataset):
    df = sample_dataset.iloc[0:0]

    with pytest.raises(ValueError, match="Dataset is empty"):
        validate_rows(df)


def test_all_records_invalid(sample_dataset):
    sample_dataset["Torque [Nm]"] = -10.0

    accepted, quarantined, errors = validate_rows(sample_dataset)

    assert len(accepted) == 0
    assert len(quarantined) == 4
    assert len(errors) == 4


def test_original_data_unchanged(sample_dataset):
    original = sample_dataset.copy(deep=True)

    validate_rows(sample_dataset)

    pd.testing.assert_frame_equal(sample_dataset, original)