import pandas as pd
import pytest

from src.validation.validate_dataset import validate_dataset


@pytest.fixture
def valid_dataset():

    return pd.DataFrame({
        "UDI": [1, 2],
        "Product ID": ["M10001", "L10002"],
        "Type": ["M", "L"],
        "Air temperature [K]": [298.1, 299.2],
        "Process temperature [K]": [308.6, 309.1],
        "Rotational speed [rpm]": [1551, 1408],
        "Torque [Nm]": [42.8, 46.3],
        "Tool wear [min]": [0, 3],
        "Machine failure": [0, 0],
        "TWF": [0, 0],
        "HDF": [0, 0],
        "PWF": [0, 0],
        "OSF": [0, 0],
        "RNF": [0, 0],
    })


def get_rule_status(df, rule_id):

    results = validate_dataset(df)

    for result in results:

        if result["rule_id"] == rule_id:
            return result["passed"]

    raise AssertionError(f"Rule not executed: {rule_id}")


def test_valid_dataset(valid_dataset):

    results = validate_dataset(valid_dataset)

    assert len(results) == 13
    assert all(result["passed"] for result in results)


def test_missing_column(valid_dataset):

    df = valid_dataset.drop(columns=["Torque [Nm]"])

    assert get_rule_status(df, "DQ001") is False


def test_empty_dataset(valid_dataset):

    df = valid_dataset.iloc[0:0]

    assert get_rule_status(df, "DQ002") is False


def test_missing_value(valid_dataset):

    valid_dataset.loc[0, "Air temperature [K]"] = float("nan")

    assert get_rule_status(valid_dataset, "DQ003") is False


def test_duplicate_udi(valid_dataset):

    valid_dataset.loc[1, "UDI"] = 1

    assert get_rule_status(valid_dataset, "DQ004") is False


def test_duplicate_product_id(valid_dataset):

    valid_dataset.loc[1, "Product ID"] = "M10001"

    assert get_rule_status(valid_dataset, "DQ005") is False


def test_invalid_product_type(valid_dataset):

    valid_dataset.loc[0, "Type"] = "X"

    assert get_rule_status(valid_dataset, "DQ006") is False


def test_negative_temperature(valid_dataset):

    valid_dataset.loc[0, "Air temperature [K]"] = -50

    assert get_rule_status(valid_dataset, "DQ007") is False


def test_negative_speed(valid_dataset):

    valid_dataset.loc[0, "Rotational speed [rpm]"] = -500

    assert get_rule_status(valid_dataset, "DQ008") is False


def test_negative_torque(valid_dataset):

    valid_dataset.loc[0, "Torque [Nm]"] = -10

    assert get_rule_status(valid_dataset, "DQ009") is False


def test_negative_tool_wear(valid_dataset):

    valid_dataset.loc[0, "Tool wear [min]"] = -5

    assert get_rule_status(valid_dataset, "DQ010") is False


def test_invalid_failure_indicator(valid_dataset):

    valid_dataset.loc[0, "Machine failure"] = 5

    assert get_rule_status(valid_dataset, "DQ011") is False


def test_inconsistent_product_id(valid_dataset):

    valid_dataset.loc[0, "Product ID"] = "H10001"

    assert get_rule_status(valid_dataset, "DQ012") is False


def test_zero_tool_wear(valid_dataset):

    valid_dataset.loc[0, "Tool wear [min]"] = 0

    assert get_rule_status(valid_dataset, "DQ010") is True


def test_nonnumeric_temperature(valid_dataset):

    valid_dataset["Air temperature [K]"] = (
        valid_dataset["Air temperature [K]"].astype(object)
    )

    valid_dataset.loc[0, "Air temperature [K]"] = "invalid"

    assert get_rule_status(valid_dataset, "DQ007") is False

def test_infinite_temperature(valid_dataset):
    valid_dataset.loc[0, "Air temperature [K]"] = float("inf")
    assert get_rule_status(valid_dataset, "DQ007") is False


def test_infinite_torque(valid_dataset):
    valid_dataset.loc[0, "Torque [Nm]"] = float("inf")
    assert get_rule_status(valid_dataset, "DQ009") is False


def test_negative_udi(valid_dataset):
    valid_dataset.loc[0, "UDI"] = -100
    assert get_rule_status(valid_dataset, "DQ013") is False


def test_decimal_udi(valid_dataset):
    valid_dataset["UDI"] = valid_dataset["UDI"].astype(float)
    valid_dataset.loc[0, "UDI"] = 1.5
    assert get_rule_status(valid_dataset, "DQ013") is False


def test_decimal_rotational_speed(valid_dataset):
    valid_dataset["Rotational speed [rpm]"] = (
        valid_dataset["Rotational speed [rpm]"].astype(float)
    )
    valid_dataset.loc[0, "Rotational speed [rpm]"] = 1500.5
    assert get_rule_status(valid_dataset, "DQ008") is False   