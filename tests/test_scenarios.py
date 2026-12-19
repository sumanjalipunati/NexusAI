import pytest

from src.ingestion.scenarios import resolve_source_file
from src.ingestion.source_file import DEFAULT_SOURCE_FILE


@pytest.mark.parametrize(
    "scenario,expected_name",
    [
        ("normal", "ai4i2020.csv"),
        ("invalid", "invalid_records.csv"),
        ("conflict", "conflicting_records.csv"),
        ("empty", "empty_records.csv"),
        ("missing", "missing_records.csv"),
    ],
)
def test_supported_scenarios(scenario, expected_name):
    assert resolve_source_file(scenario).name == expected_name


def test_normal_source_path():
    assert resolve_source_file("normal") == DEFAULT_SOURCE_FILE


@pytest.mark.parametrize(
    "scenario",
    [
        "unknown",
        "",
        "../secret.csv",
        "/etc/passwd",
        "NORMAL",
    ],
)
def test_unsupported_scenarios(scenario):
    with pytest.raises(ValueError, match="Unsupported ingestion scenario"):
        resolve_source_file(scenario)


@pytest.mark.parametrize(
    "scenario",
    ["invalid", "conflict", "empty", "missing"],
)
def test_test_data_directory(scenario):
    expected_directory = DEFAULT_SOURCE_FILE.parent / "test_data"

    assert resolve_source_file(scenario).parent == expected_directory
