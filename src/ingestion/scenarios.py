from pathlib import Path

from src.ingestion.source_file import DEFAULT_SOURCE_FILE


TEST_DATA_DIRECTORY = DEFAULT_SOURCE_FILE.parent / "test_data"

ALLOWED_SCENARIOS = {
    "normal": DEFAULT_SOURCE_FILE,
    "invalid": TEST_DATA_DIRECTORY / "invalid_records.csv",
    "conflict": TEST_DATA_DIRECTORY / "conflicting_records.csv",
    "empty": TEST_DATA_DIRECTORY / "empty_records.csv",
    "missing": TEST_DATA_DIRECTORY / "missing_records.csv",
}


def resolve_source_file(scenario: str) -> Path:
    if scenario not in ALLOWED_SCENARIOS:
        raise ValueError(f"Unsupported ingestion scenario: {scenario}")

    return ALLOWED_SCENARIOS[scenario]
