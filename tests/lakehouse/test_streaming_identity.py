import pytest

from src.lakehouse.streaming_identity import (
    validate_table_identity,
)


@pytest.fixture
def tables(delta_spark, tmp_path):
    bronze = str(tmp_path / "bronze" / "messages")
    outcome = str(tmp_path / "silver" / "outcomes")

    for path in [bronze, outcome]:
        (
            delta_spark.range(5)
            .write.format("delta")
            .mode("errorifexists")
            .save(path)
        )

    return tmp_path, bronze, outcome


def test_missing_registry(delta_spark, tables):
    with pytest.raises(ValueError, match="registry is missing"):
        validate_table_identity(delta_spark, *tables)


def test_registration(delta_spark, tables):
    result = validate_table_identity(
        delta_spark, *tables, allow_registration=True
    )

    assert result["status"] == "VERIFIED"
    assert result["bronze_table_id"]
    assert result["outcome_table_id"]


def test_repeated_verification(delta_spark, tables):
    first = validate_table_identity(
        delta_spark, *tables, allow_registration=True
    )

    second = validate_table_identity(
        delta_spark, *tables
    )

    assert first == second


def test_bronze_identity_mismatch(delta_spark, tables):
    root, bronze, outcome = tables

    validate_table_identity(
        delta_spark, *tables, allow_registration=True
    )

    with pytest.raises(ValueError, match="Bronze table identity mismatch"):
        validate_table_identity(
            delta_spark, root, outcome, outcome
        )


def test_outcome_identity_mismatch(delta_spark, tables):
    root, bronze, outcome = tables

    validate_table_identity(
        delta_spark, *tables, allow_registration=True
    )

    with pytest.raises(ValueError, match="Outcome table identity mismatch"):
        validate_table_identity(
            delta_spark, root, bronze, bronze
        )


def test_normal_append_allowed(delta_spark, tables):
    root, bronze, outcome = tables

    first = validate_table_identity(
        delta_spark, *tables, allow_registration=True
    )

    (
        delta_spark.range(5, 10)
        .write.format("delta")
        .mode("append")
        .save(bronze)
    )

    second = validate_table_identity(
        delta_spark, *tables
    )

    assert first == second
