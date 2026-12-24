import pytest

from pyspark.sql import functions as F

from src.lakehouse.classification import (
    classify_records,
    BUSINESS_COLUMN_MAPPING,
    FAILURE_COLUMNS,
)
from src.spark_processing.schema import SOURCE_SCHEMA


@pytest.fixture
def datasets(delta_spark):
    def build(rows):
        return delta_spark.createDataFrame(
            rows, SOURCE_SCHEMA
        )

    original = build([
        (1, "M001", "M", 298.1, 308.6,
         1551, 42.8, 0, 0, 0, 0, 0, 0, 0),
        (2, "L002", "L", 298.2, 308.7,
         1500, 40.0, 5, 0, 0, 0, 0, 0, 0),
    ])

    silver = original.select(*[
        (
            F.col(source).cast("boolean")
            if source in FAILURE_COLUMNS
            else F.col(source)
        ).alias(target)
        for source, target in BUSINESS_COLUMN_MAPPING.items()
    ])

    return original, silver


def test_identical_records(datasets):
    source, silver = datasets

    new, identical, conflicts = classify_records(
        source, silver
    )

    assert new.count() == 0
    assert identical.count() == 2
    assert conflicts.count() == 0


def test_new_records(datasets):
    source, silver = datasets

    incoming = (
        source.withColumn("UDI", F.col("UDI") + 10)
        .withColumn(
            "Product ID",
            F.concat(F.col("Product ID"), F.lit("NEW"))
        )
    )

    new, identical, conflicts = classify_records(
        incoming, silver
    )

    assert new.count() == 2
    assert identical.count() == 0
    assert conflicts.count() == 0


def test_modified_observation(datasets):
    source, silver = datasets

    incoming = source.withColumn(
        "Torque [Nm]", F.col("Torque [Nm]") + 5
    )

    new, identical, conflicts = classify_records(
        incoming, silver
    )

    assert new.count() == 0
    assert identical.count() == 0
    assert conflicts.count() == 2

    assert {
        r.conflict_reason for r in conflicts.collect()
    } == {"OBSERVATION_VALUE_CONFLICT"}


def test_product_collision(datasets):
    source, silver = datasets

    incoming = source.withColumn(
        "UDI", F.col("UDI") + 10
    )

    new, identical, conflicts = classify_records(
        incoming, silver
    )

    assert new.count() == 0
    assert identical.count() == 0
    assert conflicts.count() == 2

    assert {
        r.conflict_reason for r in conflicts.collect()
    } == {"PRODUCT_ID_COLLISION"}


def test_duplicate_incoming(datasets):
    source, silver = datasets

    with pytest.raises(ValueError, match="Duplicate incoming key"):
        classify_records(source.union(source), silver)


def test_duplicate_silver(datasets):
    source, silver = datasets

    with pytest.raises(ValueError, match="Duplicate Silver key"):
        classify_records(source, silver.union(silver))


def test_missing_source_column(datasets):
    source, silver = datasets

    with pytest.raises(ValueError, match="Missing source columns"):
        classify_records(source.drop("UDI"), silver)


def test_missing_silver_column(datasets):
    source, silver = datasets

    with pytest.raises(ValueError, match="Missing Silver columns"):
        classify_records(source, silver.drop("observation_id"))
