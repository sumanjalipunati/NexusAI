import pytest

from pyspark.sql import functions as F

from src.spark_processing.schema import SOURCE_SCHEMA
from src.spark_processing.validation import validate_rows


VALID_ROW = [
    1, "M14860", "M",
    298.1, 308.6, 1551,
    42.8, 0,
    0, 0, 0, 0, 0, 0,
]


def make_row(udi=1, product_id="M14860", **changes):
    row = dict(zip(SOURCE_SCHEMA.fieldNames(), VALID_ROW))

    row["UDI"] = udi
    row["Product ID"] = product_id
    row.update(changes)

    return tuple(
        row[column]
        for column in SOURCE_SCHEMA.fieldNames()
    )


def test_valid_records(spark):
    dataframe = spark.createDataFrame(
        [
            make_row(1, "M14860"),
            make_row(2, "M14861"),
        ],
        SOURCE_SCHEMA,
    )

    accepted, quarantined, report = validate_rows(dataframe)

    assert accepted.count() == 2
    assert quarantined.count() == 0
    assert report.count() == 0


def test_dq001_missing_column(spark):
    dataframe = spark.createDataFrame(
        [make_row()],
        SOURCE_SCHEMA,
    ).drop("RNF")

    with pytest.raises(ValueError, match="DQ001"):
        validate_rows(dataframe)


def test_dq001_wrong_data_type(spark):
    dataframe = spark.createDataFrame(
        [make_row()],
        SOURCE_SCHEMA,
    ).withColumn("UDI", F.col("UDI").cast("string"))

    with pytest.raises(ValueError, match="DQ001"):
        validate_rows(dataframe)


def test_dq002_empty_dataset(spark):
    dataframe = spark.createDataFrame([], SOURCE_SCHEMA)

    with pytest.raises(ValueError, match="DQ002"):
        validate_rows(dataframe)


@pytest.mark.parametrize(
    "column,value,expected_rules",
    [
        ("Torque [Nm]", None, {"DQ003", "DQ009"}),
        ("Type", "X", {"DQ006", "DQ012"}),
        ("Air temperature [K]", -10.0, {"DQ007"}),
        ("Process temperature [K]", 0.0, {"DQ007"}),
        ("Rotational speed [rpm]", -100, {"DQ008"}),
        ("Rotational speed [rpm]", 0, {"DQ008"}),
        ("Torque [Nm]", -5.0, {"DQ009"}),
        ("Tool wear [min]", -1, {"DQ010"}),
        ("Machine failure", 2, {"DQ011"}),
        ("TWF", -1, {"DQ011"}),
        ("HDF", 2, {"DQ011"}),
        ("PWF", 2, {"DQ011"}),
        ("OSF", 2, {"DQ011"}),
        ("RNF", 2, {"DQ011"}),
        ("Product ID", "L14860", {"DQ012"}),
        ("UDI", 0, {"DQ013"}),
        ("UDI", -1, {"DQ013"}),
        ("Torque [Nm]", float("nan"), {"DQ003", "DQ009"}),
        ("Torque [Nm]", float("inf"), {"DQ009"}),
        ("Air temperature [K]", float("inf"), {"DQ007"}),
        ("Torque [Nm]", float("-inf"), {"DQ009"}),
    ],
)
def test_individual_quality_rules(
    spark, column, value, expected_rules
):
    dataframe = spark.createDataFrame(
        [make_row(**{column: value})],
        SOURCE_SCHEMA,
    )

    accepted, quarantined, report = validate_rows(dataframe)

    rejected = quarantined.collect()

    assert accepted.count() == 0
    assert len(rejected) == 1
    assert set(rejected[0]["validation_errors"]) == expected_rules

    actual_rules = {
        row["rule_id"]
        for row in report.collect()
    }

    assert actual_rules == expected_rules


def test_dq004_duplicate_observation_id(spark):
    dataframe = spark.createDataFrame(
        [
            make_row(1, "M14860"),
            make_row(1, "M14861"),
        ],
        SOURCE_SCHEMA,
    )

    accepted, quarantined, report = validate_rows(dataframe)

    assert accepted.count() == 0
    assert quarantined.count() == 2
    assert report.count() == 2

    assert {
        row["rule_id"] for row in report.collect()
    } == {"DQ004"}


def test_dq005_duplicate_product_id(spark):
    dataframe = spark.createDataFrame(
        [
            make_row(1, "M14860"),
            make_row(2, "M14860"),
        ],
        SOURCE_SCHEMA,
    )

    accepted, quarantined, report = validate_rows(dataframe)

    assert accepted.count() == 0
    assert quarantined.count() == 2
    assert report.count() == 2

    assert {
        row["rule_id"] for row in report.collect()
    } == {"DQ005"}


def test_multiple_violations(spark):
    dataframe = spark.createDataFrame(
        [
            make_row(
                **{
                    "Torque [Nm]": -5.0,
                    "Rotational speed [rpm]": -100,
                    "Machine failure": 2,
                }
            )
        ],
        SOURCE_SCHEMA,
    )

    accepted, quarantined, report = validate_rows(dataframe)

    assert accepted.count() == 0
    assert quarantined.count() == 1
    assert report.count() == 3

    assert {
        row["rule_id"] for row in report.collect()
    } == {"DQ008", "DQ009", "DQ011"}


def test_record_reconciliation(spark):
    dataframe = spark.createDataFrame(
        [
            make_row(1, "M14860"),
            make_row(
                2, "M14861",
                **{"Torque [Nm]": -5.0}
            ),
            make_row(3, "M14862"),
            make_row(
                4, "M14863",
                **{"Machine failure": 2}
            ),
        ],
        SOURCE_SCHEMA,
    )

    accepted, quarantined, report = validate_rows(dataframe)

    accepted_ids = {
        row["UDI"] for row in accepted.collect()
    }

    rejected_ids = {
        row["UDI"] for row in quarantined.collect()
    }

    assert accepted_ids == {1, 3}
    assert rejected_ids == {2, 4}
    assert accepted_ids.isdisjoint(rejected_ids)

    assert dataframe.count() == (
        accepted.count() + quarantined.count()
    )

    assert report.count() == 2
