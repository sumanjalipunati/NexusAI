from functools import reduce
from operator import and_, or_

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.spark_processing.schema import (
    SOURCE_SCHEMA,
    REQUIRED_COLUMNS,
    FAILURE_COLUMNS,
    ALLOWED_PRODUCT_TYPES,
)


def finite_numeric(name):
    column = F.col(name)

    return (
        column.isNotNull()
        & ~F.isnan(column)
        & (F.abs(column) < float("inf"))
    )


def validation_error(condition, rule_id):
    return F.when(
        ~F.coalesce(condition, F.lit(False)),
        F.lit(rule_id)
    )


def validate_rows(dataframe: DataFrame):

    if tuple(dataframe.columns) != REQUIRED_COLUMNS:
        raise ValueError(
            "DQ001: Required source columns do not match"
        )

    expected_types = [
        field.dataType for field in SOURCE_SCHEMA.fields
    ]

    actual_types = [
        field.dataType for field in dataframe.schema.fields
    ]

    if actual_types != expected_types:
        raise ValueError(
            "DQ001: Source data types do not match"
        )

    if dataframe.isEmpty():
        raise ValueError("DQ002: Dataset is empty")

    missing = reduce(
        or_,
        [F.col(c).isNull() for c in REQUIRED_COLUMNS]
        + [
            F.isnan(F.col(c))
            for c in (
                "Air temperature [K]",
                "Process temperature [K]",
                "Torque [Nm]"
            )
        ]
    )

    binary_valid = reduce(
        and_,
        [
            F.col(c).isin(0, 1)
            for c in FAILURE_COLUMNS
        ]
    )

    temperature_valid = (
        finite_numeric("Air temperature [K]")
        & finite_numeric("Process temperature [K]")
        & (F.col("Air temperature [K]") > 0)
        & (F.col("Process temperature [K]") > 0)
    )

    checked = (
        dataframe
        .withColumn(
            "_udi_count",
            F.count(F.lit(1)).over(
                Window.partitionBy("UDI")
            )
        )
        .withColumn(
            "_product_count",
            F.count(F.lit(1)).over(
                Window.partitionBy("Product ID")
            )
        )
    )

    errors = F.array(
        validation_error(~missing, "DQ003"),

        validation_error(
            F.col("_udi_count") == 1,
            "DQ004"
        ),

        validation_error(
            F.col("_product_count") == 1,
            "DQ005"
        ),

        validation_error(
            F.col("Type").isin(*ALLOWED_PRODUCT_TYPES),
            "DQ006"
        ),

        validation_error(
            temperature_valid,
            "DQ007"
        ),

        validation_error(
            F.col("Rotational speed [rpm]") > 0,
            "DQ008"
        ),

        validation_error(
            finite_numeric("Torque [Nm]")
            & (F.col("Torque [Nm]") >= 0),
            "DQ009"
        ),

        validation_error(
            F.col("Tool wear [min]") >= 0,
            "DQ010"
        ),

        validation_error(
            binary_valid,
            "DQ011"
        ),

        validation_error(
            F.substring(F.col("Product ID"), 1, 1)
            == F.col("Type"),
            "DQ012"
        ),

        validation_error(
            F.col("UDI") > 0,
            "DQ013"
        )
    )

    validated = (
        checked.withColumn(
            "validation_errors",
            F.filter(
                errors,
                lambda error: error.isNotNull()
            )
        )
        .drop("_udi_count", "_product_count")
    )

    accepted = (
        validated.filter(
            F.size("validation_errors") == 0
        )
        .drop("validation_errors")
    )

    quarantined = validated.filter(
        F.size("validation_errors") > 0
    )

    error_report = quarantined.select(
        "UDI",
        "Product ID",
        F.explode("validation_errors").alias("rule_id")
    )

    return accepted, quarantined, error_report
