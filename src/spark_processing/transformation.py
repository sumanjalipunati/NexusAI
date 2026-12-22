import math
from datetime import datetime, timezone
from uuid import UUID

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.spark_processing.schema import (
    SOURCE_SYSTEM,
    REQUIRED_COLUMNS,
)


COLUMN_MAPPING = {
    "UDI": "observation_id",
    "Product ID": "product_id",
    "Type": "product_type",
    "Air temperature [K]": "air_temperature_k",
    "Process temperature [K]": "process_temperature_k",
    "Rotational speed [rpm]": "rotational_speed_rpm",
    "Torque [Nm]": "torque_nm",
    "Tool wear [min]": "tool_wear_min",
    "Machine failure": "machine_failure",
    "TWF": "tool_wear_failure",
    "HDF": "heat_dissipation_failure",
    "PWF": "power_failure",
    "OSF": "overstrain_failure",
    "RNF": "random_failure",
}


BOOLEAN_COLUMNS = (
    "machine_failure",
    "tool_wear_failure",
    "heat_dissipation_failure",
    "power_failure",
    "overstrain_failure",
    "random_failure",
)


STANDARDIZED_COLUMNS = (
    *COLUMN_MAPPING.values(),
    "air_temperature_c",
    "process_temperature_c",
    "temperature_difference_k",
    "mechanical_power_kw",
    "source_system",
    "ingestion_run_id",
    "processed_at_utc",
)


def transform_dataset(
    dataframe: DataFrame,
    run_id: str,
    processed_at: datetime,
) -> DataFrame:

    if tuple(dataframe.columns) != REQUIRED_COLUMNS:
        raise ValueError(
            "Unexpected source columns"
        )

    run_id = str(UUID(str(run_id)))

    if processed_at.tzinfo is None:
        raise ValueError(
            "Processing timestamp must be timezone-aware"
        )

    processed_at = processed_at.astimezone(
        timezone.utc
    )

    transformed = dataframe.select(
        *[
            F.col(original).alias(standardized)
            for original, standardized
            in COLUMN_MAPPING.items()
        ]
    )

    for column in (
        "observation_id",
        "rotational_speed_rpm",
        "tool_wear_min"
    ):
        transformed = transformed.withColumn(
            column,
            F.col(column).cast("long")
        )

    for column in BOOLEAN_COLUMNS:
        transformed = transformed.withColumn(
            column,
            F.col(column).cast("boolean")
        )

    transformed = (
        transformed.withColumn(
            "air_temperature_c",
            F.bround(
                F.col("air_temperature_k") - 273.15,
                2
            )
        )
        .withColumn(
            "process_temperature_c",
            F.bround(
                F.col("process_temperature_k") - 273.15,
                2
            )
        )
        .withColumn(
            "temperature_difference_k",
            F.bround(
                F.col("process_temperature_k")
                - F.col("air_temperature_k"),
                2
            )
        )
        .withColumn(
            "mechanical_power_kw",
            F.bround(
                F.col("torque_nm")
                * 2 * math.pi
                * F.col("rotational_speed_rpm")
                / 60000,
                4
            )
        )
        .withColumn(
            "source_system",
            F.lit(SOURCE_SYSTEM)
        )
        .withColumn(
            "ingestion_run_id",
            F.lit(run_id)
        )
        .withColumn(
            "processed_at_utc",
            F.lit(processed_at).cast("timestamp")
        )
    )

    return transformed.select(
        *STANDARDIZED_COLUMNS
    )
