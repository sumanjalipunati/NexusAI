from pyspark.sql import functions as F

from src.spark_processing.streaming_schema import (
    EVENT_SCHEMA,
)


def prepare_silver_records(classified):
    valid = classified.filter(F.col("is_valid"))

    structured = (
        valid
        .withColumn(
            "event",
            F.from_json(
                "event_json",
                EVENT_SCHEMA,
                {"mode": "FAILFAST"},
            ),
        )
        .select("*", "event.*")
        .drop("event")
    )

    return (
        structured
        .withColumn(
            "event_timestamp",
            F.to_timestamp("event_time_utc"),
        )
        .withColumn(
            "produced_timestamp",
            F.to_timestamp("produced_at_utc"),
        )
        .withColumn(
            "air_temperature_c",
            F.bround(
                F.col("air_temperature_k") - 273.15, 2
            ),
        )
        .withColumn(
            "process_temperature_c",
            F.bround(
                F.col("process_temperature_k") - 273.15, 2
            ),
        )
        .withColumn(
            "temperature_difference_k",
            F.bround(
                F.col("process_temperature_k")
                - F.col("air_temperature_k"), 2
            ),
        )
        .withColumn(
            "mechanical_power_kw",
            F.bround(
                F.col("torque_nm")
                * F.lit(2)
                * F.pi()
                * F.col("rotational_speed_rpm")
                / F.lit(60000),
                4,
            ),
        )
    )
