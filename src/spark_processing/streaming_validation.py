from functools import reduce
from pyspark.sql import functions as F

from src.spark_processing.streaming_schema import (
    EVENT_SCHEMA,
    EVENT_COLUMNS,
)


def parse_events(dataframe):
    return (
        dataframe.withColumn(
            "event",
            F.from_json(
                F.col("raw_json"),
                EVENT_SCHEMA,
                {"mode": "PERMISSIVE"}
            )
        )
        .select("*", "event.*")
        .drop("event")
    )


def finite_numeric(name):
    value = F.col(name)

    return (
        value.isNotNull()
        & ~F.isnan(value)
        & (F.abs(value) < float("inf"))
    )


def error_if_invalid(condition, rule_id):
    return F.when(
        ~F.coalesce(condition, F.lit(False)),
        F.lit(rule_id)
    )


def validate_events(dataframe):
    required_fields = reduce(
        lambda left, right: left & right,
        [F.col(name).isNotNull() for name in EVENT_COLUMNS]
    )

    identifiers_valid = reduce(
        lambda left, right: left & right,
        [
            F.col(name).isNotNull()
            & (F.length(F.col(name)) > 0)
            & (F.length(F.col(name)) <= 100)
            & (F.col(name) == F.trim(F.col(name)))
            for name in ["equipment_id", "product_id"]
        ]
    )

    uuid_pattern = (
        r"^[0-9a-f]{8}-[0-9a-f]{4}-"
        r"[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
    )

    utc_pattern = r"(Z|\+00:00)$"

    result = (
        dataframe
        .withColumn(
            "event_timestamp",
            F.try_to_timestamp("event_time_utc")
        )
        .withColumn(
            "produced_timestamp",
            F.try_to_timestamp("produced_at_utc")
        )
    )

    errors = F.array(
        error_if_invalid(
            required_fields,
            "SV001"
        ),
        error_if_invalid(
            (F.col("event_type") == "equipment.observation")
            & (F.col("schema_version") == 1),
            "SV002"
        ),
        error_if_invalid(
            F.col("event_id").rlike(uuid_pattern)
            & F.col("simulation_run_id").rlike(uuid_pattern),
            "SV003"
        ),
        error_if_invalid(
            F.col("event_timestamp").isNotNull()
            & F.col("produced_timestamp").isNotNull()
            & F.col("event_time_utc").rlike(utc_pattern)
            & F.col("produced_at_utc").rlike(utc_pattern)
            & (
                F.col("produced_timestamp")
                >= F.col("event_timestamp")
            ),
            "SV004"
        ),
        error_if_invalid(
            (F.col("is_simulated") == True)
            & (F.col("source_system") == "uci_ai4i_2020"),
            "SV005"
        ),
        error_if_invalid(
            F.col("source_observation_id") > 0,
            "SV006"
        ),
        error_if_invalid(
            identifiers_valid,
            "SV007"
        ),
        error_if_invalid(
            F.col("product_type").isin("L", "M", "H")
            & (
                F.substring("product_id", 1, 1)
                == F.col("product_type")
            ),
            "SV008"
        ),
        error_if_invalid(
            finite_numeric("air_temperature_k")
            & finite_numeric("process_temperature_k")
            & (F.col("air_temperature_k") > 0)
            & (F.col("process_temperature_k") > 0),
            "SV009"
        ),
        error_if_invalid(
            F.col("rotational_speed_rpm") > 0,
            "SV010"
        ),
        error_if_invalid(
            finite_numeric("torque_nm")
            & (F.col("torque_nm") >= 0),
            "SV011"
        ),
        error_if_invalid(
            F.col("tool_wear_min") >= 0,
            "SV012"
        ),
        error_if_invalid(
            F.col("equipment_key").isNotNull()
            & (
                F.col("equipment_key")
                == F.col("equipment_id")
            ),
            "SV013"
        ),
    )

    return (
        result.withColumn(
            "validation_errors",
            F.filter(errors, lambda error: error.isNotNull())
        )
        .withColumn(
            "is_valid",
            F.size("validation_errors") == 0
        )
    )
