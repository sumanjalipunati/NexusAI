from pyspark.sql import functions as F

from src.spark_processing.streaming_schema import (
    EVENT_SCHEMA,
    EVENT_COLUMNS,
)


def read_accepted_events(outcomes):
    events = (
        outcomes
        .filter(F.col("processing_status") == "ACCEPTED")
        .withColumn(
            "event",
            F.from_json(
                "canonical_payload",
                EVENT_SCHEMA,
                {"mode": "FAILFAST"},
            ),
        )
        .select("event.*")
        .withColumn(
            "event_timestamp",
            F.to_timestamp("event_time_utc"),
        )
        .withColumn(
            "air_temperature_c",
            F.bround(F.col("air_temperature_k") - 273.15, 2),
        )
        .withColumn(
            "process_temperature_c",
            F.bround(F.col("process_temperature_k") - 273.15, 2),
        )
        .withColumn(
            "mechanical_power_kw",
            F.bround(
                F.col("torque_nm")
                * 2 * F.pi()
                * F.col("rotational_speed_rpm")
                / 60000,
                4,
            ),
        )
    )

    missing = F.col("event_timestamp").isNull()

    for column in EVENT_COLUMNS:
        missing = missing | F.col(column).isNull()

    if events.filter(missing).limit(1).count():
        raise ValueError("Incomplete accepted business event")

    if (
        events.groupBy("event_id")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    ):
        raise ValueError("Duplicate accepted business event")

    return events


def build_equipment_kpis(events):
    return events.agg(
        F.count("*").alias("total_observations"),
        F.countDistinct("equipment_id").alias("equipment_count"),
        F.coalesce(
            F.sum(F.col("machine_failure").cast("long")),
            F.lit(0),
        ).alias("failure_observations"),
        F.bround(F.avg(F.col("air_temperature_c").cast("decimal(28,2)")), 2).alias("avg_air_temperature_c"),
        F.bround(F.avg(F.col("process_temperature_c").cast("decimal(28,2)")), 2).alias("avg_process_temperature_c"),
        F.bround(F.avg(F.col("rotational_speed_rpm").cast("decimal(28,0)")), 2).alias("avg_rotational_speed_rpm"),
        F.bround(F.avg(F.col("torque_nm").cast("decimal(28,8)")), 2).alias("avg_torque_nm"),
        F.bround(F.avg(F.col("mechanical_power_kw").cast("decimal(28,4)")), 4).alias("avg_mechanical_power_kw"),
        F.max("mechanical_power_kw").alias("max_mechanical_power_kw"),
    ).withColumn(
        "failure_rate_pct",
        F.when(
            F.col("total_observations") > 0,
            F.bround(
                F.col("failure_observations") * 100.0
                / F.col("total_observations"),
                2,
            ),
        ),
    )


def build_equipment_summary(events):
    return (
        events.groupBy("equipment_id")
        .agg(
            F.count("*").alias("total_observations"),
            F.sum(
                F.col("machine_failure").cast("long")
            ).alias("failure_observations"),
            F.bround(F.avg(F.col("air_temperature_c").cast("decimal(28,2)")), 2).alias(
                "avg_air_temperature_c"
            ),
            F.bround(F.avg(F.col("process_temperature_c").cast("decimal(28,2)")), 2).alias(
                "avg_process_temperature_c"
            ),
            F.bround(F.avg(F.col("rotational_speed_rpm").cast("decimal(28,0)")), 2).alias(
                "avg_rotational_speed_rpm"
            ),
            F.bround(F.avg(F.col("torque_nm").cast("decimal(28,8)")), 2).alias(
                "avg_torque_nm"
            ),
            F.bround(F.avg(F.col("mechanical_power_kw").cast("decimal(28,4)")), 4).alias(
                "avg_mechanical_power_kw"
            ),
            F.max("mechanical_power_kw").alias(
                "max_mechanical_power_kw"
            ),
            F.min("event_timestamp").alias(
                "first_observation_utc"
            ),
            F.max("event_timestamp").alias(
                "last_observation_utc"
            ),
        )
        .withColumn(
            "failure_rate_pct",
            F.bround(
                F.col("failure_observations") * 100.0
                / F.col("total_observations"),
                2,
            ),
        )
    )


def build_quality_summary(outcomes):
    statuses = {
        "ACCEPTED": "accepted",
        "DUPLICATE": "duplicate",
        "CONFLICT": "conflicting",
        "INVALID": "invalid",
    }

    status = F.col("processing_status")

    if outcomes.filter(
        status.isNull() | ~status.isin(*statuses)
    ).limit(1).count():
        raise ValueError("Unknown processing status")

    counts = [
        F.coalesce(
            F.sum(
                F.when(status == name, 1).otherwise(0)
            ),
            F.lit(0),
        ).alias(f"{label}_messages")
        for name, label in statuses.items()
    ]

    summary = outcomes.agg(
        F.count("*").alias("total_messages"),
        *counts,
    )

    for label in statuses.values():
        summary = summary.withColumn(
            f"{label}_rate_pct",
            F.when(
                F.col("total_messages") > 0,
                F.bround(
                    F.col(f"{label}_messages").cast("decimal(28,0)")
                    * 100 / F.col("total_messages"),
                    2,
                ),
            ),
        )

    return summary.withColumn(
        "rejected_messages",
        F.col("invalid_messages")
        + F.col("conflicting_messages"),
    ).withColumn(
        "rejection_rate_pct",
        F.when(
            F.col("total_messages") > 0,
            F.bround(
                F.col("rejected_messages").cast("decimal(28,0)")
                * 100 / F.col("total_messages"),
                2,
            ),
        ),
    )
