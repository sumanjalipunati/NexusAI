from pyspark.sql import functions as F


def aggregate_equipment_windows(
    dataframe,
    window_duration="5 minutes",
    watermark_delay="10 minutes",
):
    required_columns = {
        "event_timestamp",
        "equipment_id",
        "machine_failure",
        "air_temperature_k",
        "process_temperature_k",
        "rotational_speed_rpm",
        "torque_nm",
    }

    missing = required_columns - set(dataframe.columns)

    if missing:
        raise ValueError(
            f"Missing required columns: {sorted(missing)}"
        )

    if dataframe.isStreaming:
        dataframe = dataframe.withWatermark(
            "event_timestamp",
            watermark_delay,
        )

    aggregated = (
        dataframe.groupBy(
            F.window(
                "event_timestamp",
                window_duration,
            ),
            "equipment_id",
        )
        .agg(
            F.count("*").alias("observation_count"),

            F.sum(
                F.col("machine_failure").cast("long")
            ).alias("failure_count"),

            F.avg("air_temperature_k").alias(
                "avg_air_temperature_k"
            ),

            F.avg("process_temperature_k").alias(
                "avg_process_temperature_k"
            ),

            F.max("process_temperature_k").alias(
                "max_process_temperature_k"
            ),

            F.avg("rotational_speed_rpm").alias(
                "avg_rotational_speed_rpm"
            ),

            F.avg("torque_nm").alias(
                "avg_torque_nm"
            ),
        )
        .withColumn(
            "failure_rate_pct",
            F.round(
                F.col("failure_count")
                / F.col("observation_count")
                * 100,
                4,
            ),
        )
    )

    return aggregated.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "equipment_id",
        "observation_count",
        "failure_count",
        "failure_rate_pct",
        "avg_air_temperature_k",
        "avg_process_temperature_k",
        "max_process_temperature_k",
        "avg_rotational_speed_rpm",
        "avg_torque_nm",
    )
