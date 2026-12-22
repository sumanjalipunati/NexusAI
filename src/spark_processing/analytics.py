from pyspark.sql import functions as F


FAILURE_CATEGORIES = {
    "tool_wear_failure": "TWF",
    "heat_dissipation_failure": "HDF",
    "power_failure": "PWF",
    "overstrain_failure": "OSF",
    "random_failure": "RNF",
}


def equipment_kpis(dataframe):

    return dataframe.agg(
        F.count("*").alias("total_observations"),

        F.sum(
            F.col("machine_failure").cast("long")
        ).alias("total_failures"),

        F.round(
            100.0 * F.avg(
                F.col("machine_failure").cast("double")
            ), 2
        ).alias("failure_rate_percent"),

        F.round(
            F.avg("air_temperature_c"), 2
        ).alias("avg_air_temperature_c"),

        F.round(
            F.avg("process_temperature_c"), 2
        ).alias("avg_process_temperature_c"),

        F.round(
            F.avg("torque_nm"), 2
        ).alias("avg_torque_nm"),

        F.round(
            F.avg("mechanical_power_kw"), 2
        ).alias("avg_power_kw")
    )


def product_type_summary(dataframe):

    return dataframe.groupBy("product_type").agg(
        F.count("*").alias("total_observations"),

        F.sum(
            F.col("machine_failure").cast("long")
        ).alias("total_failures"),

        F.round(
            100.0 * F.avg(
                F.col("machine_failure").cast("double")
            ), 2
        ).alias("failure_rate_percent"),

        F.round(
            F.avg("air_temperature_c"), 2
        ).alias("avg_air_temperature_c"),

        F.round(
            F.avg("torque_nm"), 2
        ).alias("avg_torque_nm"),

        F.round(
            F.avg("mechanical_power_kw"), 2
        ).alias("avg_power_kw")
    )


def failure_category_summary(dataframe):

    long_format = dataframe.select(
        F.explode(
            F.array(*[
                F.struct(
                    F.lit(label).alias("failure_category"),
                    F.col(column).alias("failure_occurred")
                )
                for column, label
                in FAILURE_CATEGORIES.items()
            ])
        ).alias("failure")
    ).select("failure.*")

    return long_format.groupBy(
        "failure_category"
    ).agg(
        F.count("*").alias("total_observations"),

        F.sum(
            F.col("failure_occurred").cast("long")
        ).alias("failure_count")

    ).withColumn(
        "occurrence_rate_percent",

        F.round(
            100.0 * F.col("failure_count")
            / F.col("total_observations"),
            2
        )
    )


def build_gold_datasets(dataframe):

    return {
        "equipment_kpis":
            equipment_kpis(dataframe),

        "product_type_summary":
            product_type_summary(dataframe),

        "failure_category_summary":
            failure_category_summary(dataframe),
    }
