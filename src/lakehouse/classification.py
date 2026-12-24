from functools import reduce
from operator import and_

from pyspark.sql import functions as F

from src.spark_processing.schema import REQUIRED_COLUMNS


BUSINESS_COLUMN_MAPPING = {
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


FAILURE_COLUMNS = {
    "Machine failure",
    "TWF",
    "HDF",
    "PWF",
    "OSF",
    "RNF",
}


def classify_records(accepted, silver):

    missing_source = (
        set(REQUIRED_COLUMNS)
        - set(accepted.columns)
    )

    missing_target = (
        set(BUSINESS_COLUMN_MAPPING.values())
        - set(silver.columns)
    )

    if missing_source:
        raise ValueError(
            f"Missing source columns: {missing_source}"
        )

    if missing_target:
        raise ValueError(
            f"Missing Silver columns: {missing_target}"
        )

    for key in ("observation_id", "product_id"):

        if silver.filter(
            F.col(key).isNull()
        ).limit(1).count():

            raise ValueError(
                f"Null Silver key: {key}"
            )

        if silver.groupBy(key).count().filter(
            F.col("count") > 1
        ).limit(1).count():

            raise ValueError(
                f"Duplicate Silver key: {key}"
            )

    for key in ("UDI", "Product ID"):

        if accepted.filter(
            F.col(key).isNull()
        ).limit(1).count():

            raise ValueError(
                f"Null incoming key: {key}"
            )

        if accepted.groupBy(key).count().filter(
            F.col("count") > 1
        ).limit(1).count():

            raise ValueError(
                f"Duplicate incoming key: {key}"
            )

    incoming = accepted.alias("incoming")
    existing = silver.alias("existing")

    joined = incoming.join(
        existing,
        F.col("incoming.UDI")
        == F.col("existing.observation_id"),
        "left",
    )

    comparisons = []

    for source_column, target_column in (
        BUSINESS_COLUMN_MAPPING.items()
    ):

        left = F.col(
            f"incoming.`{source_column}`"
        )

        right = F.col(
            f"existing.`{target_column}`"
        )

        if source_column in FAILURE_COLUMNS:
            left = left.cast("boolean")

        comparisons.append(
            left.eqNullSafe(right)
        )

    identical = reduce(and_, comparisons)

    product_lookup = silver.select(
        F.col("product_id").alias(
            "known_product_id"
        ),
        F.col("observation_id").alias(
            "known_product_owner"
        ),
    )

    joined = joined.join(
        product_lookup,
        F.col("incoming.`Product ID`")
        == F.col("known_product_id"),
        "left",
    )

    classified = joined.withColumn(
        "classification",
        F.when(
            F.col("existing.observation_id").isNull()
            & F.col("known_product_owner").isNull(),
            F.lit("NEW"),
        )
        .when(
            F.col("existing.observation_id").isNotNull()
            & identical,
            F.lit("IDENTICAL"),
        )
        .otherwise(F.lit("CONFLICT")),
    )

    classified = classified.withColumn(
        "conflict_reason",
        F.when(
            F.col("known_product_owner").isNotNull()
            & (
                F.col("known_product_owner")
                != F.col("incoming.UDI")
            ),
            F.lit("PRODUCT_ID_COLLISION"),
        )
        .when(
            F.col("classification") == "CONFLICT",
            F.lit("OBSERVATION_VALUE_CONFLICT"),
        )
        .otherwise(
            F.lit(None).cast("string")
        ),
    )

    classified = classified.select(
        *[
            F.col(f"incoming.`{column}`").alias(column)
            for column in REQUIRED_COLUMNS
        ],
        "classification",
        "conflict_reason",
    )

    new_records = classified.filter(
        F.col("classification") == "NEW"
    ).select(*REQUIRED_COLUMNS)

    identical_records = classified.filter(
        F.col("classification") == "IDENTICAL"
    ).select(*REQUIRED_COLUMNS)

    conflicting_records = classified.filter(
        F.col("classification") == "CONFLICT"
    ).select(
        *REQUIRED_COLUMNS,
        "conflict_reason",
    )

    return (
        new_records,
        identical_records,
        conflicting_records,
    )
