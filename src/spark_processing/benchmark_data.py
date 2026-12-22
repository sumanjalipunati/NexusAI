from pyspark.sql import functions as F


def generate_benchmark_dataset(dataframe, replicas):

    if type(replicas) is not int:
        raise TypeError("Replicas must be an integer")

    if not 1 <= replicas <= 100:
        raise ValueError("Replicas must be between 1 and 100")

    source = dataframe.agg(
        F.count("*").alias("records"),

        F.countDistinct(
            "observation_id"
        ).alias("unique_ids"),

        F.min(
            "observation_id"
        ).alias("minimum_id"),

        F.max(
            "observation_id"
        ).alias("maximum_id")
    ).first()

    records = source["records"]

    if records == 0:
        raise ValueError("Source dataset is empty")

    if source["unique_ids"] != records:
        raise ValueError("Source IDs are not unique")

    if (
        source["minimum_id"] != 1
        or source["maximum_id"] != records
    ):
        raise ValueError(
            "Source IDs must be consecutive from 1"
        )

    spark = dataframe.sparkSession

    replica_ids = spark.range(
        replicas
    ).withColumnRenamed(
        "id", "replica_id"
    )

    simulated = dataframe.crossJoin(
        F.broadcast(replica_ids)
    ).withColumnRenamed(
        "observation_id",
        "source_observation_id"
    ).withColumn(
        "observation_id",
        F.col("source_observation_id")
        + F.col("replica_id") * records
    ).withColumn(
        "is_simulated",
        F.lit(True)
    )

    return simulated
