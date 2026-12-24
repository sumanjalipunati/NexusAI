import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def create_delta_session(
    app_name="NexusAI-DeltaLake",
    master="local[2]",
    driver_memory="512m",
    shuffle_partitions=2,
):
    """Create a Delta-enabled Spark session."""

    os.environ["PYSPARK_PYTHON"] = sys.executable

    if master.startswith("local"):
        os.environ.setdefault(
            "SPARK_LOCAL_IP", "127.0.0.1"
        )

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config(
            "spark.driver.memory",
            driver_memory,
        )
        .config(
            "spark.sql.shuffle.partitions",
            str(shuffle_partitions),
        )
        .config(
            "spark.sql.session.timeZone",
            "UTC",
        )
        .config(
            "spark.ui.enabled",
            "false",
        )
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    spark = configure_spark_with_delta_pip(
        builder
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark
