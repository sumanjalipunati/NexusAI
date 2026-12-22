import os
import sys

from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str = "NexusAI",
    master: str = "local[2]",
    driver_memory: str = "512m",
    shuffle_partitions: int = 2,
    ui_enabled: bool = False,
) -> SparkSession:

    if not app_name.strip():
        raise ValueError("Application name cannot be empty")

    if shuffle_partitions < 1:
        raise ValueError(
            "Shuffle partitions must be positive"
        )

    os.environ.setdefault(
        "PYSPARK_PYTHON",
        sys.executable
    )

    if master.startswith("local"):
        os.environ.setdefault(
            "SPARK_LOCAL_IP",
            "127.0.0.1"
        )

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config(
            "spark.sql.shuffle.partitions",
            str(shuffle_partitions)
        )
        .config(
            "spark.ui.enabled",
            str(ui_enabled).lower()
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark
