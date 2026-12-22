import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.spark_processing.streaming_validation import (
    parse_events,
    validate_events,
)


KAFKA_PACKAGE = (
    "org.apache.spark:"
    "spark-sql-kafka-0-10_2.13:4.0.1"
)


def create_streaming_session():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    spark = (
        SparkSession.builder
        .appName("NexusAI-StreamingPipeline")
        .master("local[2]")
        .config("spark.driver.memory", "512m")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def read_kafka_stream(
    spark,
    bootstrap_servers="127.0.0.1:9092",
    topic="nexusai.equipment.events.v1",
):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .load()
        .selectExpr(
            "CAST(key AS STRING) AS equipment_key",
            "CAST(value AS STRING) AS raw_json",
            "topic",
            "partition",
            "offset",
            "timestamp AS kafka_timestamp"
        )
    )


def read_classified_events(spark, output):
    return (
        spark.read.parquet(str(output))
        .withColumn(
            "is_valid",
            F.col("is_valid").cast("boolean")
        )
    )


def run_streaming_pipeline(
    spark,
    root,
    bootstrap_servers="127.0.0.1:9092",
    topic="nexusai.equipment.events.v1",
):
    root = Path(root).resolve()

    output = root / "classified_events"
    checkpoint = root / "checkpoint"

    if output.exists() != checkpoint.exists():
        raise ValueError(
            "Output and checkpoint must be reused together"
        )

    raw = read_kafka_stream(
        spark,
        bootstrap_servers,
        topic
    )

    validated = validate_events(parse_events(raw))

    query = (
        validated.writeStream
        .format("parquet")
        .outputMode("append")
        .partitionBy("is_valid")
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start(str(output))
    )

    query.awaitTermination()

    return query.recentProgress
