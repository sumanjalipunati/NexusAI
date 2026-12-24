from pathlib import Path

from pyspark.sql import functions as F


DEFAULT_TOPIC = "nexusai.lakehouse.events.v1"
DEFAULT_BOOTSTRAP_SERVERS = "127.0.0.1:9092"


def read_kafka_messages(
    spark,
    topic=DEFAULT_TOPIC,
    bootstrap_servers=DEFAULT_BOOTSTRAP_SERVERS,
):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "1000")
        .load()
        .select(
            F.col("key").alias("kafka_key"),
            F.col("value").alias("kafka_value"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("timestampType").alias("kafka_timestamp_type"),
            F.current_timestamp().alias(
                "bronze_ingested_at_utc"
            ),
        )
    )


def ingest_streaming_bronze(
    spark,
    root,
    topic=DEFAULT_TOPIC,
    bootstrap_servers=DEFAULT_BOOTSTRAP_SERVERS,
):
    root = Path(root).expanduser().resolve()

    table_path = root / "bronze" / "kafka_messages"
    checkpoint_path = root / "checkpoints" / "bronze_kafka"

    messages = read_kafka_messages(
        spark,
        topic=topic,
        bootstrap_servers=bootstrap_servers,
    )

    query = (
        messages.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            str(checkpoint_path),
        )
        .trigger(availableNow=True)
        .start(str(table_path))
    )

    query.awaitTermination()

    return {
        "status": "SUCCESS",
        "topic": topic,
        "table_path": str(table_path),
        "checkpoint_path": str(checkpoint_path),
        "query_id": str(query.id),
    }
