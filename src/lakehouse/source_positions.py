from functools import reduce

from pyspark.sql import functions as F

from src.lakehouse.streaming_outcomes import POSITION_COLUMNS


SOURCE_COLUMNS = (
    "kafka_key",
    "kafka_value",
    "kafka_timestamp",
    "kafka_timestamp_type",
    "bronze_ingested_at_utc",
)


def validate_positions(dataframe):
    invalid = (
        F.col("kafka_topic").isNull()
        | (F.length(F.trim(F.col("kafka_topic"))) == 0)
        | F.col("kafka_partition").isNull()
        | (F.col("kafka_partition") < 0)
        | F.col("kafka_offset").isNull()
        | (F.col("kafka_offset") < 0)
        | F.col("bronze_ingested_at_utc").isNull()
    )

    if dataframe.filter(invalid).limit(1).count():
        raise ValueError("Invalid Kafka source position")

    duplicates = (
        dataframe.groupBy(*POSITION_COLUMNS)
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count():
        raise ValueError("Duplicate Kafka source positions")


def select_unprocessed_messages(incoming, history):
    validate_positions(incoming)
    validate_positions(history)

    historical_source = history.select(
        *POSITION_COLUMNS,
        *SOURCE_COLUMNS,
    )

    matched = incoming.alias("i").join(
        historical_source.alias("h"),
        on=list(POSITION_COLUMNS),
        how="inner",
    )

    identical = reduce(
        lambda left, right: left & right,
        [
            F.col(f"i.{column}").eqNullSafe(
                F.col(f"h.{column}")
            )
            for column in SOURCE_COLUMNS
        ],
    )

    if matched.filter(~identical).limit(1).count():
        raise ValueError(
            "Kafka position contains conflicting source data"
        )

    return incoming.join(
        historical_source.select(*POSITION_COLUMNS),
        on=list(POSITION_COLUMNS),
        how="left_anti",
    )


def validate_historical_completeness(incoming, history):
    missing = (
        history.select(*POSITION_COLUMNS)
        .join(
            incoming.select(*POSITION_COLUMNS),
            on=list(POSITION_COLUMNS),
            how="left_anti",
        )
    )

    if missing.limit(1).count():
        raise ValueError(
            "Historical Kafka positions missing from Bronze"
        )
