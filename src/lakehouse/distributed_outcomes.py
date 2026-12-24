import json

from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.streaming.persistence import canonical_payload


@F.udf(T.StringType())
def canonicalize_event(event_json):
    if event_json is None:
        return None

    return canonical_payload(json.loads(event_json))


def prepare_event_fingerprints(classified):
    return (
        classified
        .withColumn(
            "canonical_payload",
            canonicalize_event(F.col("event_json")),
        )
        .withColumn(
            "payload_hash",
            F.sha2(F.col("canonical_payload"), 256),
        )
        .withColumn(
            "event_id",
            F.get_json_object(
                F.col("canonical_payload"),
                "$.event_id",
            ),
        )
    )


def compare_with_history(prepared, history):
    accepted = (
        history
        .filter(F.col("processing_status") == "ACCEPTED")
        .select(
            "event_id",
            F.col("payload_hash").alias("historical_hash"),
            F.col("canonical_payload").alias("historical_payload"),
        )
    )

    if accepted.filter(
        F.col("event_id").isNull()
        | F.col("historical_hash").isNull()
        | F.col("historical_payload").isNull()
    ).limit(1).count():
        raise ValueError("Incomplete accepted event history")

    if (
        accepted.groupBy("event_id")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    ):
        raise ValueError("Duplicate accepted event identities")

    joined = prepared.join(
        accepted,
        on="event_id",
        how="left",
    )

    identical = (
        (F.col("payload_hash") == F.col("historical_hash"))
        & (
            F.col("canonical_payload")
            == F.col("historical_payload")
        )
    )

    return (
        joined
        .withColumn(
            "processing_status",
            F.when(
                ~F.col("is_valid"),
                F.lit("INVALID"),
            )
            .when(
                F.col("historical_hash").isNull(),
                F.lit("NEW_CANDIDATE"),
            )
            .when(
                identical,
                F.lit("DUPLICATE"),
            )
            .otherwise(F.lit("CONFLICT")),
        )
        .drop("historical_hash", "historical_payload")
    )


def resolve_batch_candidates(compared):
    from pyspark.sql.window import Window

    candidates = compared.filter(
        F.col("processing_status") == "NEW_CANDIDATE"
    )

    resolved_history = compared.filter(
        F.col("processing_status") != "NEW_CANDIDATE"
    )

    ordering = (
        Window.partitionBy("event_id")
        .orderBy(
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
        )
    )

    full_window = ordering.rowsBetween(
        Window.unboundedPreceding,
        Window.unboundedFollowing,
    )

    resolved = (
        candidates
        .withColumn(
            "candidate_rank",
            F.row_number().over(ordering),
        )
        .withColumn(
            "first_hash",
            F.first("payload_hash").over(full_window),
        )
        .withColumn(
            "first_payload",
            F.first("canonical_payload").over(full_window),
        )
        .withColumn(
            "processing_status",
            F.when(
                F.col("candidate_rank") == 1,
                F.lit("ACCEPTED"),
            )
            .when(
                (F.col("payload_hash") == F.col("first_hash"))
                & (
                    F.col("canonical_payload")
                    == F.col("first_payload")
                ),
                F.lit("DUPLICATE"),
            )
            .otherwise(F.lit("CONFLICT")),
        )
        .drop(
            "candidate_rank",
            "first_hash",
            "first_payload",
        )
    )

    return resolved_history.unionByName(resolved)
