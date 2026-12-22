import json
from datetime import datetime, timezone

import pytest

from pyspark.sql import functions as F

from src.spark_processing.streaming_pipeline import (
    run_streaming_pipeline,
    read_classified_events,
)

from src.spark_processing.streaming_analytics import (
    aggregate_equipment_windows,
)


WINDOW_SCHEMA = """
    event_timestamp timestamp,
    equipment_id string,
    machine_failure boolean,
    air_temperature_k double,
    process_temperature_k double,
    rotational_speed_rpm integer,
    torque_nm double
"""


def timestamp(hour, minute):
    return datetime(
        2026, 12, 22, hour, minute,
        tzinfo=timezone.utc,
    )


@pytest.fixture
def measurements(spark):
    return spark.createDataFrame(
        [
            (timestamp(10, 0), "EQ001", False,
             298.0, 308.0, 1500, 40.0),

            (timestamp(10, 4), "EQ001", True,
             300.0, 310.0, 1600, 44.0),

            (timestamp(10, 5), "EQ001", False,
             302.0, 312.0, 1700, 48.0),

            (timestamp(10, 2), "EQ002", True,
             310.0, 320.0, 1800, 50.0),
        ],
        WINDOW_SCHEMA,
    )


def test_window_aggregation(measurements):
    result = aggregate_equipment_windows(measurements)

    rows = {
        (
            row["equipment_id"],
            row["start_time"],
        ): row
        for row in result.withColumn(
            "start_time",
            F.date_format("window_start", "HH:mm"),
        ).collect()
    }

    assert len(rows) == 3

    first = rows[("EQ001", "10:00")]

    assert first["observation_count"] == 2
    assert first["failure_count"] == 1
    assert first["failure_rate_pct"] == 50.0
    assert first["avg_air_temperature_k"] == 299.0
    assert first["avg_process_temperature_k"] == 309.0
    assert first["max_process_temperature_k"] == 310.0
    assert first["avg_rotational_speed_rpm"] == 1550.0
    assert first["avg_torque_nm"] == 42.0

    assert rows[
        ("EQ001", "10:05")
    ]["failure_rate_pct"] == 0.0

    assert rows[
        ("EQ002", "10:00")
    ]["failure_rate_pct"] == 100.0

    assert sum(
        row["observation_count"]
        for row in rows.values()
    ) == 4


def test_window_duration(measurements):
    result = aggregate_equipment_windows(measurements)

    durations = result.select(
        (
            F.col("window_end").cast("long")
            - F.col("window_start").cast("long")
        ).alias("seconds")
    ).collect()

    assert all(
        row["seconds"] == 300
        for row in durations
    )


def test_custom_window_duration(measurements):
    result = aggregate_equipment_windows(
        measurements,
        window_duration="10 minutes",
    )

    assert result.count() == 2

    durations = result.select(
        (
            F.col("window_end").cast("long")
            - F.col("window_start").cast("long")
        ).alias("seconds")
    ).collect()

    assert all(
        row["seconds"] == 600
        for row in durations
    )


@pytest.mark.parametrize(
    "column",
    [
        "event_timestamp",
        "equipment_id",
        "machine_failure",
        "air_temperature_k",
        "process_temperature_k",
        "rotational_speed_rpm",
        "torque_nm",
    ],
)
def test_missing_window_columns(measurements, column):
    with pytest.raises(
        ValueError, match="Missing required columns"
    ):
        aggregate_equipment_windows(
            measurements.drop(column)
        )


@pytest.mark.parametrize(
    "existing_directory",
    ["classified_events", "checkpoint"],
)
def test_incomplete_checkpoint_pair(
    spark, tmp_path, existing_directory
):
    (tmp_path / existing_directory).mkdir()

    with pytest.raises(
        ValueError, match="reused together"
    ):
        run_streaming_pipeline(spark, tmp_path)


def test_classification_boolean_readback(spark, tmp_path):
    dataframe = spark.createDataFrame(
        [(1, True), (2, False)],
        "id long, is_valid boolean",
    )

    output = tmp_path / "classified"

    dataframe.write.partitionBy(
        "is_valid"
    ).parquet(str(output))

    restored = read_classified_events(spark, output)

    assert dict(restored.dtypes)["is_valid"] == "boolean"

    assert restored.filter("is_valid").count() == 1
    assert restored.filter("NOT is_valid").count() == 1


def write_json_batch(directory, name, rows):
    directory.mkdir(parents=True, exist_ok=True)

    content = "\n".join(
        json.dumps(row) for row in rows
    )

    (directory / name).write_text(
        content + "\n",
        encoding="utf-8",
    )


def run_available_now(dataframe, output, checkpoint):
    query = (
        dataframe.writeStream
        .format("parquet")
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start(str(output))
    )

    try:
        if not query.awaitTermination(120):
            pytest.fail("Streaming query timed out")

        return query.recentProgress

    finally:
        if query.isActive:
            query.stop()


def test_checkpoint_and_incremental_processing(
    spark, tmp_path
):
    incoming = tmp_path / "incoming"
    output = tmp_path / "output"
    checkpoint = tmp_path / "checkpoint"

    def run():
        stream = spark.readStream.schema(
            "event_id string"
        ).json(str(incoming))

        return run_available_now(
            stream, output, checkpoint
        )

    write_json_batch(
        incoming, "batch1.json",
        [{"event_id": "E001"}, {"event_id": "E002"}],
    )

    run()

    assert spark.read.parquet(
        str(output)
    ).count() == 2

    run()

    assert spark.read.parquet(
        str(output)
    ).count() == 2

    write_json_batch(
        incoming, "batch2.json",
        [{"event_id": "E003"}],
    )

    run()

    rows = spark.read.parquet(str(output)).collect()

    assert len(rows) == 3
    assert {
        row["event_id"] for row in rows
    } == {"E001", "E002", "E003"}


def test_stateful_deduplication_and_watermark(
    spark, tmp_path
):
    incoming = tmp_path / "incoming"
    output = tmp_path / "output"
    checkpoint = tmp_path / "checkpoint"

    def run():
        stream = (
            spark.readStream
            .schema(
                "event_id string, event_time timestamp"
            )
            .json(str(incoming))
            .withWatermark("event_time", "10 minutes")
            .dropDuplicatesWithinWatermark(["event_id"])
        )

        return run_available_now(
            stream, output, checkpoint
        )

    first = {
        "event_id": "E001",
        "event_time": "2026-12-22T10:00:00Z",
    }

    second = {
        "event_id": "E002",
        "event_time": "2026-12-22T10:02:00Z",
    }

    write_json_batch(
        incoming, "batch1.json",
        [first, first, second],
    )

    run()

    assert spark.read.parquet(
        str(output)
    ).count() == 2

    write_json_batch(
        incoming, "batch2.json",
        [first, second],
    )

    run()

    assert spark.read.parquet(
        str(output)
    ).count() == 2

    write_json_batch(
        incoming, "batch3.json",
        [{
            "event_id": "E003",
            "event_time": "2026-12-22T10:30:00Z",
        }],
    )

    run()

    write_json_batch(
        incoming, "batch4.json",
        [
            {
                "event_id": "E004",
                "event_time": "2026-12-22T10:25:00Z",
            },
            {
                "event_id": "E005",
                "event_time": "2026-12-22T10:05:00Z",
            },
        ],
    )

    run()

    rows = spark.read.parquet(str(output)).collect()

    assert len(rows) == 4

    assert {
        row["event_id"] for row in rows
    } == {"E001", "E002", "E003", "E004"}


def test_streaming_window_finalization(
    spark, measurements, tmp_path
):
    incoming = tmp_path / "incoming"
    output = tmp_path / "output"
    checkpoint = tmp_path / "checkpoint"

    measurements.write.parquet(str(incoming))

    def run():
        stream = spark.readStream.schema(
            WINDOW_SCHEMA
        ).parquet(str(incoming))

        aggregated = aggregate_equipment_windows(
            stream
        )

        return run_available_now(
            aggregated, output, checkpoint
        )

    run()

    advance = spark.createDataFrame(
        [
            (
                timestamp(10, 30),
                "TEST-WATERMARK",
                False,
                298.0,
                308.0,
                1500,
                40.0,
            )
        ],
        WINDOW_SCHEMA,
    )

    advance.write.mode("append").parquet(
        str(incoming)
    )

    run()

    actual = spark.read.parquet(str(output))

    expected = aggregate_equipment_windows(
        measurements
    )

    actual = actual.select(*expected.columns)

    assert actual.count() == 3
    assert actual.exceptAll(expected).count() == 0
    assert expected.exceptAll(actual).count() == 0
