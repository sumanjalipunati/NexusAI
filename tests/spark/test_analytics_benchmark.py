import pytest

from pyspark.sql import functions as F

from src.spark_processing.analytics import (
    equipment_kpis,
    product_type_summary,
    failure_category_summary,
    build_gold_datasets,
)

from src.spark_processing.benchmark_data import (
    generate_benchmark_dataset,
)

from src.spark_processing.gold_pipeline import (
    run_gold_pipeline,
)

from src.spark_processing.storage import (
    write_parquet,
    read_parquet,
)

from src.spark_processing.run_metadata import (
    save_run_metadata,
)


RUN_ID = "12345678-1234-4234-8234-123456789abc"


@pytest.fixture
def silver(spark):
    columns = [
        "observation_id",
        "product_type",
        "machine_failure",
        "air_temperature_c",
        "process_temperature_c",
        "torque_nm",
        "mechanical_power_kw",
        "tool_wear_failure",
        "heat_dissipation_failure",
        "power_failure",
        "overstrain_failure",
        "random_failure",
    ]

    rows = [
        (1, "L", True, 25.0, 35.0, 40.0, 6.0,
         True, False, True, False, False),

        (2, "L", False, 27.0, 37.0, 42.0, 8.0,
         False, False, False, False, False),

        (3, "M", True, 29.0, 39.0, 44.0, 10.0,
         False, True, False, True, False),

        (4, "H", False, 31.0, 41.0, 46.0, 12.0,
         False, False, False, False, False),
    ]

    return spark.createDataFrame(
        rows, columns
    ).withColumn(
        "ingestion_run_id", F.lit(RUN_ID)
    )


@pytest.fixture
def isolated_storage(tmp_path, monkeypatch):
    monkeypatch.setenv(
        "NEXUSAI_STORAGE_ROOT",
        str(tmp_path),
    )
    return tmp_path


def test_equipment_kpis(silver):
    row = equipment_kpis(silver).first()

    assert row["total_observations"] == 4
    assert row["total_failures"] == 2
    assert row["failure_rate_percent"] == 50.0
    assert row["avg_air_temperature_c"] == 28.0
    assert row["avg_process_temperature_c"] == 38.0
    assert row["avg_torque_nm"] == 43.0
    assert row["avg_power_kw"] == 9.0


def test_product_type_summary(silver):
    rows = {
        row["product_type"]: row
        for row in product_type_summary(silver).collect()
    }

    assert set(rows) == {"L", "M", "H"}

    assert rows["L"]["total_observations"] == 2
    assert rows["L"]["total_failures"] == 1
    assert rows["L"]["failure_rate_percent"] == 50.0

    assert rows["M"]["failure_rate_percent"] == 100.0
    assert rows["H"]["failure_rate_percent"] == 0.0

    assert sum(
        row["total_observations"]
        for row in rows.values()
    ) == 4


def test_failure_categories(silver):
    rows = {
        row["failure_category"]: row
        for row in failure_category_summary(silver).collect()
    }

    assert set(rows) == {
        "TWF", "HDF", "PWF", "OSF", "RNF"
    }

    for category in ("TWF", "HDF", "PWF", "OSF"):
        assert rows[category]["failure_count"] == 1
        assert rows[category]["occurrence_rate_percent"] == 25.0

    assert rows["RNF"]["failure_count"] == 0
    assert rows["RNF"]["occurrence_rate_percent"] == 0.0

    assert all(
        row["total_observations"] == 4
        for row in rows.values()
    )


def test_gold_dataset_names(silver):
    assert set(build_gold_datasets(silver)) == {
        "equipment_kpis",
        "product_type_summary",
        "failure_category_summary",
    }


def test_gold_pipeline(spark, silver, isolated_storage):
    write_parquet(
        silver,
        "silver",
        "equipment_observations",
        RUN_ID,
    )

    save_run_metadata({
        "run_id": RUN_ID,
        "status": "SUCCESS",
        "records_written": 4,
    })

    result = run_gold_pipeline(spark, RUN_ID)

    assert result["status"] == "SUCCESS"
    assert result["source_run_id"] == RUN_ID
    assert result["source_records"] == 4
    assert result["gold_run_id"] != RUN_ID

    expected_counts = {
        "equipment_kpis": 1,
        "product_type_summary": 3,
        "failure_category_summary": 5,
    }

    for name, count in expected_counts.items():
        assert result["datasets"][name]["records"] == count

        stored = read_parquet(
            spark,
            "gold",
            name,
            result["gold_run_id"],
        )

        assert stored.count() == count

        assert {
            row["source_run_id"]
            for row in stored.collect()
        } == {RUN_ID}

        assert {
            row["gold_run_id"]
            for row in stored.collect()
        } == {result["gold_run_id"]}

    kpis = read_parquet(
        spark,
        "gold",
        "equipment_kpis",
        result["gold_run_id"],
    ).first()

    assert kpis["total_failures"] == 2
    assert kpis["failure_rate_percent"] == 50.0


@pytest.mark.parametrize("status", ["FAILED", "RUNNING"])
def test_gold_rejects_unsuccessful_run(
    spark, isolated_storage, status
):
    save_run_metadata({
        "run_id": RUN_ID,
        "status": status,
    })

    with pytest.raises(ValueError, match="successful"):
        run_gold_pipeline(spark, RUN_ID)


def test_gold_count_mismatch(
    spark, silver, isolated_storage
):
    write_parquet(
        silver,
        "silver",
        "equipment_observations",
        RUN_ID,
    )

    save_run_metadata({
        "run_id": RUN_ID,
        "status": "SUCCESS",
        "records_written": 99,
    })

    with pytest.raises(ValueError, match="count mismatch"):
        run_gold_pipeline(spark, RUN_ID)


def test_gold_lineage_mismatch(
    spark, silver, isolated_storage
):
    invalid = silver.withColumn(
        "ingestion_run_id",
        F.lit("incorrect-run"),
    )

    write_parquet(
        invalid,
        "silver",
        "equipment_observations",
        RUN_ID,
    )

    save_run_metadata({
        "run_id": RUN_ID,
        "status": "SUCCESS",
        "records_written": 4,
    })

    with pytest.raises(ValueError, match="lineage mismatch"):
        run_gold_pipeline(spark, RUN_ID)


def test_gold_empty_silver(
    spark, silver, isolated_storage
):
    write_parquet(
        silver.limit(0),
        "silver",
        "equipment_observations",
        RUN_ID,
    )

    save_run_metadata({
        "run_id": RUN_ID,
        "status": "SUCCESS",
        "records_written": 0,
    })

    with pytest.raises(ValueError, match="empty"):
        run_gold_pipeline(spark, RUN_ID)


@pytest.mark.parametrize("replicas", [1, 3, 100])
def test_benchmark_generation(silver, replicas):
    result = generate_benchmark_dataset(
        silver, replicas
    )

    rows = result.collect()

    assert len(rows) == 4 * replicas

    assert {
        row["observation_id"] for row in rows
    } == set(range(1, 4 * replicas + 1))

    assert {
        row["source_observation_id"] for row in rows
    } == {1, 2, 3, 4}

    assert {
        row["replica_id"] for row in rows
    } == set(range(replicas))

    assert all(
        row["is_simulated"] is True
        for row in rows
    )

    assert sum(
        row["machine_failure"] for row in rows
    ) == 2 * replicas

    assert all(
        row["observation_id"]
        == row["source_observation_id"]
        + row["replica_id"] * 4
        for row in rows
    )


@pytest.mark.parametrize(
    "replicas",
    [True, 1.5, "3", None],
)
def test_invalid_replica_type(silver, replicas):
    with pytest.raises(TypeError):
        generate_benchmark_dataset(silver, replicas)


@pytest.mark.parametrize("replicas", [0, -1, 101])
def test_invalid_replica_range(silver, replicas):
    with pytest.raises(ValueError, match="between"):
        generate_benchmark_dataset(silver, replicas)


def test_benchmark_empty_source(silver):
    with pytest.raises(ValueError, match="empty"):
        generate_benchmark_dataset(silver.limit(0), 2)


def test_benchmark_duplicate_ids(silver):
    invalid = silver.withColumn(
        "observation_id", F.lit(1)
    )

    with pytest.raises(ValueError, match="not unique"):
        generate_benchmark_dataset(invalid, 2)


def test_benchmark_nonconsecutive_ids(silver):
    invalid = silver.withColumn(
        "observation_id",
        F.col("observation_id") * 2,
    )

    with pytest.raises(ValueError, match="consecutive"):
        generate_benchmark_dataset(invalid, 2)
