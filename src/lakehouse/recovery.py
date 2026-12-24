from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path


def diagnose_silver_execution(spark, silver_run_id):

    def read_required(layer, name):

        path = get_table_path(layer, name)

        if not DeltaTable.isDeltaTable(
            spark, str(path)
        ):
            raise RuntimeError(
                f"Required Delta table missing: {path}"
            )

        return spark.read.format("delta").load(
            str(path)
        )

    checkpoint = read_required(
        "metadata", "silver_processing_runs"
    )

    matches = checkpoint.filter(
        F.col("silver_run_id") == silver_run_id
    ).collect()

    if len(matches) != 1:
        raise ValueError(
            "Expected exactly one matching Silver execution"
        )

    run = matches[0]

    bronze_run_id = run["bronze_ingestion_run_id"]
    bronze_version = run["bronze_table_version"]

    registry = read_required(
        "metadata", "ingestion_runs"
    )

    registrations = registry.filter(
        (F.col("ingestion_run_id") == bronze_run_id)
        & (F.col("bronze_table_version") == bronze_version)
        & (F.col("status") == "SUCCESS")
    ).collect()

    if len(registrations) != 1:
        raise RuntimeError(
            "Missing or ambiguous Bronze registration"
        )

    registration = registrations[0]

    bronze_path = get_table_path(
        "bronze", "equipment_observations"
    )

    silver_path = get_table_path(
        "silver", "equipment_observations"
    )

    quarantine_path = get_table_path(
        "quarantine", "incremental_rejections"
    )

    bronze = (
        spark.read.format("delta")
        .option("versionAsOf", bronze_version)
        .load(str(bronze_path))
        .filter(
            F.col("_ingestion_run_id") == bronze_run_id
        )
    )

    source_count = bronze.count()

    silver = read_required(
        "silver", "equipment_observations"
    )

    committed = silver.filter(
        F.col("ingestion_run_id") == silver_run_id
    )

    inserted_count = committed.count()

    silver_lineage_matches = committed.filter(
        (F.col("bronze_ingestion_run_id") == bronze_run_id)
        & (F.col("bronze_table_version") == bronze_version)
        & (
            F.col("source_file_sha256")
            == registration["source_file_sha256"]
        )
    ).count()

    conflict_count = 0
    invalid_count = 0
    rejection_count = 0
    quarantine_lineage_matches = 0

    if DeltaTable.isDeltaTable(
        spark, str(quarantine_path)
    ):

        rejected = (
            spark.read.format("delta")
            .load(str(quarantine_path))
            .filter(
                F.col("silver_run_id") == silver_run_id
            )
        )

        rejection_count = rejected.count()

        conflict_count = rejected.filter(
            F.col("rejection_type") == "CONFLICT"
        ).count()

        invalid_count = rejected.filter(
            F.col("rejection_type") == "INVALID"
        ).count()

        quarantine_lineage_matches = rejected.filter(
            (F.col("bronze_ingestion_run_id") == bronze_run_id)
            & (F.col("bronze_table_version") == bronze_version)
            & (
                F.col("source_file_sha256")
                == registration["source_file_sha256"]
            )
        ).count()

    elif quarantine_path.exists():

        raise RuntimeError(
            "Quarantine path exists but is not a Delta table"
        )

    current_version = (
        DeltaTable.forPath(
            spark, str(silver_path)
        ).history(1).first()["version"]
    )

    issues = []

    if source_count != registration["bronze_records"]:
        issues.append("BRONZE_COUNT_MISMATCH")

    if source_count != run["source_records"]:
        issues.append("CHECKPOINT_SOURCE_COUNT_MISMATCH")

    if inserted_count != silver_lineage_matches:
        issues.append("SILVER_LINEAGE_MISMATCH")

    if rejection_count != quarantine_lineage_matches:
        issues.append("QUARANTINE_LINEAGE_MISMATCH")

    if rejection_count != conflict_count + invalid_count:
        issues.append("UNKNOWN_REJECTION_TYPE")

    if inserted_count + rejection_count > source_count:
        issues.append("OUTPUT_COUNT_EXCEEDS_SOURCE")

    if run["status"] == "SUCCESS":

        observed = {
            "inserted_records": inserted_count,
            "conflicting_records": conflict_count,
            "invalid_records": invalid_count,
        }

        for key, value in observed.items():

            if run[key] != value:
                issues.append(
                    f"CHECKPOINT_MISMATCH:{key}"
                )

        identical = run["identical_records"]

        if identical is None or identical < 0:
            issues.append("INVALID_IDENTICAL_COUNT")

        elif source_count != (
            inserted_count
            + conflict_count
            + invalid_count
            + identical
        ):
            issues.append("COUNT_RECONCILIATION_FAILED")

        if run["silver_version_after"] is None:
            issues.append("MISSING_COMPLETION_VERSION")

        elif run["silver_version_after"] > current_version:
            issues.append("INVALID_COMPLETION_VERSION")

        diagnosis = (
            "COMPLETED_COUNTS_MATCH"
            if not issues
            else "COMPLETED_WITH_INCONSISTENCIES"
        )

    elif run["status"] in ("RUNNING", "FAILED"):

        if issues:
            diagnosis = "INCONSISTENT_EVIDENCE"

        elif inserted_count or rejection_count:
            diagnosis = "COMMITTED_OUTPUTS_DETECTED"

        else:
            diagnosis = "NO_COMMITTED_OUTPUTS_DETECTED"

    else:
        diagnosis = "UNKNOWN_CHECKPOINT_STATUS"

    return {
        "silver_run_id": silver_run_id,
        "bronze_ingestion_run_id": bronze_run_id,
        "bronze_table_version": bronze_version,
        "checkpoint_status": run["status"],
        "source_records": source_count,
        "observed_silver_records": inserted_count,
        "observed_quarantine_records": rejection_count,
        "observed_conflicts": conflict_count,
        "observed_invalid": invalid_count,
        "checkpoint_identical_records": run["identical_records"],
        "silver_version_before": run["silver_version_before"],
        "silver_version_after": run["silver_version_after"],
        "current_silver_version": current_version,
        "diagnosis": diagnosis,
        "issues": issues,
        "automatic_recovery_permitted": False,
    }
