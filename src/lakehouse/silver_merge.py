from delta.tables import DeltaTable
from pyspark.sql import functions as F


def merge_new_observations(
    spark,
    silver_path,
    incoming,
):

    silver_path = str(silver_path)

    if not DeltaTable.isDeltaTable(
        spark,
        silver_path,
    ):
        raise ValueError(
            "Silver target is not a Delta table"
        )

    table = DeltaTable.forPath(
        spark,
        silver_path,
    )

    version_before = (
        table.history(1).first()["version"]
    )

    existing = (
        spark.read.format("delta")
        .option("versionAsOf", version_before)
        .load(silver_path)
    )

    expected_schema = [
        (field.name, field.dataType)
        for field in existing.schema.fields
    ]

    incoming_schema = [
        (field.name, field.dataType)
        for field in incoming.schema.fields
    ]

    if incoming_schema != expected_schema:
        raise ValueError(
            "Incoming Silver schema mismatch"
        )

    incoming = incoming.cache()

    try:

        incoming_count = incoming.count()

        existing_count = existing.count()

        if incoming_count == 0:

            return {
                "status": "NO_NEW_RECORDS",
                "inserted_records": 0,
                "silver_records_before": existing_count,
                "silver_records_after": existing_count,
                "silver_version_before": version_before,
                "silver_version_after": version_before,
            }

        for key in ("observation_id", "product_id"):

            if incoming.filter(
                F.col(key).isNull()
            ).limit(1).count():

                raise ValueError(
                    f"Null incoming key: {key}"
                )

            if incoming.groupBy(key).count().filter(
                F.col("count") > 1
            ).limit(1).count():

                raise ValueError(
                    f"Duplicate incoming key: {key}"
                )

            if existing.filter(
                F.col(key).isNull()
            ).limit(1).count():

                raise ValueError(
                    f"Null Silver key: {key}"
                )

            if existing.groupBy(key).count().filter(
                F.col("count") > 1
            ).limit(1).count():

                raise ValueError(
                    f"Duplicate Silver key: {key}"
                )

            overlap = incoming.select(key).join(
                existing.select(key),
                on=key,
                how="inner",
            ).limit(1).count()

            if overlap:
                raise ValueError(
                    f"Existing Silver key detected: {key}"
                )

        expected = existing.unionByName(
            incoming
        )

        if table.history(1).first()["version"] != (
            version_before
        ):
            raise RuntimeError(
                "Silver changed before MERGE"
            )

        (
            table.alias("target")
            .merge(
                incoming.alias("source"),
                "target.observation_id = source.observation_id",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        commit = table.history(1).first()

        version_after = commit["version"]

        if version_after != version_before + 1:
            raise RuntimeError(
                "Unexpected Silver version change"
            )

        if commit["operation"] != "MERGE":
            raise RuntimeError(
                "Unexpected Silver operation"
            )

        metrics = commit["operationMetrics"]

        if int(metrics.get(
            "numTargetRowsInserted", -1
        )) != incoming_count:
            raise RuntimeError(
                "MERGE insertion count mismatch"
            )

        if int(metrics.get(
            "numTargetRowsUpdated", -1
        )) != 0:
            raise RuntimeError(
                "Unexpected Silver updates"
            )

        if int(metrics.get(
            "numTargetRowsDeleted", -1
        )) != 0:
            raise RuntimeError(
                "Unexpected Silver deletions"
            )

        persisted = (
            spark.read.format("delta")
            .option("versionAsOf", version_after)
            .load(silver_path)
        )

        persisted_count = persisted.count()

        if persisted_count != (
            existing_count + incoming_count
        ):
            raise RuntimeError(
                "Silver record count mismatch"
            )

        if (
            expected.exceptAll(persisted).count() != 0
            or persisted.exceptAll(expected).count() != 0
        ):
            raise RuntimeError(
                "Silver data reconciliation failed"
            )

        return {
            "status": "SUCCESS",
            "inserted_records": incoming_count,
            "updated_records": 0,
            "deleted_records": 0,
            "silver_records_before": existing_count,
            "silver_records_after": persisted_count,
            "silver_version_before": version_before,
            "silver_version_after": version_after,
            "data_mismatches": 0,
        }

    finally:
        incoming.unpersist()
