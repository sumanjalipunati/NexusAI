from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.lakehouse.storage import get_table_path


def persist_changes(spark, result):
    if result["status"] != "CHANGES_READY":
        raise ValueError("Expected pending CDF changes")

    changes = result["changes"]

    if "observation_id" not in changes.columns:
        raise ValueError("Missing observation identifier")

    business_columns = sorted(
        name for name in changes.columns
        if name not in {
            "_change_type",
            "_commit_version",
            "_commit_timestamp",
        }
    )

    records = (
        changes.select(
            F.lit(result["consumer_id"]).alias("consumer_id"),
            F.lit(result["source_table_id"]).alias("source_table_id"),
            F.col("observation_id").cast("long").alias("observation_id"),
            F.col("_change_type").alias("change_type"),
            F.col("_commit_version").alias("commit_version"),
            F.col("_commit_timestamp").alias("commit_timestamp"),
            F.to_json(
                F.struct(*[F.col(c) for c in business_columns]),
                {"ignoreNullFields": "false"},
            ).alias("payload_json"),
        )
        .withColumn(
            "change_id",
            F.sha2(
                F.to_json(F.struct(
                    "consumer_id",
                    "source_table_id",
                    "observation_id",
                    "commit_version",
                    "change_type",
                )),
                256,
            ),
        )
        .withColumn(
            "recorded_at_utc",
            F.lit(datetime.now(timezone.utc)),
        )
        .cache()
    )

    try:
        count = records.count()

        if count != result["change_count"]:
            raise RuntimeError("CDF input count mismatch")

        if count == 0:
            return {
                "status": "SUCCESS",
                "inserted": 0,
                "skipped": 0,
            }

        if records.filter(
            "observation_id IS NULL"
        ).count():
            raise RuntimeError("Null observation identifier")

        if records.select("change_id").distinct().count() != count:
            raise RuntimeError("Duplicate change identifiers")

        path = str(get_table_path(
            "metadata", "cdf_change_audit"
        ))

        comparison_columns = [
            c for c in records.columns
            if c != "recorded_at_utc"
        ]

        if not DeltaTable.isDeltaTable(spark, path):
            records.write.format("delta").mode(
                "errorifexists"
            ).save(path)

            inserted = count

        else:
            target = DeltaTable.forPath(spark, path)
            existing = target.toDF()

            matched = existing.join(
                records.select("change_id"),
                "change_id",
                "inner",
            )

            expected = records.join(
                matched.select("change_id"),
                "change_id",
                "left_semi",
            )

            if (
                matched.select(*comparison_columns)
                .exceptAll(expected.select(*comparison_columns))
                .count()
                or expected.select(*comparison_columns)
                .exceptAll(matched.select(*comparison_columns))
                .count()
            ):
                raise RuntimeError("Conflicting audit change")

            new_records = records.join(
                existing.select("change_id"),
                "change_id",
                "left_anti",
            )

            inserted = new_records.count()

            if inserted:
                (
                    target.alias("target")
                    .merge(
                        new_records.alias("source"),
                        "target.change_id = source.change_id",
                    )
                    .whenNotMatchedInsertAll()
                    .execute()
                )

        persisted = (
            spark.read.format("delta").load(path)
            .join(
                records.select("change_id"),
                "change_id",
                "inner",
            )
        )

        if persisted.count() != count:
            raise RuntimeError("Audit count mismatch")

        expected = records.select(*comparison_columns)
        actual = persisted.select(*comparison_columns)

        if (
            expected.exceptAll(actual).count()
            or actual.exceptAll(expected).count()
        ):
            raise RuntimeError("Audit persistence mismatch")

        return {
            "status": "SUCCESS",
            "inserted": inserted,
            "skipped": count - inserted,
        }

    finally:
        records.unpersist()
