from uuid import uuid4

from sqlalchemy import text


def get_source_id(connection, source_name):

    source_id = connection.execute(
        text(
            """
            SELECT source_id
            FROM metadata.data_sources
            WHERE source_name = :source_name
              AND is_active = TRUE
            """
        ),
        {"source_name": source_name},
    ).scalar_one_or_none()

    if source_id is None:
        raise ValueError(
            f"Active source not registered: {source_name}"
        )

    return source_id


def start_ingestion_run(
    engine,
    source_name,
    file_metadata,
):

    run_id = str(uuid4())

    with engine.begin() as connection:

        source_id = get_source_id(
            connection,
            source_name,
        )

        connection.execute(
            text(
                """
                INSERT INTO metadata.ingestion_runs (
                    run_id,
                    source_id,
                    source_file_name,
                    source_file_hash,
                    status,
                    records_read
                )
                VALUES (
                    :run_id,
                    :source_id,
                    :source_file_name,
                    :source_file_hash,
                    'RUNNING',
                    :records_read
                )
                """
            ),
            {
                "run_id": run_id,
                "source_id": source_id,
                "source_file_name": (
                    file_metadata["source_file_name"]
                ),
                "source_file_hash": (
                    file_metadata["source_file_hash"]
                ),
                "records_read": (
                    file_metadata["records_read"]
                ),
            },
        )

    return run_id, source_id


def complete_ingestion_run(
    connection,
    run_id,
    records_read,
    records_accepted,
    records_rejected,
    records_inserted,
):

    if records_accepted + records_rejected != records_read:
        raise ValueError(
            "Record reconciliation failed"
        )

    result = connection.execute(
        text(
            """
            UPDATE metadata.ingestion_runs
            SET
                status = 'SUCCESS',
                completed_at = clock_timestamp(),
                records_read = :records_read,
                records_accepted = :records_accepted,
                records_rejected = :records_rejected,
                records_inserted = :records_inserted,
                error_message = NULL
            WHERE run_id = :run_id
              AND status = 'RUNNING'
            """
        ),
        {
            "run_id": run_id,
            "records_read": records_read,
            "records_accepted": records_accepted,
            "records_rejected": records_rejected,
            "records_inserted": records_inserted,
        },
    )

    if result.rowcount != 1:
        raise RuntimeError(
            f"Cannot complete ingestion run: {run_id}"
        )


def fail_ingestion_run(
    engine,
    run_id,
    error_message,
    records_accepted=0,
    records_rejected=0,
):

    with engine.begin() as connection:

        result = connection.execute(
            text(
                """
                UPDATE metadata.ingestion_runs
                SET
                    status = 'FAILED',
                    completed_at = clock_timestamp(),
                    records_accepted = :records_accepted,
                    records_rejected = :records_rejected,
                    records_inserted = 0,
                    error_message = :error_message
                WHERE run_id = :run_id
                  AND status = 'RUNNING'
                """
            ),
            {
                "run_id": run_id,
                "records_accepted": records_accepted,
                "records_rejected": records_rejected,
                "error_message": str(error_message)[:2000],
            },
        )

        if result.rowcount != 1:
            raise RuntimeError(
                f"Cannot mark ingestion run failed: {run_id}"
            )
