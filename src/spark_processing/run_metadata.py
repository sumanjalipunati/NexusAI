import json
import os
from datetime import datetime, timezone
from uuid import UUID, uuid4

from src.spark_processing.storage import get_storage_root


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def get_run_metadata_path(run_id):

    normalized_id = str(UUID(str(run_id)))

    return (
        get_storage_root()
        / "reports"
        / "pipeline_runs"
        / f"{normalized_id}.json"
    )


def save_run_metadata(metadata):

    path = get_run_metadata_path(metadata["run_id"])

    path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = path.with_name(
        f".{path.name}.{uuid4().hex}.tmp"
    )

    try:
        with temporary_path.open(
            "x", encoding="utf-8"
        ) as file:

            json.dump(
                metadata,
                file,
                indent=4,
                allow_nan=False
            )

            file.flush()
            os.fsync(file.fileno())

        os.replace(temporary_path, path)

    finally:
        temporary_path.unlink(missing_ok=True)

    return path


def read_run_metadata(run_id):

    path = get_run_metadata_path(run_id)

    with path.open(encoding="utf-8") as file:
        return json.load(file)
