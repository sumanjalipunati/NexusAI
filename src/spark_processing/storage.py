import os
import re
from pathlib import Path
from uuid import UUID

ALLOWED_LAYERS = (
    "bronze",
    "silver",
    "gold",
    "quarantine",
    "reports",
)

DEFAULT_STORAGE_ROOT = Path.home() / "nexusai-data"


def get_storage_root():
    configured_root = os.getenv("NEXUSAI_STORAGE_ROOT")

    root = (
        Path(configured_root).expanduser()
        if configured_root
        else DEFAULT_STORAGE_ROOT
    )

    return root.resolve()


def get_dataset_path(layer, dataset_name, run_id):

    if layer not in ALLOWED_LAYERS:
        raise ValueError(f"Unsupported storage layer: {layer}")

    if not re.fullmatch(r"[a-z][a-z0-9_]*", dataset_name):
        raise ValueError("Invalid dataset name")

    normalized_run_id = str(UUID(str(run_id)))

    return (
        get_storage_root()
        / layer
        / dataset_name
        / f"run_id={normalized_run_id}"
    )


def write_parquet(dataframe, layer, dataset_name, run_id):

    output_path = get_dataset_path(
        layer, dataset_name, run_id
    )

    (
        dataframe.write
        .mode("errorifexists")
        .option("compression", "snappy")
        .parquet(str(output_path))
    )

    return output_path


def read_parquet(spark, layer, dataset_name, run_id):

    input_path = get_dataset_path(
        layer, dataset_name, run_id
    )

    if not input_path.is_dir():
        raise FileNotFoundError(
            f"Dataset not found: {input_path}"
        )

    return spark.read.parquet(str(input_path))
