import os
import re
from pathlib import Path


ALLOWED_LAYERS = {
    "bronze",
    "silver",
    "gold",
    "quarantine",
    "metadata",
}


def get_lakehouse_root():
    configured_root = os.getenv(
        "NEXUSAI_LAKEHOUSE_ROOT"
    )

    if configured_root:
        return Path(
            configured_root
        ).expanduser().resolve()

    return (
        Path.home()
        / "nexusai-data"
        / "lakehouse"
    )


def get_table_path(layer, table_name):

    if layer not in ALLOWED_LAYERS:
        raise ValueError(
            f"Unsupported lakehouse layer: {layer}"
        )

    if not isinstance(table_name, str):
        raise ValueError(
            "Table name must be a string"
        )

    if not re.fullmatch(
        r"[a-z][a-z0-9_]{0,62}",
        table_name,
    ):
        raise ValueError(
            f"Invalid table name: {table_name}"
        )

    return (
        get_lakehouse_root()
        / layer
        / table_name
    )


def initialize_lakehouse():

    root = get_lakehouse_root()

    for layer in sorted(ALLOWED_LAYERS):

        (root / layer).mkdir(
            parents=True,
            exist_ok=True,
        )

    return root
