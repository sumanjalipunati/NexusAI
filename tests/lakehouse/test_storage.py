import pytest

from src.lakehouse.storage import (
    get_lakehouse_root,
    get_table_path,
)


def test_configured_storage_root(monkeypatch, tmp_path):
    monkeypatch.setenv(
        "NEXUSAI_LAKEHOUSE_ROOT", str(tmp_path)
    )
    assert get_lakehouse_root() == tmp_path


@pytest.mark.parametrize(
    "layer",
    ["bronze", "silver", "gold", "quarantine", "metadata"],
)
def test_valid_storage_layers(monkeypatch, tmp_path, layer):
    monkeypatch.setenv(
        "NEXUSAI_LAKEHOUSE_ROOT", str(tmp_path)
    )
    assert get_table_path(layer, "equipment") == (
        tmp_path / layer / "equipment"
    )


@pytest.mark.parametrize(
    "layer",
    ["unknown", "../bronze", ""],
)
def test_invalid_storage_layers(layer):
    with pytest.raises(ValueError):
        get_table_path(layer, "equipment")


@pytest.mark.parametrize(
    "name",
    ["", "../equipment", "Equipment", "a/b", "1table", "a" * 64],
)
def test_invalid_table_names(name):
    with pytest.raises(ValueError):
        get_table_path("bronze", name)
