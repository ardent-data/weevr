"""The ``target.storage`` block."""

import pytest
from pydantic import ValidationError

from weevr.model.storage import StorageConfig, declared_storage, setting_text
from weevr.model.target import Target


def test_nothing_is_set_unless_declared() -> None:
    assert Target(alias="t").storage is None
    assert StorageConfig().model_dump() == {
        "cluster_by": None,
        "deletion_vectors": None,
        "optimize_write": None,
        "auto_compact": None,
        "v_order": None,
        "properties": None,
        "reconcile": False,
    }


def test_property_values_are_text() -> None:
    values = {"a": True, "b": 5, "c": "interval 60 days", "d": 0.5}
    storage = StorageConfig.model_validate({"properties": values})
    assert storage.properties == {"a": "true", "b": "5", "c": "interval 60 days", "d": "0.5"}


@pytest.mark.parametrize(
    "block",
    [{"cluster_by": []}, {"properties": {"a": None}}, {"properties": ["a"]}],
)
def test_a_wrong_block_is_rejected(block: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        StorageConfig.model_validate(block)


def test_declared_settings_leave_out_what_is_unset() -> None:
    storage = StorageConfig.model_validate(
        {"cluster_by": ["a", "b"], "v_order": False, "properties": {"delta.x": 1}}
    )
    declared = declared_storage(storage)
    assert declared == {"cluster_by": ["a", "b"], "v_order": False, "properties.delta.x": "1"}
    assert [setting_text(v) for v in declared.values()] == ["[a, b]", "false", "1"]
