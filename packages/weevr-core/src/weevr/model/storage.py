"""Table settings a target declares for its Delta table."""

from __future__ import annotations

from typing import Any

from pydantic import ConfigDict, Field, field_validator

from weevr.diagnostics.rules import rule_error
from weevr.model.base import FrozenBase

STORAGE_PROPERTIES = {
    "deletion_vectors": "delta.enableDeletionVectors",
    "optimize_write": "delta.autoOptimize.optimizeWrite",
    "auto_compact": "delta.autoOptimize.autoCompact",
    "v_order": "delta.parquet.vorder.enabled",
}
"""The Delta table property each on/off setting writes."""

WIDENING_PROPERTY = "delta.enableTypeWidening"
"""Lets a table's columns change to a wider type; ``drift.data_type: widen`` declares it."""

PROTOCOL_VERSIONS = ("delta.minReaderVersion", "delta.minWriterVersion")
"""Names Delta takes as properties but keeps as the table's protocol, raising them as needed."""


def property_key(name: str) -> str:
    """A table property's name for comparison: Delta reads its own without regard to case."""
    return name.lower() if name.lower().startswith("delta.") else name


class StorageConfig(FrozenBase):
    """Settings of the target's Delta table. One that isn't set is left to the platform."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    cluster_by: list[str] | None = Field(
        default=None,
        description=(
            "Columns to cluster the table by (liquid clustering), in order. Set on the "
            "thread's own target; excludes partition_by."
        ),
    )
    deletion_vectors: bool | None = Field(
        default=None,
        description="Whether the table marks deleted rows instead of rewriting their files.",
    )
    optimize_write: bool | None = Field(
        default=None,
        description="Whether writes shuffle rows into fewer, larger files.",
    )
    auto_compact: bool | None = Field(
        default=None,
        description="Whether small files are compacted after a write.",
    )
    v_order: bool | None = Field(
        default=None,
        description="Whether files are written in V-Order. A session setting of true wins.",
    )
    properties: dict[str, str] | None = Field(
        default=None,
        description=(
            "Other Delta table properties, by name. A property that has its own setting in "
            "this block is not allowed here."
        ),
    )
    reconcile: bool = Field(
        default=False,
        description=(
            "Whether an existing table that doesn't match these settings is altered to "
            "match. When false, the difference is reported and the table is left alone."
        ),
    )

    @field_validator("cluster_by")
    @classmethod
    def _cluster_by_has_columns(cls, value: list[str] | None) -> list[str] | None:
        if value is not None and not value:
            raise rule_error("C401", "storage.cluster_by needs at least one column")
        return value

    @field_validator("properties", mode="before")
    @classmethod
    def _property_values_as_text(cls, value: Any) -> Any:
        """Delta stores every property as text, so an unquoted ``true`` or ``5`` is read as one."""
        if not isinstance(value, dict):
            return value
        return {name: _as_text(entry) for name, entry in value.items()}


def _as_text(value: Any) -> Any:
    if isinstance(value, bool):
        return str(value).lower()
    return str(value) if isinstance(value, int | float) else value


def declared_storage(storage: StorageConfig) -> dict[str, Any]:
    """The settings that were declared, by name; each property as ``properties.<name>``."""
    declared = {
        name: value
        for name, value in storage.model_dump(exclude_unset=True).items()
        if value is not None and name != "properties"
    }
    for name, value in (storage.properties or {}).items():
        declared[f"properties.{name}"] = value
    return declared


def setting_text(value: Any) -> str:
    """A setting's value as YAML would show it, for people."""
    if isinstance(value, list):
        return f"[{', '.join(map(str, value))}]"
    return str(_as_text(value))
