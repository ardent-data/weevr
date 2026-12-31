"""Write configuration model."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, model_validator

from weevr.diagnostics.rules import rule_error
from weevr.model.base import FrozenBase


class WriteConfig(FrozenBase):
    """Write mode and merge parameters for a thread target.

    Cross-field validation:
    - ``mode == "merge"`` requires ``match_keys`` to be set.
    - ``on_no_match_source == "soft_delete"`` requires ``soft_delete_column`` to be set.
    """

    mode: Literal["overwrite", "append", "merge"] = Field(
        default="overwrite",
        description="Write mode: overwrite, append, or merge (upsert).",
    )
    match_keys: list[str] | None = Field(
        default=None,
        description="Columns to match on for merge mode. Required when mode is 'merge'.",
    )
    on_match: Literal["update", "ignore"] = Field(
        default="update",
        description="Action for matched rows in merge mode.",
    )
    update_when: Literal["columns_differ", "hash_differs", "always"] = Field(
        default="columns_differ",
        description=(
            "When a merge updates a matched row. 'columns_differ' updates it when a column "
            "other than an audit column would change; 'hash_differs' when its "
            "keys.change_detection hash differs from the stored one, so a change in a "
            "column the hash doesn't list is not loaded; 'always' updates every matched row."
        ),
    )
    on_no_match_target: Literal["insert", "ignore"] = Field(
        default="insert",
        description="Action for source rows with no target match in merge mode.",
    )
    on_no_match_source: Literal["hard_delete", "soft_delete", "ignore"] = Field(
        default="ignore",
        description=(
            "Action for target rows with no source match in merge mode. 'hard_delete' removes "
            "them; 'soft_delete' keeps them and flags them as deleted. "
            "'soft_delete' requires soft_delete_column."
        ),
    )
    soft_delete_column: str | None = Field(
        default=None,
        description=(
            "Column name for soft delete flag. Required when on_no_match_source is 'soft_delete'."
        ),
    )
    soft_delete_value: bool = Field(
        default=True,
        description="Value written to the soft delete column when a row is soft-deleted.",
    )
    soft_delete_active_value: bool | None = Field(
        default=None,
        description=(
            "Value written to the soft delete column for active rows (matched updates "
            "and new inserts). When None (the default), those rows receive null."
        ),
    )

    @model_validator(mode="after")
    def _validate_merge_keys(self) -> WriteConfig:
        if self.mode == "merge" and not self.match_keys:
            raise rule_error("C403", "merge mode requires 'match_keys' to be set")
        return self

    @model_validator(mode="after")
    def _validate_soft_delete(self) -> WriteConfig:
        if self.on_no_match_source == "soft_delete" and not self.soft_delete_column:
            raise rule_error(
                "C403", "on_no_match_source='soft_delete' requires 'soft_delete_column' to be set"
            )
        return self
