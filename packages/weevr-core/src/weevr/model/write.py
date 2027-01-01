"""Write configuration model."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from typing import Literal

from pydantic import ConfigDict, Field, field_validator, model_validator

from weevr.diagnostics.rules import rule_error
from weevr.model.base import FrozenBase
from weevr.model.types import SparkExpr

UpdateRule = Literal["never", "set_once", "max", "min", "ignore_nulls"]
"""How a merge changes one column of a row it updates."""

RuleColumns = list[str] | Literal["*"]
"""The columns of a rule; ``*`` is every column no other rule names."""


class UpdateRules(FrozenBase):
    """How a merge changes single columns of the rows it updates, by rule."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    never: RuleColumns | None = Field(
        default=None, description="Columns that keep their stored value."
    )
    set_once: RuleColumns | None = Field(
        default=None,
        description="Columns that take a new value only while the stored one is null.",
    )
    max: RuleColumns | None = Field(
        default=None, description="Columns that keep the greater value; a null never wins."
    )
    min: RuleColumns | None = Field(
        default=None, description="Columns that keep the smaller value; a null never wins."
    )
    ignore_nulls: RuleColumns | None = Field(
        default=None,
        description=(
            "Columns that keep their stored value when the new one is null, so a null can't "
            "clear a value. '*' stands for every column no other rule names, except match keys, "
            "audit columns, the soft-delete column and the change-detection hash. One rule at "
            "most may use it."
        ),
    )

    @model_validator(mode="after")
    def _validate_columns(self) -> UpdateRules:
        """Check that each rule has columns, and each column one rule."""
        rules = dict(self.declared())
        empty = [rule for rule, columns in rules.items() if not columns]
        if empty or not rules:
            what = f"rule '{empty[0]}'" if empty else "update_rules"
            raise rule_error("C401", f"{what} must name at least one column")
        stars = [rule for rule, columns in rules.items() if columns == "*"]
        if len(stars) > 1:
            raise rule_error("C402", f"only one rule can use '*': {', '.join(stars)}")
        named = [
            column.lower() for columns in rules.values() if columns != "*" for column in columns
        ]
        if "*" in named:
            raise rule_error("C402", "'*' can't be listed with other columns; write it alone")
        repeated = sorted(column for column, n in Counter(named).items() if n > 1)
        if repeated:
            raise rule_error("C444", f"columns with more than one rule: {', '.join(repeated)}")
        return self

    def declared(self) -> Iterator[tuple[UpdateRule, RuleColumns]]:
        """Each rule that is set, with its columns."""
        rules: dict[UpdateRule, RuleColumns | None] = {
            "never": self.never,
            "set_once": self.set_once,
            "max": self.max,
            "min": self.min,
            "ignore_nulls": self.ignore_nulls,
        }
        return ((rule, columns) for rule, columns in rules.items() if columns is not None)

    def rule_of(self, column: str) -> UpdateRule | None:
        """The rule for a column, matched without regard to case; a named one goes first."""
        star: UpdateRule | None = None
        for rule, columns in self.declared():
            if columns == "*":
                star = rule
            elif column.lower() in {name.lower() for name in columns}:
                return rule
        return star


class WriteScope(FrozenBase):
    """The part of the target that one run owns. Exactly one of the two is set."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    columns: list[str] | None = Field(
        default=None,
        description=(
            "Columns whose values in the batch are the scope: the target rows that hold one of "
            "the batch's combinations of values. An empty batch owns no rows."
        ),
    )
    where: SparkExpr | None = Field(
        default=None,
        description=(
            "Spark SQL condition on the target's columns; the rows that meet it are the scope, "
            "whatever the batch holds. Every row of the batch has to meet it."
        ),
    )

    @field_validator("columns")
    @classmethod
    def _columns_are_named_once(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return value
        if not value or not all(name.strip() for name in value):
            raise rule_error("C401", "write.scope.columns needs at least one column name")
        repeated = sorted(n for n, count in Counter(map(str.lower, value)).items() if count > 1)
        if repeated:
            raise rule_error("C444", f"write.scope.columns repeats {', '.join(repeated)}")
        return value

    @field_validator("where")
    @classmethod
    def _where_says_something(cls, value: SparkExpr | None) -> SparkExpr | None:
        if value is not None and not value.strip():
            raise rule_error("C401", "write.scope.where is empty")
        return value

    @model_validator(mode="after")
    def _validate_one_form(self) -> WriteScope:
        if self.columns is None and self.where is None:
            raise rule_error("C403", "write.scope needs 'columns' or 'where'")
        if self.columns is not None and self.where is not None:
            raise rule_error("C402", "write.scope takes 'columns' or 'where', not both")
        return self


class WriteConfig(FrozenBase):
    """Write mode and merge parameters for a thread target.

    Cross-field validation:
    - ``mode == "merge"`` requires ``match_keys`` to be set.
    - ``on_no_match_source == "soft_delete"`` requires ``soft_delete_column`` to be set.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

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
    update_rules: UpdateRules | None = Field(
        default=None,
        description=(
            "How a merge changes single columns of the rows it updates: each rule lists its "
            "columns. A column without a rule takes the new value."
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
    scope: WriteScope | None = Field(
        default=None,
        description=(
            "The part of the target this run owns. An overwrite replaces only those rows, and "
            "on_no_match_source acts only on them; without a scope both act on the whole table. "
            "Can't be set in 'defaults'."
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
