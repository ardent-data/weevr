"""What a target does when the pipeline output no longer matches its table."""

from __future__ import annotations

from typing import Literal

from pydantic import ConfigDict, Field

from weevr.model.base import FrozenBase


class DriftConfig(FrozenBase):
    """Drift handling for a target, one setting for each kind of drift."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tables: Literal["create", "abort"] = Field(
        default="create",
        description=(
            "What happens when the target table doesn't exist. 'create' creates it; 'abort' "
            "stops the thread before anything is written."
        ),
    )
    columns: Literal["discard", "add", "abort"] = Field(
        default="discard",
        description=(
            "What happens to an output column the target table doesn't have. 'discard' leaves "
            "it out of what is loaded; 'add' adds it to the table; 'abort' stops the thread "
            "before the write, for a table column the output lacks and a column the warp "
            "doesn't list too. Otherwise a table column the output lacks is written as null."
        ),
    )
    data_type: Literal["abort", "widen", "set_null", "quarantine", "discard_row"] = Field(
        default="abort",
        description=(
            "What happens to an output column whose type the target column can't hold without "
            "loss. 'abort' stops the thread before the write. 'widen' changes the target "
            "column to a type that holds both, where Delta supports it, and stops otherwise; "
            "it turns type widening on for new tables. The others keep the values that "
            "fit: 'set_null' writes the rest as null, 'quarantine' saves their rows to the "
            "quarantine table and loads the other rows, and 'discard_row' leaves their rows "
            "out. A type that fits, such as an int for a bigint column, is not drift."
        ),
    )


class DriftOutcome(FrozenBase):
    """One kind of drift a thread met, and what it did about it.

    Attributes:
        kind: The kind of drift, named like its setting: ``tables``,
            ``columns`` or ``data_type``.
        setting: The option in force for it.
        action: What was done. The option itself, except for table columns
            the output lacked, which are ``set_null``.
        columns: The columns concerned; a nested field by its path.
        rows: Rows with values that didn't fit, each counted once; ``None``
            where no rows were judged.
    """

    kind: Literal["tables", "columns", "data_type"]
    setting: str
    action: str
    columns: list[str] = []
    rows: int | None = None
