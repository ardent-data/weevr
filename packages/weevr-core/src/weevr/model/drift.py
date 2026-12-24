"""What a target does when the pipeline output no longer matches its table."""

from __future__ import annotations

from typing import Literal

from pydantic import Field

from weevr.model.base import FrozenBase


class DriftConfig(FrozenBase):
    """Drift handling for a target, one setting for each kind of drift."""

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
