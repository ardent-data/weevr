"""What a merge does to a matched row: which columns it is given, and when."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from weevr.delta import quote_identifier
from weevr.model.write import WriteConfig
from weevr.operations.drift import folded
from weevr.operations.null_safe import same_sql


@dataclass(frozen=True)
class MatchedUpdate:
    """The update of a merge's matched rows.

    Attributes:
        values: The new value of each column, over the ``source`` and ``target`` aliases.
        condition: SQL that is true for a row to update; ``None`` updates every one.
    """

    values: dict[str, str | Column]
    condition: str | None

    def when(self, case: str) -> str:
        """The condition for a row that is also in ``case``, a SQL condition."""
        return case if self.condition is None else f"({case}) AND ({self.condition})"


@dataclass(frozen=True)
class EngineValue:
    """A column whose value the merge decides, whatever the source holds.

    Attributes:
        value: The value a matched row gets.
        differs: SQL that is true when that isn't what the row has.
    """

    value: Column
    differs: str


def matched_update(
    source: StructType,
    target: StructType,
    write: WriteConfig,
    *,
    audit_columns: Collection[str] = (),
    evolve: bool = False,
    engine_values: Mapping[str, EngineValue] | None = None,
) -> MatchedUpdate | None:
    """The update ``write`` asks for on rows whose match keys are in the target.

    A match key is never written, since it is the same on both sides. A column
    the target lacks is written only when the merge adds it (``evolve``), and
    its stored value counts as null. Audit columns are written with their row
    but never make it differ.

    Args:
        source: The schema of the merge's source.
        target: The target table's schema.
        write: The write settings.
        audit_columns: The names of the target's audit columns.
        evolve: Whether the merge adds new source columns to the table.
        engine_values: Columns the merge sets itself, by name, such as a
            soft-delete flag; they replace a source column of that name.

    Returns:
        The update, or ``None`` when no matched row can need one.
    """
    stored = folded(target.names)
    decided = engine_values or {}
    not_sent = folded([*(write.match_keys or ()), *decided])
    audit = folded(audit_columns)
    written = [
        name
        for name in source.names
        if name.lower() not in not_sent and (evolve or name.lower() in stored)
    ]
    values: dict[str, str | Column] = {
        name: F.col(f"source.{quote_identifier(name)}") for name in written
    }
    values |= {name: engine.value for name, engine in decided.items()}
    if write.update_when == "always":
        return MatchedUpdate(values, None) if values else None
    differing = [
        f"NOT ({same_sql(name, source, target)})"
        if name.lower() in stored
        # A merge can't read a column it is only now adding to the table.
        else f"source.{quote_identifier(name)} IS NOT NULL"
        for name in written
        if name.lower() not in audit
    ]
    differing += [engine.differs for engine in decided.values()]
    return MatchedUpdate(values, " OR ".join(differing)) if differing else None
