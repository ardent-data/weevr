"""What a merge does to a matched row: which columns it is given, and when."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from weevr.delta import quote_identifier
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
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
class ColumnRoles:
    """Columns a merge treats by what they are, not by its settings.

    Attributes:
        audit: The audit columns. They are written with their row, and a change
            in them alone doesn't update it.
        change_hash: The column of the change-detection hash, which
            ``update_when: hash_differs`` compares.
    """

    audit: Collection[str] = ()
    change_hash: str | None = None


NO_ROLES = ColumnRoles()


@dataclass(frozen=True)
class EngineValue:
    """A column whose value the merge decides, whatever the source holds.

    Attributes:
        value: The value a matched row gets.
        differs: SQL that is true when that isn't what the row has.
    """

    value: Column
    differs: str


def check_merge(write: WriteConfig, target: StructType | None, roles: ColumnRoles) -> None:
    """Stop before anything is written when a merge can't follow ``write``.

    Args:
        write: The write settings of a merge.
        target: The target table's schema, or ``None`` before it exists.
        roles: The columns with a role of their own.

    Raises:
        ExecutionError: ``E146`` when a change hash decides and the table has no
            column for it.
    """
    change_hash = roles.change_hash
    if write.update_when != "hash_differs" or change_hash is None or target is None:
        return
    if change_hash.lower() not in folded(target.names):
        message = (
            f"write.update_when is hash_differs, but the target has no column "
            f"'{change_hash}' to compare the hash with. Add it to the table (ALTER TABLE ... ADD "
            f"COLUMN), and the next run fills it; or use update_when: columns_differ"
        )
        raise ExecutionError(
            message, diagnostics=[diagnostic("E146", message, expected=[change_hash])]
        )


def matched_update(
    source: StructType,
    target: StructType,
    write: WriteConfig,
    *,
    roles: ColumnRoles = NO_ROLES,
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
        roles: The columns with a role of their own.
        evolve: Whether the merge adds new source columns to the table.
        engine_values: Columns the merge sets itself, by name, such as a
            soft-delete flag; they replace a source column of that name.

    Returns:
        The update, or ``None`` when no matched row can need one.
    """
    stored = folded(target.names)
    decided = engine_values or {}
    not_sent = folded([*(write.match_keys or ()), *decided])
    audit = folded(roles.audit)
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
    if write.update_when == "hash_differs":
        change_hash = roles.change_hash
        if change_hash is None:
            raise ExecutionError(
                "update_when 'hash_differs' needs the change-detection hash column"
            )
        stored_hash = f"target.{quote_identifier(change_hash)}"
        # A row that never got a hash can't be known to be unchanged.
        differing = [
            f"NOT ({same_sql(change_hash, source, target)})",
            f"{stored_hash} IS NULL",
        ]
        flag = folded([write.soft_delete_column] if write.soft_delete_column else [])
        differing += [
            f"NOT ({same_sql(name, source, target)})" for name in written if name.lower() in flag
        ]
        differing += [engine.differs for engine in decided.values()]
        return MatchedUpdate(values, " OR ".join(differing))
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
