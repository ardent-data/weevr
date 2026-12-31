"""What a merge does to a matched row: which columns it is given, and when."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    CalendarIntervalType,
    DataType,
    MapType,
    StructType,
    VariantType,
)

from weevr.delta import quote_identifier
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.model.write import UpdateRule, WriteConfig
from weevr.operations.drift import folded
from weevr.operations.null_safe import same_sql, stored_sql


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
        kept_audit: The audit columns an update leaves as they are.
        change_hash: The column of the change-detection hash, which
            ``update_when: hash_differs`` compares.
        unsent: Columns the output lacked, which hold null or a warp's default.
            One with an update rule keeps its stored value.
    """

    audit: Collection[str] = ()
    kept_audit: Collection[str] = ()
    change_hash: str | None = None
    unsent: Collection[str] = ()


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


def rule_for(column: str, write: WriteConfig, roles: ColumnRoles) -> UpdateRule | None:
    """The update rule of a column; ``None`` for one that takes the new value.

    A rule for ``*`` leaves out the columns the merge decides itself.
    """
    decided = [
        *(write.match_keys or ()),
        *roles.audit,
        *(name for name in (roles.change_hash, write.soft_delete_column) if name),
    ]
    if write.update_rules is None or column.lower() in folded(decided):
        return None
    return write.update_rules.rule_of(column)


def check_merge(
    write: WriteConfig,
    output: StructType,
    target: StructType | None,
    roles: ColumnRoles,
    *,
    added: Collection[str] = (),
) -> None:
    """Stop before anything is written when a merge can't follow ``write``.

    Args:
        write: The write settings of a merge.
        output: The schema of the columns to merge.
        target: The target table's schema, or ``None`` before it exists.
        roles: The columns with a role of their own.
        added: Columns that the write adds to the output, such as a warp's.

    Raises:
        ExecutionError: ``E144`` when a rule names a column that neither the
            output nor the table has, ``E145`` when ``max`` or ``min`` is given
            a column whose type has no order, and ``E146`` when a change hash
            decides and the table has no column for it.
    """
    tables = [schema for schema in (output, target) if schema is not None]
    kinds: dict[str, list[DataType]] = {}
    for field in (field for schema in tables for field in schema.fields):
        kinds.setdefault(field.name.lower(), []).append(field.dataType)
    named = [
        (rule, column)
        for rule, columns in (write.update_rules.declared() if write.update_rules else ())
        if columns != "*"
        for column in columns
    ]
    known = {*kinds, *folded(added)}
    if unknown := [column for _, column in named if column.lower() not in known]:
        # A misspelled name would switch its rule off without a word.
        raise _stopped(
            "E144",
            f"write.update_rules names columns that neither the output nor the target has: "
            f"{', '.join(unknown)}",
            unknown,
        )
    ordered = {column for rule, column in named if rule in ("max", "min")}
    if write.update_rules is not None and "*" in (write.update_rules.max, write.update_rules.min):
        ordered |= {
            field.name
            for schema in tables
            for field in schema.fields
            if rule_for(field.name, write, roles) in ("max", "min")
        }
    unordered = sorted(
        column
        for column in ordered
        if not all(_has_order(kind) for kind in kinds.get(column.lower(), ()))
    )
    if unordered:
        raise _stopped(
            "E145",
            f"write.update_rules.max and min need values that can be ordered, which "
            f"{', '.join(unordered)} can't be (a map, a variant, or a column that holds one)",
            unordered,
        )
    change_hash = roles.change_hash
    if write.update_when != "hash_differs" or change_hash is None or target is None:
        return
    if change_hash.lower() not in folded(target.names):
        raise _stopped(
            "E146",
            f"write.update_when is hash_differs, but the target has no column "
            f"'{change_hash}' to compare the hash with. Add it to the table (ALTER TABLE ... ADD "
            f"COLUMN), and the next run fills it; or use update_when: columns_differ",
            [change_hash],
        )


def _stopped(code: str, message: str, columns: list[str]) -> ExecutionError:
    return ExecutionError(message, diagnostics=[diagnostic(code, message, expected=columns)])


def _has_order(kind: DataType) -> bool:
    """Whether two values of a type can be greater or smaller."""
    if isinstance(kind, StructType):
        return all(_has_order(field.dataType) for field in kind.fields)
    if isinstance(kind, ArrayType):
        return _has_order(kind.elementType)
    return not isinstance(kind, MapType | VariantType | CalendarIntervalType)


def matched_update(
    source: StructType,
    target: StructType,
    write: WriteConfig,
    *,
    roles: ColumnRoles = NO_ROLES,
    evolve: bool = False,
    engine_values: Mapping[str, EngineValue] | None = None,
    new_row: bool = False,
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
        new_row: The source row is a new one that takes the stored row's place,
            so no update rule applies and no audit column is kept.

    Returns:
        The update, or ``None`` when no matched row can need one.
    """
    stored = folded(target.names)
    decided = engine_values or {}
    not_sent = folded([*(write.match_keys or ()), *decided])
    audit = folded(roles.audit)
    flag = folded([write.soft_delete_column] if write.soft_delete_column else [])
    by_hash = write.update_when == "hash_differs"

    values: dict[str, str | Column] = {}
    differing: list[str] = []
    for name in source.names:
        if name.lower() in not_sent or not (evolve or name.lower() in stored):
            continue
        if not new_row and name.lower() in folded(roles.kept_audit):
            continue
        rule = None if new_row else rule_for(name, write, roles)
        if rule == "never" or (rule is not None and name.lower() in folded(roles.unsent)):
            continue
        if name.lower() in stored:
            values[name], differs = _by_rule(name, rule, source, target)
        else:
            # A merge can't read a column it is only now adding to the table.
            values[name] = F.col(f"source.{quote_identifier(name)}")
            differs = f"source.{quote_identifier(name)} IS NOT NULL"
        if name.lower() not in audit and (not by_hash or name.lower() in flag):
            differing.append(differs)
    for name, engine in decided.items():
        values[name] = engine.value
        differing.append(engine.differs)

    if write.update_when == "always":
        return MatchedUpdate(values, None) if values else None
    if by_hash:
        if roles.change_hash is None:
            raise ExecutionError("update_when 'hash_differs' needs the change hash's column")
        # A row that never got a hash can't be known to be unchanged.
        differing += [
            f"NOT ({same_sql(roles.change_hash, source, target)})",
            f"target.{quote_identifier(roles.change_hash)} IS NULL",
        ]
    if not differing:
        return None
    return MatchedUpdate(values, " OR ".join(f"({differs})" for differs in differing))


def _by_rule(
    column: str, rule: UpdateRule | None, source: StructType, target: StructType
) -> tuple[Column, str]:
    """A column's value after an update by ``rule``, and SQL for whether that is a change."""
    new, old = f"source.{quote_identifier(column)}", stored_sql(column, source, target)
    if rule == "set_once":
        return F.expr(f"coalesce({old}, {new})"), f"{old} IS NULL AND {new} IS NOT NULL"
    if rule in ("max", "min"):
        # Neither greatest nor least returns a null while the other value isn't one.
        pick, wins = ("greatest", ">") if rule == "max" else ("least", "<")
        return (
            F.expr(f"{pick}({old}, {new})"),
            f"{new} IS NOT NULL AND ({old} IS NULL OR {new} {wins} {old})",
        )
    changed = f"NOT ({same_sql(column, source, target)})"
    if rule == "ignore_nulls":
        return F.expr(f"coalesce({new}, {old})"), f"{new} IS NOT NULL AND {changed}"
    return F.col(new), changed
