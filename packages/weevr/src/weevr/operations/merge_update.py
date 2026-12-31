"""What a merge does to a matched row: which columns it is given, and when."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from functools import reduce
from operator import or_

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
from weevr.operations.hashing import StoredHash
from weevr.operations.null_safe import same_sql, stored_sql


@dataclass(frozen=True)
class MatchedUpdate:
    """The update of a merge's matched rows.

    Attributes:
        values: The new value of each column, by quoted name, over the ``source``
            and ``target`` aliases.
        condition: True for a row to update; ``None`` updates every one.
    """

    values: dict[str, str | Column]
    condition: Column | None

    def when(self, case: str) -> Column:
        """The condition for a row that is also in ``case``, a SQL condition."""
        return F.expr(case) if self.condition is None else F.expr(case) & self.condition


@dataclass(frozen=True)
class ColumnRoles:
    """Columns a merge treats by what they are, not by its settings.

    Attributes:
        audit: The audit columns. They are written with their row, and a change
            in them alone doesn't update it.
        kept_audit: The audit columns an update leaves as they are.
        change_hash: The column of the change-detection hash, which
            ``update_when: hash_differs`` compares.
        stored_hash: Set when an update rule covers a column the hash is made from:
            the hash is then calculated from the resulting row.
        unsent: Columns the output lacked, which hold null or a warp's default.
            One with an update rule keeps its stored value.
    """

    audit: Collection[str] = ()
    kept_audit: Collection[str] = ()
    change_hash: str | None = None
    stored_hash: StoredHash | None = None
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
    added: StructType | None = None,
    evolve: bool = False,
) -> None:
    """Stop before anything is written when a merge can't follow ``write``.

    Args:
        write: The write settings of a merge.
        output: The schema of the columns to merge.
        target: The target table's schema, or ``None`` before it exists.
        roles: The columns with a role of their own.
        added: Columns that the write adds to the output, such as a warp's.
        evolve: Whether the merge adds new columns to the table.

    Raises:
        ExecutionError: ``E144`` when a rule names a column that neither the
            output nor the table has, ``E145`` when ``max`` or ``min`` is given
            a column whose type has no order, ``E146`` when a change hash
            decides and the table has no column for it, and ``E147`` when a rule
            covers a column of the hash and the table doesn't store another.
    """
    tables = [schema for schema in (output, target, added) if schema is not None]
    kinds: dict[str, list[DataType]] = {}
    for field in (field for schema in tables for field in schema.fields):
        kinds.setdefault(field.name.lower(), []).append(field.dataType)
    named = [
        (rule, column)
        for rule, columns in (write.update_rules.declared() if write.update_rules else ())
        if columns != "*"
        for column in columns
    ]
    if unknown := [column for _, column in named if column.lower() not in kinds]:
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
    if roles.stored_hash is not None:
        held = folded(kinds) if target is None or evolve else folded(target.names)
        if absent := [name for name in roles.stored_hash.columns if name.lower() not in held]:
            raise _stopped(
                "E147",
                f"an update rule covers a column of the change hash, so the hash is made from the "
                f"stored row, but the target doesn't store {', '.join(absent)}. Take them out of "
                f"keys.change_detection, or the hashed columns out of write.update_rules",
                absent,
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


def matched_updates(
    source: StructType,
    target: StructType,
    write: WriteConfig,
    *,
    roles: ColumnRoles = NO_ROLES,
    evolve: bool = False,
    engine_values: Mapping[str, EngineValue] | None = None,
    new_row: bool = False,
) -> list[MatchedUpdate]:
    """The updates ``write`` asks for on rows whose match keys are in the target.

    A row takes the first update whose condition it meets: the one for a changed
    row, then one that only brings its change hash up to date.

    A match key is never written, since it is the same on both sides. A column
    the target lacks is written only when the merge adds it (``evolve``), and
    its stored value counts as null. Audit columns and the change hash are written
    with their row but never make it a changed one.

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
        The updates, in order; empty when no matched row can need one.
    """
    stored = folded(target.names)
    decided = engine_values or {}
    not_sent = folded([*(write.match_keys or ()), *decided])
    kept = folded(roles.kept_audit) if not new_row else set()
    unsent = folded(roles.unsent)

    values: dict[str, Column] = {}
    changes: dict[str, Column] = {}
    for name in source.names:
        if name.lower() in not_sent | kept or not (evolve or name.lower() in stored):
            continue
        rule = None if new_row else rule_for(name, write, roles)
        if rule == "never" or (rule is not None and name.lower() in unsent):
            continue
        if name.lower() in stored:
            values[name], changes[name] = _by_rule(name, rule, source, target)
        else:
            # A merge can't read a column it is only now adding to the table.
            values[name] = F.col(f"source.{quote_identifier(name)}")
            changes[name] = values[name].isNotNull()
    refreshed = _change_hash(values, source, target, roles)
    if refreshed is not None:
        values[refreshed.column] = refreshed.value
    values |= {name: engine.value for name, engine in decided.items()}
    quoted: dict[str, str | Column] = {
        quote_identifier(name): value for name, value in values.items()
    }
    if write.update_when == "always":
        return [MatchedUpdate(quoted, None)] if quoted else []

    passive = folded([*roles.audit, *([roles.change_hash] if roles.change_hash else [])])
    changed = [change for name, change in changes.items() if name.lower() not in passive]
    flag = (write.soft_delete_column or "").lower()
    flagged = [change for name, change in changes.items() if name.lower() == flag]
    flagged += [F.expr(engine.differs) for engine in decided.values()]
    if write.update_when == "hash_differs":
        if refreshed is None or roles.change_hash is None:
            raise ExecutionError("update_when 'hash_differs' needs the change hash's column")
        unhashed = F.col(f"target.{quote_identifier(roles.change_hash)}").isNull()
        # A row that never got a hash is judged by its columns.
        by_columns = [unhashed & _any(changed)] if changed else []
        conditions = [*flagged, ~unhashed & refreshed.differs, *by_columns]
    else:
        conditions = [*changed, *flagged]
    updates = [MatchedUpdate(quoted, _any(conditions))] if conditions else []
    if refreshed is not None:
        key = quote_identifier(refreshed.column)
        updates.append(MatchedUpdate({key: quoted[key]}, refreshed.differs))
    return updates


def _any(conditions: Collection[Column]) -> Column:
    """True when one of ``conditions``, none of which is ever null, is."""
    return reduce(or_, conditions)


@dataclass(frozen=True)
class _ChangeHash:
    """The change hash's column, its value after an update, and whether that is another one."""

    column: str
    value: Column
    differs: Column


def _change_hash(
    values: Mapping[str, Column], source: StructType, target: StructType, roles: ColumnRoles
) -> _ChangeHash | None:
    """The change hash after the update.

    Returns:
        ``None`` when the update doesn't write a change hash.
    """
    name = next((n for n in values if n.lower() == (roles.change_hash or "").lower()), None)
    if name is None:
        return None
    value = values[name]
    if roles.stored_hash is not None:
        sent = {field.name.lower(): field.dataType for field in source}
        held = {field.name.lower(): field for field in target}
        written = {column.lower(): result for column, result in values.items()}
        row: dict[str, tuple[Column, DataType]] = {}
        for column in folded(roles.stored_hash.columns):
            kind = held[column].dataType if column in held else sent[column]
            if column in written:
                row[column] = (written[column], kind)
            elif column in held:
                row[column] = (F.col(f"target.{quote_identifier(held[column].name)}"), kind)
            else:
                row[column] = (F.lit(None).cast(kind), kind)
        value = roles.stored_hash.of(row)
    if name.lower() not in folded(target.names):
        return _ChangeHash(name, value, value.isNotNull())
    return _ChangeHash(name, value, ~value.eqNullSafe(F.col(f"target.{quote_identifier(name)}")))


def _by_rule(
    column: str, rule: UpdateRule | None, source: StructType, target: StructType
) -> tuple[Column, Column]:
    """A column's value after an update by ``rule``, and whether that is another one."""
    new, old = f"source.{quote_identifier(column)}", stored_sql(column, source, target)
    if rule == "set_once":
        return F.expr(f"coalesce({old}, {new})"), F.expr(f"{old} IS NULL AND {new} IS NOT NULL")
    if rule in ("max", "min"):
        # Neither greatest nor least returns a null while the other value isn't one.
        pick, wins = ("greatest", ">") if rule == "max" else ("least", "<")
        return (
            F.expr(f"{pick}({old}, {new})"),
            F.expr(f"{new} IS NOT NULL AND ({old} IS NULL OR {new} {wins} {old})"),
        )
    changed = f"NOT ({same_sql(column, source, target)})"
    if rule == "ignore_nulls":
        return F.expr(f"coalesce({new}, {old})"), F.expr(f"{new} IS NOT NULL AND {changed}")
    return F.col(new), F.expr(changed)
