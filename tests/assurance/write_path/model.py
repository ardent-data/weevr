"""What the docs say a write leaves in the target, as plain Python over rows.

Every rule cites the docs section it comes from; the engine's code is never consulted for
a rule. Where the engine is known to differ, the rule applies the entry from
``divergences.py`` only when it is passed in, so a check can compute both answers.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from assurance.write_path.divergences import (
    DIMENSION_KEEPS_SOURCE_FLAG,
    FIRST_VERSION_AT_RUN_TIME,
    MERGE_KEEPS_SOURCE_FLAG,
)

Row = dict[str, Any]
Rows = list[Row]


CREATED_BY, UPDATED_BY = "created_by", "updated_by"
"""Audit columns that name a run: the first is kept, the second moves with its row."""
HASHED = "#hashed"
"""Hidden in the model's rows: the stored values the change hash was made from."""


@dataclass(frozen=True)
class UpdateOptions:
    """When a matched row is updated, and how its columns change.

    docs/concepts/execution-modes.md § When a matched row is updated, § Rules for single
    columns; docs/guides/audit-templates.md § Keeping the first value.
    """

    when: str = "columns_differ"
    rules: Mapping[str, tuple[str, ...] | str] = field(default_factory=dict)
    hashed: tuple[str, ...] = ()
    audited: bool = False

    def write_block(self) -> dict[str, Any]:
        """The ``write`` settings for these options."""
        block: dict[str, Any] = {}
        if self.when != "columns_differ":
            block["update_when"] = self.when
        if self.rules:
            block["update_rules"] = {
                rule: columns if columns == "*" else list(columns)
                for rule, columns in self.rules.items()
            }
        return block

    def rule_of(self, column: str) -> str | None:
        """The rule for a column: the one that names it, else the one for ``*``."""
        for rule, columns in self.rules.items():
            if columns != "*" and column in columns:
                return rule
        return next((rule for rule, columns in self.rules.items() if columns == "*"), None)

    def new_row(self, row: Mapping[str, Any], run: int) -> Row:
        """A source row as it is stored when it is new: every value from the source."""
        stored = dict(row)
        if self.audited:
            stored |= {CREATED_BY: run, UPDATED_BY: run}
        if self.hashed:
            stored[HASHED] = tuple(row[name] for name in self.hashed)
        return stored

    def updated(
        self, old: Mapping[str, Any], new: Mapping[str, Any], *, fixed: Collection[str], run: int
    ) -> Row:
        """A stored row after a source row matched it; ``fixed`` columns take no rule."""
        fresh = self.new_row(new, run)
        own = {CREATED_BY, UPDATED_BY, HASHED}
        after = {
            name: value
            if name in fixed or (rule := self.rule_of(name)) is None
            else _ruled(rule, old.get(name), value)
            for name, value in fresh.items()
            if name not in own
        }
        flags = [name for name in fixed if name in after]
        if self.hashed:
            # § When a matched row is updated: the hash is that of the row as it is stored.
            fresh[HASHED] = tuple(after[name] for name in self.hashed)
        differs = {
            "always": True,
            "hash_differs": fresh.get(HASHED) != old.get(HASHED)
            or any(after[name] != old.get(name) for name in flags),
            "columns_differ": any(after[name] != old.get(name) for name in after),
        }[self.when]
        if not differs:
            return dict(old)
        # An audit column with on_update: keep holds its first value.
        kept = {CREATED_BY: old[CREATED_BY]} if self.audited else {}
        return {**fresh, **after, **kept}


def _ruled(rule: str, old: Any, new: Any) -> Any:
    """§ Rules for single columns: what an updated row gets."""
    if rule == "never":
        return old
    if rule == "set_once":
        return new if old is None else old
    if rule == "ignore_nulls":
        return old if new is None else new
    known = [value for value in (old, new) if value is not None]
    if not known:
        return None
    return max(known) if rule == "max" else min(known)


@dataclass(frozen=True)
class MergeOptions:
    """The ``write`` block of a standard merge (docs: reference/yaml-schema/thread.md § write)."""

    match_keys: tuple[str, ...]
    on_match: str = "update"
    on_no_match_target: str = "insert"
    on_no_match_source: str = "ignore"
    soft_delete_column: str | None = None
    soft_delete_value: bool = True
    soft_delete_active_value: bool | None = None
    updates: UpdateOptions = UpdateOptions()

    @property
    def flag(self) -> str | None:
        """The soft-delete column, when the merge flags rows instead of deleting them."""
        return self.soft_delete_column if self.on_no_match_source == "soft_delete" else None

    def write_block(self) -> dict[str, Any]:
        """The thread's ``write`` block for these options."""
        block: dict[str, Any] = {
            "mode": "merge",
            "match_keys": list(self.match_keys),
            "on_match": self.on_match,
            "on_no_match_target": self.on_no_match_target,
            "on_no_match_source": self.on_no_match_source,
        }
        if self.soft_delete_column is not None:
            block["soft_delete_column"] = self.soft_delete_column
            block["soft_delete_value"] = self.soft_delete_value
        if self.soft_delete_active_value is not None:
            block["soft_delete_active_value"] = self.soft_delete_active_value
        return block | self.updates.write_block()


def merge(
    target: Rows | None,
    batch: Sequence[Mapping[str, Any]],
    options: MergeOptions,
    divergences: Collection[str] = (),
    run: int = 0,
) -> Rows:
    """The target after merge run ``run``; ``target`` is None before the first write.

    Raises:
        ValueError: when a row has a null in a match key, which the merge rejects.
    """
    keys = [_key(row, options.match_keys) for row in batch]
    if target is None:
        # docs/guides/observability.md § Commit lineage stamps: "a first write executes
        # as an overwrite regardless" of the merge options.
        return [
            options.updates.new_row(
                _written(row, options, first=True, divergences=divergences), run
            )
            for row in batch
        ]
    rows = [dict(row) for row in target]
    position = {_key(row, options.match_keys): i for i, row in enumerate(rows)}
    matched: set[int] = set()
    inserted: Rows = []
    # docs/concepts/execution-modes.md § Merge: on_match decides matched rows,
    # on_no_match_target new source rows, on_no_match_source target rows not in the batch.
    for key, row in zip(keys, batch, strict=True):
        at = position.get(key)
        if at is None:
            if options.on_no_match_target == "insert":
                written = _written(row, options, first=False, divergences=divergences)
                inserted.append(options.updates.new_row(written, run))
            continue
        matched.add(at)
        if options.on_match == "update":
            written = _written(row, options, first=False, divergences=divergences)
            # schema-drift.md: a column the batch lacks is written as null.
            sent = {**{name: None for name in rows[at] if name not in _OWN}, **written}
            fixed = [*options.match_keys, *([options.flag] if options.flag else [])]
            rows[at] = options.updates.updated(rows[at], sent, fixed=fixed, run=run)
    kept: Rows = []
    for i, row in enumerate(rows):
        if i in matched or options.on_no_match_source == "ignore":
            kept.append(row)
        elif options.on_no_match_source == "soft_delete" and options.flag:
            # thread.md § write: soft_delete_value is written to the soft-delete column.
            kept.append({**row, options.flag: options.soft_delete_value})
        # on_no_match_source: hard_delete drops the row.
    return kept + inserted


_OWN = (CREATED_BY, UPDATED_BY, HASHED)


def _key(row: Mapping[str, Any], names: Sequence[str]) -> tuple[Any, ...]:
    """A row's key. docs/reference/guarantees.md: a merge rejects a batch with a null in one."""
    key = tuple(row[name] for name in names)
    if any(part is None for part in key):
        raise ValueError(f"null in key {key!r}: the merge rejects this batch")
    return key


def _written(
    row: Mapping[str, Any], options: MergeOptions, *, first: bool, divergences: Collection[str]
) -> Row:
    """A source row as an update or insert writes it."""
    written = dict(row)
    flag = options.flag
    if flag is None:
        return written
    if not first and flag in row and MERGE_KEEPS_SOURCE_FLAG in divergences:
        return written
    # thread.md § write: soft_delete_active_value goes to matched updates and new inserts;
    # "When omitted, those rows receive null."
    written[flag] = options.soft_delete_active_value
    return written


DEFAULT_GROUP = "_row_hash"


@dataclass(frozen=True)
class Group:
    """A change-detection group: its columns (None: ``auto``) and what a change does."""

    name: str
    columns: tuple[str, ...] | None
    on_change: str


@dataclass(frozen=True)
class DimensionOptions:
    """A dimension target and its ``write`` overrides (docs: guides/dimension-modeling.md)."""

    business_key: tuple[str, ...]
    surrogate_key: str = "sk"
    groups: tuple[Group, ...] | None = None
    on_no_match_source: str = "ignore"
    soft_delete_column: str | None = None
    soft_delete_value: bool = True
    soft_delete_active_value: bool | None = None
    track_history: bool = False

    @property
    def flag(self) -> str | None:
        """The soft-delete column, when missing rows are flagged instead of deleted."""
        return self.soft_delete_column if self.on_no_match_source == "soft_delete" else None

    @property
    def hash_columns(self) -> tuple[str, ...]:
        """The change hash columns the engine adds: one per group that can change a row."""
        if self.groups is None:
            return (DEFAULT_GROUP,)
        return tuple(group.name for group in self.groups if group.on_change != "static")

    def target_block(self) -> dict[str, Any]:
        """The thread's ``target.dimension`` block."""
        block: dict[str, Any] = {
            "business_key": list(self.business_key),
            "surrogate_key": {"name": self.surrogate_key, "columns": list(self.business_key)},
            "track_history": self.track_history,
        }
        if self.groups is not None:
            block["change_detection"] = {
                group.name: {
                    "columns": "auto" if group.columns is None else list(group.columns),
                    "on_change": group.on_change,
                }
                for group in self.groups
            }
        return {"dimension": block}

    def write_block(self) -> dict[str, Any]:
        """The thread's ``write`` overrides."""
        block: dict[str, Any] = {"on_no_match_source": self.on_no_match_source}
        if self.soft_delete_column is not None:
            block["soft_delete_column"] = self.soft_delete_column
            block["soft_delete_value"] = self.soft_delete_value
        if self.soft_delete_active_value is not None:
            block["soft_delete_active_value"] = self.soft_delete_active_value
        return block


def type_1(
    target: Rows | None,
    batch: Sequence[Mapping[str, Any]],
    options: DimensionOptions,
    divergences: Collection[str] = (),
) -> Rows:
    """A standard (non-versioned) dimension after one run; ``target`` is None before it exists.

    Rows hold the source's columns and the soft-delete flag; the surrogate key and change
    hashes are checked apart from the model.
    """
    flag = options.flag
    for row in batch:
        _business_key(row, options)
    if target is None:
        return [_brought_in(row, options, divergences) for row in batch]
    rows = [dict(row) for row in target]
    position = {_business_key(row, options): i for i, row in enumerate(rows)}
    matched: set[int] = set()
    inserted: Rows = []
    for row in batch:
        at = position.get(_business_key(row, options))
        if at is None:
            # § track_history: "When false (default), the dimension uses standard merge:
            # match on business key, update on change, insert new."
            inserted.append(_brought_in(row, options, divergences))
            continue
        matched.add(at)
        old, new = rows[at], dict(rows[at])
        returning = bool(flag) and old.get(flag) == options.soft_delete_value
        for columns, on_change in _changing(row, options, divergences):
            # § change_detection: static "Never update, regardless of source".
            if on_change == "static" or all(old[c] == row[c] for c in columns):
                continue
            new.update({c: row[c] for c in columns})
        # § Write Overrides: "a soft-deleted one is unflagged in place", getting
        # soft_delete_active_value (null when that is unset).
        if returning and flag:
            new[flag] = options.soft_delete_active_value
        if flag and (returning or new != old) and _keeps_source_flag(row, options, divergences):
            new[flag] = row[flag]
        rows[at] = new
    kept: Rows = []
    for i, row in enumerate(rows):
        if i in matched or options.on_no_match_source == "ignore":
            kept.append(row)
        elif flag:
            # § Write Overrides: soft_delete_value "on rows that leave the source".
            kept.append({**row, flag: options.soft_delete_value})
        # delete drops the row; a deleted entity "is inserted again" when it returns.
    return kept + inserted


def _business_key(row: Mapping[str, Any], options: DimensionOptions) -> tuple[Any, ...]:
    return _key(row, options.business_key)


def _brought_in(
    row: Mapping[str, Any], options: DimensionOptions, divergences: Collection[str]
) -> Row:
    """A source row as the dimension inserts it."""
    written = dict(row)
    if options.flag and not _keeps_source_flag(row, options, divergences):
        # § Write Overrides: the engine "writes soft_delete_active_value on rows it inserts".
        written[options.flag] = options.soft_delete_active_value
    return written


def _keeps_source_flag(
    row: Mapping[str, Any], options: DimensionOptions, divergences: Collection[str]
) -> bool:
    return (
        DIMENSION_KEEPS_SOURCE_FLAG in divergences
        and options.flag is not None
        and options.flag in row
        and options.soft_delete_active_value is None
    )


def _changing(
    row: Mapping[str, Any],
    options: DimensionOptions,
    divergences: Collection[str],
    *,
    versioned: bool = False,
) -> list[tuple[tuple[str, ...], str]]:
    """Each group's columns with its on_change; unassigned columns overwrite."""
    data = tuple(name for name in row if name not in (*options.business_key, options.flag))
    # Under dimension-keeps-the-sources-delete-flag the source's flag column is data to an
    # auto group: it is hashed with the payload, so a change to it alone is a change.
    auto = (
        (*data, options.flag)
        if options.flag and _keeps_source_flag(row, options, divergences)
        else data
    )
    if options.groups is None:
        # § change_detection: omitted → a single auto group, "on_change: version if
        # track_history, else overwrite".
        return [(auto, "version" if versioned else "overwrite")]
    out = [(group.columns or auto, group.on_change) for group in options.groups]
    assigned = {c for group in options.groups for c in (group.columns or data)}
    # § change_detection: "columns that belong to no group also default to overwrite".
    out.extend(((c,), "overwrite") for c in data if c not in assigned)
    return out


DATES_MIN = "1970-01-01"
DATES_MAX = "9999-12-31"
VALID_FROM, VALID_TO, IS_CURRENT = "_valid_from", "_valid_to", "_is_current"


def run_stamp(run: int) -> str:
    """The model's stand-in for the timestamp of run ``run``."""
    return f"run {run}"


def scd2(
    target: Rows | None,
    batch: Sequence[Mapping[str, Any]],
    options: DimensionOptions,
    divergences: Collection[str] = (),
    *,
    run: int,
) -> Rows:
    """A versioned dimension after run ``run``; ``target`` is None before it exists.

    Stamps are ``DATES_MIN``, ``DATES_MAX`` or ``run_stamp(n)``.
    """
    flag = options.flag
    now = run_stamp(run)
    # dimension-modeling.md § SCD Column Customization: dates.min is the "first version
    # valid_from", dates.max the "current row valid_to".
    first = now if FIRST_VERSION_AT_RUN_TIME in divergences else DATES_MIN

    def version(row: Mapping[str, Any], valid_from: str) -> Row:
        written = _brought_in(row, options, divergences)
        return {**written, VALID_FROM: valid_from, VALID_TO: DATES_MAX, IS_CURRENT: True}

    for row in batch:
        _business_key(row, options)
    if target is None:
        return [version(row, first) for row in batch]
    rows = [dict(row) for row in target]
    current = {_business_key(r, options): i for i, r in enumerate(rows) if r[IS_CURRENT]}
    known = {_business_key(r, options) for r in rows}
    matched: set[int] = set()
    inserted: Rows = []
    for row in batch:
        key = _business_key(row, options)
        at = current.get(key)
        stored = [other for other in rows if _business_key(other, options) == key]
        # The stored values an incoming row is compared with: its current row, or after a
        # delete the latest closed one.
        reference = rows[at] if at is not None else (stored[-1] if stored else None)
        returning = (
            at is not None and bool(flag) and rows[at].get(flag) == options.soft_delete_value
        )
        versioned = False
        overwrite: list[str] = []
        for columns, on_change in _changing(row, options, divergences, versioned=True):
            if reference is None or on_change == "static":
                continue
            if all(reference[c] == row[c] for c in columns):
                continue
            if on_change == "overwrite":
                overwrite.extend(columns)
            else:
                versioned = True
        # § change_detection, "How overwrite applies": "Whenever an incoming row's overwrite
        # values differ from a stored row of the same business key", in place on every
        # version, current and closed.
        for other in stored:
            other.update({c: row[c] for c in overwrite})
        if at is None:
            # § Write Overrides: after delete "the new version follows its closed history".
            inserted.append(version(row, now if key in known else first))
            continue
        matched.add(at)
        if versioned or returning:
            # § track_history: close the current row, insert a new version; § Write
            # Overrides: a soft-deleted row "is closed at that run's time".
            rows[at].update({VALID_TO: now, IS_CURRENT: False})
            inserted.append(version(row, now))
    kept: Rows = []
    for i, row in enumerate(rows):
        if not row[IS_CURRENT] or i in matched or options.on_no_match_source == "ignore":
            kept.append(row)
        elif flag:
            # § Write Overrides: only the current row is flagged; history is never re-stamped.
            kept.append({**row, flag: options.soft_delete_value})
        # delete removes the current row only; closed history stays.
    return kept + inserted


def overwrite(target: Rows | None, batch: Sequence[Mapping[str, Any]]) -> Rows:
    """The target after an overwrite: the batch (execution-modes.md § Overwrite)."""
    return [dict(row) for row in batch]


def scoped(
    step: Callable[[Rows | None, Sequence[Mapping[str, Any]]], Rows],
    target: Rows | None,
    batch: Sequence[Mapping[str, Any]],
    inside: Callable[[Mapping[str, Any]], bool],
    key: str,
) -> Rows:
    """The target after a write that owns only the rows ``inside`` its scope.

    execution-modes.md § Limit a write to a part of the table: a row outside the scope
    stays as it was, unless a merge has its key in the batch. ``step`` is the write's rule
    for a whole table. A dimension's closed versions go with their key's current row.

    Args:
        step: The target after the write without a scope.
        target: The target before it; None before the first write.
        batch: The run's batch.
        inside: Whether a target row is in the scope.
        key: The column that holds a row's key.
    """
    if target is None:
        return step(None, batch)
    sent = {row[key] for row in batch}
    owned = {row[key] for row in target if row.get(IS_CURRENT, True) and inside(row)}
    left = [row for row in target if row[key] not in sent | owned]
    return left + step([row for row in target if row[key] in sent | owned], batch)


OPERATION, ORDERING = "op", "ts"


@dataclass(frozen=True)
class CdcOptions:
    """An explicit CDC mapping and its merge (docs: concepts/execution-modes.md § CDC)."""

    match_keys: tuple[str, ...]
    on_delete: str = "hard_delete"
    soft_delete_column: str | None = None
    soft_delete_value: bool = True
    soft_delete_active_value: bool | None = None
    ordering: str = "timestamp"
    updates: UpdateOptions = UpdateOptions()

    @property
    def flag(self) -> str | None:
        """The soft-delete column, when deletes flag rows."""
        return self.soft_delete_column if self.on_delete == "soft_delete" else None

    def write_block(self) -> dict[str, Any]:
        """The thread's ``write`` block."""
        block: dict[str, Any] = {"mode": "merge", "match_keys": list(self.match_keys)}
        if self.flag:
            block["soft_delete_column"] = self.flag
            block["soft_delete_value"] = self.soft_delete_value
        if self.soft_delete_active_value is not None:
            block["soft_delete_active_value"] = self.soft_delete_active_value
        return block | self.updates.write_block()

    def load_block(self, string_format: str) -> dict[str, Any]:
        """The thread's ``load`` block; a string ordering column declares its format."""
        block: dict[str, Any] = {
            "mode": "cdc",
            "cdc": {
                "operation_column": OPERATION,
                "insert_value": "I",
                "update_value": "U",
                "delete_value": "D",
                "on_delete": self.on_delete,
            },
            "watermark_column": ORDERING,
            "watermark_type": "timestamp",
        }
        if self.ordering == "string":
            block["watermark_format"] = string_format
        return block


def cdc(
    target: Rows | None,
    window: Sequence[Mapping[str, Any]],
    options: CdcOptions,
    divergences: Collection[str] = (),
    run: int = 0,
) -> Rows:
    """The target after run ``run`` merged a change window; ``target`` is None before it exists."""
    rows = [dict(row) for row in target or []]
    flag = options.flag
    by_key: dict[tuple[Any, ...], list[Mapping[str, Any]]] = {}
    for change in window:
        by_key.setdefault(tuple(change[k] for k in options.match_keys), []).append(change)
    for key, changes in by_key.items():
        # § CDC: "Before merging, weevr reduces each change window to the latest state per
        # key", and only that change is applied.
        resolved = _resolved(changes)
        op, change = resolved[-1]
        ops = [name for name, _ in resolved]
        since_delete = ops[len(ops) - ops[::-1].index("D") :] if "D" in ops else ops
        # § CDC: a row inserted after a delete is a new one, "also when an update follows".
        inserted = "I" in since_delete
        deleted_before = "D" in ops[:-1] and inserted
        at = next((i for i, row in enumerate(rows) if _match(row, key, options)), None)
        held = rows[at] if at is not None else None
        live = held is not None and not (flag and held.get(flag) == options.soft_delete_value)
        if op == "D":
            # § CDC: "A delete for a key the target doesn't hold changes nothing", and
            # one "for a row that is already soft-deleted leaves it as it is".
            if live and at is not None:
                if flag:
                    rows[at] = {**rows[at], flag: options.soft_delete_value}
                else:
                    del rows[at]
            continue
        if op == "I" and live and not deleted_before:
            # § CDC: nothing for "an insert for a key whose row is live when no delete
            # comes before it in the window".
            continue
        written = {k: v for k, v in change.items() if k != OPERATION}
        if flag:
            written[flag] = options.soft_delete_active_value
        if at is None or held is None:
            # § CDC: an insert or update for a key not held inserts.
            rows.append(options.updates.new_row(written, run))
        elif inserted and (deleted_before or not live):
            # § CDC: "An insert after a delete, or for a soft-deleted key, is a new row. It
            # takes every value from the source, whatever the rules".
            rows[at] = options.updates.new_row(written, run)
        else:
            # § CDC: an update of a soft-deleted key "follows the rules and clears the flag".
            fixed = [*options.match_keys, *([flag] if flag else [])]
            rows[at] = options.updates.updated(held, written, fixed=fixed, run=run)
    return rows


def _match(row: Mapping[str, Any], key: tuple[Any, ...], options: CdcOptions) -> bool:
    return tuple(row[k] for k in options.match_keys) == key


def _resolved(changes: Sequence[Mapping[str, Any]]) -> list[tuple[str, Mapping[str, Any]]]:
    """A key's changes in order, one per position.

    § CDC: ties at one position resolve "by operation precedence — a delete outranks an
    update, which outranks an insert", except that a delete and an insert at one position
    are a replacement: the delete, then the insert.
    """
    positions: dict[Any, list[Mapping[str, Any]]] = {}
    for change in changes:
        positions.setdefault(change[ORDERING], []).append(change)
    out: list[tuple[str, Mapping[str, Any]]] = []
    for position in sorted(positions):
        at = {change[OPERATION]: change for change in positions[position]}
        if "D" in at and "I" in at:
            out.extend([("D", at["D"]), ("I", at["I"])])
        else:
            op = next(op for op in ("D", "U", "I") if op in at)
            out.append((op, at[op]))
    return out
