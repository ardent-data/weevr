"""What the docs say a write leaves in the target, as plain Python over rows.

Every rule cites the docs section it comes from; the engine's code is never consulted for
a rule. Where the engine is known to differ, the rule applies the entry from
``divergences.py`` only when it is passed in, so a check can compute both answers.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from assurance.write_path.divergences import CHANGE_HASH_MISSES, MERGE_KEEPS_SOURCE_FLAG

Row = dict[str, Any]
Rows = list[Row]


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
        return block


def merge(
    target: Rows | None,
    batch: Sequence[Mapping[str, Any]],
    options: MergeOptions,
    divergences: Collection[str] = (),
) -> Rows:
    """The target after one merge run; ``target`` is None before the first write."""
    if target is None:
        # docs/guides/observability.md § Commit lineage stamps: "a first write executes
        # as an overwrite regardless" of the merge options.
        return [_written(row, options, first=True, divergences=divergences) for row in batch]
    rows = [dict(row) for row in target]
    # docs/concepts/idempotency.md § Null-safe key handling: a standard merge compares match
    # keys with `=`, so a row with a null match key never matches and is inserted every run.
    position = {_key(row, options): i for i, row in enumerate(rows) if _key(row, options)}
    matched: set[int] = set()
    inserted: Rows = []
    # docs/concepts/execution-modes.md § Merge: on_match decides matched rows,
    # on_no_match_target new source rows, on_no_match_source target rows not in the batch.
    for row in batch:
        key = _key(row, options)
        at = position.get(key) if key else None
        if at is None:
            if options.on_no_match_target == "insert":
                inserted.append(_written(row, options, first=False, divergences=divergences))
            continue
        matched.add(at)
        if options.on_match == "update":
            rows[at] = _written(row, options, first=False, divergences=divergences)
    kept: Rows = []
    for i, row in enumerate(rows):
        if i in matched or options.on_no_match_source == "ignore":
            kept.append(row)
        elif options.on_no_match_source == "soft_delete" and options.flag:
            # thread.md § write: soft_delete_value is written to the soft-delete column.
            kept.append({**row, options.flag: options.soft_delete_value})
        # on_no_match_source: delete drops the row.
    return kept + inserted


def _key(row: Mapping[str, Any], options: MergeOptions) -> tuple[Any, ...] | None:
    key = tuple(row[name] for name in options.match_keys)
    return None if any(part is None for part in key) else key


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
NULL_TEXT = "__NULL__"
SEPARATOR = "|"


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
            "track_history": False,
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
    if target is None:
        return [_brought_in(row, options) for row in batch]
    rows = [dict(row) for row in target]
    # dimension-modeling.md § Quick Start: "Keys compare null-safely, so a null business key
    # is a value like any other".
    position = {_business_key(row, options): i for i, row in enumerate(rows)}
    matched: set[int] = set()
    inserted: Rows = []
    for row in batch:
        at = position.get(_business_key(row, options))
        if at is None:
            # § track_history: "When false (default), the dimension uses standard merge:
            # match on business key, update on change, insert new."
            inserted.append(_brought_in(row, options))
            continue
        matched.add(at)
        old, new = rows[at], dict(rows[at])
        returning = bool(flag) and old.get(flag) == options.soft_delete_value
        for columns, on_change in _changing(row, options):
            # § change_detection: static "Never update, regardless of source".
            if on_change == "static" or all(old[c] == row[c] for c in columns):
                continue
            missed = CHANGE_HASH_MISSES in divergences and not returning
            if missed and _hash_text(old, columns) == _hash_text(row, columns):
                continue
            new.update({c: row[c] for c in columns})
        # § Write Overrides: "a soft-deleted one is unflagged in place", getting
        # soft_delete_active_value (null when that is unset).
        if returning and flag:
            new[flag] = options.soft_delete_active_value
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
    return tuple(row[name] for name in options.business_key)


def _brought_in(row: Mapping[str, Any], options: DimensionOptions) -> Row:
    """A source row as the dimension inserts it."""
    written = dict(row)
    if options.flag:
        # § Write Overrides: the engine "writes soft_delete_active_value on rows it inserts".
        written[options.flag] = options.soft_delete_active_value
    return written


def _changing(
    row: Mapping[str, Any], options: DimensionOptions
) -> list[tuple[tuple[str, ...], str]]:
    """Each group's columns with its on_change; unassigned columns overwrite."""
    data = tuple(name for name in row if name not in (*options.business_key, options.flag))
    if options.groups is None:
        # § change_detection: omitted → "a single auto group with on_change: overwrite".
        return [(data, "overwrite")]
    out = [(group.columns or data, group.on_change) for group in options.groups]
    assigned = {c for group in options.groups for c in (group.columns or data)}
    # § change_detection: "columns that belong to no group also default to overwrite".
    out.extend(((c,), "overwrite") for c in data if c not in assigned)
    return out


def _hash_text(row: Mapping[str, Any], columns: Sequence[str]) -> str:
    """The text a change hash is computed from (docs: thread.md § Separator collisions)."""
    return SEPARATOR.join(NULL_TEXT if row[c] is None else str(row[c]) for c in columns)
