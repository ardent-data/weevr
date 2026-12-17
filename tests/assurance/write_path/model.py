"""What the docs say a write leaves in the target, as plain Python over rows.

Every rule cites the docs section it comes from; the engine's code is never consulted for
a rule. Where the engine is known to differ, the rule applies the entry from
``divergences.py`` only when it is passed in, so a check can compute both answers.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from assurance.write_path.divergences import MERGE_KEEPS_SOURCE_FLAG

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
