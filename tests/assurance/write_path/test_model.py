"""Worked examples from the docs for the model's rules."""

from __future__ import annotations

from dataclasses import replace

from assurance.write_path.divergences import MERGE_KEEPS_SOURCE_FLAG
from assurance.write_path.model import MergeOptions, merge

KEYS = ("k",)
UPSERT = MergeOptions(KEYS)
SOFT = MergeOptions(KEYS, on_no_match_source="soft_delete", soft_delete_column="is_deleted")


def by_key(rows: list[dict]) -> dict:
    return {row["k"]: row for row in rows}


def test_upsert_updates_matches_and_inserts_new_rows() -> None:
    # execution-modes.md § Merge: matching rows are updated, unmatched source rows inserted.
    target = merge(None, [{"k": "a", "v": 1}, {"k": "b", "v": 1}], UPSERT)
    after = merge(target, [{"k": "a", "v": 2}, {"k": "c", "v": 1}], UPSERT)
    assert by_key(after) == {
        "a": {"k": "a", "v": 2},
        "b": {"k": "b", "v": 1},
        "c": {"k": "c", "v": 1},
    }


def test_ignore_options_leave_matches_and_new_rows_alone() -> None:
    options = MergeOptions(KEYS, on_match="ignore", on_no_match_target="ignore")
    target = merge(None, [{"k": "a", "v": 1}], options)
    after = merge(target, [{"k": "a", "v": 2}, {"k": "c", "v": 1}], options)
    assert after == [{"k": "a", "v": 1}]


def test_a_first_write_lands_every_row_whatever_the_options() -> None:
    # observability.md: "a first write executes as an overwrite regardless".
    options = MergeOptions(KEYS, on_no_match_target="ignore", on_no_match_source="delete")
    assert merge(None, [{"k": "a", "v": 1}], options) == [{"k": "a", "v": 1}]
    assert merge(None, [], options) == []


def test_delete_drops_target_rows_missing_from_the_batch() -> None:
    options = MergeOptions(KEYS, on_no_match_source="delete")
    target = merge(None, [{"k": "a", "v": 1}, {"k": "b", "v": 1}], options)
    assert merge(target, [{"k": "a", "v": 1}], options) == [{"k": "a", "v": 1}]
    assert merge(target, [], options) == []


def test_soft_delete_flags_missing_rows_and_nulls_active_ones() -> None:
    # thread.md § write: active rows "receive null" when soft_delete_active_value is omitted.
    target = merge(None, [{"k": "a"}, {"k": "b"}], SOFT)
    assert target == [{"k": "a", "is_deleted": None}, {"k": "b", "is_deleted": None}]
    flagged = merge(target, [{"k": "a"}], SOFT)
    assert by_key(flagged)["b"]["is_deleted"] is True
    back = merge(flagged, [{"k": "a"}, {"k": "b"}], SOFT)
    assert by_key(back)["b"]["is_deleted"] is None


def test_soft_delete_writes_the_active_value_on_updates_and_inserts() -> None:
    options = replace(SOFT, soft_delete_active_value=False, soft_delete_value=True)
    target = merge(None, [{"k": "a"}], options)
    assert target == [{"k": "a", "is_deleted": False}]
    after = merge(merge(target, [], options), [{"k": "a"}, {"k": "c"}], options)
    assert by_key(after) == {
        "a": {"k": "a", "is_deleted": False},
        "c": {"k": "c", "is_deleted": False},
    }


def test_a_returning_row_stays_flagged_when_matches_are_ignored() -> None:
    # The active value goes to matched *updates*; with on_match: ignore there is none.
    options = replace(SOFT, on_match="ignore", soft_delete_active_value=False)
    flagged = merge(merge(None, [{"k": "a"}], options), [], options)
    assert merge(flagged, [{"k": "a"}], options) == [{"k": "a", "is_deleted": True}]


def test_a_null_match_key_never_matches() -> None:
    # idempotency.md § Null-safe key handling: inserted again on every run.
    target = merge(None, [{"k": None, "v": 1}], UPSERT)
    assert merge(target, [{"k": None, "v": 1}], UPSERT) == [{"k": None, "v": 1}] * 2
    # ... and, never matching, it counts as missing from the batch.
    deleting = replace(UPSERT, on_no_match_source="delete")
    assert merge(target, [{"k": None, "v": 2}], deleting) == [{"k": None, "v": 2}]


def test_a_composite_key_needs_every_part() -> None:
    options = MergeOptions(("k", "j"))
    target = merge(None, [{"k": "a", "j": None, "v": 1}], options)
    after = merge(target, [{"k": "a", "j": None, "v": 2}], options)
    assert len(after) == 2


def test_the_source_flag_divergence_applies_only_after_the_first_write() -> None:
    options = replace(SOFT, soft_delete_active_value=False)
    batch = [{"k": "a", "is_deleted": True}]
    first = merge(None, batch, options, divergences={MERGE_KEEPS_SOURCE_FLAG})
    assert first == [{"k": "a", "is_deleted": False}]
    documented = merge(first, batch, options)
    engine = merge(first, batch, options, divergences={MERGE_KEEPS_SOURCE_FLAG})
    assert documented == [{"k": "a", "is_deleted": False}]
    assert engine == [{"k": "a", "is_deleted": True}]
