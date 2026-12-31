"""Worked examples from the docs for the model's rules."""

from __future__ import annotations

from dataclasses import replace

import pytest

from assurance.write_path.divergences import (
    DIMENSION_KEEPS_SOURCE_FLAG,
    FIRST_VERSION_AT_RUN_TIME,
    MERGE_KEEPS_SOURCE_FLAG,
)
from assurance.write_path.model import (
    DATES_MAX,
    DATES_MIN,
    CdcOptions,
    DimensionOptions,
    Group,
    MergeOptions,
    UpdateOptions,
    cdc,
    merge,
    run_stamp,
    scd2,
    type_1,
)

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
    options = MergeOptions(KEYS, on_no_match_target="ignore", on_no_match_source="hard_delete")
    assert merge(None, [{"k": "a", "v": 1}], options) == [{"k": "a", "v": 1}]
    assert merge(None, [], options) == []


def test_delete_drops_target_rows_missing_from_the_batch() -> None:
    options = MergeOptions(KEYS, on_no_match_source="hard_delete")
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


@pytest.mark.parametrize("row", [{"k": None, "j": 1}, {"k": "a", "j": None}])
@pytest.mark.parametrize("target", [None, []], ids=["first", "later"])
def test_a_null_in_a_key_is_rejected(target: list | None, row: dict) -> None:
    with pytest.raises(ValueError, match="null in key"):
        merge(target, [row], MergeOptions(("k", "j")))
    dimension = DimensionOptions(("k", "j"))
    with pytest.raises(ValueError, match="null in key"):
        type_1(target, [row], dimension)
    with pytest.raises(ValueError, match="null in key"):
        scd2(target, [row], replace(dimension, track_history=True), run=1)


def test_the_source_flag_divergence_applies_only_after_the_first_write() -> None:
    options = replace(SOFT, soft_delete_active_value=False)
    batch = [{"k": "a", "is_deleted": True}]
    first = merge(None, batch, options, divergences={MERGE_KEEPS_SOURCE_FLAG})
    assert first == [{"k": "a", "is_deleted": False}]
    documented = merge(first, batch, options)
    engine = merge(first, batch, options, divergences={MERGE_KEEPS_SOURCE_FLAG})
    assert documented == [{"k": "a", "is_deleted": False}]
    assert engine == [{"k": "a", "is_deleted": True}]


DIM = DimensionOptions(("k",))
NAMED = DimensionOptions(
    ("k",), groups=(Group("attrs", ("v",), "overwrite"), Group("fixed", ("w",), "static"))
)


def test_a_type_1_dimension_updates_in_place_and_inserts_new_keys() -> None:
    target = type_1(None, [{"k": "a", "v": "1", "w": "1"}], DIM)
    after = type_1(target, [{"k": "a", "v": "2", "w": "1"}, {"k": "b", "v": "1", "w": "1"}], DIM)
    assert after == [{"k": "a", "v": "2", "w": "1"}, {"k": "b", "v": "1", "w": "1"}]


def test_static_columns_never_change_and_others_overwrite() -> None:
    target = type_1(None, [{"k": "a", "v": "1", "w": "1"}], NAMED)
    assert NAMED.hash_columns == ("attrs",)
    assert type_1(target, [{"k": "a", "v": "2", "w": "2"}], NAMED) == [
        {"k": "a", "v": "2", "w": "1"}
    ]


def test_delete_drops_and_a_returning_key_is_inserted_again() -> None:
    options = replace(DIM, on_no_match_source="hard_delete")
    target = type_1(None, [{"k": "a", "v": "1", "w": "1"}], options)
    assert type_1(target, [], options) == []
    assert type_1([], [{"k": "a", "v": "2", "w": "2"}], options) == [{"k": "a", "v": "2", "w": "2"}]


def test_soft_delete_flags_and_a_returning_key_is_unflagged_in_place() -> None:
    options = replace(DIM, on_no_match_source="soft_delete", soft_delete_column="is_deleted")
    target = type_1(None, [{"k": "a", "v": "1", "w": "1"}], options)
    assert target == [{"k": "a", "v": "1", "w": "1", "is_deleted": None}]
    flagged = type_1(target, [], options)
    assert flagged[0]["is_deleted"] is True
    back = type_1(flagged, [{"k": "a", "v": "1", "w": "1"}], options)
    assert back == [{"k": "a", "v": "1", "w": "1", "is_deleted": None}]


SCD2 = DimensionOptions(("k",), track_history=True)


def version(v: str, start: str, end: str = DATES_MAX, *, current: bool = True, **extra) -> dict:
    return {
        "k": "a",
        "v": v,
        **extra,
        "_valid_from": start,
        "_valid_to": end,
        "_is_current": current,
    }


def test_a_first_version_starts_at_dates_min_and_a_change_versions_at_the_run() -> None:
    target = scd2(None, [{"k": "a", "v": "1"}], SCD2, run=1)
    assert target == [version("1", DATES_MIN)]
    after = scd2(target, [{"k": "a", "v": "2"}], SCD2, run=2)
    assert after == [
        version("1", DATES_MIN, run_stamp(2), current=False),
        version("2", run_stamp(2)),
    ]
    assert scd2(None, [{"k": "a", "v": "1"}], SCD2, {FIRST_VERSION_AT_RUN_TIME}, run=1) == [
        version("1", run_stamp(1))
    ]


def test_overwrite_applies_to_every_version_and_static_never_updates() -> None:
    groups = (Group("ver", ("v",), "version"), Group("ovr", ("w",), "overwrite"))
    options = replace(SCD2, groups=groups)
    two = scd2(
        scd2(None, [{"k": "a", "v": "1", "w": "o1"}], options, run=1),
        [{"k": "a", "v": "2", "w": "o1"}],
        options,
        run=2,
    )
    after = scd2(two, [{"k": "a", "v": "2", "w": "o2"}], options, run=3)
    assert [row["w"] for row in after] == ["o2", "o2"]
    assert after[0]["_valid_to"] == run_stamp(2)
    static = replace(SCD2, groups=(Group("ver", ("v",), "version"), Group("f", ("w",), "static")))
    one = scd2(None, [{"k": "a", "v": "1", "w": "s1"}], static, run=1)
    assert scd2(one, [{"k": "a", "v": "1", "w": "s2"}], static, run=2) == one


def test_delete_removes_only_the_current_row_and_a_return_follows_history() -> None:
    options = replace(SCD2, on_no_match_source="hard_delete")
    two = scd2(
        scd2(None, [{"k": "a", "v": "1"}], options, run=1), [{"k": "a", "v": "2"}], options, run=2
    )
    gone = scd2(two, [], options, run=3)
    assert gone == [version("1", DATES_MIN, run_stamp(2), current=False)]
    back = scd2(gone, [{"k": "a", "v": "3"}], options, run=4)
    assert back[-1] == version("3", run_stamp(4))
    # A key with no rows left starts over: its new version is a first version.
    alone = scd2(scd2(None, [{"k": "a", "v": "1"}], options, run=1), [], options, run=2)
    assert scd2(alone, [{"k": "a", "v": "1"}], options, run=3) == [version("1", DATES_MIN)]


def test_soft_delete_flags_the_current_row_and_a_return_closes_it() -> None:
    options = replace(SCD2, on_no_match_source="soft_delete", soft_delete_column="is_deleted")
    one = scd2(None, [{"k": "a", "v": "1"}], options, run=1)
    flagged = scd2(one, [], options, run=2)
    assert flagged == [version("1", DATES_MIN, is_deleted=True)]
    back = scd2(flagged, [{"k": "a", "v": "1"}], options, run=3)
    assert back == [
        version("1", DATES_MIN, run_stamp(3), current=False, is_deleted=True),
        version("1", run_stamp(3), is_deleted=None),
    ]


def test_a_dimension_keeps_the_source_flag_only_under_its_divergence() -> None:
    options = replace(SCD2, on_no_match_source="soft_delete", soft_delete_column="is_deleted")
    batch = [{"k": "a", "v": "1", "is_deleted": True}]
    assert scd2(None, batch, options, run=1)[0]["is_deleted"] is None
    kept = scd2(None, batch, options, {DIMENSION_KEEPS_SOURCE_FLAG}, run=1)
    assert kept[0]["is_deleted"] is True


def test_under_the_source_flag_divergence_auto_detection_sees_a_flag_only_change() -> None:
    soft = {"on_no_match_source": "soft_delete", "soft_delete_column": "is_deleted"}
    first = [{"k": "a", "v": "1", "is_deleted": None}]
    flipped = [{"k": "a", "v": "1", "is_deleted": True}]
    kept = {DIMENSION_KEEPS_SOURCE_FLAG}
    # Documented: the flag is engine-managed, so nothing changed.
    options = replace(SCD2, **soft)
    target = scd2(None, first, options, run=1)
    assert scd2(target, flipped, options, run=2) == target
    # Under the divergence: a new version, current and carrying the source's flag.
    target = scd2(None, first, options, kept, run=1)
    after = scd2(target, flipped, options, kept, run=2)
    assert after == [
        version("1", DATES_MIN, run_stamp(2), current=False, is_deleted=None),
        version("1", run_stamp(2), is_deleted=True),
    ]
    # Type-1 rewrites the row in place.
    dim = replace(DIM, **soft)
    assert type_1(type_1(None, first, dim, kept), flipped, dim, kept) == flipped
    # Explicit groups don't hash the flag.
    grouped = replace(options, groups=(Group("ver", ("v",), "version"),))
    target = scd2(None, first, grouped, kept, run=1)
    assert scd2(target, flipped, grouped, kept, run=2) == target


HARD = CdcOptions(("k",))
SOFT_CDC = CdcOptions(("k",), on_delete="soft_delete", soft_delete_column="is_deleted")


def change(op: str, v: str, ts: int, k: str = "a") -> dict:
    return {"k": k, "v": v, "op": op, "ts": ts}


def row(v: str, ts: int, k: str = "a", **extra) -> dict:
    return {"k": k, "v": v, "ts": ts, **extra}


def test_cdc_keeps_the_latest_change_per_key_and_deletes_outrank_updates() -> None:
    # execution-modes.md § CDC: reduced to the latest state per key; a delete outranks an
    # update at one position.
    target = cdc(None, [change("I", "1", 1), change("U", "2", 2), change("U", "3", 3)], HARD)
    assert target == [row("3", 3)]
    assert cdc(target, [change("U", "4", 4), change("D", "4", 4)], HARD) == []


def test_a_delete_then_an_insert_replaces_the_row() -> None:
    target = cdc(None, [change("I", "1", 1)], HARD)
    assert cdc(target, [change("D", "1", 2), change("I", "2", 3)], HARD) == [row("2", 3)]
    assert cdc(target, [change("D", "1", 2), change("I", "2", 2)], HARD) == [row("2", 2)]


def test_inserts_and_updates_for_missing_keys_insert_and_deletes_change_nothing() -> None:
    assert cdc(None, [change("U", "1", 1)], HARD) == [row("1", 1)]
    assert cdc(None, [change("D", "1", 1)], HARD) == []


def test_an_insert_for_a_live_key_is_skipped() -> None:
    # "an insert carrying different values for a key whose row is live is skipped"
    target = cdc(None, [change("I", "1", 1)], HARD)
    assert cdc(target, [change("I", "2", 2)], HARD) == target


def test_a_soft_deleted_key_comes_back_with_the_changes_values() -> None:
    target = cdc(None, [change("I", "1", 1)], SOFT_CDC)
    deleted = cdc(target, [change("D", "1", 2)], SOFT_CDC)
    assert deleted == [row("1", 1, is_deleted=True)]
    assert cdc(deleted, [change("D", "1", 3)], SOFT_CDC) == deleted
    back = cdc(deleted, [change("I", "5", 4)], SOFT_CDC)
    assert back == [row("5", 4, is_deleted=None)]


AUDITED = UpdateOptions(audited=True)


def test_a_row_that_would_not_change_keeps_its_audit_columns() -> None:
    # execution-modes.md § When a matched row is updated.
    options = replace(UPSERT, updates=AUDITED)
    target = merge(None, [{"k": "a", "v": 1}, {"k": "b", "v": 1}], options, run=1)
    after = by_key(merge(target, [{"k": "a", "v": 1}, {"k": "b", "v": 2}], options, run=2))
    assert after["a"] == {"k": "a", "v": 1, "created_by": 1, "updated_by": 1}
    assert after["b"] == {"k": "b", "v": 2, "created_by": 1, "updated_by": 2}


def test_a_hash_that_does_not_list_a_column_misses_its_change() -> None:
    options = replace(UPSERT, updates=UpdateOptions(when="hash_differs", hashed=("v",)))
    target = merge(None, [{"k": "a", "v": 1, "w": 1}], options)
    [missed] = merge(target, [{"k": "a", "v": 1, "w": 2}], options)
    assert missed["w"] == 1
    [seen] = merge(target, [{"k": "a", "v": 2, "w": 2}], options)
    assert (seen["v"], seen["w"]) == (2, 2)


@pytest.mark.parametrize(
    ("rule", "old", "new", "result"),
    [
        ("never", 1, 2, 1),
        ("never", None, 2, None),
        ("set_once", 1, 2, 1),
        ("set_once", None, 2, 2),
        ("max", 1, 2, 2),
        ("max", 2, 1, 2),
        ("max", 1, None, 1),
        ("min", 1, 2, 1),
        ("min", None, 2, 2),
        ("ignore_nulls", 1, None, 1),
        ("ignore_nulls", 1, 2, 2),
    ],
)
def test_each_rule_gives_the_documented_value(rule: str, old: object, new: object, result) -> None:
    # execution-modes.md § Rules for single columns.
    options = replace(UPSERT, updates=UpdateOptions(rules={rule: "*"}))
    target = merge(None, [{"k": "a", "v": old}], options)
    assert merge(target, [{"k": "a", "v": new}], options) == [{"k": "a", "v": result}]


def test_a_returning_change_is_a_new_row_as_an_insert_and_an_update_as_an_update() -> None:
    # execution-modes.md § CDC: rules apply to updates, not to rows inserted again.
    updates = UpdateOptions(rules={"ignore_nulls": "*"}, audited=True)
    options = CdcOptions(KEYS, on_delete="soft_delete", soft_delete_column="gone", updates=updates)
    first = cdc(None, [{"k": "a", "v": 1, "op": "I", "ts": 1}], options, run=1)
    deleted = cdc(first, [{"k": "a", "v": 1, "op": "D", "ts": 2}], options, run=2)
    assert deleted[0]["gone"] is True and deleted[0]["updated_by"] == 1
    [inserted] = cdc(deleted, [{"k": "a", "v": None, "op": "I", "ts": 3}], options, run=3)
    [updated] = cdc(deleted, [{"k": "a", "v": None, "op": "U", "ts": 3}], options, run=3)
    assert (inserted["v"], inserted["created_by"], inserted["gone"]) == (None, 3, None)
    assert (updated["v"], updated["created_by"], updated["gone"]) == (1, 1, None)


def test_a_change_the_rules_discard_leaves_the_hash_and_the_row() -> None:
    # execution-modes.md § When a matched row is updated: the resulting row is judged.
    updates = UpdateOptions(rules={"max": "*"}, hashed=("v",), audited=True, when="hash_differs")
    options = replace(UPSERT, updates=updates)
    target = merge(None, [{"k": "a", "v": 10}], options, run=1)
    assert merge(target, [{"k": "a", "v": 8}], options, run=2) == target
    [higher] = merge(target, [{"k": "a", "v": 11}], options, run=2)
    assert (higher["v"], higher["updated_by"]) == (11, 2)


@pytest.mark.parametrize("soft", [False, True])
def test_an_update_after_a_new_insert_does_not_bring_the_old_row_back(soft: bool) -> None:
    options = CdcOptions(KEYS, updates=UpdateOptions(rules={"ignore_nulls": "*"}))
    if soft:
        options = replace(options, on_delete="soft_delete", soft_delete_column="gone")
    first = cdc(None, [{"k": "a", "v": 1, "w": 1, "op": "I", "ts": 1}], options)
    window = [
        {"k": "a", "v": 1, "w": 1, "op": "D", "ts": 2},
        {"k": "a", "v": None, "w": 2, "op": "I", "ts": 3},
        {"k": "a", "v": None, "w": 3, "op": "U", "ts": 4},
    ]
    [row] = cdc(first, window, options)
    assert (row["v"], row["w"]) == (None, 3)
    deleted = cdc(first, window[:1], options)
    assert cdc(deleted, window[1:], options) == [row]
