"""Worked examples from the docs for the model's rules."""

from __future__ import annotations

from dataclasses import replace

from assurance.write_path.divergences import (
    CHANGE_HASH_MISSES,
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


DIM = DimensionOptions(("k",))
NAMED = DimensionOptions(
    ("k",), groups=(Group("attrs", ("v",), "overwrite"), Group("fixed", ("w",), "static"))
)


def test_a_type_1_dimension_updates_in_place_and_inserts_new_keys() -> None:
    target = type_1(None, [{"k": "a", "v": "1", "w": "1"}], DIM)
    after = type_1(target, [{"k": "a", "v": "2", "w": "1"}, {"k": "b", "v": "1", "w": "1"}], DIM)
    assert after == [{"k": "a", "v": "2", "w": "1"}, {"k": "b", "v": "1", "w": "1"}]


def test_a_null_business_key_matches_itself() -> None:
    # dimension-modeling.md: "a null business key is a value like any other".
    target = type_1(None, [{"k": None, "v": "1", "w": "1"}], DIM)
    assert type_1(target, [{"k": None, "v": "2", "w": "1"}], DIM) == [
        {"k": None, "v": "2", "w": "1"}
    ]


def test_static_columns_never_change_and_others_overwrite() -> None:
    target = type_1(None, [{"k": "a", "v": "1", "w": "1"}], NAMED)
    assert NAMED.hash_columns == ("attrs",)
    assert type_1(target, [{"k": "a", "v": "2", "w": "2"}], NAMED) == [
        {"k": "a", "v": "2", "w": "1"}
    ]


def test_delete_drops_and_a_returning_key_is_inserted_again() -> None:
    options = replace(DIM, on_no_match_source="delete")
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


def test_the_change_hash_divergence_misses_look_alike_changes_only() -> None:
    target = type_1(None, [{"k": "a", "v": None, "w": "c"}, {"k": "b", "v": "a|b", "w": "c"}], DIM)
    batch = [{"k": "a", "v": "__NULL__", "w": "c"}, {"k": "b", "v": "a", "w": "b|c"}]
    assert type_1(target, batch, DIM) == batch
    assert type_1(target, batch, DIM, {CHANGE_HASH_MISSES}) == target
    plain = [{"k": "a", "v": "x", "w": "c"}, {"k": "b", "v": "a|b", "w": "d"}]
    assert type_1(target, plain, DIM, {CHANGE_HASH_MISSES}) == plain


def test_the_change_hash_divergence_spares_a_row_brought_back() -> None:
    options = replace(DIM, on_no_match_source="soft_delete", soft_delete_column="is_deleted")
    flagged = type_1(type_1(None, [{"k": "a", "v": None, "w": "c"}], options), [], options)
    back = type_1(flagged, [{"k": "a", "v": "__NULL__", "w": "c"}], options, {CHANGE_HASH_MISSES})
    assert back == [{"k": "a", "v": "__NULL__", "w": "c", "is_deleted": None}]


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
    options = replace(SCD2, on_no_match_source="delete")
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
