"""Tests for lanes, cases and coverage of the merge spec (no Spark)."""

from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

import assurance.write_path.changes as changes_
import assurance.write_path.lanes as lanes_
from assurance.covering import assert_covered, histories
from assurance.hypothesis_profiles import PROFILE_ENV
from assurance.write_path.families import FAMILIES
from assurance.write_path.sequences import case_for, case_ids
from assurance.write_path.specs import CDC, DELTA_CDF, MERGE, SCD2, TYPE_1

MERGE_LANES = lanes_.pack(histories(MERGE))


def test_lanes_never_share_a_key_unless_it_is_all_null() -> None:
    lanes = lanes_.pack([("new",)] * 40)
    keys = [lane.key for lane in lanes if lane.shape != "all_null"]
    assert len(set(keys)) == len(keys)
    assert {lane.key for lane in lanes if lane.shape == "all_null"} == {(None, None)}


def test_a_group_of_four_differs_only_by_case_and_spaces() -> None:
    lanes = [lane for lane in lanes_.pack([("new",)] * 8) if lane.shape == "full"]
    assert [lane.key for lane in lanes] == [("K0", 0), ("K0 ", 0), ("K1", 1), ("K1 ", 1)]
    shifted = lanes_.pack([("new",)] * 4, offset=1)
    assert [lane.key for lane in shifted] == [("K0", None), ("k0", 0), (None, None), (" K0", 0)]


@given(st.integers(0, 10_000), st.booleans())
def test_every_merge_history_gets_the_values_it_declares(seed: int, flag: bool) -> None:
    runs = lanes_.batches(MERGE_LANES, flag=flag, seed=str(seed))
    for lane in MERGE_LANES:
        assert lanes_.measured(lane.index, runs) == lane.history


@given(st.integers(0, 10_000))
def test_a_lane_alone_gets_the_values_it_has_when_packed(seed: int) -> None:
    packed = lanes_.batches(MERGE_LANES, flag=True, seed=str(seed))
    for lane in MERGE_LANES[::5]:
        alone = lanes_.batches([lane], flag=True, seed=str(seed))
        assert alone == [[row for row in batch if row["lane"] == lane.index] for batch in packed]


def test_values_reach_every_look_alike_in_the_pool() -> None:
    seen = {
        row[column]
        for seed in range(5)
        for batch in lanes_.batches(MERGE_LANES, flag=False, seed=str(seed))
        for row in batch
        for column in lanes_.PAYLOAD
    }
    assert set(lanes_.POOL) <= seen


def test_a_step_that_cant_follow_is_an_error() -> None:
    lane = lanes_.Lane(0, ("new", "to_null", "to_null"), "full")
    with pytest.raises(ValueError, match="step 'to_null'"):
        lanes_.values_of(lane, flag=False, seed="s")


@pytest.mark.parametrize(
    "spec", [MERGE, TYPE_1, SCD2, CDC, DELTA_CDF], ids=lambda spec: spec.family
)
def test_the_ci_sequences_together_cover_the_spec(spec, monkeypatch: pytest.MonkeyPatch) -> None:
    # The declared arrays, whatever profile this run uses: a campaign draws at random.
    monkeypatch.setenv(PROFILE_ENV, "ci")
    cases = [case_for(spec, case_id, None) for case_id in case_ids(spec)]
    assert_covered(
        spec,
        [case.config for case in cases],
        [history for case in cases for history in case.histories],
    )


def test_only_one_lane_has_an_all_null_key_where_null_keys_match() -> None:
    lanes = lanes_.pack([("new",)] * 12, null_keys_match=True)
    assert [lane.shape for lane in lanes].count("all_null") == 1
    keys = [lane.key for lane in lanes]
    assert len(set(keys)) == len(keys)


def test_cases_are_fixed_except_in_a_campaign() -> None:
    assert case_for(MERGE, "c3-f0", None) == case_for(MERGE, "c3-f0", None)
    assert case_for(MERGE, "r0", "1") == case_for(MERGE, "r0", "1")
    assert case_for(MERGE, "r0", "1") != case_for(MERGE, "r0", "2")


@pytest.mark.parametrize("spec", [MERGE, TYPE_1, SCD2, CDC], ids=lambda spec: spec.family)
def test_the_model_gives_a_lane_alone_the_rows_it_gets_packed(spec) -> None:
    for case_id in case_ids(spec):
        case = case_for(spec, case_id, None)
        family = FAMILIES[spec.family](case.config)
        lanes = lanes_.pack(
            case.histories,
            case.offset,
            null_keys_match=family.null_keys_match,
            shapes=family.shapes,
        )
        packed = family.batches(lanes, case.seed)
        for lane in lanes:
            target = alone = None
            for run, batch in enumerate(packed, start=1):
                target = family.step(target, batch, (), run)
                mine = [row for row in batch if row["lane"] == lane.index]
                alone = family.step(alone, mine, (), run)
                assert [r for r in target if r["lane"] == lane.index] == alone


def test_every_walk_a_campaign_can_draw_gets_its_values() -> None:
    walks = MERGE.walks()
    lanes = lanes_.pack(walks)
    runs = lanes_.batches(lanes, flag=True, seed="walks")
    assert all(lanes_.measured(lane.index, runs) == lane.history for lane in lanes)


@pytest.mark.parametrize("ordering", ["timestamp", "string"])
def test_every_cdc_walk_gets_the_changes_it_declares(ordering: str) -> None:
    lanes = lanes_.pack(CDC.walks(), shapes=("full",))
    windows = changes_.batches(lanes, ordering=ordering, seed="walks")
    assert all(changes_.measured(lane.index, windows) == lane.history for lane in lanes)


def test_cdc_lanes_never_have_a_null_key() -> None:
    family = FAMILIES["cdc"](case_for(CDC, "c0-f0", None).config)
    lanes = lanes_.pack([("insert",)] * 12, shapes=family.shapes)
    assert all(None not in lane.key for lane in lanes)
