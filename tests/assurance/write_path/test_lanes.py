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


def test_lanes_never_share_a_key_and_every_part_is_set() -> None:
    keys = [lane.key for lane in lanes_.pack([("new",)] * 40)]
    assert len(set(keys)) == len(keys)
    assert all(None not in key for key in keys)


def test_a_group_of_four_differs_only_by_case_and_spaces() -> None:
    keys = [lane.key for lane in lanes_.pack([("new",)] * 5)]
    assert keys == [("K0", 0), ("k0", 0), ("K0 ", 0), (" K0", 0), ("K1", 1)]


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
    lane = lanes_.Lane(0, ("new", "to_null", "to_null"))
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


def test_cases_are_fixed_except_in_a_campaign() -> None:
    assert case_for(MERGE, "c3-f0", None) == case_for(MERGE, "c3-f0", None)
    assert case_for(MERGE, "r0", "1") == case_for(MERGE, "r0", "1")
    assert case_for(MERGE, "r0", "1") != case_for(MERGE, "r0", "2")


@pytest.mark.parametrize("spec", [MERGE, TYPE_1, SCD2, CDC], ids=lambda spec: spec.family)
def test_the_model_gives_a_lane_alone_the_rows_it_gets_packed(spec) -> None:
    for case_id in case_ids(spec):
        case = case_for(spec, case_id, None)
        family = FAMILIES[spec.family](case.config)
        lanes = lanes_.pack(case.histories)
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
    lanes = lanes_.pack(CDC.walks())
    windows = changes_.batches(lanes, ordering=ordering, seed="walks")
    assert all(changes_.measured(lane.index, windows) == lane.history for lane in lanes)
