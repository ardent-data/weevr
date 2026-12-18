"""Merge, checked against the documented rules across options and key histories."""

from __future__ import annotations

from dataclasses import asdict
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

import assurance.write_path.lanes as lanes_
from assurance.write_path.families import merge_options
from assurance.write_path.harness import ThreadProject
from assurance.write_path.sequences import (
    case_for,
    case_ids,
    replay_line,
    run_sequence,
    selected_lanes,
)
from assurance.write_path.specs import MERGE

pytestmark = pytest.mark.differential


@pytest.mark.guarantee(
    "merge.options-decide-each-outcome",
    control="update only matched rows whose source value is not null",
)
@pytest.mark.parametrize("case_id", case_ids(MERGE))
def test_merge_follows_the_documented_rules(
    spark: SparkSession,
    tmp_path: Path,
    request: pytest.FixtureRequest,
    campaign_seed: str | None,
    case_id: str,
    record_property,
) -> None:
    case = case_for(MERGE, case_id, campaign_seed)
    replay = replay_line(request.node.nodeid, campaign_seed)
    summary = run_sequence(spark, tmp_path, case, replay=replay, only=selected_lanes())
    record_property("write_path", {"family": "merge", **asdict(summary)})


@pytest.mark.guarantee(
    "merge.rerun-changes-nothing",
    control="match no target row, so a rerun inserts every row again",
)
def test_a_rerun_over_an_unchanged_source_changes_no_row(
    spark: SparkSession, tmp_path: Path
) -> None:
    case = case_for(MERGE, "c0-f0", None)
    config = {**case.config, "on_no_match_source": "soft_delete", "active_value": False}
    options = merge_options(config)
    runs = lanes_.batches(lanes_.pack(case.histories), flag=False, seed="rerun")
    project = ThreadProject(spark, tmp_path, write=options.write_block())
    for batch in runs[:2]:
        project.write_source(batch, lanes_.schema(False))
        outcome = project.run()
        assert outcome.ok, outcome.error
    before = project.target_rows()
    version = project.target_version()
    outcome = project.run()
    assert outcome.ok, outcome.error
    after = project.target_rows()
    assert project.target_version() > version

    def keyed(rows: list[dict]) -> list[dict]:
        return sorted((r for r in rows if r["k1"] is not None and r["k2"] is not None), key=repr)

    assert keyed(after) == keyed(before)
    # Rows with a null match key never match, so the rerun inserts them again.
    assert len(after) - len(before) == sum(
        1 for row in runs[1] if row["k1"] is None or row["k2"] is None
    )


def test_a_lane_alone_gets_the_rows_it_gets_when_packed(
    spark: SparkSession, tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    # A null key never matches, so delete and soft delete would touch every null-key lane
    # at once if lanes weren't independent; take the first all-null lane.
    case = case_for(MERGE, "c1-f0", None)
    lane = next(
        lane for lane in lanes_.pack(case.histories, case.offset) if lane.shape == "all_null"
    )
    replay = replay_line(request.node.nodeid, None)
    run_sequence(spark, tmp_path, case, replay=replay, only={lane.index})
