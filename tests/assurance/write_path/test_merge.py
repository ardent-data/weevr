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
from assurance.write_path.specs import MERGE, MERGE_RULES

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
    "merge.options-decide-each-outcome",
    control="let set_once take the new value over a stored one",
)
@pytest.mark.parametrize("case_id", case_ids(MERGE_RULES))
def test_a_merge_updates_rows_by_the_documented_rules(
    spark: SparkSession,
    tmp_path: Path,
    request: pytest.FixtureRequest,
    campaign_seed: str | None,
    case_id: str,
    record_property,
) -> None:
    case = case_for(MERGE_RULES, case_id, campaign_seed)
    replay = replay_line(request.node.nodeid, campaign_seed)
    summary = run_sequence(spark, tmp_path, case, replay=replay, only=selected_lanes())
    record_property("write_path", {"family": "merge-rules", **asdict(summary)})


@pytest.mark.guarantee(
    "merge.rerun-changes-nothing",
    control="update every matched row, whether it would change or not",
)
@pytest.mark.parametrize("deletion_vectors", [False, True])
def test_a_rerun_over_an_unchanged_source_changes_no_row(
    spark: SparkSession, tmp_path: Path, deletion_vectors: bool
) -> None:
    case = case_for(MERGE, "c0-f0", None)
    config = {**case.config, "on_no_match_source": "soft_delete", "active_value": False}
    options = merge_options(config)
    runs = lanes_.batches(lanes_.pack(case.histories), flag=False, seed="rerun")
    target = {
        "storage": {"deletion_vectors": deletion_vectors},
        "audit_columns": {"run": "'${run.id}'"},
    }
    project = ThreadProject(spark, tmp_path, target=target, write=options.write_block())
    for batch in runs[:2]:
        project.write_source(batch, lanes_.schema(False))
        outcome = project.run()
        assert outcome.ok, outcome.error
    before = project.target_rows()
    version = project.target_version()
    outcome = project.run()
    assert outcome.ok, outcome.error
    if deletion_vectors:
        assert project.target_version() == version
    else:
        assert project.target_version() > version
        assert project.rows_updated() == 0
    assert sorted(project.target_rows(), key=repr) == sorted(before, key=repr)


def test_a_lane_alone_gets_the_rows_it_gets_when_packed(
    spark: SparkSession, tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    case = case_for(MERGE, "c1-f0", None)
    lane = lanes_.pack(case.histories)[-1]
    replay = replay_line(request.node.nodeid, None)
    run_sequence(spark, tmp_path, case, replay=replay, only={lane.index})
