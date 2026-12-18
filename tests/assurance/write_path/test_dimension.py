"""Type-1 dimensions, checked against the documented rules across options and key histories."""

from __future__ import annotations

from dataclasses import asdict
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

import assurance.write_path.lanes as lanes_
from assurance.write_path.families import type_1_family
from assurance.write_path.harness import ThreadProject
from assurance.write_path.sequences import (
    case_for,
    case_ids,
    replay_line,
    run_sequence,
    selected_lanes,
)
from assurance.write_path.specs import TYPE_1

pytestmark = pytest.mark.differential


@pytest.mark.guarantee(
    "dimension.type-1-updates-in-place",
    control="never update a matched row whose values changed",
)
@pytest.mark.guarantee(
    "dimension.null-business-keys-match",
    control="compare business keys with = instead of <=>",
)
@pytest.mark.parametrize("case_id", case_ids(TYPE_1))
def test_type_1_follows_the_documented_rules(
    spark: SparkSession,
    tmp_path: Path,
    request: pytest.FixtureRequest,
    campaign_seed: str | None,
    case_id: str,
    record_property,
) -> None:
    case = case_for(TYPE_1, case_id, campaign_seed)
    replay = replay_line(request.node.nodeid, campaign_seed)
    summary = run_sequence(spark, tmp_path, case, replay=replay, only=selected_lanes())
    record_property("write_path", {"family": "type-1", **asdict(summary)})


def test_a_type_1_rerun_over_an_unchanged_source_changes_no_row(
    spark: SparkSession, tmp_path: Path
) -> None:
    config = {"on_no_match_source": "soft_delete", "change_detection": "named"}
    family = type_1_family({**config, "flag_in_source": False, "empty_batch": False})
    lanes = lanes_.pack(case_for(TYPE_1, "c0-f0", None).histories, null_keys_match=True)
    runs = lanes_.batches(lanes, flag=False, seed="rerun")
    project = ThreadProject(spark, tmp_path, **family.blocks)
    for batch in runs[:2]:
        project.write_source(batch, lanes_.schema(False))
        outcome = project.run()
        assert outcome.ok, outcome.error
    before = sorted(project.target_rows(), key=repr)
    outcome = project.run()
    assert outcome.ok, outcome.error
    # Null business keys match, so every row, keys and hashes included, stays as it was.
    assert sorted(project.target_rows(), key=repr) == before
