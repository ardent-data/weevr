"""Explicit CDC, checked against the documented rules and against upstream."""

from __future__ import annotations

from dataclasses import asdict
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from assurance.write_path.sequences import (
    case_for,
    case_ids,
    replay_line,
    run_sequence,
    selected_lanes,
)
from assurance.write_path.specs import CDC, CDC_RULES

pytestmark = pytest.mark.differential


@pytest.mark.guarantee(
    "cdc.delete-then-insert-replaces",
    control="rank a delete above an insert at the same position",
)
@pytest.mark.parametrize("case_id", case_ids(CDC))
def test_cdc_follows_the_documented_rules_and_upstream(
    spark: SparkSession,
    tmp_path: Path,
    request: pytest.FixtureRequest,
    campaign_seed: str | None,
    case_id: str,
    record_property,
) -> None:
    case = case_for(CDC, case_id, campaign_seed)
    replay = replay_line(request.node.nodeid, campaign_seed)
    summary = run_sequence(spark, tmp_path, case, replay=replay, only=selected_lanes())
    record_property("write_path", {"family": "cdc", **asdict(summary)})


@pytest.mark.parametrize("case_id", case_ids(CDC_RULES))
def test_a_change_feed_updates_rows_by_the_documented_rules(
    spark: SparkSession,
    tmp_path: Path,
    request: pytest.FixtureRequest,
    campaign_seed: str | None,
    case_id: str,
    record_property,
) -> None:
    case = case_for(CDC_RULES, case_id, campaign_seed)
    replay = replay_line(request.node.nodeid, campaign_seed)
    summary = run_sequence(spark, tmp_path, case, replay=replay, only=selected_lanes())
    record_property("write_path", {"family": "cdc-rules", **asdict(summary)})
