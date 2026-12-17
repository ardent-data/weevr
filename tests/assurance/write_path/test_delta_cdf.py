"""A target fed by the delta_cdf preset follows its upstream table.

Upstream is a Delta table with Change Data Feed, changed between runs by MERGE, DELETE
and overwrite commits. After every run the target must hold upstream's rows; with soft
delete, a row that left upstream stays in the target, flagged, with its last values. The
oracle is upstream itself, not the doc model.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

import assurance.write_path.lanes as lanes_
from assurance.covering import histories, reached_transitions
from assurance.write_path.harness import ThreadProject
from assurance.write_path.sequences import (
    LANE_ENV,
    case_for,
    case_ids,
    replay_line,
    selected_lanes,
)
from assurance.write_path.specs import DELTA_CDF

pytestmark = pytest.mark.differential

SCHEMA = lanes_.schema(False)
FULL = ("full",)
CONDITION = " AND ".join(f"t.{k} = s.{k}" for k in lanes_.KEYS)


def _blocks(config: Mapping[str, Any]) -> dict[str, Any]:
    soft = config["on_delete"] == "soft_delete"
    write: dict[str, Any] = {"mode": "merge", "match_keys": list(lanes_.KEYS)}
    if soft:
        write["soft_delete_column"] = lanes_.FLAG
    load = {"mode": "cdc", "cdc": {"preset": "delta_cdf", "on_delete": config["on_delete"]}}
    return {"write": write, "load": load}


def _create(spark: SparkSession, path: str, rows: Sequence[Mapping[str, Any]]) -> None:
    """Create upstream holding ``rows``, then turn Change Data Feed on."""
    _frame(spark, rows).write.format("delta").mode("overwrite").save(path)
    spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")


def _frame(spark: SparkSession, rows: Sequence[Mapping[str, Any]]):
    return spark.createDataFrame([tuple(r[n] for n in SCHEMA.names) for r in rows], SCHEMA)


def _mutate(spark: SparkSession, path: str, rows: Sequence[Mapping[str, Any]], how: str) -> None:
    """Change upstream to hold exactly ``rows``."""
    new = _frame(spark, rows)
    table = DeltaTable.forPath(spark, path)
    if how == "overwrite":
        new.write.format("delta").mode("overwrite").save(path)
    elif how == "merge":
        (
            table.alias("t")
            .merge(new.alias("s"), CONDITION)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .whenNotMatchedBySourceDelete()
            .execute()
        )
    else:  # several commits: a delete, then the upserts in two halves
        keep = {tuple(r[k] for k in lanes_.KEYS) for r in rows}
        held = [tuple(r[k] for k in lanes_.KEYS) for r in table.toDF().collect()]
        gone = [key for key in held if key not in keep]
        if gone:
            table.delete(" OR ".join(f"(k1 = '{k1}' AND k2 = {k2})" for k1, k2 in gone))
        for half in (rows[::2], rows[1::2]):
            if half:
                (
                    table.alias("t")
                    .merge(_frame(spark, half).alias("s"), CONDITION)
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
                )


def _expected(
    upstream: Sequence[Mapping[str, Any]], last: dict[int, dict[str, Any]], soft: bool
) -> list[dict[str, Any]]:
    """What the target must hold: upstream's rows, and with soft delete the departed ones."""
    rows = [dict(r) for r in upstream]
    if not soft:
        return rows
    present = {r["lane"] for r in rows}
    out = [{**r, lanes_.FLAG: None} for r in rows]
    out += [{**r, lanes_.FLAG: True} for lane, r in last.items() if lane not in present]
    return out


def _by_lane(rows: Sequence[Mapping[str, Any]]) -> dict[int, Counter[tuple]]:
    out: dict[int, Counter[tuple]] = {}
    for row in rows:
        out.setdefault(row["lane"], Counter())[tuple(sorted(row.items(), key=repr))] += 1
    return out


@pytest.mark.parametrize("case_id", case_ids(DELTA_CDF))
def test_a_delta_cdf_target_follows_its_source(
    spark: SparkSession,
    tmp_path: Path,
    request: pytest.FixtureRequest,
    campaign_seed: str | None,
    case_id: str,
) -> None:
    case = case_for(DELTA_CDF, case_id, campaign_seed)
    replay = replay_line(request.node.nodeid, campaign_seed)
    only = selected_lanes()
    lanes = [
        lane
        for lane in lanes_.pack(case.histories, case.offset, shapes=FULL)
        if only is None or lane.index in only
    ]
    states = lanes_.batches(lanes, flag=False, seed=case.seed)
    soft = case.config["on_delete"] == "soft_delete"
    project = ThreadProject(spark, tmp_path, **_blocks(case.config))
    plan: list[list[dict[str, Any]] | None] = list(states)
    if case.config["empty_first"]:
        plan.insert(0, [])
    columns = {f.name: f.dataType.simpleString() for f in SCHEMA.fields}
    if soft:
        columns[lanes_.FLAG] = "boolean"
    last: dict[int, dict[str, Any]] = {}
    where = f"delta-cdf {case.config}"
    for run, state in enumerate(plan, start=1):
        assert state is not None
        if run == 1:
            _create(spark, project.source_path, state)
        else:
            _mutate(spark, project.source_path, state, str(case.config["mutation"]))
        outcome = project.run()
        at = f"{where}: run {run} of {len(plan)}"
        assert outcome.ok, f"{at} failed: {outcome.error}\nreplay: {replay}"
        last.update({r["lane"]: dict(r) for r in state})
        if project.target_exists():
            got = project.target_types()
            assert got == columns, f"{at}: target columns {got}, expected {columns}"
        actual, expected = _by_lane(project.target_rows()), _by_lane(_expected(state, last, soft))
        differ = [lane for lane in lanes if actual.get(lane.index) != expected.get(lane.index)]
        assert not differ, "\n".join(
            [f"{at}: {len(differ)} lane(s) differ from upstream"]
            + [
                f"lane {lane.index} key={lane.key} history={' > '.join(lane.history)}\n"
                f"  upstream: {sorted(expected.get(lane.index, Counter()).elements())}\n"
                f"  target:   {sorted(actual.get(lane.index, Counter()).elements())}\n"
                f"  replay:   {LANE_ENV}={lane.index} {replay}"
                for lane in differ[:5]
            ]
        )
    reached = [lanes_.measured(lane.index, states) for lane in lanes]
    assert reached == [lane.history for lane in lanes], f"{where}: histories not reached"
    if only is None and not case_id.startswith("r"):
        assert reached_transitions(reached) == reached_transitions(histories(DELTA_CDF))
