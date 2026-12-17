"""Sequences: one table configuration run over packed lanes, compared lane by lane.

The profile decides the sequences: ``ci`` and ``milestone`` take the spec's pairwise array
with every history in each sequence (``milestone`` with more value fills); ``campaign``
draws random configurations and histories from the run's seed. A failure names the
family, configuration, run, lane and history, and gives the line that replays that lane
alone (``WRITE_PATH_LANE``).
"""

from __future__ import annotations

import os
import random
import shlex
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession

import assurance.write_path.lanes as lanes_
from assurance.covering import Config, History, Spec, histories, pairwise, reached_transitions
from assurance.hypothesis_profiles import DEFAULT_PROFILE, PROFILE_ENV
from assurance.write_path.divergences import of_family
from assurance.write_path.harness import THREAD_FILE, ThreadProject
from assurance.write_path.model import MergeOptions, Rows, merge
from assurance.write_path.specs import CAMPAIGN_SEQUENCES, FILLS

LANE_ENV = "WRITE_PATH_LANE"
SHOWN_LANES = 5


def profile() -> str:
    """The Hypothesis profile this run uses."""
    return os.environ.get(PROFILE_ENV, DEFAULT_PROFILE)


def selected_lanes() -> set[int] | None:
    """The lanes ``WRITE_PATH_LANE`` selects (comma-separated), or None for all."""
    raw = os.environ.get(LANE_ENV, "").strip()
    return {int(part) for part in raw.split(",")} if raw else None


@dataclass(frozen=True)
class Case:
    """One sequence: a configuration, its lanes' histories and where its values come from."""

    family: str
    config: Config
    histories: tuple[History, ...]
    offset: int
    seed: str
    empty_after: int | None = 1

    @property
    def runs(self) -> int:
        """Runs in the sequence, an empty batch included."""
        extra = 1 if self.config.get("empty_batch") else 0
        return max(len(history) for history in self.histories) + extra


def case_ids(spec: Spec) -> list[str]:
    """Test ids of the sequences the current profile runs."""
    if profile() == "campaign":
        return [f"r{i}" for i in range(CAMPAIGN_SEQUENCES)]
    fills = FILLS.get(profile(), 1)
    return [f"c{i}-f{fill}" for i in range(len(pairwise(spec))) for fill in range(fills)]


def case_for(spec: Spec, case_id: str, campaign_seed: str | None) -> Case:
    """The sequence named ``case_id``; a campaign draws it from ``campaign_seed``."""
    if case_id.startswith("r"):
        rng = random.Random(f"{spec.family}:{case_id}:{campaign_seed}")
        walks = spec.walks()
        drawn = tuple(rng.choice(walks) for _ in range(len(histories(spec))))
        return Case(
            spec.family,
            rng.choice(spec.configs()),
            drawn,
            offset=rng.randrange(len(lanes_.SHAPES)),
            seed=f"{spec.family}:{case_id}:{campaign_seed}",
        )
    config_part, fill_part = case_id.split("-")
    index, fill = int(config_part[1:]), int(fill_part[1:])
    config = pairwise(spec)[index]
    seed = f"{spec.family}:{_config_id(config)}:{fill}"
    return Case(spec.family, config, tuple(histories(spec)), offset=index + fill, seed=seed)


def _config_id(config: Mapping[str, Any]) -> str:
    return ",".join(f"{name}={config[name]!r}" for name in sorted(config))


def merge_options(config: Mapping[str, Any]) -> MergeOptions:
    """The merge options a configuration of the merge spec stands for."""
    soft = config["on_no_match_source"] == "soft_delete"
    return MergeOptions(
        match_keys=lanes_.KEYS,
        on_match=config["on_match"],
        on_no_match_target=config["on_no_match_target"],
        on_no_match_source=config["on_no_match_source"],
        soft_delete_column=lanes_.FLAG if soft else None,
        soft_delete_active_value=config["active_value"],
    )


@dataclass
class Summary:
    """What a sequence covered, for the run's summary line."""

    lanes: int = 0
    runs: int = 0
    transitions: int = 0
    divergent: int = 0


def run_merge(
    spark: SparkSession, root: Path, case: Case, *, replay: str, only: set[int] | None = None
) -> Summary:
    """Run a merge sequence and compare every lane with the model after every run.

    Raises:
        AssertionError: on a failed run, a lane that differs, a history not reached, or an
            unexpected column.
    """
    options = merge_options(case.config)
    flag = bool(case.config["flag_in_source"])
    every = lanes_.pack(case.histories, case.offset)
    lanes = [lane for lane in every if only is None or lane.index in only]
    stepped = lanes_.batches(lanes, flag=flag, seed=case.seed)
    plan: list[list[lanes_.Row]] = list(stepped)
    if case.config.get("empty_batch") and case.empty_after is not None:
        plan.insert(case.empty_after + 1, [])
    project = ThreadProject(spark, root, write=options.write_block())
    _check_config(project, case, options)
    divergences = of_family(case.family)
    expected: Rows | None = None
    documented: Rows | None = None
    summary = Summary(lanes=len(lanes), runs=len(plan))
    where = f"{case.family} {_config_id(case.config)}"
    for run, batch in enumerate(plan, start=1):
        project.write_source(batch, lanes_.schema(flag))
        outcome = project.run()
        at = f"{where}: run {run} of {len(plan)}"
        assert outcome.ok, f"{at} failed: {outcome.error}\nreplay: {replay}"
        expected = merge(expected, batch, options, divergences)
        documented = merge(documented, batch, options)
        _check_columns(project, options, flag, at)
        differ = _differing_lanes(lanes, project.target_rows(), expected)
        if differ:
            listed = sorted(divergences)
            raise AssertionError(_report(at, differ, documented, listed, plan, replay))
        summary.divergent += len(_differing_lanes(lanes, expected, documented))
    reached = [lanes_.measured(lane.index, stepped) for lane in lanes]
    for lane, history in zip(lanes, reached, strict=True):
        assert history == lane.history, (
            f"{where}: lane {lane.index} declared {lane.history}, batches gave {history}"
        )
    summary.transitions = len(reached_transitions(reached))
    return summary


def _check_config(project: ThreadProject, case: Case, options: MergeOptions) -> None:
    """The thread file really holds the configuration's write options."""
    thread = yaml.safe_load((project.root / THREAD_FILE).read_text())
    assert thread["write"] == options.write_block(), f"{case.family}: write block differs"


def _check_columns(project: ThreadProject, options: MergeOptions, flag: bool, at: str) -> None:
    want = {field.name: field.dataType.simpleString() for field in lanes_.schema(flag).fields}
    if options.flag:
        want[options.flag] = "boolean"
    got = project.target_types()
    assert got == want, f"{at}: target columns {got}, expected {want}"


def _rows_by_lane(rows: Sequence[Mapping[str, Any]]) -> dict[int, Counter[tuple]]:
    out: dict[int, Counter[tuple]] = {}
    for row in rows:
        out.setdefault(row["lane"], Counter())[tuple(sorted(row.items()))] += 1
    return out


def _differing_lanes(
    lanes: Sequence[lanes_.Lane], actual: Sequence[Mapping[str, Any]], expected: Rows
) -> list[tuple[lanes_.Lane, Counter[tuple], Counter[tuple]]]:
    got, want = _rows_by_lane(actual), _rows_by_lane(expected)
    unknown = set(got) - {lane.index for lane in lanes}
    assert not unknown, f"target holds rows of lanes not written: {sorted(unknown)}"
    return [
        (lane, want.get(lane.index, Counter()), got.get(lane.index, Counter()))
        for lane in lanes
        if got.get(lane.index, Counter()) != want.get(lane.index, Counter())
    ]


def _report(
    at: str,
    differ: Sequence[tuple[lanes_.Lane, Counter[tuple], Counter[tuple]]],
    documented: Rows,
    listed: Sequence[str],
    plan: Sequence[Sequence[Mapping[str, Any]]],
    replay: str,
) -> str:
    lines = [f"{at}: {len(differ)} lane(s) differ from the expected result"]
    docs = _rows_by_lane(documented)
    for lane, want, got in differ[:SHOWN_LANES]:
        lines.append(
            f"lane {lane.index} key={lane.key} history={' > '.join(lane.history)}"
            f"\n  expected: {_show(want)}\n  actual:   {_show(got)}"
        )
        documented_rows = docs.get(lane.index, Counter())
        if documented_rows != want:
            lines.append(
                f"  documented: {_show(documented_rows)}\n"
                f"  (expected follows a known divergence, one of {', '.join(listed)}; "
                "if the engine now matches the docs, remove the entry)"
            )
        lines.append(
            f"  batches:  {_lane_batches(lane.index, plan)}"
            f"\n  replay:   {LANE_ENV}={lane.index} {replay}"
        )
    if len(differ) > SHOWN_LANES:
        lines.append(f"... {len(differ) - SHOWN_LANES} more lane(s)")
    return "\n".join(lines)


def _show(rows: Counter[tuple]) -> str:
    shown = [dict(row) for row in sorted(rows.elements(), key=repr)]
    return repr(shown) if shown else "(no rows)"


def _lane_batches(lane: int, plan: Sequence[Sequence[Mapping[str, Any]]]) -> str:
    def one(batch: Sequence[Mapping[str, Any]]) -> str:
        mine = [row for row in batch if row["lane"] == lane]
        if not batch:
            return "(empty batch)"
        return repr({k: v for k, v in mine[0].items() if k != "lane"}) if mine else "-"

    return " | ".join(one(batch) for batch in plan)


def replay_line(nodeid: str, seed: str | None) -> str:
    """The command that reruns one test with the same profile and seed."""
    parts = [
        f"{PROFILE_ENV}={profile()}",
        "uv run pytest -o addopts= -m differential",
        shlex.quote(nodeid),
    ]
    if seed is not None:
        parts.append(f"--hypothesis-seed={seed}")
    return " ".join(parts)
