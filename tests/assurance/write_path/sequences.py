"""Sequences: one table configuration run over packed lanes, compared lane by lane.

The profile decides the sequences: ``ci`` and ``milestone`` take the spec's pairwise array
with every history in each sequence (``milestone`` with more value fills); ``campaign``
draws random configurations and histories from the run's seed. A failure names the
family, configuration, run, lane and history, and gives the line that replays that lane
alone (``WRITE_PATH_LANE``).
"""

from __future__ import annotations

import datetime as dt
import itertools
import os
import random
import shlex
import warnings
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession

import assurance.write_path.lanes as lanes_
from assurance.covering import Config, History, Spec, histories, pairwise
from assurance.hypothesis_profiles import DEFAULT_PROFILE, PROFILE_ENV
from assurance.write_path import mirror
from assurance.write_path.divergences import of_family
from assurance.write_path.families import FAMILIES, Family
from assurance.write_path.harness import THREAD_FILE, Outcome, ThreadProject
from assurance.write_path.model import (
    DATES_MAX,
    DATES_MIN,
    HASHED,
    IS_CURRENT,
    VALID_FROM,
    VALID_TO,
    Rows,
    run_stamp,
)
from assurance.write_path.specs import CAMPAIGN_SEQUENCES, FILLS

LANE_ENV = "WRITE_PATH_LANE"
SHOWN_LANES = 5
# How far a run's stamp may fall outside the harness's clock readings around the run.
CLOCK_TOLERANCE = dt.timedelta(seconds=5)
# How far a run's wall-clock span may differ from its monotonic span before the host clock
# counts as having stepped during that run.
STEP_SLACK = dt.timedelta(seconds=1)
STAMPS = (VALID_FROM, VALID_TO)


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
    seed: str
    empty_after: int | None = 1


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
            seed=f"{spec.family}:{case_id}:{campaign_seed}",
        )
    config_part, fill_part = case_id.split("-")
    index, fill = int(config_part[1:]), int(fill_part[1:])
    config = pairwise(spec)[index]
    seed = f"{spec.family}:{_config_id(config)}:{fill}"
    return Case(spec.family, config, tuple(histories(spec)), seed=seed)


def _config_id(config: Mapping[str, Any]) -> str:
    return ",".join(f"{name}={config[name]!r}" for name in sorted(config))


@dataclass
class Summary:
    """What a sequence covered, for the run's summary line."""

    lanes: int = 0
    runs: int = 0
    divergent: int = 0


def run_sequence(
    spark: SparkSession, root: Path, case: Case, *, replay: str, only: set[int] | None = None
) -> Summary:
    """Run a sequence and compare every lane with the model after every run.

    Raises:
        AssertionError: on a failed run, a lane that differs, a history not reached, an
            unexpected column, or a surrogate key that isn't stable and unique per key.
    """
    family = FAMILIES[case.family](case.config)
    lanes = [lane for lane in lanes_.pack(case.histories) if only is None or lane.index in only]
    stepped = family.batches(lanes, case.seed)
    plan: list[list[lanes_.Row]] = list(stepped)
    # The history step each run carries out (None: the extra empty batch).
    steps: list[int | None] = list(range(len(stepped)))
    if case.config.get("empty_batch") and case.empty_after is not None:
        plan.insert(case.empty_after + 1, [])
        steps.insert(case.empty_after + 1, None)
    upstream: dict[tuple[Any, ...], dict[str, Any] | None] = {}
    exempt: set[int] = set()
    project = ThreadProject(spark, root, **family.blocks)
    _check_config(project, family)
    divergences = of_family(case.family)
    expected: Rows | None = None
    documented: Rows | None = None
    keys: dict[tuple[Any, ...], Any] = {}
    windows: list[Outcome] = []
    stamps: dict[str, int] = {}
    run_ids: dict[str, int] = {}
    summary = Summary(lanes=len(lanes), runs=len(plan))
    where = f"{case.family} {_config_id(case.config)}"
    managed = (*([family.surrogate_key] if family.surrogate_key else []), *family.hashes)
    for run, batch in enumerate(plan, start=1):
        mode = "append" if family.append and run > 1 else "overwrite"
        project.write_source(batch, family.schema, mode=mode)
        outcome = project.run()
        at = f"{where}: run {run} of {len(plan)}"
        assert outcome.ok, f"{at} failed: {outcome.error}\nreplay: {replay}"
        expected = family.step(expected, batch, divergences, run)
        documented = family.step(documented, batch, (), run)
        windows.append(outcome)
        got = project.target_types()
        assert got == family.columns, f"{at}: target columns {got}, expected {family.columns}"
        stored = project.target_rows()
        if family.surrogate_key:
            _check_surrogate_keys(stored, family.surrogate_key, keys, at)
        rows = [{k: v for k, v in row.items() if k not in managed} for row in stored]
        if family.audit:
            rows = _named_runs(rows, family.audit, run_ids, run, at)
        if family.versioned:
            rows = _stamped(rows, stamps, windows, f"{at} (replay: {replay})")
            _check_versions(rows, f"{at} (replay: {replay})")
        differ = _differing_lanes(lanes, rows, expected)
        if differ:
            listed = sorted(divergences)
            raise AssertionError(_report(at, differ, documented, listed, plan, replay))
        summary.divergent += len(_differing_lanes(lanes, expected, documented))
        if family.mirror_exempt is not None:
            step = steps[run - 1]
            if step is not None:
                exempt |= {
                    lane.index for lane in lanes if lane.history[step] in family.mirror_exempt
                }
            _check_mirror(family, stored, batch, upstream, exempt, at, replay)
    reached = [family.measured(lane.index, stepped) for lane in lanes]
    for lane, history in zip(lanes, reached, strict=True):
        assert history == lane.history, (
            f"{where}: lane {lane.index} declared {lane.history}, batches gave {history}"
        )
    return summary


def _named_runs(rows: Rows, audit: Sequence[str], seen: dict[str, int], run: int, at: str) -> Rows:
    """Rows with each run id in an audit column replaced by the number of its run.

    An id belongs to the run after which it first appeared; a run has only one.
    """
    fresh = {row[column] for row in rows for column in audit} - set(seen)
    assert len(fresh) <= 1, f"{at}: the run wrote several run ids: {sorted(map(str, fresh))}"
    seen.update(dict.fromkeys(fresh, run))
    return [{**row, **{column: seen[row[column]] for column in audit}} for row in rows]


def _stamped(
    rows: Sequence[Mapping[str, Any]],
    seen: dict[str, int],
    windows: Sequence[Outcome],
    at: str,
) -> Rows:
    """Rows with each run's timestamp replaced by ``run_stamp(n)``; dates stay as they are.

    A stamp belongs to the run after which it first appeared in the target (``seen`` keeps
    that across runs), so a run must add at most one new value: a closed row's valid_to
    then equals its successor's valid_from whenever both come from one run. Each stamp must
    also fall within its run's clock window, give or take ``CLOCK_TOLERANCE``.
    """
    run = len(windows)
    fresh = {
        row[column]
        for row in rows
        for column in STAMPS
        if isinstance(row[column], str)
        and row[column] not in (DATES_MIN, DATES_MAX)
        and row[column] not in seen
    }
    assert len(fresh) <= 1, f"{at}: the run wrote several timestamps: {sorted(fresh)}"
    for value in fresh:
        seen[value] = run
        _check_clock(dt.datetime.fromisoformat(value), windows[-1], at)
    return [
        {
            column: run_stamp(seen[value]) if column in STAMPS and value in seen else value
            for column, value in row.items()
        }
        for row in rows
    ]


def _check_clock(stamp: dt.datetime, window: Outcome, at: str) -> None:
    """A run's stamp falls within its clock window; a host clock that stepped back warns.

    Only a step during the run that wrote the stamp can move it out of that run's window, so
    only that run's readings are judged: its wall-clock span against its monotonic span.
    """
    start, end = window.started, window.finished
    if start - CLOCK_TOLERANCE <= stamp <= end + CLOCK_TOLERANCE:
        return
    wall = (end - start).total_seconds()
    steady = window.ticks[1] - window.ticks[0]
    stepped = abs(wall - steady) > STEP_SLACK.total_seconds()
    message = f"{at}: stamp {stamp.isoformat()} is outside the run's window {start}..{end}"
    if stepped:
        warnings.warn(f"{message}; the host clock stepped during the run", stacklevel=2)
        return
    raise AssertionError(message)


def _check_versions(rows: Sequence[Mapping[str, Any]], at: str) -> None:
    """Without the model: one current row per key, ending at dates.max; no overlap."""
    by_key: dict[tuple[Any, ...], list[Mapping[str, Any]]] = {}
    for row in rows:
        by_key.setdefault(tuple(row[name] for name in lanes_.KEYS), []).append(row)
    for key, versions in by_key.items():
        current = [row for row in versions if row[IS_CURRENT]]
        assert len(current) <= 1, f"{at}: {key} has {len(current)} current rows"
        assert all(row[VALID_TO] == DATES_MAX for row in current), f"{at}: {key} current row ends"
        spans = sorted((_order(row[VALID_FROM]), _order(row[VALID_TO])) for row in versions)
        for (_, end), (start, _) in itertools.pairwise(spans):
            assert end <= start, f"{at}: versions of {key} overlap"


def _order(stamp: Any) -> tuple[int, Any]:
    """Sort key: dates.min first, then runs in order, then dates.max."""
    if stamp == DATES_MIN:
        return (0, 0)
    if stamp == DATES_MAX:
        return (2, 0)
    if isinstance(stamp, str) and stamp.startswith("run "):
        return (1, int(stamp.split()[1]))
    return (1, stamp)


def _check_mirror(
    family: Family,
    target: Sequence[Mapping[str, Any]],
    batch: Sequence[Mapping[str, Any]],
    upstream: dict[tuple[Any, ...], dict[str, Any] | None],
    exempt: set[int],
    at: str,
    replay: str,
) -> None:
    """Every key the window touched holds its upstream state (exempt lanes aside)."""
    touched = mirror.apply(upstream, batch, family.match_keys)
    lane_of = {tuple(row[k] for k in family.match_keys): row["lane"] for row in batch}
    checked = {key for key in touched if lane_of[key] not in exempt}
    found = mirror.problems(target, upstream, checked, family.match_keys, flag=family.flag)
    assert not found, f"{at}: the target differs from upstream:\n  " + "\n  ".join(
        [*found, f"replay: {replay}"]
    )


def _check_config(project: ThreadProject, family: Family) -> None:
    """The thread file really holds the family's blocks."""
    thread = yaml.safe_load((project.root / THREAD_FILE).read_text())
    for name, block in family.blocks.items():
        held = thread[name]
        if name == "target":
            held = {k: v for k, v in held.items() if k != "path"}
        assert held == block, f"{family.name}: the thread's {name} block differs"


def _check_surrogate_keys(
    rows: Sequence[Mapping[str, Any]], column: str, seen: dict[tuple[Any, ...], Any], at: str
) -> None:
    """A surrogate key stays the same for a business key and differs between keys."""
    for row in rows:
        key = tuple(row[name] for name in lanes_.KEYS)
        known = seen.setdefault(key, row[column])
        assert known == row[column], f"{at}: surrogate key of {key} changed"
    values = list(seen.values())
    assert len(set(values)) == len(values), f"{at}: two business keys share a surrogate key"


def _rows_by_lane(rows: Sequence[Mapping[str, Any]]) -> dict[int, Counter[tuple]]:
    out: dict[int, Counter[tuple]] = {}
    for row in rows:
        shown = {name: value for name, value in row.items() if name != HASHED}
        out.setdefault(row["lane"], Counter())[tuple(sorted(shown.items()))] += 1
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
        mine = [
            {k: v for k, v in row.items() if k != "lane"} for row in batch if row["lane"] == lane
        ]
        if not batch:
            return "(empty batch)"
        if not mine:
            return "-"
        return repr(mine[0]) if len(mine) == 1 else repr(mine)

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
