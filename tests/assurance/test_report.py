"""Tests for scripts/assurance/report.py: the assurance run report and the gap ratchet."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "assurance" / "report.py"

INDEX = {
    "version": 1,
    "guarantees": [
        {"name": "a.covered", "mechanisms": [{"nodeid": "t::a", "controlled": True}]},
        {"name": "b.uncontrolled", "mechanisms": [{"nodeid": "t::b", "controlled": False}]},
        {"name": "c.none", "mechanisms": []},
    ],
    "assumptions": [
        {"name": "x.documented", "trust_basis": {"class": "documented", "evidence": "link"}},
        {"name": "y.unverified", "trust_basis": {"class": "unverified", "evidence": None}},
        {"name": "z.missing", "trust_basis": {"class": None, "evidence": None}},
    ],
}
DECISIONS = [
    {"family": "suite", "decision": "ran", "reason": "no-record"},
    {"family": "writes", "decision": "reused https://x/runs/1", "reason": "found"},
    {"family": "later", "decision": "stub", "reason": "stub"},
]
SUITE_RESULT = {
    "family": "suite",
    "decision": "ran",
    "result": "pass",
    "seconds": 812,
    "key": "f" * 64,
}


def _baseline(tmp_path: Path, **counts: int) -> Path:
    base = {"no-mechanism": 1, "uncontrolled": 1, "unverified-assumption": 2, **counts}
    path = tmp_path / "baseline.json"
    path.write_text(json.dumps({"version": 1, "counts": base}))
    return path


def _run(
    tmp_path: Path,
    *extra: str,
    index=None,
    baseline: Path | None = None,
    decisions=None,
    results=(SUITE_RESULT,),
):
    (tmp_path / "index.json").write_text(json.dumps(index or INDEX))
    (tmp_path / "decisions.json").write_text(
        json.dumps(DECISIONS if decisions is None else decisions)
    )
    results_dir = tmp_path / "results"
    results_dir.mkdir(exist_ok=True)
    for result in results:
        (results_dir / f"result-{result['family']}.json").write_text(json.dumps(result))
    out = tmp_path / "report.json"
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--index",
            str(tmp_path / "index.json"),
            "--decisions",
            str(tmp_path / "decisions.json"),
            "--results-dir",
            str(results_dir),
            "--baseline",
            str(baseline or _baseline(tmp_path)),
            "--json-out",
            str(out),
            *extra,
        ],
        capture_output=True,
        text=True,
    )
    report: dict[str, Any] = json.loads(out.read_text()) if out.exists() else {}
    return proc, report


def test_within_baseline_passes_and_reports_each_gap(tmp_path: Path) -> None:
    proc, report = _run(tmp_path, "--profile", "milestone", "--fresh")
    assert proc.returncode == 0, proc.stderr
    assert report["profile"] == "milestone"
    assert report["fresh"] is True
    assert report["gaps"]["no-mechanism"]["names"] == ["c.none"]
    assert report["gaps"]["uncontrolled"]["names"] == ["b.uncontrolled — t::b"]
    assert report["gaps"]["unverified-assumption"]["names"] == ["y.unverified", "z.missing"]
    assert report["over_baseline"] == []
    assert report["families"][0]["key"] == "f" * 12
    assert "| suite | ran | pass | 812 |" in proc.stdout


def test_a_gap_above_its_baseline_fails_and_names_it(tmp_path: Path) -> None:
    proc, report = _run(
        tmp_path, "--profile", "milestone", baseline=_baseline(tmp_path, uncontrolled=0)
    )
    assert proc.returncode == 1
    assert report["over_baseline"] == ["uncontrolled"]
    assert "uncontrolled is above its baseline" in proc.stdout
    assert "b.uncontrolled — t::b" in proc.stdout


def test_a_gap_below_its_baseline_says_it_can_be_lowered(tmp_path: Path) -> None:
    proc, report = _run(
        tmp_path, "--profile", "milestone", baseline=_baseline(tmp_path, **{"no-mechanism": 3})
    )
    assert proc.returncode == 0
    assert report["under_baseline"] == ["no-mechanism"]
    assert "can be lowered" in proc.stdout


def test_campaign_reports_its_seed(tmp_path: Path) -> None:
    proc, report = _run(tmp_path, "--profile", "campaign", "--seed", "12345")
    assert proc.returncode == 0
    assert report["hypothesis"] == {"profile": "campaign", "seed": "12345"}
    assert "12345" in proc.stdout


@pytest.mark.parametrize(
    ("index", "baseline_body"),
    [
        pytest.param({**INDEX, "version": 2}, None, id="index-version"),
        pytest.param(INDEX, {"version": 1, "counts": {"no-mechanism": 0}}, id="baseline-classes"),
        pytest.param(INDEX, {"version": 9, "counts": {}}, id="baseline-version"),
    ],
)
def test_unreadable_inputs_exit_2(tmp_path: Path, index, baseline_body) -> None:
    baseline = None
    if baseline_body is not None:
        baseline = tmp_path / "b.json"
        baseline.write_text(json.dumps(baseline_body))
    proc, _ = _run(tmp_path, "--profile", "milestone", index=index, baseline=baseline)
    assert proc.returncode == 2
    assert "report:" in proc.stderr


def test_report_carries_no_workbench_references(tmp_path: Path) -> None:
    proc, report = _run(tmp_path, "--profile", "milestone")
    text = proc.stdout + json.dumps(report)
    assert ".claude" not in text
    assert "topics/" not in text


def test_committed_baseline_is_well_formed() -> None:
    body = json.loads((ROOT / "tests" / "assurance" / "gap-baseline.json").read_text())
    assert body["version"] == 1
    assert set(body["counts"]) == {"no-mechanism", "uncontrolled", "unverified-assumption"}


def test_families_merge_results_reused_and_stubs(tmp_path: Path) -> None:
    proc, report = _run(tmp_path, "--profile", "milestone")
    assert proc.returncode == 0, proc.stderr
    rows = {f["family"]: f["result"] for f in report["families"]}
    assert rows == {"suite": "pass", "writes": "reused"}


def test_a_family_that_ran_without_a_result_is_missing_and_fails(tmp_path: Path) -> None:
    proc, report = _run(tmp_path, "--profile", "milestone", results=())
    assert proc.returncode == 1
    rows = {f["family"]: f["result"] for f in report["families"]}
    assert rows["suite"] == "missing"
    assert report["not_passed"] == ["suite"]
    assert "Did not pass" in proc.stdout


def test_a_failed_family_fails_the_report(tmp_path: Path) -> None:
    failed = {**SUITE_RESULT, "result": "fail"}
    proc, report = _run(tmp_path, "--profile", "milestone", results=(failed,))
    assert proc.returncode == 1
    assert report["not_passed"] == ["suite"]


def test_all_families_reused_needs_no_result_files(tmp_path: Path) -> None:
    decisions = [{"family": "suite", "decision": "reused https://x/runs/2", "reason": "found"}]
    proc, report = _run(tmp_path, "--profile", "milestone", decisions=decisions, results=())
    assert proc.returncode == 0, proc.stdout
    assert report["families"][0]["result"] == "reused"


# The kill matrix: one row per curated mutant, derived from the mutant legs' result files.

MUTATION_DECISIONS = [
    {"family": "suite", "decision": "ran", "reason": "forced"},
    {"family": "mutation", "decision": "ran", "reason": "forced"},
]
MUTATION_MATRIX = [
    {"family": "suite", "key": "s"},
    {"family": "mutation", "mutant": "drop-update", "key": "m"},
    {"family": "mutation", "mutant": "flip-boundary", "key": "m"},
]


def _mutant(mutant: str, verdict: str, killers=("t::k",), flaky=()) -> dict[str, Any]:
    return {
        "version": 1,
        "mutant": mutant,
        "guarantee": "merge.rerun-changes-nothing",
        "verdict": verdict,
        "killers": list(killers) if verdict == "killed" else [],
        "flaky": list(flaky),
        "seconds": 900.0,
        "detail": "",
        "runner_image": "ubuntu24/1",
    }


def _run_mutation(tmp_path: Path, mutants: list[dict[str, Any]], matrix=MUTATION_MATRIX):
    results_dir = tmp_path / "results"
    results_dir.mkdir(exist_ok=True)
    for body in mutants:
        (results_dir / f"mutant-{body['mutant']}.json").write_text(json.dumps(body))
    (tmp_path / "matrix.json").write_text(json.dumps(matrix))
    return _run(
        tmp_path,
        "--profile",
        "milestone",
        "--matrix",
        str(tmp_path / "matrix.json"),
        decisions=MUTATION_DECISIONS,
    )


def test_every_curated_mutant_killed_passes_with_a_kill_matrix(tmp_path: Path) -> None:
    proc, report = _run_mutation(
        tmp_path,
        [_mutant("drop-update", "killed"), _mutant("flip-boundary", "killed", flaky=["t::f"])],
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    rows = {m["mutant"]: m for m in report["mutants"]}
    assert rows["drop-update"]["verdict"] == "killed"
    assert rows["drop-update"]["killers"] == ["t::k"]
    # The mutation family's row comes from its legs, not from a family result file.
    family = {f["family"]: f for f in report["families"]}["mutation"]
    assert family["result"] == "pass"
    assert "| drop-update | merge.rerun-changes-nothing | killed | 1 | 900.0 |" in proc.stdout
    assert report["flaky"] == ["t::f"]
    assert "t::f" in proc.stdout


@pytest.mark.parametrize("verdict", ["survived", "does-not-apply", "error"])
def test_a_curated_mutant_that_is_not_killed_fails_the_run(tmp_path: Path, verdict: str) -> None:
    proc, report = _run_mutation(
        tmp_path, [_mutant("drop-update", "killed"), _mutant("flip-boundary", verdict)]
    )
    assert proc.returncode == 1
    assert {f["family"]: f for f in report["families"]}["mutation"]["result"] == "fail"
    assert report["not_killed"] == ["flip-boundary"]
    assert "flip-boundary" in proc.stdout


def test_a_planned_leg_with_no_result_is_missing_and_fails(tmp_path: Path) -> None:
    proc, report = _run_mutation(tmp_path, [_mutant("drop-update", "killed")])
    assert proc.returncode == 1
    rows = {m["mutant"]: m for m in report["mutants"]}
    assert rows["flip-boundary"]["verdict"] == "missing"
    assert report["not_killed"] == ["flip-boundary"]


def test_an_unknown_mutant_result_version_exits_2(tmp_path: Path) -> None:
    proc, _ = _run_mutation(
        tmp_path,
        [{**_mutant("drop-update", "killed"), "version": 9}, _mutant("flip-boundary", "killed")],
    )
    assert proc.returncode == 2


def test_a_reused_mutation_family_needs_no_leg_results(tmp_path: Path) -> None:
    decisions = [
        {"family": "suite", "decision": "ran", "reason": "forced"},
        {"family": "mutation", "decision": "reused https://x/runs/2", "reason": "found"},
    ]
    (tmp_path / "matrix.json").write_text(json.dumps([{"family": "suite", "key": "s"}]))
    proc, report = _run(
        tmp_path,
        "--profile",
        "milestone",
        "--matrix",
        str(tmp_path / "matrix.json"),
        decisions=decisions,
    )
    assert proc.returncode == 0, proc.stdout
    assert report["mutants"] == []


def test_a_family_skipped_in_a_campaign_is_not_a_failure(tmp_path: Path) -> None:
    decisions = [
        {"family": "suite", "decision": "ran", "reason": "campaign"},
        {"family": "mutation", "decision": "skipped", "reason": "milestone only"},
    ]
    proc, report = _run(tmp_path, "--profile", "campaign", decisions=decisions)
    assert proc.returncode == 0, proc.stdout
    assert {f["family"]: f for f in report["families"]}["mutation"]["result"] == "skipped"


def _mutmut(verdict: str, score: float, floor: float) -> dict[str, Any]:
    return {
        "version": 1,
        "mutant": "mutmut",
        "verdict": verdict,
        "seconds": 1200.0,
        "detail": "",
        "modules": {
            "packages/weevr-core/src/weevr/engine/planner.py": {
                "score": score,
                "floor": floor,
                "killed": 80,
                "survived": 20,
                "timeout": 0,
                "survivors": ["x__mutmut_1"],
            }
        },
    }


MUTMUT_MATRIX = [
    {"family": "suite", "key": "s"},
    {"family": "mutation", "mutant": "mutmut", "mutmut": True, "key": "m"},
    {"family": "mutation", "mutant": "drop-update", "key": "m"},
]


def test_mutmut_at_its_floor_passes_and_says_when_the_floor_can_rise(tmp_path: Path) -> None:
    proc, report = _run_mutation(
        tmp_path, [_mutmut("pass", 0.83, 0.8), _mutant("drop-update", "killed")], MUTMUT_MATRIX
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert report["mutmut"]["packages/weevr-core/src/weevr/engine/planner.py"]["score"] == 0.83
    assert (
        "| packages/weevr-core/src/weevr/engine/planner.py | 0.83 | 0.8 | 80 | 20 |" in proc.stdout
    )
    assert "floor can rise" in proc.stdout
    assert {f["family"]: f for f in report["families"]}["mutation"]["result"] == "pass"


def test_mutmut_below_its_floor_fails_the_run(tmp_path: Path) -> None:
    proc, report = _run_mutation(
        tmp_path, [_mutmut("fail", 0.7, 0.8), _mutant("drop-update", "killed")], MUTMUT_MATRIX
    )
    assert proc.returncode == 1
    assert report["not_killed"] == ["mutmut"]


FRESH_DECISIONS = [{"family": "mutation", "decision": "ran", "reason": "fresh mutants"}]
FRESH_MATRIX = [
    {"family": "mutation", "mutant": "a", "fresh": True},
    {"family": "mutation", "mutant": "b", "fresh": True},
    {"family": "mutation", "mutant": "c", "fresh": True},
    {"family": "mutation", "mutant": "d", "fresh": True},
]


def _run_fresh(tmp_path: Path, mutants: list[dict[str, Any]]):
    results_dir = tmp_path / "results"
    results_dir.mkdir(exist_ok=True)
    for body in mutants:
        (results_dir / f"mutant-{body['mutant']}.json").write_text(json.dumps(body))
    (tmp_path / "matrix.json").write_text(json.dumps(FRESH_MATRIX))
    return _run(
        tmp_path,
        "--profile",
        "milestone",
        "--matrix",
        str(tmp_path / "matrix.json"),
        "--mutants",
        "fresh",
        decisions=FRESH_DECISIONS,
        results=(),
    )


def test_a_fresh_run_reports_a_kill_rate_and_survivors_do_not_fail_it(tmp_path: Path) -> None:
    proc, report = _run_fresh(
        tmp_path,
        [
            _mutant("a", "killed"),
            _mutant("b", "killed"),
            _mutant("c", "survived"),
            _mutant("d", "does-not-apply"),
        ],
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    # A patch that doesn't apply isn't scored.
    assert report["held_out"] == {
        "scored": 3,
        "killed": 2,
        "kill_rate": 0.6667,
        "survivors": ["c"],
        "not_applied": ["d"],
        "by_guarantee": {"merge.rerun-changes-nothing": {"scored": 3, "killed": 2}},
    }
    assert "Held-out kill rate: 2 of 3" in proc.stdout


def test_a_fresh_leg_that_errors_or_is_missing_fails_the_run(tmp_path: Path) -> None:
    proc, report = _run_fresh(
        tmp_path, [_mutant("a", "killed"), _mutant("b", "error"), _mutant("c", "killed")]
    )
    assert proc.returncode == 1
    assert report["not_killed"] == ["b", "d"]


def test_the_report_and_the_scorer_agree_on_passing_verdicts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "scripts" / "assurance"))
    import mutation
    import report

    assert set(report.PASSING) == set(mutation.PASSING)
