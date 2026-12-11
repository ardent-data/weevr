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
