"""The assurance workflow keeps mutant legs apart: own artifacts, no per-leg evidence."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

WORKFLOW = Path(__file__).resolve().parents[3] / ".github" / "workflows" / "assurance.yaml"


def _steps(job: str) -> dict[str, dict[str, Any]]:
    jobs = yaml.safe_load(WORKFLOW.read_text())["jobs"]
    return {step.get("name", ""): step for step in jobs[job]["steps"]}


def test_per_family_record_and_result_steps_skip_mutant_legs() -> None:
    steps = _steps("run")
    for name in (
        "Run the family's checks",
        "Write the evidence record",
        "Write the family result",
        "Upload the family result",
    ):
        assert "!matrix.target.mutant" in str(steps[name]["if"]), name


def test_a_mutant_leg_uploads_an_artifact_named_after_its_mutant() -> None:
    steps = _steps("run")
    assert "matrix.target.mutant" in str(steps["Score the mutant"]["if"])
    upload = steps["Upload the mutant result"]
    assert upload["with"]["name"] == "mutant-${{ matrix.target.mutant }}"


def test_mutation_evidence_is_recorded_once_after_every_leg() -> None:
    steps = _steps("report")
    record = steps["Record mutation evidence"]
    assert "family-evidence" in record["run"]
    assert "needs.plan.outputs.matrix" in record["env"]["MATRIX"]
    download = steps["Download the mutant results"]
    assert download["with"]["pattern"] == "mutant-*"
    assert download["with"]["path"] == steps["Download the family results"]["with"]["path"]


def test_a_fresh_run_scores_the_branchs_manifest_and_records_nothing() -> None:
    steps = _steps("run")
    run = steps["Score the mutant"]["run"]
    assert "--fresh" in run
    assert "tests/assurance/mutants/fresh/fresh.yaml" in run
    assert "WEEVR_FRESH_MUTANTS=1" in run
    record = _steps("report")["Record mutation evidence"]
    assert "inputs.mutants != 'fresh'" in record["if"]


def test_a_held_out_survivor_does_not_fail_its_leg() -> None:
    run = _steps("run")["Score the mutant"]["run"]
    fresh = run.split('if [ "$FRESH_MUTANT" = "true" ]', 1)[1].split("elif", 1)[0]
    assert 'if [ "$status" -eq 1 ]; then status=0; fi' in fresh
