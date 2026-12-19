"""Which commands each mutant leg runs, and how a milestone plan fans the family out."""

from __future__ import annotations

import json
from pathlib import Path

import mutant_library
import mutation
import pytest
import yaml

WRITERS = "packages/weevr/src/weevr/operations/writers.py"
EXECUTOR = "packages/weevr/src/weevr/engine/executor.py"
SCOPES = {
    "version": 1,
    "families": [
        {
            "name": "suite",
            "risk_class": "other",
            "paths": ["**"],
            "mechanism": {
                "runs_in": "spark-tests",
                "command": ["pytest", "-m", "suite"],
                "version_paths": [],
                "budget_minutes": 60,
            },
        },
        {
            "name": "write-path",
            "risk_class": "data-integrity",
            "paths": ["packages/weevr/src/weevr/operations/**", EXECUTOR],
            "mechanism": {
                "command": ["pytest", "-m", "differential"],
                "version_paths": [],
                "budget_minutes": 45,
            },
        },
        {
            "name": "protocol",
            "risk_class": "data-integrity",
            "paths": [EXECUTOR],
            "mechanism": {
                "command": ["pytest", "-m", "tla"],
                "version_paths": [],
                "budget_minutes": 20,
            },
        },
        {"name": "planner", "risk_class": "semantic", "paths": [EXECUTOR]},
        {
            "name": "mutation",
            "risk_class": "data-integrity",
            "paths": ["packages/weevr/src/weevr/operations/**", EXECUTOR],
            "mechanism": {
                "runs_in": "assurance",
                "command": ["python", "scripts/assurance/mutation.py", "check-apply"],
                "version_paths": [],
                "budget_minutes": 5,
            },
        },
    ],
}


def _diff(path: str) -> str:
    return f"--- a/{path}\n+++ b/{path}\n@@ -1,1 +1,1 @@\n-old\n+new\n"


@pytest.fixture
def declared(tmp_path: Path) -> tuple[Path, Path]:
    scopes = tmp_path / "scopes.yaml"
    scopes.write_text(yaml.safe_dump(SCOPES))
    (tmp_path / "patches").mkdir()
    entries = []
    for name, path in (("in-writers", WRITERS), ("in-executor", EXECUTOR)):
        (tmp_path / "patches" / f"{name}.patch").write_text(_diff(path))
        entries.append(
            {
                "id": name,
                "patch": f"patches/{name}.patch",
                "guarantee": "merge.rerun-changes-nothing",
                "risk_class": "data-integrity",
                "provenance": "concern-directed",
            }
        )
    library = tmp_path / "library.yaml"
    library.write_text(yaml.safe_dump({"version": 1, "mutants": entries}))
    return scopes, library


def test_a_leg_runs_the_suite_then_every_family_covering_the_patch(
    declared: tuple[Path, Path],
) -> None:
    scopes, library = declared
    legs = {
        leg["mutant"]: leg for leg in mutation.plan_legs(scopes_path=scopes, library_path=library)
    }
    assert legs["in-writers"]["commands"] == [
        ["uv", "run", "pytest", "-m", "suite"],
        ["uv", "run", "pytest", "-m", "differential"],
    ]
    # The executor is in two families' scopes; stubs and the mutation family never run.
    assert legs["in-executor"]["commands"] == [
        ["uv", "run", "pytest", "-m", "suite"],
        ["uv", "run", "pytest", "-m", "differential"],
        ["uv", "run", "pytest", "-m", "tla"],
    ]


def test_a_legs_budget_is_its_commands_budgets_plus_setup(declared: tuple[Path, Path]) -> None:
    scopes, library = declared
    legs = {
        leg["mutant"]: leg for leg in mutation.plan_legs(scopes_path=scopes, library_path=library)
    }
    assert legs["in-writers"]["budget"] == 60 + 45 + mutation.LEG_SETUP_MINUTES
    assert legs["in-executor"]["budget"] == 60 + 45 + 20 + mutation.LEG_SETUP_MINUTES


def test_the_real_library_plans_one_leg_per_curated_mutant() -> None:
    library = mutant_library.load_library()
    legs = mutation.plan_legs()
    assert legs[0] == {
        "mutant": "mutmut",
        "mutmut": True,
        "budget": mutation.MUTMUT_BUDGET_MINUTES,
    }
    assert [leg["mutant"] for leg in legs[1:]] == [m.id for m in library.mutants]
    assert all(leg["commands"][0][:3] == ["uv", "run", "pytest"] for leg in legs[1:])


# Mutation evidence: recorded once, only when every leg passed on the planned image.

PARTS = {"key": "k", "family": "mutation", "environment": {"runner_image": "ubuntu24/1"}}
MATRIX = [
    {"family": "suite", "key": "s"},
    {"family": "mutation", "mutant": "a", "parts": PARTS},
    {"family": "mutation", "mutant": "b", "parts": PARTS},
]


def _result(results: Path, mutant: str, verdict: str, image: str = "ubuntu24/1") -> None:
    body = {"version": 1, "mutant": mutant, "verdict": verdict, "runner_image": image}
    (results / f"mutant-{mutant}.json").write_text(json.dumps(body))


def test_family_evidence_needs_every_leg_to_pass(tmp_path: Path) -> None:
    _result(tmp_path, "a", "killed")
    _result(tmp_path, "b", "killed")
    parts, _ = mutation.family_evidence(MATRIX, tmp_path)
    assert parts == PARTS


@pytest.mark.parametrize(
    ("b_verdict", "b_image", "reason"),
    [
        ("survived", "ubuntu24/1", "b: survived"),
        ("does-not-apply", "ubuntu24/1", "b: does-not-apply"),
        ("killed", "ubuntu24/2", "b: ran on ubuntu24/2"),
    ],
)
def test_one_failing_leg_withholds_the_record(
    tmp_path: Path, b_verdict: str, b_image: str, reason: str
) -> None:
    _result(tmp_path, "a", "killed")
    _result(tmp_path, "b", b_verdict, b_image)
    parts, why = mutation.family_evidence(MATRIX, tmp_path)
    assert parts is None
    assert why.startswith(reason)


def test_a_missing_leg_withholds_the_record(tmp_path: Path) -> None:
    _result(tmp_path, "a", "killed")
    parts, why = mutation.family_evidence(MATRIX, tmp_path)
    assert parts is None
    assert why == "b: no result"
