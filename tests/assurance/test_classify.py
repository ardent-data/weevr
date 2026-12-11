"""Tests for classifying a change by assurance family and risk class."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
from assurance_scopes import Family, Mechanism, Scopes, classify_paths

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "assurance" / "classify.py"

SCOPES = Scopes(
    (
        Family(
            name="suite",
            risk_class="other",
            paths=("**",),
            mechanism=Mechanism(command=("pytest",), version_paths=(), budget_minutes=5),
        ),
        Family(name="writes", risk_class="data-integrity", paths=("packages/w/**",)),
        Family(name="config", risk_class="semantic", paths=("packages/c/**",)),
        Family(name="tooling", risk_class="other", paths=("scripts/**",)),
    )
)


@pytest.mark.parametrize(
    ("paths", "risk_class", "families", "unclaimed"),
    [
        (["docs/index.md"], "other", [], []),
        (["scripts/x.py"], "other", ["tooling"], []),
        (["packages/c/a.py"], "semantic", ["config"], []),
        (["packages/c/a.py", "packages/w/b.py"], "data-integrity", ["writes", "config"], []),
        (["packages/new/mod.py"], "semantic", [], ["packages/new/mod.py"]),
        (
            ["packages/new/mod.py", "packages/w/b.py"],
            "data-integrity",
            ["writes"],
            ["packages/new/mod.py"],
        ),
    ],
)
def test_classification(
    paths: list[str], risk_class: str, families: list[str], unclaimed: list[str]
) -> None:
    result = classify_paths(SCOPES, paths)
    assert result.risk_class == risk_class
    assert list(result.families) == families
    assert list(result.unclaimed_product) == unclaimed


def test_whole_tree_family_claims_nothing() -> None:
    result = classify_paths(SCOPES, ["README.md", "packages/new/mod.py"])
    assert "suite" not in result.families
    assert result.unclaimed_product == ("packages/new/mod.py",)


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=repo,
        check=True,
        capture_output=True,
    )


def _run(cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args], cwd=cwd, capture_output=True, text=True
    )


SCOPES_YAML = """\
version: 1
families:
  - name: writes
    risk_class: data-integrity
    paths: ["packages/w/**"]
"""


def test_cli_paths(tmp_path: Path) -> None:
    scopes = tmp_path / "scopes.yaml"
    scopes.write_text(SCOPES_YAML)
    result = _run(tmp_path, "--scopes", str(scopes), "packages/w/a.py", "README.md")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {
        "risk_class": "data-integrity",
        "families": ["writes"],
        "unclaimed_product": [],
    }


def test_cli_diff_sees_both_sides_of_a_rename(tmp_path: Path) -> None:
    scopes = tmp_path / "scopes.yaml"
    scopes.write_text(SCOPES_YAML)
    repo = tmp_path / "repo"
    (repo / "packages" / "w").mkdir(parents=True)
    _git(repo, "init", "-q", "-b", "base")
    (repo / "packages" / "w" / "a.py").write_text("x = 1\n")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "checkout", "-q", "-b", "work")
    (repo / "packages" / "moved").mkdir()
    _git(repo, "mv", "packages/w/a.py", "packages/moved/a.py")
    _git(repo, "commit", "-q", "-m", "move")
    result = _run(repo, "--scopes", str(scopes), "--diff", "base")
    assert result.returncode == 0, result.stderr
    out = json.loads(result.stdout)
    assert out["families"] == ["writes"]
    assert out["unclaimed_product"] == ["packages/moved/a.py"]


def test_cli_reports_bad_declarations_with_exit_2(tmp_path: Path) -> None:
    scopes = tmp_path / "scopes.yaml"
    scopes.write_text("version: 9\nfamilies: []\n")
    result = _run(tmp_path, "--scopes", str(scopes), "README.md")
    assert result.returncode == 2
    assert "version" in result.stderr


def test_cli_reports_git_failure_with_exit_2(tmp_path: Path) -> None:
    scopes = tmp_path / "scopes.yaml"
    scopes.write_text(SCOPES_YAML)
    result = _run(tmp_path, "--scopes", str(scopes), "--diff", "nope")
    assert result.returncode == 2
    assert "classify:" in result.stderr


def test_cli_on_the_real_declarations() -> None:
    result = _run(SCRIPT.parents[2], "packages/weevr/src/weevr/operations/writers.py")
    assert result.returncode == 0, result.stderr
    out = json.loads(result.stdout)
    assert out["risk_class"] == "data-integrity"
    assert "write-path" in out["families"]
