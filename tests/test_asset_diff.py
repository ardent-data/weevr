"""Tests for scripts/assurance/asset_diff.py, the assurance-asset diff listing."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "assurance" / "asset_diff.py"


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=repo,
        check=True,
        capture_output=True,
    )


def _write(repo: Path, rel: str, text: str) -> None:
    path = repo / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def _run(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=repo,
        capture_output=True,
        text=True,
    )


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A repo with one base commit on branch ``base``."""
    _git(tmp_path, "init", "-q", "-b", "base")
    _write(tmp_path, "README.md", "hello\n")
    _write(tmp_path, "tests/assurance/guarantees.yaml", "guarantees: []\n")
    _write(tmp_path, "tests/test_a.py", "def test_a():\n    pass\n")
    _git(tmp_path, "add", "-A")
    _git(tmp_path, "commit", "-q", "-m", "base")
    _git(tmp_path, "checkout", "-q", "-b", "work")
    return tmp_path


def _commit(repo: Path) -> None:
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "change")


def _listing(repo: Path) -> dict[str, list[dict[str, object]]]:
    result = _run(repo, "base", "--json")
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def test_unrelated_change_is_empty(repo: Path) -> None:
    _write(repo, "README.md", "changed\n")
    _write(repo, "src/mod.py", "x = 1\n")
    _commit(repo)
    assert _listing(repo) == {}
    result = _run(repo, "base")
    assert result.returncode == 0
    assert "No assurance asset changes" in result.stdout


def test_registry_change(repo: Path) -> None:
    _write(repo, "tests/assurance/guarantees.yaml", "guarantees:\n  - id: g1\n")
    _commit(repo)
    items = _listing(repo)["registry"]
    assert {i["path"] for i in items} == {"tests/assurance/guarantees.yaml"}
    assert any(i["change"] == "added" and i["line"] == 2 for i in items)
    assert any(i["change"] == "removed" and i["line"] == 1 for i in items)


def test_scope_declaration_change(repo: Path) -> None:
    _write(repo, "tests/assurance/scopes.yaml", "version: 1\nfamilies: []\n")
    _commit(repo)
    items = _listing(repo)["scopes"]
    assert {i["path"] for i in items} == {"tests/assurance/scopes.yaml"}


def test_gap_baseline_change(repo: Path) -> None:
    _write(repo, "tests/assurance/gap-baseline.json", '{"version": 1}\n')
    _commit(repo)
    items = _listing(repo)["gap-baseline"]
    assert {i["path"] for i in items} == {"tests/assurance/gap-baseline.json"}


def test_mutant_library_and_patch_changes(repo: Path) -> None:
    _write(repo, "tests/assurance/mutants/library.yaml", "version: 1\nmutants: []\n")
    _write(repo, "tests/assurance/mutants/patches/a.patch", "--- a/x\n+++ b/x\n")
    _write(repo, "tests/assurance/mutants/mutmut-floor.json", '{"version": 1}\n')
    _commit(repo)
    items = _listing(repo)["mutants"]
    assert {i["path"] for i in items} == {
        "tests/assurance/mutants/library.yaml",
        "tests/assurance/mutants/patches/a.patch",
        "tests/assurance/mutants/mutmut-floor.json",
    }


def test_markers_include_control_text(repo: Path) -> None:
    _write(
        repo,
        "tests/test_a.py",
        "import pytest\n\n"
        "@pytest.mark.guarantee(\n"
        '    "g1",\n'
        '    control="mutation of the key",\n'
        ")\n"
        "def test_a():\n    pass\n",
    )
    _commit(repo)
    items = _listing(repo)["markers"]
    texts = [i["text"] for i in items]
    assert "@pytest.mark.guarantee(" in texts
    assert 'control="mutation of the key",' in texts


def test_comparison_modes(repo: Path) -> None:
    _write(repo, "tests/test_a.py", 'assert_frames_equal(a, b, mode="exact")\n')
    _write(repo, "tests/assurance/frames.py", "X = 1\n")
    _commit(repo)
    items = _listing(repo)["comparison-modes"]
    assert {i["path"] for i in items} == {"tests/test_a.py", "tests/assurance/frames.py"}


def test_hypothesis(repo: Path) -> None:
    _write(repo, "tests/test_a.py", "@settings(max_examples=5)\ndef test_a():\n    pass\n")
    _write(repo, "tests/assurance/hypothesis_profiles.py", "X = 1\n")
    _commit(repo)
    items = _listing(repo)["hypothesis"]
    assert {i["path"] for i in items} == {
        "tests/test_a.py",
        "tests/assurance/hypothesis_profiles.py",
    }


def test_anti_vacuity(repo: Path) -> None:
    _write(repo, "tests/test_a.py", "@requires_cases(3)\ndef test_a():\n    pass\n")
    _write(repo, "tests/assurance/vacuity.py", "X = 1\n")
    _commit(repo)
    items = _listing(repo)["anti-vacuity"]
    assert {i["path"] for i in items} == {"tests/test_a.py", "tests/assurance/vacuity.py"}


def test_xfail(repo: Path) -> None:
    _write(
        repo,
        "tests/test_a.py",
        'import pytest\n@pytest.mark.xfail(reason="r")\ndef test_a():\n    pytest.xfail("x")\n',
    )
    _commit(repo)
    items = _listing(repo)["xfail"]
    assert [i["line"] for i in items] == [2]
    _write(repo, "tests/test_b.py", "pytest.param(1, marks=pytest.xfail(strict=True))\n")
    _commit(repo)
    assert len(_listing(repo)["xfail"]) == 2


def test_asset_diff_itself_is_watched(repo: Path) -> None:
    _write(repo, "scripts/assurance/asset_diff.py", "x = 1\n")
    _commit(repo)
    assert "asset-diff" in _listing(repo)


def test_removed_line_uses_old_numbering(repo: Path) -> None:
    _write(
        repo, "tests/test_a.py", "import pytest\n\n@pytest.mark.xfail\ndef test_a():\n    pass\n"
    )
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "x")
    _git(repo, "branch", "-f", "base")
    _write(repo, "tests/test_a.py", "import pytest\n\ndef test_a():\n    pass\n")
    _commit(repo)
    items = _listing(repo)["xfail"]
    assert items == [
        {
            "path": "tests/test_a.py",
            "line": 3,
            "change": "removed",
            "text": "@pytest.mark.xfail",
        }
    ]


def test_markdown_format(repo: Path) -> None:
    _write(repo, "tests/test_a.py", "@pytest.mark.xfail\n")
    _commit(repo)
    out = _run(repo, "base").stdout
    assert "### xfail" in out
    assert "tests/test_a.py:1 — added: @pytest.mark.xfail" in out


def test_git_error_exits_2(repo: Path) -> None:
    result = _run(repo, "no-such-ref")
    assert result.returncode == 2


def test_reference_model(repo: Path) -> None:
    for name in ("model", "mirror", "divergences", "specs"):
        _write(repo, f"tests/assurance/write_path/{name}.py", "X = 1\n")
    _write(repo, "tests/assurance/covering.py", "X = 1\n")
    _write(repo, "tests/assurance/write_path/harness.py", "X = 1\n")
    _commit(repo)
    items = _listing(repo)["reference-model"]
    assert {i["path"] for i in items} == {
        "tests/assurance/write_path/model.py",
        "tests/assurance/write_path/mirror.py",
        "tests/assurance/write_path/divergences.py",
        "tests/assurance/write_path/specs.py",
        "tests/assurance/covering.py",
    }
