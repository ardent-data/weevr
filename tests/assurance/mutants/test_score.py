"""Scoring a mutant: apply it, run tests, revert, re-check failures on clean code."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import mutant_library
import mutation
import mutation_outcomes
import pytest

TOY = """def add(a, b):
    return a + b


def unused(a):
    return a
"""

TESTS = """from toy import add


def test_add():
    assert add(2, 3) == 5


def test_always_fails():
    assert False
"""

KILLED = ("return a + b", "return a - b")
SURVIVES = ("    return a\n", "    return -a\n")
BREAKS_IMPORT = ("return a + b", "return a +")
DOES_NOT_APPLY = """--- a/toy.py
+++ b/toy.py
@@ -1,3 +1,3 @@
 def nothing_here():
-    return 1
+    return 2
 
"""


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(root), *args], check=True, capture_output=True, text=True
    ).stdout


@pytest.fixture
def toy(tmp_path: Path) -> Path:
    root = tmp_path / "toy"
    root.mkdir()
    (root / "toy.py").write_text(TOY)
    (root / "test_toy.py").write_text(TESTS)
    _git(root, "init", "-q")
    _git(root, "-c", "user.email=t@example.com", "-c", "user.name=t", "add", ".")
    _git(root, "-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "toy")
    return root


def _mutant(
    tmp_path: Path, name: str, change: tuple[str, str] | str, toy: Path | None = None
) -> mutant_library.Mutant:
    """A mutant from a ``(old, new)`` edit of the toy module (made with git diff), or a diff."""
    patch = tmp_path / f"{name}.patch"
    if isinstance(change, str):
        patch.write_text(change)
    else:
        assert toy is not None
        module = toy / "toy.py"
        module.write_text(module.read_text().replace(*change, 1))
        patch.write_text(_git(toy, "diff", "toy.py"))
        _git(toy, "checkout", "--", "toy.py")
    return mutant_library.Mutant(id=name, patch=patch, guarantee="toy.adds")


COMMANDS = [[sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "test_toy.py"]]


def _score(toy: Path, tmp_path: Path, name: str, change: tuple[str, str] | str) -> mutation.Result:
    mutant = _mutant(tmp_path, name, change, toy)
    return mutation.score(toy, mutant, COMMANDS, tmp_path / "work")


def test_a_test_that_fails_only_on_the_mutant_kills_it(toy: Path, tmp_path: Path) -> None:
    result = _score(toy, tmp_path, "killed", KILLED)
    assert result.verdict == "killed"
    assert result.killers == ["test_toy.py::test_add"]
    assert result.flaky == ["test_toy.py::test_always_fails"]
    assert _git(toy, "status", "--porcelain", "--untracked-files=no") == ""


def test_a_mutant_no_test_notices_survives(toy: Path, tmp_path: Path) -> None:
    result = _score(toy, tmp_path, "survives", SURVIVES)
    assert result.verdict == "survived"
    assert result.killers == []
    # A test that fails on clean code too is flaky for the run, never a killer.
    assert result.flaky == ["test_toy.py::test_always_fails"]


def test_a_patch_that_does_not_apply_is_reported(toy: Path, tmp_path: Path) -> None:
    result = _score(toy, tmp_path, "stale", DOES_NOT_APPLY)
    assert result.verdict == "does-not-apply"
    assert _git(toy, "status", "--porcelain", "--untracked-files=no") == ""


def test_a_module_that_no_longer_imports_is_killed(toy: Path, tmp_path: Path) -> None:
    result = _score(toy, tmp_path, "syntax", BREAKS_IMPORT)
    assert result.verdict == "killed"
    assert result.killers == ["test_toy.py"]


def test_a_dirty_tree_is_refused(toy: Path, tmp_path: Path) -> None:
    mutant = _mutant(tmp_path, "killed", KILLED, toy)
    (toy / "toy.py").write_text(TOY + "\n# local edit\n")
    with pytest.raises(mutation.ScoreError, match="not clean"):
        mutation.score(toy, mutant, COMMANDS, tmp_path / "work")


def test_a_command_that_cannot_run_is_an_error(toy: Path, tmp_path: Path) -> None:
    commands = [[sys.executable, "-m", "pytest", "-q", "no_such_test_file.py"]]
    mutant = _mutant(tmp_path, "killed", KILLED, toy)
    result = mutation.score(toy, mutant, commands, tmp_path / "w")
    assert result.verdict == "error"
    assert _git(toy, "status", "--porcelain", "--untracked-files=no") == ""


def test_the_result_file_is_versioned(toy: Path, tmp_path: Path) -> None:
    result = _score(toy, tmp_path, "killed", KILLED)
    out = tmp_path / "mutant.json"
    mutation.write_result(result, out)
    body = json.loads(out.read_text())
    assert body["version"] == 1
    assert body["mutant"] == "killed"
    assert body["guarantee"] == "toy.adds"
    assert body["verdict"] == "killed"
    assert body["killers"] == ["test_toy.py::test_add"]
    assert isinstance(body["seconds"], int | float)


def test_outcomes_fold_every_phase(tmp_path: Path) -> None:
    path = tmp_path / "outcomes.jsonl"
    path.write_text(
        "\n".join(
            json.dumps(x)
            for x in (
                {"nodeid": "t::a", "failed": False},
                {"nodeid": "t::a", "failed": True},  # teardown failed
                {"nodeid": "t::b", "failed": False},
            )
        )
    )
    assert mutation_outcomes.read_outcomes(path) == {"t::a": True, "t::b": False}


@pytest.mark.parametrize(
    ("command", "prefix"),
    [
        (["pytest", "-o", "addopts=", "-m", "x", "tests/a"], ["pytest"]),
        (["uv", "run", "pytest", "-n", "4"], ["uv", "run", "pytest", "-n", "4"]),
        ([sys.executable, "-m", "pytest", "-q"], [sys.executable, "-m", "pytest"]),
    ],
)
def test_recheck_keeps_only_the_pytest_launcher(command: list[str], prefix: list[str]) -> None:
    assert mutation.recheck_command(command, ["t::a"]) == [
        *prefix,
        "-o",
        "addopts=",
        "-m",
        "",
        "-p",
        "no:cacheprovider",
        "t::a",
    ]


def test_scoring_from_inside_an_xdist_worker_still_records_outcomes(
    toy: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw0")
    result = _score(toy, tmp_path, "killed", KILLED)
    assert result.verdict == "killed"


def test_a_line_cut_short_by_a_killed_run_is_ignored(tmp_path: Path) -> None:
    path = tmp_path / "outcomes.jsonl"
    path.write_text(json.dumps({"nodeid": "t::a", "failed": True}) + '\n{"nodeid": "t::b", "fa')
    assert mutation_outcomes.read_outcomes(path) == {"t::a": True}
