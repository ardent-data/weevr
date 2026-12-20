"""Tests for the scope declarations (tests/assurance/scopes.yaml) and their loader."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
from assurance_scopes import (
    SCOPES_PATH,
    Family,
    ScopesError,
    glob_matches,
    load_scopes,
    tracked_files,
    unmatched_globs,
)

REPO = Path(__file__).resolve().parents[2]

SUITE = """\
  - name: suite
    risk_class: other
    paths: ["**"]
    mechanism:
      runs_in: spark-tests
      command: [pytest, -m, spark]
      version_paths: []
      budget_minutes: 60
"""

STUB = """\
  - name: write-path
    risk_class: data-integrity
    paths: ["pkg/writers.py", "pkg/state/**"]
    exclude: ["pkg/state/notes.md"]
"""


def _write(tmp_path: Path, body: str, version: int = 1) -> Path:
    path = tmp_path / "scopes.yaml"
    path.write_text(f"version: {version}\nfamilies:\n{body}")
    return path


def test_loads_real_and_stub_families(tmp_path: Path) -> None:
    scopes = load_scopes(_write(tmp_path, SUITE + STUB))
    suite, stub = scopes.families
    assert suite.name == "suite"
    assert suite.whole_tree
    assert suite.mechanism is not None
    assert suite.mechanism.runs_in == "spark-tests"
    assert suite.mechanism.command == ("pytest", "-m", "spark")
    assert suite.mechanism.budget_minutes == 60
    assert stub.mechanism is None
    assert stub.is_stub
    assert not stub.whole_tree
    assert scopes.get("write-path") is stub


def test_family_matches_paths_and_honours_exclude() -> None:
    family = Family(
        name="f",
        risk_class="semantic",
        paths=("pkg/state/**", "pkg/writers.py"),
        exclude=("pkg/state/notes.md",),
    )
    assert family.matches("pkg/writers.py")
    assert family.matches("pkg/state/watermark.py")
    assert family.matches("pkg/state/deep/x.py")
    assert not family.matches("pkg/state/notes.md")
    assert not family.matches("pkg/writers.pyc")
    assert not family.matches("other/pkg/writers.py")


@pytest.mark.parametrize(
    ("pattern", "path", "expected"),
    [
        ("**", "a/b/c.py", True),
        ("a/*.py", "a/b.py", True),
        ("a/*.py", "a/b/c.py", False),
        ("a/**/c.py", "a/c.py", True),
        ("a/**/c.py", "a/x/y/c.py", True),
        ("a/?.py", "a/b.py", True),
        ("a/?.py", "a/bb.py", False),
        ("a/b.py", "a/b.py", True),
        ("a.b/c", "aXb/c", False),
    ],
)
def test_glob_semantics(pattern: str, path: str, expected: bool) -> None:
    assert glob_matches(pattern, path) is expected


@pytest.mark.parametrize(
    ("body", "fragment"),
    [
        (SUITE.replace("risk_class: other", "risk_class: high"), "risk_class"),
        (SUITE.replace("name: suite", "name: Suite"), "name"),
        (SUITE + SUITE, "duplicate"),
        (SUITE.replace('    paths: ["**"]\n', ""), "paths"),
        (SUITE.replace('    paths: ["**"]', "    paths: []"), "paths"),
        (SUITE + "    colour: red\n", "colour"),
        (SUITE.replace("      budget_minutes: 60", "      budget_minutes: 0"), "budget_minutes"),
        (SUITE.replace("      command: [pytest, -m, spark]\n", ""), "command"),
        (SUITE.replace("runs_in: spark-tests", "runs_in: elsewhere"), "runs_in"),
        (SUITE.replace("      version_paths: []\n", "      version_paths: []\n      x: 1\n"), "x"),
    ],
)
def test_schema_errors_name_the_family_and_field(tmp_path: Path, body: str, fragment: str) -> None:
    path = _write(tmp_path, body)
    with pytest.raises(ScopesError) as info:
        load_scopes(path)
    message = str(info.value)
    assert str(path) in message
    assert fragment in message


def test_a_family_can_run_in_code_quality(tmp_path: Path) -> None:
    body = SUITE.replace("runs_in: spark-tests", "runs_in: code-quality")
    family = load_scopes(_write(tmp_path, body)).families[0]
    assert family.mechanism is not None
    assert family.mechanism.runs_in == "code-quality"


def test_unknown_version_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(ScopesError, match="version"):
        load_scopes(_write(tmp_path, SUITE, version=2))


def test_unknown_top_level_key_is_an_error(tmp_path: Path) -> None:
    path = tmp_path / "scopes.yaml"
    path.write_text("version: 1\nfamilies: []\nextra: 1\n")
    with pytest.raises(ScopesError, match="extra"):
        load_scopes(path)


def test_unmatched_globs_lists_each_glob_that_matches_nothing(tmp_path: Path) -> None:
    scopes = load_scopes(_write(tmp_path, SUITE + STUB))
    files = ["pkg/writers.py", "pkg/state/watermark.py"]
    assert unmatched_globs(scopes, files) == [("write-path", "exclude", "pkg/state/notes.md")]


def test_real_declarations_load_and_every_glob_matches_a_tracked_file() -> None:
    scopes = load_scopes(SCOPES_PATH)
    names = [family.name for family in scopes.families]
    assert names[0] == "suite"
    assert {"write-path", "protocol", "core-properties", "mutation"} <= set(names)
    assert scopes.get("suite").whole_tree
    attached = {f.name for f in scopes.families if not f.is_stub}
    assert attached == {"suite", "write-path", "core-properties", "protocol", "mutation"}
    mutation = scopes.get("mutation").mechanism
    assert mutation is not None and mutation.runs_in == "assurance"
    assert "tests/**" in mutation.version_paths
    core = scopes.get("core-properties").mechanism
    assert core is not None and core.runs_in == "code-quality"
    assert "tests/assurance/core" in core.command
    write_path = scopes.get("write-path").mechanism
    assert write_path is not None and write_path.runs_in is None
    assert "differential" in write_path.command
    assert "packages/weevr/src/weevr/engine/executor.py" in scopes.get("write-path").paths
    suite = scopes.get("suite").mechanism
    assert suite is not None
    assert "not install_smoke and not differential and not tla" in suite.command
    assert unmatched_globs(scopes, tracked_files(REPO)) == []


def test_mutation_scope_is_the_union_of_the_data_integrity_families() -> None:
    scopes = load_scopes(SCOPES_PATH)
    data_integrity = [
        f for f in scopes.families if f.risk_class == "data-integrity" and f.name != "mutation"
    ]
    union = {glob for f in data_integrity for glob in f.paths}
    assert set(scopes.get("mutation").paths) == union


def test_loader_runs_outside_the_project_environment(tmp_path: Path) -> None:
    """CI loads the declarations with only PyYAML available, by importing the script's module."""
    script = tmp_path / "probe.py"
    script.write_text(
        "import sys\n"
        f"sys.path.insert(0, {str(REPO / 'scripts')!r})\n"
        "import assurance_scopes\n"
        "print(len(assurance_scopes.load_scopes(assurance_scopes.SCOPES_PATH).families))\n"
    )
    result = subprocess.run(
        [sys.executable, "-I", str(script)], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr
    assert int(result.stdout) >= 5
