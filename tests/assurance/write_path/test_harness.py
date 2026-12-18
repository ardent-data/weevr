"""Tests for the harness that runs threads for the write-path checks."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from assurance.write_path.harness import ThreadProject

PACKAGE = Path(__file__).parent
INTERNAL = ("weevr.engine", "weevr.operations", "weevr.state")
SCHEMA = StructType([StructField("k", StringType()), StructField("v", StringType())])


def _imports(path: Path) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
            found.update(f"{node.module}.{alias.name}" for alias in node.names)
    return found


def test_checks_use_only_the_public_api() -> None:
    offenders = {
        (path.name, name)
        for path in PACKAGE.glob("*.py")
        for name in _imports(path)
        if name.startswith(INTERNAL)
    }
    assert offenders == set()


@pytest.mark.differential
def test_merge_thread_runs_twice(spark: SparkSession, tmp_path: Path) -> None:
    project = ThreadProject(spark, tmp_path, write={"mode": "merge", "match_keys": ["k"]})
    assert project.target_rows() == []
    assert project.target_version() == -1

    project.write_source([{"k": "a", "v": "x"}, {"k": "b", "v": "x"}], SCHEMA)
    first = project.run()
    assert first.ok, first.error
    project.write_source([{"k": "a", "v": "y"}], SCHEMA)
    second = project.run()
    assert second.ok, second.error

    rows = {row["k"]: row["v"] for row in project.target_rows()}
    assert rows == {"a": "y", "b": "x"}
    # Monotonic readings: the wall clock of a dev container can step back mid-run.
    assert first.ticks[0] < first.ticks[1] <= second.ticks[0]


@pytest.mark.differential
def test_a_rejected_config_is_a_failed_outcome(spark: SparkSession, tmp_path: Path) -> None:
    project = ThreadProject(spark, tmp_path, write={"mode": "merge"})
    project.write_source([{"k": "a", "v": "x"}], SCHEMA)
    outcome = project.run()
    assert not outcome.ok
    assert outcome.codes == ("C403",), outcome.error
    assert not project.target_exists()
