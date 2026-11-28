"""``python -m weevr run`` end to end on a local Spark session."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

import weevr.__main__ as cli
from documents import loom_body, weave_body, write_document, write_project

pytestmark = pytest.mark.spark


def _project(tmp_path: Path, source_path: str, *, broken: bool = False) -> Path:
    root = write_project(tmp_path / "p")
    (root / "threads").mkdir()
    thread = {
        "config_version": "2.0",
        "sources": {"main": {"type": "delta", "alias": source_path}},
        "target": {"path": str(tmp_path / "out")},
    }
    if broken:
        thread["sources"] = "not a mapping"
    write_document(root / "threads" / "t.thread", thread)
    write_document(root / "w.weave", weave_body([{"ref": "threads/t.thread"}]))
    write_document(root / "nightly.loom", loom_body([{"ref": "w.weave"}]))
    return root


@pytest.fixture
def source(spark: SparkSession, tmp_path: Path) -> str:
    path = str(tmp_path / "src")
    spark.createDataFrame([{"id": 1}]).write.format("delta").save(path)
    return path


def test_successful_loom_exits_0(
    spark: SparkSession, tmp_path: Path, source: str, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _project(tmp_path, source)
    code = cli.main(["run", "nightly.loom", "--project", str(root), "--correlation-id", "sjd-1"])
    assert code == 0
    out = capsys.readouterr().out
    assert "weevr: success loom:nightly" in out and "sjd-1" in out


def test_failing_thread_exits_1(spark: SparkSession, tmp_path: Path) -> None:
    root = _project(tmp_path, str(tmp_path / "missing_source"))
    assert cli.main(["run", "threads/t.thread", "--project", str(root)]) == 1


def test_schema_error_exits_4(
    spark: SparkSession, tmp_path: Path, source: str, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _project(tmp_path, source, broken=True)
    assert cli.main(["run", "nightly.loom", "--project", str(root)]) == 4
    assert "error: C" in capsys.readouterr().err
