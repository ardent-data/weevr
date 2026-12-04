"""``python -m weevr run`` end to end on a local Spark session."""

from __future__ import annotations

import json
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


# ---------------------------------------------------------------------------
# The default sinks of a headless run
# ---------------------------------------------------------------------------


def _summaries(root: Path) -> list[dict[str, object]]:
    """The run summaries in the project's local Run Store."""
    files = (root / ".weevr" / "run_store").rglob("run-summary.json")
    return [json.loads(path.read_text()) for path in files]


@pytest.fixture
def _headless(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("weevr.telemetry.defaults.in_ipython_kernel", lambda: False)


@pytest.mark.default_sinks
@pytest.mark.usefixtures("_headless")
class TestDefaultSinks:
    @pytest.mark.parametrize("status", ["success", "failure"])
    def test_json_lines_then_the_status_line_last(
        self,
        spark: SparkSession,
        tmp_path: Path,
        source: str,
        status: str,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        path = source if status == "success" else str(tmp_path / "missing_source")
        root = _project(tmp_path, path)
        code = cli.main(["run", "nightly.loom", "--project", str(root), "--correlation-id", "j-1"])
        assert code == (0 if status == "success" else 1)
        opening, *records, last = capsys.readouterr().out.splitlines()
        assert opening.startswith("weevr: run ")
        assert last.startswith(f"weevr: {status} loom:nightly")
        events = [json.loads(line)["event_name"] for line in records]
        assert (events[0], events[-1]) == ("run_started", "run_completed")
        [summary] = _summaries(root)
        assert (summary["status"], summary["correlation_id"]) == (status, "j-1")

    def test_a_config_error_still_writes_its_failure(
        self,
        spark: SparkSession,
        tmp_path: Path,
        source: str,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        root = _project(tmp_path, source, broken=True)
        args = ["run", "nightly.loom", "--project", str(root), "--correlation-id", "j-2"]
        assert cli.main(args) == 4
        out, err = capsys.readouterr()
        assert json.loads(out.splitlines()[-1])["event_name"] == "run_completed"
        assert "error: C" in err
        [summary] = _summaries(root)
        assert (summary["status"], summary["source_kind"], summary["correlation_id"]) == (
            "failure",
            "local",
            "j-2",
        )
        history = root / ".weevr" / "run_store" / "Tables" / "weevr_test" / "execution_history"
        [row] = spark.read.format("delta").load(str(history)).collect()
        assert (row["status"], row["correlation_id"]) == ("failure", "j-2")
