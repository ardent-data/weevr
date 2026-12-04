"""The file sink: a run's summary and telemetry tree written as run files."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from weevr.model.telemetry import FileSinkDeclaration, RunStoreSinkDeclaration
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.sink import RunArtifactSink, RunContextInfo, TelemetrySink
from weevr.telemetry.sinks import FileSink, build_declared_sinks, declared_path
from weevr.telemetry.sinks.file import (
    RUN_SUMMARY_FILE,
    TELEMETRY_FILE,
    LocalFileWriter,
    run_folder,
    run_folder_name,
)
from weevr.telemetry.span import ExecutionSpan, SpanStatus
from weevr.telemetry.summary import RunArtifact, RunSummary
from weevr.telemetry.tree import RunTelemetry, ThreadNode

RUN_ID = "a" * 32
STARTED = datetime(2026, 12, 4, 15, 30, 12, 345678, tzinfo=UTC)


def _info(**overrides: Any) -> RunContextInfo:
    fields: dict[str, Any] = {
        "run_id": RUN_ID,
        "trace_id": RUN_ID,
        "mode": "execute",
        "config_kind": "thread",
        "config_name": "t",
        "started_at": STARTED,
    }
    fields.update(overrides)
    return RunContextInfo.model_validate(fields)


def _summary(**overrides: Any) -> RunSummary:
    fields: dict[str, Any] = {
        "run_id": RUN_ID,
        "config_name": "t",
        "config_kind": "thread",
        "status": "success",
    }
    fields.update(overrides)
    return RunSummary.model_validate(fields)


def _telemetry() -> RunTelemetry:
    span = ExecutionSpan(
        trace_id=RUN_ID,
        span_id="b" * 16,
        name="thread:t",
        status=SpanStatus.OK,
        start_time=STARTED,
        end_time=STARTED,
    )
    return RunTelemetry(trace_id=RUN_ID, root=ThreadNode(span=span, status="success"))


def _run(sink: FileSink, telemetry: RunTelemetry | None, summary: RunSummary) -> None:
    sink.open(_info(mode=summary.mode))
    sink.receive_telemetry(telemetry)
    sink.close(summary)


def _write_into(path: Path) -> None:
    """Close a file sink whose folder is ``path``; raises what the write raises."""
    sink = FileSink(str(path))
    _run(sink, None, _summary())


class TestLayout:
    def test_folder_name_golden(self) -> None:
        assert run_folder_name(STARTED, RUN_ID) == f"20261204T153012Z_{RUN_ID}"

    def test_folder_name_is_utc(self) -> None:
        from datetime import timedelta, timezone

        local = STARTED.astimezone(timezone(timedelta(hours=-5)))
        assert run_folder_name(local, RUN_ID) == f"20261204T153012Z_{RUN_ID}"

    def test_folder_is_under_the_base(self) -> None:
        folder = run_folder("abfss://ws@host/lh/Files/weevr_p/runs/", _info())
        assert folder == f"abfss://ws@host/lh/Files/weevr_p/runs/20261204T153012Z_{RUN_ID}"

    def test_file_names(self) -> None:
        assert (RUN_SUMMARY_FILE, TELEMETRY_FILE) == ("run-summary.json", "telemetry.json")


class TestFileSink:
    def test_is_an_artifact_sink(self) -> None:
        sink = FileSink("/tmp/runs")
        assert isinstance(sink, TelemetrySink)
        assert isinstance(sink, RunArtifactSink)
        assert (sink.name, sink.level) == ("file", "standard")

    def test_writes_both_documents_into_the_run_folder(self, tmp_path: Path) -> None:
        sink = FileSink(str(tmp_path))
        _run(sink, _telemetry(), _summary())
        folder = tmp_path / f"20261204T153012Z_{RUN_ID}"
        assert sorted(p.name for p in folder.iterdir()) == [RUN_SUMMARY_FILE, TELEMETRY_FILE]
        summary = RunSummary.model_validate_json((folder / RUN_SUMMARY_FILE).read_text())
        assert summary == _summary()
        tree = RunTelemetry.model_validate_json((folder / TELEMETRY_FILE).read_text())
        assert tree.trace_id == RUN_ID

    def test_a_run_without_a_tree_writes_null_telemetry(self, tmp_path: Path) -> None:
        sink = FileSink(str(tmp_path))
        _run(sink, None, _summary(status="failure"))
        folder = tmp_path / f"20261204T153012Z_{RUN_ID}"
        assert json.loads((folder / TELEMETRY_FILE).read_text()) is None
        assert json.loads((folder / RUN_SUMMARY_FILE).read_text())["status"] == "failure"

    def test_artifacts_name_both_files(self, tmp_path: Path) -> None:
        sink = FileSink(str(tmp_path))
        assert list(sink.artifacts()) == []
        sink.open(_info())
        folder = f"{tmp_path}/20261204T153012Z_{RUN_ID}"
        assert list(sink.artifacts()) == [
            RunArtifact(kind="file", name=RUN_SUMMARY_FILE, uri=f"{folder}/{RUN_SUMMARY_FILE}"),
            RunArtifact(kind="file", name=TELEMETRY_FILE, uri=f"{folder}/{TELEMETRY_FILE}"),
        ]

    @pytest.mark.parametrize("mode", ["validate", "plan", "preview"])
    def test_only_execute_runs_write(self, tmp_path: Path, mode: str) -> None:
        sink = FileSink(str(tmp_path / "runs"))
        sink.open(_info(mode=mode))
        assert list(sink.artifacts()) == []
        sink.receive_telemetry(None)
        sink.close(_summary(mode=mode))
        assert not (tmp_path / "runs").exists()

    def test_records_are_ignored(self, tmp_path: Path) -> None:
        sink = FileSink(str(tmp_path))
        sink.open(_info())
        sink.emit(TelemetryRecord.model_construct())
        assert list(tmp_path.iterdir()) == []

    def test_close_without_open_writes_nothing(self, tmp_path: Path) -> None:
        FileSink(str(tmp_path)).close(_summary())
        assert list(tmp_path.iterdir()) == []

    def test_an_unwritable_folder_raises(self, tmp_path: Path) -> None:
        blocker = tmp_path / "blocker"
        blocker.write_text("not a folder", encoding="utf-8")
        with pytest.raises(OSError):
            _write_into(blocker)

    def test_the_writer_is_pluggable(self) -> None:
        written: dict[str, bytes] = {}

        class _Memory:
            def write(self, uri: str, data: bytes) -> None:
                written[uri] = data

        sink = FileSink("mem://runs", writer=_Memory())
        _run(sink, _telemetry(), _summary())
        folder = f"mem://runs/20261204T153012Z_{RUN_ID}"
        assert sorted(written) == [f"{folder}/{RUN_SUMMARY_FILE}", f"{folder}/{TELEMETRY_FILE}"]

    def test_a_failed_telemetry_write_still_writes_the_summary(self) -> None:
        written: list[str] = []

        class _Flaky:
            def write(self, uri: str, data: bytes) -> None:
                if uri.endswith(TELEMETRY_FILE):
                    raise OSError("disk full")
                written.append(uri)

        sink = FileSink("mem://runs", writer=_Flaky())
        with pytest.raises(OSError):
            _run(sink, _telemetry(), _summary())
        assert [Path(uri).name for uri in written] == [RUN_SUMMARY_FILE]


class TestLocalFileWriter:
    def test_writes_and_replaces(self, tmp_path: Path) -> None:
        target = tmp_path / "deep" / "file.json"
        writer = LocalFileWriter()
        writer.write(str(target), b"one")
        writer.write(str(target), b"two")
        assert target.read_bytes() == b"two"
        assert [p.name for p in target.parent.iterdir()] == ["file.json"]

    def test_a_failed_write_leaves_the_old_file_and_no_temp(self, tmp_path: Path) -> None:
        target = tmp_path / "file.json"
        target.write_bytes(b"old")
        with (
            patch("weevr.telemetry.sinks.file.os.replace", side_effect=OSError("boom")),
            pytest.raises(OSError),
        ):
            LocalFileWriter().write(str(target), b"new")
        assert target.read_bytes() == b"old"
        assert [p.name for p in tmp_path.iterdir()] == ["file.json"]

    @pytest.mark.skipif(
        os.path.isdir("/lakehouse/default"), reason="a default lakehouse is mounted here"
    )
    def test_refuses_an_unmounted_default_lakehouse(self) -> None:
        with pytest.raises(FileNotFoundError):
            LocalFileWriter().write("/lakehouse/default/Files/runs/x.json", b"{}")
        assert not os.path.exists("/lakehouse/default")


class TestDeclaredFileSinks:
    def _build(self, declarations: dict[str, Any], **kwargs: Any) -> tuple[list[Any], list[str]]:
        return build_declared_sinks(declarations, console_level="standard", **kwargs)

    def test_a_file_sink_with_a_path(self, tmp_path: Path) -> None:
        sinks, skipped = self._build(
            {"files": FileSinkDeclaration(type="file", path=str(tmp_path), level="verbose")}
        )
        (sink,) = sinks
        assert isinstance(sink, FileSink)
        assert (sink.name, sink.level, skipped) == ("files", "verbose", [])

    def test_a_file_sink_without_a_path_is_skipped(self) -> None:
        sinks, skipped = self._build({"files": FileSinkDeclaration(type="file")})
        assert (sinks, skipped) == ([], ["files"])

    def test_builders_extend_the_factory(self) -> None:
        built = FileSink("/elsewhere")

        def _run_store(name: str, declaration: Any) -> TelemetrySink:
            return built

        sinks, skipped = self._build(
            {"store": RunStoreSinkDeclaration(type="run_store")},
            builders={"run_store": _run_store},
        )
        assert (sinks, skipped) == ([built], [])


def _open_run(*sinks: Any) -> Any:
    from weevr.config.sources import LocalSource
    from weevr.telemetry.redaction import Redactor
    from weevr.telemetry.run_lifecycle import open_run

    run = open_run(
        list(sinks),
        LocalSource(Path("/nowhere/t.thread")),
        name="t",
        mode="execute",
        correlation_id=None,
        source_kind="local",
        project=None,
        redactor=Redactor(),
    )
    assert run is not None
    return run


def _execute_result(telemetry: RunTelemetry | None) -> Any:
    from weevr.result import ExecutionMode, RunResult

    result = RunResult(
        status="success",
        mode=ExecutionMode.EXECUTE,
        config_type="thread",
        config_name="t",
        telemetry=telemetry,
    )
    result.run_summary = _summary()
    return result


class TestRunLifecycleHandOff:
    def test_the_sink_gets_the_tree_and_the_summary_names_the_files(self, tmp_path: Path) -> None:
        sink = FileSink(str(tmp_path))
        run = _open_run(sink)
        result = _execute_result(_telemetry())
        run.close(result)

        (folder,) = tmp_path.iterdir()
        written = RunSummary.model_validate_json((folder / RUN_SUMMARY_FILE).read_text())
        names = [a.name for a in written.artifacts]
        assert names == [RUN_SUMMARY_FILE, TELEMETRY_FILE]
        assert result.run_summary.artifacts == written.artifacts
        tree = RunTelemetry.model_validate_json((folder / TELEMETRY_FILE).read_text())
        assert tree.trace_id == RUN_ID

    def test_a_failed_run_still_writes_both_files(self, tmp_path: Path) -> None:
        run = _open_run(FileSink(str(tmp_path)))
        run.close(None, RuntimeError("spark gone"))
        (folder,) = tmp_path.iterdir()
        written = json.loads((folder / RUN_SUMMARY_FILE).read_text())
        assert written["status"] == "failure"
        assert json.loads((folder / TELEMETRY_FILE).read_text()) is None

    def test_an_unwritable_path_is_isolated(self, tmp_path: Path) -> None:
        blocker = tmp_path / "blocker"
        blocker.write_text("not a folder", encoding="utf-8")
        run = _open_run(FileSink(str(blocker), name="files"))
        result = _execute_result(_telemetry())
        run.close(result)
        assert result.status == "success"
        assert result.run_summary.sink_errors == 1
        assert [d.code for d in result.telemetry.root.diagnostics] == ["E120"]

    def test_plain_sinks_are_closed_as_before(self, tmp_path: Path) -> None:
        closed: list[RunSummary] = []

        class _Plain:
            name, level = "plain", "standard"

            def open(self, run: RunContextInfo) -> None:
                """Nothing to open."""

            def emit(self, record: TelemetryRecord) -> None:
                """Nothing to emit."""

            def close(self, summary: RunSummary) -> None:
                closed.append(summary)

        run = _open_run(_Plain(), FileSink(str(tmp_path)))
        run.close(_execute_result(None))
        (summary,) = closed
        assert [a.name for a in summary.artifacts] == [RUN_SUMMARY_FILE, TELEMETRY_FILE]

    def test_a_failing_receive_telemetry_still_closes(self, tmp_path: Path) -> None:
        closed: list[RunSummary] = []

        class _Refuses(FileSink):
            def receive_telemetry(self, telemetry: RunTelemetry | None) -> None:
                raise RuntimeError("no tree wanted")

            def close(self, summary: RunSummary) -> None:
                closed.append(summary)

        run = _open_run(_Refuses(str(tmp_path), name="refuses"))
        result = _execute_result(_telemetry())
        run.close(result)
        assert len(closed) == 1
        assert result.run_summary.sink_errors == 1
        assert [d.code for d in result.telemetry.root.diagnostics] == ["E120"]


class TestDeclaredPath:
    def test_only_a_file_sink_has_a_path(self) -> None:
        assert declared_path(FileSinkDeclaration(type="file", path="/x")) == "/x"
        assert declared_path(FileSinkDeclaration(type="file")) is None
        assert declared_path(RunStoreSinkDeclaration(type="run_store")) is None
