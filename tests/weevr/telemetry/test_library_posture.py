"""Library posture: weevr configures no logging; sinks carry its output and logging mirrors it."""

from __future__ import annotations

import io
import json
import logging
import subprocess
import sys
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from documents import write_document, write_project
from weevr.context import Context
from weevr.diagnostics import diagnostic
from weevr.library_logging import attach_null_handler
from weevr.model.execution import LogLevel
from weevr.model.telemetry import TelemetryConfig
from weevr.telemetry.dispatch import RECORDS_LOGGER, SinkDispatcher
from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord
from weevr.telemetry.redaction import Redactor
from weevr.telemetry.sink import RunContextInfo
from weevr.telemetry.sinks import CellSink, StdoutSink, build_declared_sinks
from weevr.telemetry.summary import RunSummary
from weevr.telemetry.tree import ThreadNode, WeaveNode

TRACE = "d" * 32


class KeepingSink:
    """Keeps every record."""

    def __init__(self, name: str = "keeping", level: str = "debug") -> None:
        self.name = name
        self.level = level
        self.opened: list[RunContextInfo] = []
        self.records: list[TelemetryRecord] = []
        self.closed: list[RunSummary] = []

    def open(self, run: RunContextInfo) -> None:
        self.opened.append(run)

    def emit(self, record: TelemetryRecord) -> None:
        self.records.append(record)

    def close(self, summary: RunSummary) -> None:
        self.closed.append(summary)

    def events(self) -> list[str]:
        return [r.event_name.value for r in self.records]


def _project(tmp_path: Path, telemetry: dict[str, Any] | None = None) -> Path:
    if telemetry is None:
        project = write_project(tmp_path / "p.weevr")
    else:
        project = write_project(tmp_path / "p.weevr", telemetry=telemetry)
    (project / "threads").mkdir()
    write_document(
        project / "threads" / "t.thread",
        'config_version: "2.0"\n'
        "sources:\n  data:\n    type: delta\n    alias: raw\n"
        "target:\n  alias: out\n",
    )
    write_document(
        project / "w.weave", 'config_version: "2.0"\nthreads:\n  - ref: threads/t.thread\n'
    )
    return project


def _context(project: Path, **kwargs: Any) -> Context:
    return Context(spark=MagicMock(spec=SparkSession), project=str(project), **kwargs)


def _info() -> RunContextInfo:
    return RunContextInfo.model_validate(
        {
            "run_id": TRACE,
            "trace_id": TRACE,
            "mode": "execute",
            "config_kind": "weave",
            "config_name": "w",
            "started_at": "2026-01-01T00:00:00Z",
        }
    )


def _started() -> TelemetryRecord:
    return TelemetryRecord.create(
        EventName.RUN_STARTED,
        {"weevr.config.kind": "weave", "weevr.config.name": "w", "weevr.mode": "execute"},
        trace_id=TRACE,
    )


@pytest.fixture(autouse=True)
def _no_env_level(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("WEEVR_LOG_LEVEL", raising=False)


class TestNoLoggingConfiguration:
    def test_weevr_logger_has_only_a_null_handler_after_a_run(self, tmp_path: Path) -> None:
        ctx = _context(_project(tmp_path, {"level": "debug"}))
        ctx.run("w.weave", mode="plan")
        ctx.run("threads/missing.thread", mode="validate")

        weevr_logger = logging.getLogger("weevr")
        assert len(weevr_logger.handlers) == 1
        assert isinstance(weevr_logger.handlers[0], logging.NullHandler)
        assert weevr_logger.level == logging.NOTSET
        assert logging.getLogger().level == logging.WARNING

    def test_deprecated_level_argument_configures_nothing(self, tmp_path: Path) -> None:
        with pytest.warns(DeprecationWarning):
            ctx = _context(_project(tmp_path), log_level="debug")
        ctx.run("w.weave", mode="plan")
        weevr_logger = logging.getLogger("weevr")
        assert weevr_logger.level == logging.NOTSET
        assert len(weevr_logger.handlers) == 1
        assert isinstance(weevr_logger.handlers[0], logging.NullHandler)

    def test_no_sinks_means_no_output(self, tmp_path: Path, capfd: pytest.CaptureFixture) -> None:
        """Without sinks (the default sinks are off here) weevr prints nothing itself."""
        ctx = _context(_project(tmp_path))
        ctx.run("w.weave", mode="plan")
        ctx.run("threads/missing.thread", mode="validate")
        captured = capfd.readouterr()
        assert (captured.out, captured.err) == ("", "")


ENGINE_SRC = Path(__file__).parents[3] / "packages" / "weevr" / "src"

_CORE_ONLY = """
import importlib, importlib.util, logging, sys
sys.path = [p for p in sys.path if p != {engine!r}]
if importlib.util.find_spec("weevr.context") is not None:
    print("ENGINE-PRESENT")
    raise SystemExit(0)
importlib.import_module({module!r})
weevr_logger = logging.getLogger("weevr")
print([isinstance(h, logging.NullHandler) for h in weevr_logger.handlers], weevr_logger.level)
"""

CORE_SRC = Path(__file__).parents[3] / "packages" / "weevr-core" / "src"


def _core_modules_that_log() -> list[str]:
    """Every weevr-core module that creates a logger: each must leave the handler attached."""
    found = []
    for path in sorted(CORE_SRC.rglob("*.py")):
        if "getLogger(" in path.read_text(encoding="utf-8"):
            parts = path.relative_to(CORE_SRC).with_suffix("").parts
            found.append(".".join(parts[:-1] if parts[-1] == "__init__" else parts))
    # The posture helper itself only defines the attach.
    return [name for name in found if name != "weevr.library_logging"]


CORE_ENTRY_POINTS = sorted(
    {"weevr.config", "weevr.model", "weevr.errors", "weevr.diagnostics", *_core_modules_that_log()}
)


class TestLibraryHandler:
    """The one handler weevr attaches: a NullHandler that runs its filters and emits nothing."""

    def test_attaching_twice_keeps_one_handler(self) -> None:
        attach_null_handler()
        attach_null_handler()
        handlers = logging.getLogger("weevr").handlers
        assert len(handlers) == 1
        assert isinstance(handlers[0], logging.NullHandler)

    def test_a_reloaded_module_keeps_one_handler(self) -> None:
        import importlib

        import weevr.library_logging as library_logging

        attach_null_handler()
        reloaded = importlib.reload(library_logging)
        try:
            reloaded.attach_null_handler()
            reloaded.library_handler()
            handlers = logging.getLogger("weevr").handlers
            assert len(handlers) == 1
            assert isinstance(handlers[0], logging.NullHandler)
        finally:
            importlib.reload(library_logging)

    def test_a_plain_null_handler_is_replaced_not_joined(self) -> None:
        weevr_logger = logging.getLogger("weevr")
        before = list(weevr_logger.handlers)
        for handler in before:
            weevr_logger.removeHandler(handler)
        plain = logging.NullHandler()
        weevr_logger.addHandler(plain)
        try:
            attach_null_handler()
            handlers = list(weevr_logger.handlers)
        finally:
            for handler in list(weevr_logger.handlers):
                weevr_logger.removeHandler(handler)
            for handler in before:
                weevr_logger.addHandler(handler)
        assert len(handlers) == 1
        assert handlers[0] is not plain
        assert isinstance(handlers[0], logging.NullHandler)

    def test_the_handler_runs_its_filters(self) -> None:
        (handler,) = logging.getLogger("weevr").handlers
        seen: list[logging.LogRecord] = []

        def keep(record: logging.LogRecord) -> bool:
            seen.append(record)
            return True

        handler.addFilter(keep)
        try:
            record = logging.makeLogRecord({"name": "weevr.x", "msg": "m"})
            handler.handle(record)
        finally:
            handler.removeFilter(keep)
        assert seen == [record]

    def test_the_handler_emits_nothing(self, capfd: pytest.CaptureFixture) -> None:
        weevr_logger = logging.getLogger("weevr.tests.library_handler")
        weevr_logger.warning("only the library handler sees this")
        weevr_logger.error("nor this")
        captured = capfd.readouterr()
        assert (captured.out, captured.err) == ("", "")


class TestCoreOnlyInstall:
    """A weevr-core-only install (no engine wheel, no ``weevr/__init__.py``) gets it too."""

    def test_the_logging_modules_are_found(self) -> None:
        assert {"weevr.config.loader", "weevr.reserved_words"} <= set(CORE_ENTRY_POINTS)

    @pytest.mark.parametrize("module", CORE_ENTRY_POINTS)
    def test_core_entry_points_attach_one_null_handler(self, module: str) -> None:
        code = _CORE_ONLY.format(engine=str(ENGINE_SRC), module=module)
        done = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True, check=True
        )
        out = done.stdout.strip()
        if out == "ENGINE-PRESENT":
            pytest.skip("the engine wheel is installed alongside the core here")
        assert out == "[True] 0"


class TestMirror:
    def test_records_reach_an_application_handler_with_attribution(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.DEBUG, logger="weevr")
        dispatch = SinkDispatcher([], redactor=Redactor(), trace_id=TRACE)
        dispatch.open(_info())
        dispatch.node_started("weave", "w", "e" * 16, None)

        (mirrored,) = [r for r in caplog.records if r.name == RECORDS_LOGGER]
        assert mirrored.levelno == logging.INFO
        assert mirrored.event_name == "node_started"  # type: ignore[attr-defined]
        assert mirrored.trace_id == TRACE  # type: ignore[attr-defined]
        assert mirrored.span_id == "e" * 16  # type: ignore[attr-defined]
        assert mirrored.run_id == TRACE  # type: ignore[attr-defined]
        assert mirrored.node_path == "w"  # type: ignore[attr-defined]
        assert mirrored.attributes["weevr.node.kind"] == "weave"  # type: ignore[attr-defined]
        assert mirrored.telemetry_record.event_name is EventName.NODE_STARTED  # type: ignore[attr-defined]

    @pytest.mark.parametrize(
        ("severity", "level"),
        [
            (SeverityNumber.DEBUG, logging.DEBUG),
            (SeverityNumber.INFO, logging.INFO),
            (SeverityNumber.WARN, logging.WARNING),
            (SeverityNumber.ERROR, logging.ERROR),
            (SeverityNumber.FATAL, logging.CRITICAL),
        ],
    )
    def test_python_level_follows_severity(
        self, caplog: pytest.LogCaptureFixture, severity: SeverityNumber, level: int
    ) -> None:
        caplog.set_level(logging.DEBUG, logger="weevr")
        dispatch = SinkDispatcher([], redactor=Redactor(), trace_id=TRACE)
        dispatch.emit(
            TelemetryRecord.create(EventName.LOG, body="m", severity=severity, trace_id=TRACE)
        )
        (mirrored,) = [r for r in caplog.records if r.name == RECORDS_LOGGER]
        assert mirrored.levelno == level

    def test_info_records_are_not_built_when_no_sink_or_handler_wants_them(self) -> None:
        dispatch = SinkDispatcher([], redactor=Redactor(), trace_id=TRACE)
        assert not dispatch.wants(SeverityNumber.INFO)

    def test_warnings_reach_a_root_handler_without_any_sink(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        # The root logger at its default WARNING, with the application's handler on it.
        assert logging.getLogger().getEffectiveLevel() == logging.WARNING
        dispatch = SinkDispatcher([], redactor=Redactor(), trace_id=TRACE)
        assert dispatch.active
        dispatch.open(_info())
        dispatch.diagnostics([diagnostic("E119", "rows unknown", node="w/t")])
        (mirrored,) = [r for r in caplog.records if r.name == RECORDS_LOGGER]
        assert mirrored.levelno == logging.WARNING
        assert mirrored.event_name == "diagnostic"  # type: ignore[attr-defined]
        assert mirrored.node_path == "w/t"  # type: ignore[attr-defined]

    def test_a_silenced_mirror_leaves_the_dispatcher_inactive(self) -> None:
        records_logger = logging.getLogger(RECORDS_LOGGER)
        records_logger.setLevel(logging.CRITICAL + 1)
        try:
            dispatch = SinkDispatcher([], redactor=Redactor(), trace_id=TRACE)
            assert not dispatch.active
            assert not dispatch.wants(SeverityNumber.ERROR)
        finally:
            records_logger.setLevel(logging.NOTSET)

    def test_an_enabled_logger_makes_the_dispatcher_active(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="weevr")
        dispatch = SinkDispatcher([], redactor=Redactor(), trace_id=TRACE)
        assert dispatch.active
        assert not dispatch.wants(SeverityNumber.DEBUG)

    def test_a_run_mirrors_its_records_without_any_sink(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="weevr")
        ctx = _context(_project(tmp_path))
        ctx.run("w.weave", mode="plan")
        events = [r.event_name for r in caplog.records if r.name == RECORDS_LOGGER]  # type: ignore[attr-defined]
        assert events[0] == "run_started"
        assert events[-1] == "run_completed"


def _loom_info() -> RunContextInfo:
    return _info().model_copy(update={"config_kind": "loom", "config_name": "daily"})


def _stream_thread_diagnostics(dispatch: SinkDispatcher, weave: str, *diags: Any) -> None:
    """Report loom ``daily`` > ``weave`` > thread ``orders`` finishing with ``diags``."""
    from weevr.telemetry.collector import SpanCollector

    collector = SpanCollector(TRACE)
    loom = collector.start_span("loom:daily")
    dispatch.node_started("loom", "daily", loom.span_id, None)
    weave_span = collector.start_span(f"weave:{weave}", parent_span_id=loom.span_id)
    dispatch.node_started("weave", weave, weave_span.span_id, loom.span_id)
    thread = collector.start_span("thread:orders", parent_span_id=weave_span.span_id)
    dispatch.node_started("thread", "orders", thread.span_id, weave_span.span_id)
    dispatch.node_completed(ThreadNode(span=thread.finish(), status="success", diagnostics=diags))
    dispatch.node_completed(WeaveNode(span=weave_span.finish(), status="success"))


class TestStreamedDiagnosticPaths:
    """A node's diagnostics stream under the node's tree path, keeping their own node."""

    def test_the_record_carries_the_tree_path_and_the_original_node(self) -> None:
        sink = KeepingSink()
        dispatch = SinkDispatcher([sink], redactor=Redactor(), trace_id=TRACE)
        dispatch.open(_loom_info())
        found = diagnostic("E119", "rows unknown", node="threads/orders.thread")
        _stream_thread_diagnostics(dispatch, "sales", found)

        (record,) = [r for r in sink.records if r.event_name is EventName.DIAGNOSTIC]
        assert record.attributes["weevr.node.path"] == "daily/sales/orders"
        assert record.attributes["weevr.diagnostic.node"] == "threads/orders.thread"
        assert found.node == "threads/orders.thread"

    def test_a_diagnostic_without_a_tree_path_keeps_its_node(self) -> None:
        sink = KeepingSink()
        dispatch = SinkDispatcher([sink], redactor=Redactor(), trace_id=TRACE)
        dispatch.diagnostics([diagnostic("E119", "rows unknown", node="threads/orders.thread")])
        (record,) = sink.records
        assert record.attributes["weevr.node.path"] == "threads/orders.thread"
        assert record.attributes["weevr.diagnostic.node"] == "threads/orders.thread"

    def test_a_thread_diagnostic_follows_its_weaves_cell_level(self) -> None:
        out = io.StringIO()
        cell = CellSink(stream=out, weave_levels={"quiet": LogLevel.MINIMAL})
        dispatch = SinkDispatcher([cell], redactor=Redactor(), trace_id=TRACE)
        dispatch.open(_loom_info())
        for weave in ("quiet", "loud"):
            _stream_thread_diagnostics(
                dispatch,
                weave,
                diagnostic("R205", f"{weave} info", node="threads/orders.thread"),
                diagnostic("E119", f"{weave} warning", node="threads/orders.thread"),
            )
        lines = out.getvalue().splitlines()
        codes = [
            line.split(" ")[:3] for line in lines if line.split(" ")[1:2] in (["R205"], ["E119"])
        ]
        assert codes == [
            ["WARN", "E119", "daily/quiet/orders:"],
            ["INFO", "R205", "daily/loud/orders:"],
            ["WARN", "E119", "daily/loud/orders:"],
        ]


class TestLateSinks:
    def test_late_sinks_are_opened_and_get_the_records_so_far(self) -> None:
        early, late = KeepingSink("early"), KeepingSink("late", level="standard")
        dispatch = SinkDispatcher([early], redactor=Redactor(), trace_id=TRACE, late_sinks=True)
        dispatch.open(_info())
        dispatch.emit(_started())
        dispatch.add_sinks([late])
        dispatch.emit(_started())

        assert late.opened == [_info()]
        assert late.events() == ["run_started", "run_started"]
        assert early.events() == ["run_started", "run_started"]

    def test_a_pending_dispatcher_builds_records_for_sinks_yet_to_join(self) -> None:
        dispatch = SinkDispatcher([], redactor=Redactor(), trace_id=TRACE, late_sinks=True)
        assert dispatch.wants(SeverityNumber.INFO)
        dispatch.add_sinks([])
        assert not dispatch.wants(SeverityNumber.INFO)

    def test_replay_respects_the_late_sinks_level(self) -> None:
        late = KeepingSink("late", level="minimal")
        dispatch = SinkDispatcher([], redactor=Redactor(), trace_id=TRACE, late_sinks=True)
        dispatch.open(_info())
        dispatch.emit(_started())
        dispatch.add_sinks([late])
        assert late.records == []
        dispatch.close(RunSummary(config_name="w", config_kind="weave", status="success"))
        assert len(late.closed) == 1


class TestDeclaredSinks:
    def test_cell_and_stdout_are_built_with_their_names(self) -> None:
        config = TelemetryConfig.model_validate(
            {"sinks": {"nb": {"type": "cell"}, "json": {"type": "stdout", "level": "debug"}}}
        )
        sinks, skipped = build_declared_sinks(config.sinks, console_level=LogLevel.STANDARD)
        assert skipped == []
        cell, stdout = sinks
        assert isinstance(cell, CellSink)
        assert isinstance(stdout, StdoutSink)
        assert (cell.name, cell.level) == ("nb", "standard")
        assert (stdout.name, stdout.level) == ("json", "debug")

    def test_types_without_a_sink_yet_are_skipped(self) -> None:
        config = TelemetryConfig.model_validate(
            {"sinks": {"driver": {"type": "log4j"}, "nb": {"type": "cell"}}}
        )
        sinks, skipped = build_declared_sinks(config.sinks, console_level=LogLevel.STANDARD)
        assert [s.name for s in sinks] == ["nb"]
        assert skipped == ["driver"]

    def test_a_builder_that_raises_leaves_the_others(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        config = TelemetryConfig.model_validate(
            {
                "sinks": {
                    "nb": {"type": "cell"},
                    "history": {"type": "run_store"},
                    "json": {"type": "stdout"},
                }
            }
        )
        failed: list[tuple[str, str]] = []

        def _broken(name: str, declaration: Any) -> Any:
            raise OSError("no such mount")

        with caplog.at_level(logging.ERROR, logger="weevr.telemetry.sinks"):
            sinks, skipped = build_declared_sinks(
                config.sinks,
                console_level=LogLevel.STANDARD,
                builders={"run_store": _broken},
                on_error=lambda name, exc: failed.append((name, type(exc).__name__)),
            )
        assert [s.name for s in sinks] == ["nb", "json"]
        assert skipped == []
        assert failed == [("history", "OSError")]
        assert [r.levelno for r in caplog.records] == [logging.ERROR]

    def test_a_raising_error_handler_still_leaves_the_others(self) -> None:
        config = TelemetryConfig.model_validate(
            {"sinks": {"history": {"type": "run_store"}, "json": {"type": "stdout"}}}
        )

        def _broken(name: str, declaration: Any) -> Any:
            raise OSError("no such mount")

        def _handler(name: str, exc: Exception) -> None:
            raise RuntimeError("handler failed")

        sinks, _ = build_declared_sinks(
            config.sinks,
            console_level=LogLevel.STANDARD,
            builders={"run_store": _broken},
            on_error=_handler,
        )
        assert [s.name for s in sinks] == ["json"]

    def test_a_raising_builder_without_a_handler_is_only_logged(self) -> None:
        config = TelemetryConfig.model_validate({"sinks": {"history": {"type": "run_store"}}})

        def _broken(name: str, declaration: Any) -> Any:
            raise OSError("no such mount")

        sinks, skipped = build_declared_sinks(
            config.sinks, console_level=LogLevel.STANDARD, builders={"run_store": _broken}
        )
        assert (sinks, skipped) == ([], [])

    def test_none_builds_nothing(self) -> None:
        assert build_declared_sinks(None, console_level=LogLevel.STANDARD) == ([], [])

    @pytest.mark.parametrize(
        ("declared", "console", "override", "expected"),
        [
            (None, LogLevel.MINIMAL, None, "minimal"),
            ("verbose", LogLevel.MINIMAL, None, "verbose"),
            ("verbose", LogLevel.MINIMAL, LogLevel.DEBUG, "debug"),
            (None, LogLevel.MINIMAL, LogLevel.DEBUG, "debug"),
        ],
    )
    def test_cell_level_ladder(
        self,
        declared: str | None,
        console: LogLevel,
        override: LogLevel | None,
        expected: str,
    ) -> None:
        body: dict[str, Any] = {"type": "cell"}
        if declared is not None:
            body["level"] = declared
        config = TelemetryConfig.model_validate({"sinks": {"nb": body}})
        (cell,), _ = build_declared_sinks(
            config.sinks, console_level=console, console_override=override
        )
        assert cell.level == expected

    def test_cell_takes_the_weave_levels_with_the_console_level(self) -> None:
        config = TelemetryConfig.model_validate({"sinks": {"nb": {"type": "cell"}}})
        (cell,), _ = build_declared_sinks(
            config.sinks,
            console_level=LogLevel.STANDARD,
            weave_levels={"w1": LogLevel.DEBUG},
        )
        assert isinstance(cell, CellSink)
        assert cell.weave_levels == {"w1": LogLevel.DEBUG}
        assert cell.level == "debug"

    @pytest.mark.parametrize(
        ("body", "override"),
        [({"type": "cell"}, LogLevel.MINIMAL), ({"type": "cell", "level": "verbose"}, None)],
    )
    def test_an_override_or_own_level_pins_the_cell_everywhere(
        self, body: dict[str, Any], override: LogLevel | None
    ) -> None:
        config = TelemetryConfig.model_validate({"sinks": {"nb": body}})
        (cell,), _ = build_declared_sinks(
            config.sinks,
            console_level=LogLevel.STANDARD,
            console_override=override,
            weave_levels={"w1": LogLevel.DEBUG},
        )
        assert isinstance(cell, CellSink)
        assert cell.weave_levels == {}

    def test_stdout_ignores_the_console_level(self) -> None:
        config = TelemetryConfig.model_validate({"sinks": {"json": {"type": "stdout"}}})
        (stdout,), _ = build_declared_sinks(
            config.sinks, console_level=LogLevel.MINIMAL, console_override=LogLevel.DEBUG
        )
        assert stdout.level == "standard"


class TestDeclaredSinksInARun:
    def test_a_yaml_stdout_sink_writes_json_lines(
        self, tmp_path: Path, capsys: pytest.CaptureFixture
    ) -> None:
        ctx = _context(_project(tmp_path, {"sinks": {"json": {"type": "stdout"}}}))
        ctx.run("w.weave", mode="plan")
        lines = capsys.readouterr().out.splitlines()
        events = [json.loads(line)["event_name"] for line in lines]
        assert events[0] == "run_started"
        assert events[-1] == "run_completed"

    def test_context_and_yaml_sinks_both_receive_the_run(
        self, tmp_path: Path, capsys: pytest.CaptureFixture
    ) -> None:
        kept = KeepingSink(name="json")
        ctx = _context(_project(tmp_path, {"sinks": {"json": {"type": "stdout"}}}), sinks=[kept])
        ctx.run("w.weave", mode="plan")
        yaml_events = [json.loads(line)["event_name"] for line in capsys.readouterr().out.split()]
        assert kept.events()[0] == "run_started"
        assert yaml_events[0] == "run_started"
        assert len(kept.closed) == 1

    def test_the_cell_sink_takes_the_runs_console_level(
        self, tmp_path: Path, capsys: pytest.CaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        project = _project(tmp_path, {"level": "minimal", "sinks": {"nb": {"type": "cell"}}})
        ctx = _context(project)
        ctx.run("w.weave", mode="plan")
        assert capsys.readouterr().out == ""

        monkeypatch.setenv("WEEVR_LOG_LEVEL", "standard")
        _context(project).run("w.weave", mode="plan")
        assert capsys.readouterr().out.splitlines()[0] == "weevr: running weave 'w' (plan)"

    def test_a_loom_run_gives_the_cell_its_weaves_levels(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        project = _project(tmp_path, {"sinks": {"nb": {"type": "cell"}}})
        write_document(
            project / "quiet.weave",
            'config_version: "2.0"\nthreads:\n  - ref: threads/t.thread\n'
            "telemetry:\n  level: minimal\n",
        )
        write_document(
            project / "l.loom",
            'config_version: "2.0"\nweaves:\n  - ref: w.weave\n  - ref: quiet.weave\n',
        )
        built: list[Any] = []
        real = build_declared_sinks

        def spy(*args: Any, **kwargs: Any) -> Any:
            sinks, skipped = real(*args, **kwargs)
            built.extend(sinks)
            return sinks, skipped

        monkeypatch.setattr("weevr.context.build_declared_sinks", spy)
        _context(project).run("l.loom", mode="plan")
        (cell,) = built
        assert cell.weave_levels == {"quiet": LogLevel.MINIMAL}

        built.clear()
        monkeypatch.setenv("WEEVR_LOG_LEVEL", "verbose")
        _context(project).run("l.loom", mode="plan")
        (cell,) = built
        assert (cell.level, cell.weave_levels) == ("verbose", {})

    def test_an_unavailable_sink_type_is_skipped_with_one_warning(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        telemetry = {
            "sinks": {
                "store": {"type": "delta", "table": "t"},
                "more": {"type": "delta", "table": "u"},
            }
        }
        ctx = _context(_project(tmp_path, telemetry))
        with caplog.at_level(logging.WARNING, logger="weevr"):
            result = ctx.run("w.weave", mode="plan")
        assert result.status == "success"
        warned = [
            r for r in caplog.records if r.name == "weevr.context" and r.levelno == logging.WARNING
        ]
        assert len(warned) == 1
        assert "store" in warned[0].getMessage()
        assert "more" in warned[0].getMessage()
