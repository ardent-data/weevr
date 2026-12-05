"""Telemetry sinks: records reach each sink in order, and a failing sink never fails a run."""

from __future__ import annotations

import ast
import logging
import threading
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import SparkSession

from documents import write_project
from telemetry_attributes import attribute_problems
from weevr.config.sources import LocalSource
from weevr.context import Context
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.model.telemetry import TelemetryConfig
from weevr.result import ExecutionMode, RunResult
from weevr.telemetry.collector import SpanCollector, action_span
from weevr.telemetry.dispatch import SinkDispatcher
from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord, validate_record
from weevr.telemetry.redaction import Redactor
from weevr.telemetry.run_lifecycle import add_sink_failures, open_run
from weevr.telemetry.sink import (
    SINK_LEVEL_SEVERITY,
    RunContextInfo,
    TelemetrySink,
    sink_threshold,
)
from weevr.telemetry.span import generate_trace_id
from weevr.telemetry.summary import RunSummary
from weevr.telemetry.tree import (
    StepRecord,
    ThreadNode,
    WeaveNode,
    action_measurements,
    node_measurements,
)

TRACE = "c" * 32


class RecordingSink:
    """Records every call; raises in the phases named in ``fail_in``."""

    def __init__(self, name: str = "rec", level: str = "debug", fail_in: tuple[str, ...] = ()):
        self.name = name
        self.level = level
        self.fail_in = fail_in
        self.opened: list[RunContextInfo] = []
        self.records: list[TelemetryRecord] = []
        self.closed: list[RunSummary] = []
        self.emit_calls = 0

    def open(self, run: RunContextInfo) -> None:
        self.opened.append(run)
        if "open" in self.fail_in:
            raise RuntimeError("open failed")

    def emit(self, record: TelemetryRecord) -> None:
        self.emit_calls += 1
        if "emit" in self.fail_in:
            raise RuntimeError("emit failed")
        self.records.append(record)

    def close(self, summary: RunSummary) -> None:
        self.closed.append(summary)
        if "close" in self.fail_in:
            raise RuntimeError("close failed")

    def events(self) -> list[str]:
        return [r.event_name.value for r in self.records]


def _info(**overrides: Any) -> RunContextInfo:
    fields: dict[str, Any] = {
        "run_id": TRACE,
        "trace_id": TRACE,
        "mode": "execute",
        "config_kind": "weave",
        "config_name": "w",
        "started_at": "2026-01-01T00:00:00Z",
    }
    fields.update(overrides)
    return RunContextInfo.model_validate(fields)


def _summary(**overrides: Any) -> RunSummary:
    fields: dict[str, Any] = {"config_name": "w", "config_kind": "weave", "status": "success"}
    fields.update(overrides)
    return RunSummary.model_validate(fields)


def _dispatcher(*sinks: Any) -> SinkDispatcher:
    return SinkDispatcher(list(sinks), redactor=Redactor(), trace_id=TRACE)


def _run_thread(dispatch: SinkDispatcher, collector: SpanCollector, name: str, parent: str) -> None:
    """One thread node with a read action and a planned step, reported like the executor."""
    builder = collector.start_span(f"thread:{name}", parent_span_id=parent)
    dispatch.node_started("thread", name, builder.span_id, parent)
    with action_span(collector, f"read:{name}_src", builder.span_id):
        pass
    step = StepRecord(index=0, type="filter", label="id > 0", settings={"expr": "id > 0"})
    dispatch.steps_planned(builder.span_id, [step])
    span = builder.finish()
    collector.add_span(span)
    node = ThreadNode(span=span, status="success", rows_read=2, rows_written=2, steps=[step])
    dispatch.node_completed(node.model_copy(update={"measurements": node_measurements(node)}))


def _run_weave(dispatch: SinkDispatcher, threads: tuple[str, ...] = ("a",)) -> None:
    collector = SpanCollector(TRACE, dispatch=dispatch)
    weave = collector.start_span("weave:w")
    dispatch.node_started("weave", "w", weave.span_id, None)
    for name in threads:
        _run_thread(dispatch, collector, name, weave.span_id)
    span = weave.finish()
    collector.add_span(span)
    dispatch.node_completed(WeaveNode(span=span, status="success"))


# ---------------------------------------------------------------------------
# The protocol and levels
# ---------------------------------------------------------------------------


class TestProtocol:
    def test_a_plain_class_is_a_sink(self) -> None:
        assert isinstance(RecordingSink(), TelemetrySink)

    def test_an_object_without_the_methods_is_not(self) -> None:
        assert not isinstance(object(), TelemetrySink)

    @pytest.mark.parametrize(
        ("level", "threshold"),
        [
            ("minimal", SeverityNumber.WARN),
            ("standard", SeverityNumber.INFO),
            ("verbose", SeverityNumber.DEBUG),
            ("debug", SeverityNumber.TRACE),
        ],
    )
    def test_level_thresholds(self, level: str, threshold: SeverityNumber) -> None:
        assert sink_threshold(level) is threshold
        assert len(SINK_LEVEL_SEVERITY) == 4

    def test_unknown_level_is_refused(self) -> None:
        with pytest.raises(ValueError, match="sink level"):
            sink_threshold("loud")


# ---------------------------------------------------------------------------
# Order, shape and filtering
# ---------------------------------------------------------------------------


class TestDelivery:
    def test_records_arrive_in_execution_order(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        dispatch.open(_info())
        dispatch.run_started(_info())
        _run_weave(dispatch)
        dispatch.run_completed(_summary())
        dispatch.close(_summary())

        assert sink.events() == [
            "run_started",
            "node_started",
            "node_started",
            "action_started",
            "action_completed",
            "step_planned",
            "node_completed",
            "node_completed",
            "run_completed",
        ]
        assert len(sink.opened) == 1
        assert len(sink.closed) == 1

    def test_every_record_conforms_and_carries_the_trace(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        dispatch.run_started(_info())
        _run_weave(dispatch, ("a", "b"))
        dispatch.run_completed(_summary())

        assert all(validate_record(r) == [] for r in sink.records)
        assert attribute_problems(records=sink.records) == []
        assert {r.trace_id for r in sink.records} == {TRACE}
        run_events = (EventName.RUN_STARTED, EventName.RUN_COMPLETED)
        assert all(r.span_id for r in sink.records if r.event_name not in run_events)

    def test_node_and_action_records_name_their_node_path(self) -> None:
        sink = RecordingSink()
        _run_weave(_dispatcher(sink))
        paths = [r.attributes["weevr.node.path"] for r in sink.records]
        assert paths == ["w", "w/a", "w/a", "w/a", "w/a", "w/a", "w"]
        action = next(r for r in sink.records if r.event_name is EventName.ACTION_COMPLETED)
        assert action.attributes["weevr.action.kind"] == "read"
        assert action.attributes["weevr.status"] == "success"
        assert [m["name"] for m in action.attributes["weevr.measurements"]] == [
            "weevr.action.duration"
        ]

    def test_node_completed_carries_measurements(self) -> None:
        sink = RecordingSink()
        _run_weave(_dispatcher(sink))
        thread_done = next(
            r
            for r in sink.records
            if r.event_name is EventName.NODE_COMPLETED
            and r.attributes["weevr.node.kind"] == "thread"
        )
        names = {m["name"] for m in thread_done.attributes["weevr.measurements"]}
        assert {"weevr.node.duration", "weevr.rows.read", "weevr.rows.written"} <= names

    def test_standard_sink_gets_no_step_planned(self) -> None:
        standard, verbose = RecordingSink(level="standard"), RecordingSink(level="verbose")
        _run_weave(_dispatcher(standard, verbose))
        assert "step_planned" not in standard.events()
        assert "step_planned" in verbose.events()

    def test_minimal_sink_gets_only_warnings_and_errors(self) -> None:
        sink = RecordingSink(level="minimal")
        dispatch = _dispatcher(sink)
        dispatch.run_started(_info())
        dispatch.diagnostics([diagnostic("E114", "no sentinels"), diagnostic("E115", "none")])
        dispatch.diagnostics([diagnostic("E103", "boom")])
        assert [r.attributes["weevr.diagnostic.code"] for r in sink.records] == [
            "E114",
            "E115",
            "E103",
        ]

    def test_a_diagnostic_streams_once(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        boom = diagnostic("E103", "boom", node="w/a")
        dispatch.diagnostics([boom])
        dispatch.diagnostics([boom])
        assert sink.events() == ["diagnostic"]

    def test_records_pass_the_attribute_rule(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        dispatch.emit(
            TelemetryRecord.create(
                EventName.RUN_STARTED,
                {
                    "weevr.config.kind": "thread",
                    "weevr.config.name": "t",
                    "weevr.mode": "execute",
                    "unpublished": 1,
                },
            )
        )
        (record,) = sink.records
        assert "unpublished" not in record.attributes
        assert record.dropped_attributes_count == 1

    def test_step_stats_only_for_measured_steps(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        collector = SpanCollector(TRACE, dispatch=dispatch)
        builder = collector.start_span("thread:t")
        dispatch.node_started("thread", "t", builder.span_id, None)
        span = builder.finish()
        counted = StepRecord(index=0, type="filter", label="f", rows_in=3, rows_out=2)
        planned_only = StepRecord(index=1, type="derive", label="d")
        dispatch.node_completed(
            ThreadNode(span=span, status="success", steps=[counted, planned_only])
        )
        stats = [r for r in sink.records if r.event_name is EventName.STEP_STATS]
        assert [
            (r.attributes["weevr.step.index"], r.attributes["weevr.step.rows_out"]) for r in stats
        ] == [(0, 2)]
        assert all(validate_record(r) == [] for r in sink.records)


class TestProgress:
    def test_threads_are_numbered_in_start_order(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        dispatch.set_progress_total(3)
        _run_weave(dispatch, ("a", "b", "c"))
        thread_records = [
            r
            for r in sink.records
            if r.event_name in (EventName.NODE_STARTED, EventName.NODE_COMPLETED)
            and r.attributes["weevr.node.kind"] == "thread"
        ]
        assert [
            (r.event_name.value, r.attributes["weevr.progress.ordinal"]) for r in thread_records
        ] == [
            ("node_started", 1),
            ("node_completed", 1),
            ("node_started", 2),
            ("node_completed", 2),
            ("node_started", 3),
            ("node_completed", 3),
        ]
        assert {r.attributes["weevr.progress.total"] for r in thread_records} == {3}

    def test_weave_records_carry_no_progress(self) -> None:
        sink = RecordingSink()
        _run_weave(_dispatcher(sink))
        weave = [r for r in sink.records if r.attributes.get("weevr.node.kind") == "weave"]
        assert weave
        assert all("weevr.progress.ordinal" not in r.attributes for r in weave)

    def test_parallel_threads_keep_their_own_order(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        collector = SpanCollector(TRACE, dispatch=dispatch)
        weave = collector.start_span("weave:w")
        dispatch.node_started("weave", "w", weave.span_id, None)
        names = [f"t{i}" for i in range(8)]

        def work(name: str) -> None:
            _run_thread(dispatch, SpanCollector(TRACE, dispatch=dispatch), name, weave.span_id)

        workers = [threading.Thread(target=work, args=(n,)) for n in names]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()

        for name in names:
            own = [
                r.event_name.value
                for r in sink.records
                if r.attributes.get("weevr.node.path") == f"w/{name}"
            ]
            assert own == [
                "node_started",
                "action_started",
                "action_completed",
                "step_planned",
                "node_completed",
            ]
        ordinals = sorted(
            r.attributes["weevr.progress.ordinal"]
            for r in sink.records
            if r.event_name is EventName.NODE_STARTED and "weevr.progress.ordinal" in r.attributes
        )
        assert ordinals == list(range(1, 9))


# ---------------------------------------------------------------------------
# Isolation
# ---------------------------------------------------------------------------


class TestIsolation:
    @pytest.mark.parametrize("phase", ["open", "emit", "close"])
    def test_a_failing_sink_is_counted_once_and_kept(
        self, phase: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        bad, good = RecordingSink("bad", fail_in=(phase,)), RecordingSink("good")
        dispatch = _dispatcher(bad, good)
        with caplog.at_level(logging.ERROR, logger="weevr.telemetry.dispatch"):
            dispatch.open(_info())
            dispatch.run_started(_info())
            _run_weave(dispatch)
            dispatch.close(_summary())

        assert dispatch.sink_errors == 1
        errors = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert len(errors) == 1
        assert "bad" in errors[0].getMessage()
        assert len(good.records) == 8
        assert len(good.closed) == 1
        if phase == "emit":
            assert bad.emit_calls == 8
        (failure,) = dispatch.take_failures(node="w")
        assert (failure.code, failure.node, failure.expected) == ("E120", "w", ("RuntimeError",))

    def test_a_sink_that_could_not_be_built_is_one_e120(self) -> None:
        good = RecordingSink("good")
        dispatch = _dispatcher(good)
        dispatch.open(_info())
        dispatch.sink_build_failed("history", OSError("no such mount"))
        dispatch.run_started(_info())
        assert dispatch.sink_errors == 1
        assert good.events() == ["run_started"]
        (failure,) = dispatch.take_failures(node="w")
        assert (failure.code, failure.node, failure.expected) == ("E120", "w", ("OSError",))
        assert dispatch.take_failures() == []

    def test_two_failing_sinks_are_two_errors(self) -> None:
        dispatch = _dispatcher(
            RecordingSink("x", fail_in=("emit",)), RecordingSink("y", fail_in=("open",))
        )
        dispatch.open(_info())
        dispatch.run_started(_info())
        assert dispatch.sink_errors == 2
        assert [d.code for d in dispatch.take_failures()] == ["E120", "E120"]

    def test_failures_are_taken_once(self) -> None:
        first, second = (
            RecordingSink("x", fail_in=("open",)),
            RecordingSink("y", fail_in=("close",)),
        )
        dispatch = _dispatcher(first, second)
        dispatch.open(_info())
        assert [d.message.split("'")[1] for d in dispatch.take_failures()] == ["x"]
        assert dispatch.take_failures() == []
        dispatch.close(_summary())
        assert [d.message.split("'")[1] for d in dispatch.take_failures()] == ["y"]
        assert dispatch.sink_errors == 2


class TestTelemetryFailuresNeverEscape:
    """A failure building or ruling a record is logged; the engine never sees it."""

    def test_a_rule_failure_in_emit_is_swallowed(self, caplog: pytest.LogCaptureFixture) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        with (
            patch("weevr.telemetry.dispatch.apply_record_rules", side_effect=RuntimeError("bug")),
            caplog.at_level(logging.DEBUG, logger="weevr.telemetry.dispatch"),
        ):
            dispatch.run_started(_info())
            _run_weave(dispatch)
            dispatch.run_completed(_summary())
        assert sink.records == []
        errors = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert len(errors) == 1

    def test_a_node_record_failure_leaves_the_rest(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        with patch.object(SinkDispatcher, "_identity", side_effect=RuntimeError("bug")):
            _run_weave(dispatch)
        # Node records failed to build; the action and step records still flowed.
        assert sink.events() == ["action_started", "action_completed", "step_planned"]

    def test_a_shape_problem_warns_once_per_kind(self, caplog: pytest.LogCaptureFixture) -> None:
        dispatch = _dispatcher(RecordingSink())
        bad = TelemetryRecord.create(EventName.RUN_STARTED, {"weevr.config.kind": "thread"})
        with caplog.at_level(logging.DEBUG, logger="weevr.telemetry.dispatch"):
            dispatch.emit(bad)
            dispatch.emit(bad)
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        # One per missing attribute (name and mode) on the first record; none for the repeat.
        assert len(warnings) == 2


class TestRecordsBelowEverySinkAreNotBuilt:
    def test_a_minimal_sink_costs_no_node_or_action_records(self) -> None:
        sink = RecordingSink(level="minimal")
        dispatch = _dispatcher(sink)
        with (
            patch.object(TelemetryRecord, "create", wraps=TelemetryRecord.create) as create,
            patch(
                "weevr.telemetry.dispatch.action_measurements", wraps=action_measurements
            ) as actions,
            patch.object(SinkDispatcher, "_identity", wraps=lambda entry: {}) as identity,
        ):
            _run_weave(dispatch, ("a", "b"))
            dispatch.diagnostics([diagnostic("E115", "none")])
        assert create.call_count == 1  # the warning's record only
        assert actions.call_count == 0
        assert identity.call_count == 0
        assert sink.events() == ["diagnostic"]

    def test_wants_follows_the_lowest_sink(self) -> None:
        dispatch = _dispatcher(RecordingSink(level="minimal"), RecordingSink(level="standard"))
        assert dispatch.wants(SeverityNumber.INFO)
        assert not dispatch.wants(SeverityNumber.DEBUG)


class TestSummaryWithSinkFailures:
    def test_failures_are_listed_and_counted(self) -> None:
        summary = _summary()
        failure = diagnostic("E120", "sink 'x' raised", node="w")
        updated = summary.with_sink_failures([failure], 1)
        assert updated.sink_errors == 1
        assert [(d.path, d.code) for d in updated.diagnostics] == [("w", "E120")]
        assert updated.diagnostic_counts.warning == 1
        assert updated.status == "success"


# ---------------------------------------------------------------------------
# Through Context.run (no Spark)
# ---------------------------------------------------------------------------


def _context(tmp_path: Path, *sinks: Any) -> Context:
    project_dir = write_project(tmp_path / "test.weevr")
    return Context(spark=MagicMock(spec=SparkSession), project=str(project_dir), sinks=list(sinks))


def _loaded() -> MagicMock:
    return MagicMock(
        config_type="thread",
        config_name="t",
        diagnostics=[],
        model=MagicMock(config_version="2.0"),
        document=MagicMock(telemetry=TelemetryConfig()),
    )


class TestContextSinks:
    def test_sinks_must_be_sinks(self, tmp_path: Path) -> None:
        with pytest.raises(TypeError, match="TelemetrySink"):
            _context(tmp_path, object())

    def test_sink_levels_are_checked(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="sink level"):
            _context(tmp_path, RecordingSink(level="loud"))

    def test_validate_run_streams_its_diagnostics(self, tmp_path: Path) -> None:
        sink = RecordingSink()
        ctx = _context(tmp_path, sink)
        result = ctx.run("threads/missing.thread", mode="validate")

        assert result.status == "failure"
        events = sink.events()
        assert events[0] == "run_started"
        assert events[-1] == "run_completed"
        assert set(events[1:-1]) == {"diagnostic"}
        (run,) = sink.opened
        assert (run.mode, run.config_kind, run.config_name) == ("validate", "thread", "missing")
        (summary,) = sink.closed
        assert (summary.mode, summary.status) == ("validate", "failure")
        assert summary.diagnostics
        assert all(validate_record(r) == [] for r in sink.records)

    def test_a_run_that_raises_still_closes(self, tmp_path: Path) -> None:
        sink = RecordingSink()
        ctx = _context(tmp_path, sink)
        with (
            patch.object(ctx, "_load", return_value=_loaded()),
            patch.object(ctx, "_run_execute", side_effect=RuntimeError("spark gone")),
            pytest.raises(RuntimeError),
        ):
            ctx.run("threads/t.thread")

        assert sink.events() == ["run_started", "diagnostic", "run_completed"]
        completed = sink.records[-1]
        assert completed.attributes["weevr.status"] == "failure"
        (summary,) = sink.closed
        assert summary.status == "failure"
        assert [d.code for d in summary.diagnostics] == ["E103"]

    @pytest.mark.parametrize("phase", ["open", "emit", "close"])
    def test_a_failing_sink_leaves_the_run_status(self, tmp_path: Path, phase: str) -> None:
        bad, good = RecordingSink("bad", fail_in=(phase,)), RecordingSink("good")
        ctx = _context(tmp_path, bad, good)
        with (
            patch.object(ctx, "_load", return_value=_loaded()),
            patch.object(ctx, "_run_execute", side_effect=ExecutionError("write failed")),
        ):
            result = ctx.run("threads/t.thread")

        assert result.status == "failure"
        assert result.run_summary is not None
        assert result.run_summary.sink_errors == 1
        assert [d.code for d in result.run_level_diagnostics] == ["E103", "E120"]
        assert [d.code for d in result.run_summary.diagnostics] == ["E103", "E120"]
        (closed,) = good.closed
        if phase == "close":
            # The failure in close happens after the summary was handed out.
            assert closed.sink_errors == 0
        else:
            assert closed.sink_errors == 1
            assert "E120" in [
                r.attributes["weevr.diagnostic.code"]
                for r in good.records
                if r.event_name is EventName.DIAGNOSTIC
            ]

    def test_no_run_opens_for_a_file_that_is_no_config(self, tmp_path: Path) -> None:
        sink = RecordingSink()
        ctx = _context(tmp_path, sink)
        (tmp_path / "test.weevr" / "notes.yaml").write_text("hello: 1\n", encoding="utf-8")
        ctx.run("notes.yaml", mode="validate")
        assert sink.opened == []
        assert sink.records == []

    def test_trace_ids_match_the_run(self, tmp_path: Path) -> None:
        sink = RecordingSink()
        ctx = _context(tmp_path, sink)
        ctx.run("threads/missing.thread", mode="validate")
        (run,) = sink.opened
        assert run.run_id == run.trace_id
        assert {r.trace_id for r in sink.records} == {run.trace_id}
        assert len(generate_trace_id()) == len(run.trace_id)


class _RunBroke(Exception):
    """The run's own failure, told apart from any telemetry failure."""


class TestTelemetryNeverChangesTheOutcome:
    def test_a_rule_failure_while_closing_keeps_the_runs_exception(self, tmp_path: Path) -> None:
        sink = RecordingSink()
        ctx = _context(tmp_path, sink)
        with (
            patch.object(ctx, "_load", return_value=_loaded()),
            patch.object(ctx, "_run_execute", side_effect=_RunBroke()),
            patch("weevr.telemetry.dispatch.apply_record_rules", side_effect=RuntimeError("bug")),
            pytest.raises(_RunBroke),
        ):
            ctx.run("threads/t.thread")
        (summary,) = sink.closed
        assert summary.status == "failure"

    def test_a_summary_failure_still_closes_with_the_runs_status(self, tmp_path: Path) -> None:
        sink = RecordingSink()
        ctx = _context(tmp_path, sink)
        with patch("weevr.telemetry.run_lifecycle.sink_summary", side_effect=RuntimeError("bug")):
            result = ctx.run("threads/missing.thread", mode="validate")
        assert result.status == "failure"
        (summary,) = sink.closed
        assert (summary.status, summary.mode, summary.config_name) == (
            "failure",
            "validate",
            "missing",
        )
        assert sink.events()[-1] == "run_completed"


# ---------------------------------------------------------------------------
# The run lifecycle, without a Context
# ---------------------------------------------------------------------------


def _result(**overrides: Any) -> RunResult:
    fields: dict[str, Any] = {
        "status": "success",
        "mode": ExecutionMode.VALIDATE,
        "config_type": "thread",
        "config_name": "t",
    }
    fields.update(overrides)
    return RunResult(**fields)


def _open(*sinks: RecordingSink, location: str = "t.thread") -> Any:
    return open_run(
        list(sinks),
        LocalSource(Path("/nowhere") / location),
        name=Path(location).stem,
        mode="validate",
        correlation_id="job-1",
        source_kind="local",
        project=None,
        redactor=Redactor(),
    )


class TestRunLifecycle:
    def test_open_opens_the_sinks_and_waits_for_the_config_to_start(self) -> None:
        sink = RecordingSink()
        run = _open(sink)
        assert run is not None
        assert sink.events() == []
        (info,) = sink.opened
        assert (info.config_kind, info.config_name, info.correlation_id) == ("thread", "t", "job-1")

    def test_a_run_awaits_its_sinks_until_they_join(self) -> None:
        run = _open(RecordingSink())
        assert run is not None
        assert run.dispatch.awaits_sinks
        run.dispatch.add_sinks([])
        assert not run.dispatch.awaits_sinks

    def test_run_started_is_emitted_once(self) -> None:
        sink = RecordingSink()
        run = _open(sink)
        run.dispatch.run_started(run.info)
        run.close(_result())
        assert sink.events() == ["run_started", "run_completed"]

    def test_close_starts_a_run_that_never_started(self) -> None:
        sink = RecordingSink()
        _open(sink).close(None, _RunBroke())
        assert sink.events()[0] == "run_started"

    def test_no_run_for_a_file_that_is_no_config(self) -> None:
        sink = RecordingSink()
        assert _open(sink, location="notes.txt") is None
        assert sink.opened == []

    def test_close_with_a_result(self) -> None:
        sink = RecordingSink()
        _open(sink).close(_result(diagnostics=[diagnostic("C315", "unused warp")]))
        assert sink.events() == ["run_started", "diagnostic", "run_completed"]
        (summary,) = sink.closed
        assert (summary.mode, summary.status) == ("validate", "success")

    def test_close_after_an_error(self) -> None:
        sink = RecordingSink()
        _open(sink).close(None, _RunBroke())
        (summary,) = sink.closed
        assert summary.status == "failure"
        assert [d.code for d in summary.diagnostics] == ["E103"]

    def test_sink_failures_land_on_a_treeless_result(self) -> None:
        result = _result()
        failure = diagnostic("E120", "sink 'x' raised", node="t")
        add_sink_failures(result, [failure], 1)
        assert list(result.run_level_diagnostics) == [failure]

    def test_a_sink_failing_in_close_lands_on_the_result(self) -> None:
        result = _result()
        _open(RecordingSink(fail_in=("close",))).close(result)
        assert [d.code for d in result.run_level_diagnostics] == ["E120"]


def _telemetry_import_graph() -> dict[str, set[str]]:
    """Every ``weevr.telemetry`` module's imports of its siblings, TYPE_CHECKING ones included."""
    root = Path(__file__).parents[3] / "packages"
    files = [
        *root.glob("weevr-core/src/weevr/telemetry/*.py"),
        *root.glob("weevr/src/weevr/telemetry/*.py"),
    ]
    graph: dict[str, set[str]] = {}
    for file in files:
        if file.stem == "__init__":
            continue
        name = f"weevr.telemetry.{file.stem}"
        tree = ast.parse(file.read_text(encoding="utf-8"))
        graph[name] = {
            node.module
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
            and node.module is not None
            and node.module.startswith("weevr.telemetry.")
        }
    return graph


def test_telemetry_modules_import_no_cycle() -> None:
    graph = _telemetry_import_graph()
    visiting: set[str] = set()
    done: set[str] = set()
    cycles: list[str] = []

    def visit(module: str, trail: tuple[str, ...]) -> None:
        if module in done:
            return
        if module in visiting:
            cycles.append(" -> ".join((*trail, module)))
            return
        visiting.add(module)
        for imported in sorted(graph.get(module, ())):
            visit(imported, (*trail, module))
        visiting.discard(module)
        done.add(module)

    for module in sorted(graph):
        visit(module, ())
    assert cycles == []


class TestTelemetrySetupNeverEscapes:
    def test_a_setup_failure_runs_without_sinks(self, tmp_path: Path) -> None:
        sink = RecordingSink()
        ctx = _context(tmp_path, sink)
        with patch.object(ctx, "_redactor", side_effect=RuntimeError("bug")):
            result = ctx.run("threads/missing.thread", mode="validate")
        assert result.status == "failure"
        assert sink.opened == []

    def test_a_bad_config_path_still_fails_the_run(self, tmp_path: Path) -> None:
        with_sinks = _context(tmp_path / "a", RecordingSink())
        without = _context(tmp_path / "b")
        for ctx in (with_sinks, without):
            with (
                patch.object(ctx, "_resolve_config_path", side_effect=_RunBroke()),
                pytest.raises(_RunBroke),
            ):
                ctx.run("threads/t.thread", mode="validate")


class TestSinkFailuresSurviveSummaryFailures:
    def test_e120_reaches_the_result_when_the_summary_update_fails(self) -> None:
        result = _result(mode=ExecutionMode.EXECUTE)
        result.run_summary = _summary(config_name="t", config_kind="thread")
        run = _open(RecordingSink(fail_in=("emit",)))
        with patch.object(RunSummary, "with_sink_failures", side_effect=RuntimeError("bug")):
            run.close(result)
        assert [d.code for d in result.run_level_diagnostics] == ["E120"]
        assert result.run_summary.sink_errors == 1

    def test_the_closing_summary_counts_the_sink(self) -> None:
        good = RecordingSink()
        run = _open(RecordingSink(fail_in=("emit",)), good)
        with patch.object(RunSummary, "with_sink_failures", side_effect=RuntimeError("bug")):
            run.close(_result())
        (summary,) = good.closed
        assert summary.sink_errors == 1

    def test_e120_reaches_the_result_when_streaming_fails(self) -> None:
        result = _result()
        run = _open(RecordingSink(fail_in=("emit",)))
        with patch("weevr.telemetry.run_lifecycle.sink_summary", side_effect=RuntimeError("bug")):
            run.close(result)
        assert [d.code for d in result.run_level_diagnostics] == ["E120"]


class TestDiagnosticsAreIsolated:
    def test_one_bad_diagnostic_does_not_drop_the_rest(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        bad, good = diagnostic("E103", "bad"), diagnostic("E114", "good")
        real = TelemetryRecord.from_diagnostic

        def build(diag: Any, **kwargs: Any) -> TelemetryRecord:
            if diag is bad:
                raise RuntimeError("bug")
            return real(diag, **kwargs)

        with patch.object(TelemetryRecord, "from_diagnostic", side_effect=build):
            dispatch.diagnostics([bad, good])
        assert [r.attributes["weevr.diagnostic.code"] for r in sink.records] == ["E114"]


class TestNodeEnded:
    def test_a_raised_node_carries_its_duration(self) -> None:
        sink = RecordingSink()
        dispatch = _dispatcher(sink)
        collector = SpanCollector(TRACE, dispatch=dispatch)
        builder = collector.start_span("weave:w")
        dispatch.node_started("weave", "w", builder.span_id, None)
        dispatch.node_ended(builder.finish())
        (completed,) = [r for r in sink.records if r.event_name is EventName.NODE_COMPLETED]
        assert completed.attributes["weevr.status"] == "success"
        assert [m["name"] for m in completed.attributes["weevr.measurements"]] == [
            "weevr.node.duration"
        ]
