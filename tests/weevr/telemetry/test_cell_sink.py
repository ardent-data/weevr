"""The cell sink: concise human lines in the notebook cell, never JSON, bounded per run."""

from __future__ import annotations

import io
import json
from typing import Any

import pytest

from weevr.diagnostics import diagnostic
from weevr.model.execution import LogLevel
from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord
from weevr.telemetry.sink import RunContextInfo, TelemetrySink
from weevr.telemetry.sinks import CellSink
from weevr.telemetry.sinks.cell import render_line
from weevr.telemetry.summary import RunSummary

TRACE = "a" * 32


def _info(kind: str = "loom") -> RunContextInfo:
    return RunContextInfo.model_validate(
        {
            "run_id": TRACE,
            "trace_id": TRACE,
            "mode": "execute",
            "config_kind": kind,
            "config_name": "daily",
            "started_at": "2026-01-01T00:00:00Z",
        }
    )


def _summary() -> RunSummary:
    return RunSummary.model_validate(
        {"config_name": "daily", "config_kind": "loom", "status": "success"}
    )


def _record(event: EventName, severity: SeverityNumber = SeverityNumber.INFO, **attrs: Any):
    return TelemetryRecord.create(event, attrs, severity=severity, trace_id=TRACE)


def _node(event: EventName, kind: str, name: str, path: str, **attrs: Any) -> TelemetryRecord:
    return _record(
        event,
        **{"weevr.node.kind": kind, "weevr.node.name": name, "weevr.node.path": path},
        **attrs,
    )


def _run_records() -> list[TelemetryRecord]:
    """One loom run with a weave, a thread, an action, a step and a warning."""
    warning = TelemetryRecord.from_diagnostic(
        diagnostic("E119", "Rows written unknown", node="daily/sales/orders"), trace_id=TRACE
    )
    return [
        _record(
            EventName.RUN_STARTED,
            **{"weevr.config.kind": "loom", "weevr.config.name": "daily", "weevr.mode": "execute"},
        ),
        _node(EventName.NODE_STARTED, "loom", "daily", "daily"),
        _node(EventName.NODE_STARTED, "weave", "sales", "daily/sales"),
        _node(
            EventName.NODE_STARTED,
            "thread",
            "orders",
            "daily/sales/orders",
            **{"weevr.progress.ordinal": 3, "weevr.progress.total": 22},
        ),
        _record(
            EventName.ACTION_STARTED,
            **{
                "weevr.node.path": "daily/sales/orders",
                "weevr.action.kind": "read",
                "weevr.action.name": "read:orders_src",
            },
        ),
        _record(
            EventName.ACTION_COMPLETED,
            **{
                "weevr.node.path": "daily/sales/orders",
                "weevr.action.kind": "read",
                "weevr.action.name": "read:orders_src",
                "weevr.status": "success",
                "weevr.duration_ms": 312.0,
                "weevr.measurements": [],
            },
        ),
        _record(
            EventName.STEP_STATS,
            **{
                "weevr.node.path": "daily/sales/orders",
                "weevr.step.index": 2,
                "weevr.step.type": "filter",
                "weevr.step.scope": "main",
                "weevr.step.rows_in": 1200,
                "weevr.step.rows_out": 1000,
            },
        ),
        warning,
        _node(
            EventName.NODE_COMPLETED,
            "thread",
            "orders",
            "daily/sales/orders",
            **{
                "weevr.status": "success",
                "weevr.duration_ms": 1234.0,
                "weevr.rows.read": 1200,
                "weevr.rows.written": 1000,
                "weevr.rows.quarantined": 0,
                "weevr.measurements": [],
                "weevr.progress.ordinal": 3,
                "weevr.progress.total": 22,
            },
        ),
        _node(
            EventName.NODE_COMPLETED,
            "weave",
            "sales",
            "daily/sales",
            **{"weevr.status": "success", "weevr.duration_ms": 65400.0, "weevr.measurements": []},
        ),
        _record(
            EventName.RUN_COMPLETED,
            **{
                "weevr.config.kind": "loom",
                "weevr.config.name": "daily",
                "weevr.mode": "execute",
                "weevr.status": "success",
                "weevr.duration_ms": 45600.0,
                "weevr.threads.succeeded": 20,
                "weevr.threads.failed": 1,
                "weevr.threads.skipped": 1,
            },
        ),
    ]


def _play(sink: CellSink, records: list[TelemetryRecord]) -> None:
    sink.open(_info())
    for record in records:
        sink.emit(record)
    sink.close(_summary())


# The one place the text is the contract: the cell format.
GOLDEN_STANDARD = [
    "weevr: running loom 'daily' (execute)",
    "loom daily: started",
    "weave sales: started",
    "[3/22] thread orders: started",
    "WARN E119 daily/sales/orders: Rows written unknown",
    "[3/22] thread orders: success in 1.2s, 1,200 read, 1,000 written",
    "weave sales: success in 1m05s",
    "weevr: loom 'daily' success in 45.6s (20 succeeded, 1 failed, 1 skipped)",
]


class TestFormat:
    def test_is_a_sink(self) -> None:
        assert isinstance(CellSink(), TelemetrySink)

    def test_standard_lines(self) -> None:
        out = io.StringIO()
        _play(CellSink(stream=out), _run_records())
        assert out.getvalue().splitlines() == GOLDEN_STANDARD

    def test_verbose_adds_actions_and_steps(self) -> None:
        out = io.StringIO()
        _play(CellSink(level="verbose", stream=out), _run_records())
        lines = out.getvalue().splitlines()
        assert "  read:orders_src: started" in lines
        assert "  read:orders_src: success in 312ms" in lines
        assert "  step 2 filter: 1,200 in, 1,000 out" in lines
        assert len(lines) == len(GOLDEN_STANDARD) + 3

    def test_never_json(self) -> None:
        out = io.StringIO()
        _play(CellSink(level="debug", stream=out), _run_records())
        for line in out.getvalue().splitlines():
            with pytest.raises(json.JSONDecodeError):
                json.loads(line)

    def test_progress_without_total(self) -> None:
        record = _node(
            EventName.NODE_STARTED, "thread", "t", "w/t", **{"weevr.progress.ordinal": 4}
        )
        assert render_line(record) == "[4] thread t: started"

    def test_a_long_message_is_cut_to_its_first_line(self) -> None:
        record = TelemetryRecord.from_diagnostic(
            diagnostic("E119", "first line\nsecond line " + "x" * 500), trace_id=TRACE
        )
        line = render_line(record)
        assert "\n" not in line
        assert line.endswith("first line")

    def test_failed_node_shows_its_status(self) -> None:
        record = _node(
            EventName.NODE_COMPLETED,
            "thread",
            "t",
            "w/t",
            **{"weevr.status": "failure", "weevr.duration_ms": 5.0, "weevr.measurements": []},
        )
        assert render_line(record) == "thread t: failure in 5ms"

    def test_default_stream_is_stdout_at_emit_time(self, capsys: pytest.CaptureFixture) -> None:
        sink = CellSink()
        _play(sink, _run_records()[:1])
        assert capsys.readouterr().out.splitlines() == GOLDEN_STANDARD[:1]


class TestBound:
    def _threads(self, count: int) -> list[TelemetryRecord]:
        return [_node(EventName.NODE_STARTED, "thread", f"t{i}", f"w/t{i}") for i in range(count)]

    def test_lines_are_bounded_per_run_with_a_final_count(self) -> None:
        out = io.StringIO()
        _play(CellSink(stream=out, max_lines=5), self._threads(12))
        lines = out.getvalue().splitlines()
        assert len(lines) == 6
        assert lines[:5] == [f"thread t{i}: started" for i in range(5)]
        assert lines[-1] == "... 7 more lines in the durable sinks"

    def test_run_completed_shows_past_the_bound(self) -> None:
        out = io.StringIO()
        records = [*self._threads(8), _run_records()[-1]]
        _play(CellSink(stream=out, max_lines=5), records)
        lines = out.getvalue().splitlines()
        assert lines[-2] == GOLDEN_STANDARD[-1]
        assert lines[-1] == "... 3 more lines in the durable sinks"

    def test_no_count_line_under_the_bound(self) -> None:
        out = io.StringIO()
        _play(CellSink(stream=out, max_lines=5), self._threads(5))
        assert len(out.getvalue().splitlines()) == 5

    def test_the_bound_resets_each_run(self) -> None:
        out = io.StringIO()
        sink = CellSink(stream=out, max_lines=2)
        _play(sink, self._threads(3))
        _play(sink, self._threads(1))
        assert out.getvalue().splitlines()[-1] == "thread t0: started"

    def test_default_bound_is_500(self) -> None:
        out = io.StringIO()
        _play(CellSink(stream=out), self._threads(501))
        lines = out.getvalue().splitlines()
        assert len(lines) == 501
        assert lines[-1] == "... 1 more line in the durable sinks"


class TestWeaveLevels:
    """A loom run shows each weave's records at that weave's own console level."""

    def _weave(self, weave: str) -> list[TelemetryRecord]:
        path = f"daily/{weave}/t"
        return [
            _node(EventName.NODE_STARTED, "weave", weave, f"daily/{weave}"),
            _node(EventName.NODE_STARTED, "thread", "t", path),
            _record(
                EventName.ACTION_STARTED,
                **{
                    "weevr.node.path": path,
                    "weevr.action.kind": "read",
                    "weevr.action.name": f"read:{weave}",
                },
            ),
            TelemetryRecord.from_diagnostic(
                diagnostic("E119", "Rows written unknown", node=path), trace_id=TRACE
            ),
        ]

    def _lines(self, kind: str = "loom", **options: Any) -> list[str]:
        out = io.StringIO()
        sink = CellSink(stream=out, **options)
        sink.open(_info(kind))
        for record in [*self._weave("w1"), *self._weave("w2")]:
            sink.emit(record)
        sink.close(_summary())
        return out.getvalue().splitlines()

    def test_a_more_verbose_weave_shows_its_detail_only(self) -> None:
        lines = self._lines(weave_levels={"w1": LogLevel.DEBUG})
        assert "  read:w1: started" in lines
        assert "  read:w2: started" not in lines
        assert "weave w2: started" in lines

    def test_a_quieter_weave_shows_only_its_warnings(self) -> None:
        lines = self._lines(weave_levels={"w1": LogLevel.MINIMAL})
        assert "weave w1: started" not in lines
        assert "thread t: started" in lines  # w2's thread
        assert "WARN E119 daily/w1/t: Rows written unknown" in lines
        assert "weave w2: started" in lines

    def test_no_weave_levels_is_the_run_level(self) -> None:
        assert CellSink(level="verbose").level == "verbose"
        assert "  read:w2: started" in self._lines(level="verbose")

    def test_the_sink_level_is_its_most_verbose(self) -> None:
        sink = CellSink(level="standard", weave_levels={"w1": LogLevel.DEBUG})
        assert sink.level == "debug"

    def test_run_records_keep_the_run_level(self) -> None:
        out = io.StringIO()
        _play(CellSink(stream=out, weave_levels={"w1": LogLevel.MINIMAL}), _run_records()[:1])
        assert out.getvalue().splitlines() == GOLDEN_STANDARD[:1]

    def test_weave_levels_apply_only_to_a_loom_run(self) -> None:
        lines = self._lines(kind="weave", weave_levels={"w1": LogLevel.MINIMAL})
        assert "weave w1: started" in lines


class TestRobustness:
    def test_level_is_checked(self) -> None:
        with pytest.raises(ValueError, match="sink level"):
            CellSink(level="loud")

    def test_name_and_level(self) -> None:
        sink = CellSink(name="notebook", level="minimal")
        assert (sink.name, sink.level) == ("notebook", "minimal")

    def test_emit_never_raises(self) -> None:
        class Broken(io.StringIO):
            def write(self, s: str) -> int:
                raise OSError("closed")

        sink = CellSink(stream=Broken())
        _play(sink, _run_records())

    def test_a_failed_write_is_not_counted_as_shown(self) -> None:
        class FailsOnce(io.StringIO):
            failed = False

            def write(self, s: str) -> int:
                if not self.failed:
                    self.failed = True
                    raise OSError("busy")
                return super().write(s)

        out = FailsOnce()
        sink = CellSink(stream=out, max_lines=1)
        records = [_node(EventName.NODE_STARTED, "thread", f"t{i}", f"w/t{i}") for i in range(3)]
        _play(sink, records)
        assert out.getvalue().splitlines() == [
            "thread t1: started",
            "... 1 more line in the durable sinks",
        ]
