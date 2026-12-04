"""The stdout sink: one JSON line per record on standard output."""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime

import pytest

from weevr.telemetry.dispatch import SinkDispatcher
from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord
from weevr.telemetry.redaction import Redactor
from weevr.telemetry.serialize import from_json_line, to_json_line
from weevr.telemetry.sink import RunContextInfo, TelemetrySink
from weevr.telemetry.sinks import StdoutSink
from weevr.telemetry.summary import RunSummary

TRACE = "b" * 32
AT = datetime(2026, 1, 1, tzinfo=UTC)


def _info() -> RunContextInfo:
    return RunContextInfo.model_validate(
        {
            "run_id": TRACE,
            "trace_id": TRACE,
            "mode": "execute",
            "config_kind": "thread",
            "config_name": "t",
            "started_at": "2026-01-01T00:00:00Z",
        }
    )


def _records() -> list[TelemetryRecord]:
    return [
        TelemetryRecord.create(
            EventName.RUN_STARTED,
            {"weevr.config.kind": "thread", "weevr.config.name": "t", "weevr.mode": "execute"},
            trace_id=TRACE,
            timestamp=AT,
        ),
        TelemetryRecord.create(
            EventName.LOG,
            {"weevr.log.logger": "weevr.engine"},
            body="hello",
            severity=SeverityNumber.WARN,
            trace_id=TRACE,
            timestamp=AT,
        ),
    ]


def _play(sink: StdoutSink) -> None:
    sink.open(_info())
    for record in _records():
        sink.emit(record)
    sink.close(RunSummary(config_name="t", config_kind="thread", status="success"))


class TestStdoutSink:
    def test_is_a_sink(self) -> None:
        assert isinstance(StdoutSink(), TelemetrySink)

    def test_one_json_line_per_record_after_the_opening_line(self) -> None:
        out = io.StringIO()
        _play(StdoutSink(stream=out))
        lines = out.getvalue().splitlines()
        assert lines[1:] == [to_json_line(r) for r in _records()]
        assert [from_json_line(line) for line in lines[1:]] == _records()

    def test_open_writes_one_short_plain_line_first(self) -> None:
        """Fabric's driver-log redirector splits a long first line; the first line stays short."""
        out = io.StringIO()
        sink = StdoutSink(stream=out)
        sink.open(_info())
        (line,) = out.getvalue().splitlines()
        assert len(line.encode()) < 200
        assert not line.startswith("{")
        assert TRACE in line
        with pytest.raises(json.JSONDecodeError):
            json.loads(line)

    def test_writes_to_stdout_by_default(self, capsys: pytest.CaptureFixture) -> None:
        _play(StdoutSink())
        lines = capsys.readouterr().out.splitlines()
        assert lines[1:] == [to_json_line(r) for r in _records()]

    def test_name_and_level(self) -> None:
        assert (StdoutSink().name, StdoutSink().level) == ("stdout", "standard")
        sink = StdoutSink(name="json", level="debug")
        assert (sink.name, sink.level) == ("json", "debug")

    def test_level_is_checked(self) -> None:
        with pytest.raises(ValueError, match="sink level"):
            StdoutSink(level="loud")

    @pytest.mark.parametrize("phase", ["open", "emit"])
    def test_a_write_failure_raises(self, phase: str) -> None:
        """The dispatcher isolates the failure and reports it as E120."""
        sink = StdoutSink(stream=_Broken())
        with pytest.raises(OSError, match="closed"):
            _call(sink, phase)

    def test_a_dead_stream_is_reported_as_e120(self) -> None:
        dispatch = SinkDispatcher(
            [StdoutSink(stream=_Broken())], redactor=Redactor(), trace_id=TRACE
        )
        dispatch.open(_info())
        dispatch.run_started(_info())
        assert dispatch.sink_errors == 1
        (failure,) = dispatch.take_failures()
        assert (failure.code, failure.expected) == ("E120", ("OSError",))


class _Broken(io.StringIO):
    """A stream whose writes fail, like a closed standard output."""

    def write(self, s: str) -> int:
        raise OSError("closed")


def _call(sink: StdoutSink, phase: str) -> None:
    """Call the sink's ``phase`` (``open`` or ``emit``)."""
    if phase == "open":
        sink.open(_info())
    else:
        sink.emit(_records()[0])
