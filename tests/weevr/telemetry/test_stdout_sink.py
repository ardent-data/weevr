"""The stdout sink: one JSON line per record on standard output."""

from __future__ import annotations

import io
from datetime import UTC, datetime

import pytest

from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord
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

    def test_one_json_line_per_record(self) -> None:
        out = io.StringIO()
        _play(StdoutSink(stream=out))
        lines = out.getvalue().splitlines()
        assert lines == [to_json_line(r) for r in _records()]
        assert [from_json_line(line) for line in lines] == _records()

    def test_writes_to_stdout_by_default(self, capsys: pytest.CaptureFixture) -> None:
        _play(StdoutSink())
        assert capsys.readouterr().out.splitlines() == [to_json_line(r) for r in _records()]

    def test_name_and_level(self) -> None:
        assert (StdoutSink().name, StdoutSink().level) == ("stdout", "standard")
        sink = StdoutSink(name="json", level="debug")
        assert (sink.name, sink.level) == ("json", "debug")

    def test_level_is_checked(self) -> None:
        with pytest.raises(ValueError, match="sink level"):
            StdoutSink(level="loud")

    def test_emit_never_raises(self) -> None:
        class Broken(io.StringIO):
            def write(self, s: str) -> int:
                raise OSError("closed")

        _play(StdoutSink(stream=Broken()))
