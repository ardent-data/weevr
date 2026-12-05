"""The log4j sink: one JSON line per record in the Spark driver log, through the driver JVM."""

from __future__ import annotations

import io
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord
from weevr.telemetry.serialize import to_json_line
from weevr.telemetry.sink import RunContextInfo, TelemetrySink
from weevr.telemetry.sinks.log4j import LOGGER_NAME, Log4jSink, log4j_level, sink_fallback
from weevr.telemetry.summary import RunSummary

TRACE = "c" * 32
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


def _record(severity: SeverityNumber, body: str = "hello") -> TelemetryRecord:
    return TelemetryRecord.create(
        EventName.LOG,
        {"weevr.log.logger": "weevr.engine"},
        body=body,
        severity=severity,
        trace_id=TRACE,
        timestamp=AT,
    )


def _play(sink: Log4jSink, records: list[TelemetryRecord]) -> None:
    sink.open(_info())
    for record in records:
        sink.emit(record)
    sink.close(RunSummary(config_name="t", config_kind="thread", status="success"))


class _JvmLogger:
    """Stands in for a log4j ``Logger``: records each call by its level method."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.lookups = 0

    def __getattr__(self, method: str) -> Any:
        self.lookups += 1
        return lambda line: self.calls.append((method, line))


def _spark_with(logger: Any) -> Any:
    spark = MagicMock()
    spark._jvm.org.apache.logging.log4j.LogManager.getLogger.return_value = logger
    return spark


class TestLevels:
    @pytest.mark.parametrize(
        ("severity", "level"),
        [
            (SeverityNumber.TRACE, "TRACE"),
            (SeverityNumber.DEBUG, "DEBUG"),
            (SeverityNumber.INFO, "INFO"),
            (SeverityNumber.INFO + 3, "INFO"),
            (SeverityNumber.WARN, "WARN"),
            (SeverityNumber.ERROR, "ERROR"),
            (SeverityNumber.FATAL, "FATAL"),
            (24, "FATAL"),
        ],
    )
    def test_severity_maps_to_a_log4j_level(self, severity: int, level: str) -> None:
        assert log4j_level(severity) == level


class TestThroughTheJvm:
    def test_is_a_sink(self) -> None:
        assert isinstance(Log4jSink(_spark_with(_JvmLogger())), TelemetrySink)

    def test_name_and_level(self) -> None:
        sink = Log4jSink(_spark_with(_JvmLogger()))
        assert (sink.name, sink.level) == ("log4j", "standard")
        sink = Log4jSink(_spark_with(_JvmLogger()), name="driver", level="debug")
        assert (sink.name, sink.level) == ("driver", "debug")

    def test_level_is_checked(self) -> None:
        with pytest.raises(ValueError, match="sink level"):
            Log4jSink(_spark_with(_JvmLogger()), level="loud")

    def test_uses_the_weevr_logger(self) -> None:
        spark = _spark_with(_JvmLogger())
        Log4jSink(spark)
        spark._jvm.org.apache.logging.log4j.LogManager.getLogger.assert_called_once_with(
            LOGGER_NAME
        )
        assert LOGGER_NAME == "weevr"

    def test_each_record_is_one_json_line_at_its_level(self) -> None:
        logger = _JvmLogger()
        records = [_record(SeverityNumber.INFO), _record(SeverityNumber.WARN, "careful")]
        sink = Log4jSink(_spark_with(logger))
        _play(sink, records)
        assert logger.calls == [
            ("info", to_json_line(records[0])),
            ("warn", to_json_line(records[1])),
        ]
        assert not sink.falls_back

    def test_the_level_methods_are_looked_up_once(self) -> None:
        logger = _JvmLogger()
        sink = Log4jSink(_spark_with(logger))
        looked_up = logger.lookups
        _play(sink, [_record(SeverityNumber.INFO) for _ in range(5)])
        assert logger.lookups == looked_up
        assert len(logger.calls) == 5

    def test_a_logging_failure_raises_for_the_run_to_report(self) -> None:
        logger = MagicMock()
        logger.info.side_effect = RuntimeError("gateway gone")
        sink = Log4jSink(_spark_with(logger))
        sink.open(_info())
        with pytest.raises(RuntimeError):
            sink.emit(_record(SeverityNumber.INFO))


class TestFallback:
    def test_without_a_jvm_it_writes_to_stdout(self) -> None:
        out = io.StringIO()
        records = [_record(SeverityNumber.INFO)]
        sink = Log4jSink(MagicMock(spec=SparkSession), stream=out)
        _play(sink, records)
        assert sink.falls_back
        assert out.getvalue().splitlines() == [to_json_line(records[0])]

    def test_a_failing_logger_lookup_falls_back(self) -> None:
        spark = MagicMock()
        spark._jvm.org.apache.logging.log4j.LogManager.getLogger.side_effect = RuntimeError("x")
        assert Log4jSink(spark, stream=io.StringIO()).falls_back

    def test_fallback_is_reported_once_as_e121(self) -> None:
        found = sink_fallback(["log4j", "driver"])
        assert (found.code, found.severity) == ("E121", "warning")
        assert found.expected == ("log4j", "driver")


# ---------------------------------------------------------------------------
# A real driver JVM, captured by a local log4j appender
# ---------------------------------------------------------------------------


@pytest.fixture()
def captured(spark: SparkSession) -> Iterator[Any]:
    """Lines the ``weevr`` log4j logger writes, as ``<LEVEL> <logger> <message>``."""
    jvm: Any = spark._jvm
    log4j = jvm.org.apache.logging.log4j
    writer = jvm.java.io.StringWriter()
    layout = log4j.core.layout.PatternLayout.newBuilder().withPattern("%p %c %m%n").build()
    appender = log4j.core.appender.WriterAppender.createAppender(
        layout, None, writer, "weevr-test", False, True
    )
    appender.start()
    logger = log4j.LogManager.getLogger(LOGGER_NAME)
    previous = logger.getLevel()
    logger.addAppender(appender)
    logger.setLevel(log4j.Level.TRACE)
    try:
        yield writer
    finally:
        logger.removeAppender(appender)
        logger.setLevel(previous)
        appender.stop()


@pytest.mark.spark
class TestLocalJvm:
    def test_lines_reach_the_weevr_logger_at_their_levels(
        self, spark: SparkSession, captured: Any
    ) -> None:
        records = [
            _record(SeverityNumber.INFO),
            _record(SeverityNumber.WARN, "careful"),
            _record(SeverityNumber.DEBUG, "x" * 6000),
        ]
        sink = Log4jSink(spark)
        _play(sink, records)
        assert not sink.falls_back
        lines = str(captured.toString()).splitlines()
        assert lines == [
            f"INFO weevr {to_json_line(records[0])}",
            f"WARN weevr {to_json_line(records[1])}",
            f"DEBUG weevr {to_json_line(records[2])}",
        ]
