"""The log4j sink: one JSON line per record in the Spark driver log.

In a Fabric notebook, Python's standard output and ``logging`` reach only the
cell; the driver log (``sparkdriver.log``, and whatever the Environment's
Diagnostic Emitter routes on to Log Analytics, Event Hubs or Storage) is
written by log4j in the driver JVM. :class:`Log4jSink` writes each record, as
:func:`weevr.telemetry.serialize.to_json_line` output, to the log4j logger
``weevr`` through ``spark._jvm``, at the log4j level of its severity
(:func:`log4j_level`).

weevr never sets a log4j level. The driver's root logger is at INFO on
Fabric, so INFO, WARN and ERROR lines are written; a sink at ``verbose`` or
``debug`` also needs the driver's log4j level for ``weevr`` lowered (in the
Environment's Spark properties) for its DEBUG and TRACE lines to appear.

A session with no driver JVM (Spark Connect) has no log4j to reach: the sink
writes the same lines to standard output instead, and the engine reports it
once per run as ``E121`` (:func:`sink_fallback`).
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, TextIO

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.model.execution import LogLevel
from weevr.telemetry.record import SeverityNumber, TelemetryRecord
from weevr.telemetry.serialize import to_json_line
from weevr.telemetry.sink import RunContextInfo, sink_threshold
from weevr.telemetry.sinks.stdout import StdoutSink
from weevr.telemetry.summary import RunSummary

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

LOGGER_NAME = "weevr"
"""The log4j logger the sink writes to."""

_LEVELS: tuple[tuple[SeverityNumber, str], ...] = (
    (SeverityNumber.FATAL, "FATAL"),
    (SeverityNumber.ERROR, "ERROR"),
    (SeverityNumber.WARN, "WARN"),
    (SeverityNumber.INFO, "INFO"),
    (SeverityNumber.DEBUG, "DEBUG"),
)
"""The lowest severity of each log4j level above TRACE, highest first."""

_LEVEL_NAMES: tuple[str, ...] = ("TRACE", *(level for _, level in _LEVELS))
"""Every log4j level a record can map to."""


def log4j_level(severity: SeverityNumber | int) -> str:
    """The log4j level of an OTel severity number.

    Each OTel range of four maps to the log4j level of the same name:
    TRACE, DEBUG, INFO, WARN, ERROR and FATAL.
    """
    for floor, level in _LEVELS:
        if severity >= floor:
            return level
    return "TRACE"


def driver_logger(spark: SparkSession, name: str = LOGGER_NAME) -> Any | None:
    """The driver JVM's log4j logger ``name``; ``None`` when the session has no driver JVM.

    Never raises: a session without ``_jvm`` (Spark Connect), or a lookup
    that fails, gives ``None``.
    """
    try:
        return spark._jvm.org.apache.logging.log4j.LogManager.getLogger(name)  # type: ignore[attr-defined]
    except Exception:
        logger.debug("No driver JVM log4j logger %r", name, exc_info=True)
        return None


def sink_fallback(names: Sequence[str]) -> Diagnostic:
    """``E121``: log4j sinks that write to standard output, for want of a driver JVM.

    Args:
        names: The sinks that fell back.
    """
    listed = ", ".join(repr(name) for name in names)
    return diagnostic(
        "E121",
        f"Telemetry sinks {listed} found no driver JVM and write to standard output instead",
        expected=list(names),
        hint="Use a classic Spark session for the driver log, or declare a stdout sink.",
        origin=__name__,
    )


class Log4jSink:
    """Writes each record as one JSON line to the driver's ``weevr`` log4j logger.

    Args:
        spark: The run's Spark session; its driver JVM holds the logger.
        name: Names the sink in logs and in ``E120``.
        level: The sink's level.
        stream: Where lines go when the session has no driver JVM; standard
            output when omitted.

    Raises:
        ValueError: If ``level`` is not one of the four levels.
    """

    def __init__(
        self,
        spark: SparkSession,
        name: str = "log4j",
        level: LogLevel | str = LogLevel.STANDARD,
        *,
        stream: TextIO | None = None,
    ) -> None:
        """Find the driver's logger; without one, write to standard output."""
        sink_threshold(level)
        self._name = name
        self._level = LogLevel(level)
        jvm_logger = driver_logger(spark)
        # Each level's logging method, looked up once rather than per record.
        self._log: dict[str, Callable[[str], Any]] = (
            {}
            if jvm_logger is None
            else {level: getattr(jvm_logger, level.lower()) for level in _LEVEL_NAMES}
        )
        self._fallback = (
            StdoutSink(name=name, level=level, stream=stream) if jvm_logger is None else None
        )

    @property
    def name(self) -> str:
        """Names the sink in logs and in ``E120``."""
        return self._name

    @property
    def level(self) -> str:
        """The sink's level."""
        return self._level.value

    @property
    def falls_back(self) -> bool:
        """Whether the sink writes to standard output, the session having no driver JVM."""
        return self._fallback is not None

    def open(self, run: RunContextInfo) -> None:
        """Nothing to prepare: lines are written as records arrive."""

    def emit(self, record: TelemetryRecord) -> None:
        """Write the record as one JSON line at its log4j level.

        Raises:
            Exception: The driver JVM failed to log it; the engine reports
                it as ``E120``.
        """
        if self._fallback is not None:
            self._fallback.emit(record)
            return
        self._log[log4j_level(record.severity_number)](to_json_line(record))

    def close(self, summary: RunSummary) -> None:
        """Nothing to finish: every record was written as it arrived."""
