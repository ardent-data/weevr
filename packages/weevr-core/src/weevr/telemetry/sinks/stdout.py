"""The stdout sink: one JSON line per record on standard output.

Each record is written as :func:`weevr.telemetry.serialize.to_json_line`
output and flushed, so a process reading the stream sees every record as the
run produces it.
"""

from __future__ import annotations

import logging
import sys
from typing import TextIO

from weevr.model.execution import LogLevel
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.serialize import to_json_line
from weevr.telemetry.sink import RunContextInfo, sink_threshold
from weevr.telemetry.summary import RunSummary

logger = logging.getLogger(__name__)


class StdoutSink:
    """Writes each record as one JSON line to standard output.

    Args:
        name: Names the sink in logs and in ``E120``.
        level: The sink's level.
        stream: Where lines go; standard output (read at each write) when
            omitted.

    Raises:
        ValueError: If ``level`` is not one of the four levels.
    """

    def __init__(
        self,
        name: str = "stdout",
        level: LogLevel | str = LogLevel.STANDARD,
        *,
        stream: TextIO | None = None,
    ) -> None:
        """Set the sink's name, level and stream."""
        sink_threshold(level)
        self._name = name
        self._level = LogLevel(level)
        self._stream = stream

    @property
    def name(self) -> str:
        """Names the sink in logs and in ``E120``."""
        return self._name

    @property
    def level(self) -> str:
        """The sink's level."""
        return self._level.value

    def open(self, run: RunContextInfo) -> None:
        """Nothing to prepare: lines are written as records arrive."""

    def emit(self, record: TelemetryRecord) -> None:
        """Write the record as one JSON line and flush; a write failure is swallowed."""
        stream = self._stream if self._stream is not None else sys.stdout
        try:
            stream.write(to_json_line(record) + "\n")
            stream.flush()
        except Exception:
            logger.debug(
                "Stdout sink could not write a %s record", record.event_name, exc_info=True
            )

    def close(self, summary: RunSummary) -> None:
        """Nothing to finish: every record was written as it arrived."""
