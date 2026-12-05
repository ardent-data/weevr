"""The stdout sink: a short opening line, then one JSON line per record on standard output.

Each record is written as :func:`weevr.telemetry.serialize.to_json_line`
output and flushed, so a process reading the stream sees every record as the
run produces it.

Before the first record the sink writes one short plain-text line naming the
run. On a Fabric Spark Job Definition the driver-log redirector inserts a line
of its own about 1 KB into the job's first stdout chunk, which would split a
long first record in two; the short opening line takes that position instead.
It is not JSON, so a reader that parses JSON lines skips it.

A write that fails raises; the run's dispatcher keeps the failure from the
run and reports it as ``E120``.
"""

from __future__ import annotations

import sys
from typing import TextIO

from weevr.model.execution import LogLevel
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.serialize import to_json_line
from weevr.telemetry.sink import RunContextInfo, sink_threshold
from weevr.telemetry.summary import RunSummary


class StdoutSink:
    """Writes a short opening line, then each record as one JSON line, to standard output.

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
        """Write the short plain opening line and flush; a write failure raises."""
        self._write(f"weevr: run {run.run_id} started")

    def emit(self, record: TelemetryRecord) -> None:
        """Write the record as one JSON line and flush; a write failure raises."""
        self._write(to_json_line(record))

    def _write(self, line: str) -> None:
        """Write one line and flush it.

        Args:
            line: The line, without its newline.
        """
        stream = self._stream if self._stream is not None else sys.stdout
        stream.write(line + "\n")
        stream.flush()

    def close(self, summary: RunSummary) -> None:
        """Nothing to finish: every record was written as it arrived."""
