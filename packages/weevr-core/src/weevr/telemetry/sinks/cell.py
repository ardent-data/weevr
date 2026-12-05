"""The cell sink: a run's progression as short human lines in the notebook cell.

In a notebook, standard output is the cell's output, so the sink writes one
line per record there — never JSON. At ``minimal`` and ``standard`` it shows
the run, its nodes and its diagnostics; at ``verbose`` and ``debug`` also each
node's actions and steps. A thread's lines carry its place in the run
(``[3/22]``).

In a loom run each weave can have its own level (``weave_levels``): records
under a weave — its node, its threads, their actions, steps and diagnostics —
show at that weave's level, and every other record at the sink's.

Output is bounded per run: after ``max_lines`` lines (500 by default) further
records are counted, not shown, except ``run_completed``, which always shows
so the run's final status is never cut. When the run closes, a final line says
how many lines were left out; the durable sinks hold every record.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Callable, Mapping
from typing import Any, TextIO

from weevr.model.execution import LogLevel
from weevr.telemetry.record import EventName, TelemetryRecord
from weevr.telemetry.sink import SINK_LEVEL_SEVERITY, RunContextInfo, sink_threshold
from weevr.telemetry.summary import RunSummary

logger = logging.getLogger(__name__)

DEFAULT_MAX_LINES = 500
"""Lines the cell sink shows per run before it only counts them."""

_MAX_MESSAGE = 200
"""Characters of a message's first line a line shows."""

_DETAIL_EVENTS = frozenset(
    {
        EventName.ACTION_STARTED,
        EventName.ACTION_COMPLETED,
        EventName.STEP_PLANNED,
        EventName.STEP_STATS,
    }
)
"""Events shown only at ``verbose`` and ``debug``."""

_DETAIL_LEVELS = frozenset({LogLevel.VERBOSE, LogLevel.DEBUG})
"""Levels at which the detail events show."""


def _duration(ms: Any) -> str:
    """A duration in milliseconds as ``312ms``, ``1.2s`` or ``1m05s``."""
    value = float(ms)
    if value < 1000:
        return f"{value:.0f}ms"
    seconds = value / 1000
    if seconds < 60:
        return f"{seconds:.1f}s"
    minutes, rest = divmod(int(seconds), 60)
    return f"{minutes}m{rest:02d}s"


def _message(body: Any) -> str:
    """The first line of a record's body, cut to a short length."""
    text = str(body) if body is not None else ""
    first = text.splitlines()[0] if text else ""
    return first if len(first) <= _MAX_MESSAGE else first[: _MAX_MESSAGE - 3] + "..."


def _progress(attrs: Mapping[str, Any]) -> str:
    """A thread's place in the run as ``[3/22] ``; empty for other nodes."""
    ordinal = attrs.get("weevr.progress.ordinal")
    if ordinal is None:
        return ""
    total = attrs.get("weevr.progress.total")
    return f"[{ordinal}/{total}] " if total is not None else f"[{ordinal}] "


def _outcome(attrs: Mapping[str, Any]) -> str:
    """``success in 1.2s``: the status, and the duration when known."""
    status = attrs.get("weevr.status", "")
    duration = attrs.get("weevr.duration_ms")
    return f"{status} in {_duration(duration)}" if duration is not None else str(status)


def _run_started(record: TelemetryRecord) -> str:
    """``run_started``: the config and mode."""
    a = record.attributes
    kind, name, mode = a.get("weevr.config.kind"), a.get("weevr.config.name"), a.get("weevr.mode")
    return f"weevr: running {kind} '{name}' ({mode})"


def _run_completed(record: TelemetryRecord) -> str:
    """``run_completed``: the outcome and thread counts."""
    a = record.attributes
    counts = (
        f"{a.get('weevr.threads.succeeded', 0)} succeeded, "
        f"{a.get('weevr.threads.failed', 0)} failed, "
        f"{a.get('weevr.threads.skipped', 0)} skipped"
    )
    return (
        f"weevr: {a.get('weevr.config.kind')} '{a.get('weevr.config.name')}' "
        f"{_outcome(a)} ({counts})"
    )


def _node(record: TelemetryRecord) -> str:
    """A node's progress, kind and name."""
    a = record.attributes
    return f"{_progress(a)}{a.get('weevr.node.kind')} {a.get('weevr.node.name')}"


def _node_started(record: TelemetryRecord) -> str:
    """``node_started``."""
    return f"{_node(record)}: started"


def _node_completed(record: TelemetryRecord) -> str:
    """``node_completed``: outcome and, for a thread, its rows."""
    a = record.attributes
    parts = [_outcome(a)]
    if a.get("weevr.rows.read") is not None and a.get("weevr.node.kind") == "thread":
        parts.append(f"{a['weevr.rows.read']:,} read")
    if a.get("weevr.rows.written") is not None:
        parts.append(f"{a['weevr.rows.written']:,} written")
    if a.get("weevr.rows.quarantined"):
        parts.append(f"{a['weevr.rows.quarantined']:,} quarantined")
    return f"{_node(record)}: {', '.join(parts)}"


def _action_started(record: TelemetryRecord) -> str:
    """``action_started``, indented under its node."""
    return f"  {record.attributes.get('weevr.action.name')}: started"


def _action_completed(record: TelemetryRecord) -> str:
    """``action_completed``: the action's outcome."""
    a = record.attributes
    return f"  {a.get('weevr.action.name')}: {_outcome(a)}"


def _step(record: TelemetryRecord) -> str:
    """A step's index and type, indented under its node."""
    a = record.attributes
    return f"  step {a.get('weevr.step.index')} {a.get('weevr.step.type')}"


def _step_planned(record: TelemetryRecord) -> str:
    """``step_planned``: the step's label."""
    return f"{_step(record)} planned: {_message(record.attributes.get('weevr.step.label'))}"


def _step_stats(record: TelemetryRecord) -> str:
    """``step_stats``: rows in and out."""
    a = record.attributes
    counts = []
    if a.get("weevr.step.rows_in") is not None:
        counts.append(f"{a['weevr.step.rows_in']:,} in")
    if a.get("weevr.step.rows_out") is not None:
        counts.append(f"{a['weevr.step.rows_out']:,} out")
    return f"{_step(record)}: {', '.join(counts) or 'measured'}"


def _diagnostic(record: TelemetryRecord) -> str:
    """``diagnostic``: severity, code, node and message."""
    a = record.attributes
    path = a.get("weevr.node.path")
    where = f" {path}" if path else ""
    return (
        f"{record.severity_text} {a.get('weevr.diagnostic.code')}{where}: {_message(record.body)}"
    )


def _log(record: TelemetryRecord) -> str:
    """``log``: severity, logger and message."""
    source = record.attributes.get("weevr.log.logger")
    where = f" {source}" if source else ""
    return f"{record.severity_text}{where}: {_message(record.body)}"


_RENDERERS: Mapping[EventName, Callable[[TelemetryRecord], str]] = {
    EventName.RUN_STARTED: _run_started,
    EventName.RUN_COMPLETED: _run_completed,
    EventName.NODE_STARTED: _node_started,
    EventName.NODE_COMPLETED: _node_completed,
    EventName.ACTION_STARTED: _action_started,
    EventName.ACTION_COMPLETED: _action_completed,
    EventName.STEP_PLANNED: _step_planned,
    EventName.STEP_STATS: _step_stats,
    EventName.DIAGNOSTIC: _diagnostic,
    EventName.LOG: _log,
}


def render_line(record: TelemetryRecord) -> str:
    """One short human line for a record, as the cell sink shows it.

    Args:
        record: Any telemetry record.

    Returns:
        The line, without a trailing newline.
    """
    return _RENDERERS[record.event_name](record)


class CellSink:
    """Writes a run's progression to the notebook cell as short human lines.

    The bound counts lines actually written: after ``max_lines`` of them a
    run's further records are only counted, except ``run_completed``, which
    is exempt so the final status always shows, and a closing line reports
    how many were left out. The sink keeps per-run state and is not
    thread-safe: callers serialise ``emit`` (the engine's dispatcher does).

    Args:
        name: Names the sink in logs and in ``E120``.
        level: The sink's level; at ``verbose`` and ``debug`` it also shows
            actions and steps.
        max_lines: Lines shown per run before the rest are only counted.
        stream: Where lines go; standard output (read at each write) when
            omitted.
        weave_levels: In a loom run, the level of each weave whose level
            differs from ``level``, by weave name; records under the weave
            show at its level. Ignored in a weave or thread run.

    Raises:
        ValueError: If ``level`` or a weave's level is not one of the four
            levels.
    """

    def __init__(
        self,
        name: str = "cell",
        level: LogLevel | str = LogLevel.STANDARD,
        *,
        max_lines: int = DEFAULT_MAX_LINES,
        stream: TextIO | None = None,
        weave_levels: Mapping[str, LogLevel | str] | None = None,
    ) -> None:
        """Set the sink's name, levels, bound and stream."""
        sink_threshold(level)
        self._name = name
        self._level = LogLevel(level)
        self._weave_levels = {weave: LogLevel(lv) for weave, lv in (weave_levels or {}).items()}
        self._max_lines = max_lines
        self._stream = stream
        self._loom_run = False
        self._shown = 0
        self._left_out = 0

    @property
    def name(self) -> str:
        """Names the sink in logs and in ``E120``."""
        return self._name

    @property
    def level(self) -> str:
        """The sink's most verbose level, its own or a weave's: the records it is sent."""
        levels = [self._level, *self._weave_levels.values()]
        return min(levels, key=SINK_LEVEL_SEVERITY.__getitem__).value

    @property
    def weave_levels(self) -> dict[str, LogLevel]:
        """The level of each weave whose records show at a level of their own."""
        return dict(self._weave_levels)

    def open(self, run: RunContextInfo) -> None:
        """Start a run: the line bound counts from zero; weave levels apply to a loom."""
        self._loom_run = run.config_kind == "loom"
        self._shown = 0
        self._left_out = 0

    def _level_of(self, record: TelemetryRecord) -> LogLevel:
        """The level ``record`` shows at: its weave's in a loom run, else the sink's."""
        if not (self._loom_run and self._weave_levels):
            return self._level
        path = record.attributes.get("weevr.node.path")
        parts = path.split("/") if isinstance(path, str) else []
        weave = parts[1] if len(parts) > 1 else None
        return self._weave_levels.get(weave, self._level) if weave else self._level

    def emit(self, record: TelemetryRecord) -> None:
        """Show the record's line, unless its level hides it or the run is past the bound."""
        level = self._level_of(record)
        if record.severity_number < SINK_LEVEL_SEVERITY[level]:
            return
        if record.event_name in _DETAIL_EVENTS and level not in _DETAIL_LEVELS:
            return
        if self._shown >= self._max_lines and record.event_name is not EventName.RUN_COMPLETED:
            self._left_out += 1
            return
        try:
            self._write(render_line(record))
        except Exception:
            logger.debug("Cell sink could not show a %s record", record.event_name, exc_info=True)
            return
        self._shown += 1

    def close(self, summary: RunSummary) -> None:
        """End the run: say how many lines were left out, if any."""
        if not self._left_out:
            return
        noun = "line" if self._left_out == 1 else "lines"
        try:
            self._write(f"... {self._left_out} more {noun} in the durable sinks")
        except Exception:
            logger.debug("Cell sink could not write its closing line", exc_info=True)

    def _write(self, line: str) -> None:
        """Write one line and flush."""
        stream = self._stream if self._stream is not None else sys.stdout
        stream.write(line + "\n")
        stream.flush()
