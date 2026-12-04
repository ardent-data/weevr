"""Sink dispatch: one run's records, built and delivered to its telemetry sinks.

A :class:`SinkDispatcher` serves one run. ``Context.run`` creates it when the
Context has sinks, opens it, and closes it in a ``finally``. The engine
reports what happens through it:

- the span collector reports every action span it starts and finishes
  (``action_started``/``action_completed``) — a collector built with
  ``dispatch=`` is the dispatcher's only carrier into the engine;
- the thread, weave and loom runners report their nodes
  (``node_started``/``node_completed``), a thread's planned steps
  (``step_planned``) and, with the node, its step statistics
  (``step_stats``) and diagnostics (``diagnostic``).

Every record passes the attribute rule
(:func:`weevr.telemetry.attributes.apply_record_rules`) before any sink sees
it, and is checked against its event's shape
(:func:`weevr.telemetry.record.validate_record`). Delivery is synchronous and
serialized by one lock, so records of parallel threads interleave but each
thread's records keep their order. A sink that raises is logged at ERROR
once, counted and kept; the run never sees the error.

Telemetry never changes a run's outcome: a failure building, ruling or
checking a record is caught at each entry point, logged at ERROR once per
entry point (then at DEBUG), and the run goes on. Records no sink's level
admits are not built at all (:meth:`SinkDispatcher.wants`).

A scope whose ``telemetry.spans`` is off still reports its nodes and actions:
it runs on a collector of its own whose spans no tree keeps.
"""

from __future__ import annotations

import functools
import logging
import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Concatenate, Literal, Protocol

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors import failure_reason
from weevr.telemetry.attributes import apply_record_rules
from weevr.telemetry.measurement import Measurement
from weevr.telemetry.provenance import registry_tier_attributes
from weevr.telemetry.record import (
    EventName,
    SeverityNumber,
    TelemetryRecord,
    diagnostic_severity,
    validate_record,
)
from weevr.telemetry.sink import RunContextInfo, TelemetrySink, sink_threshold
from weevr.telemetry.span import ExecutionSpan, SpanStatus
from weevr.telemetry.summary import RunSummary
from weevr.telemetry.tree import (
    LoomNode,
    ParamOrigin,
    StepRecord,
    ThreadNode,
    WeaveNode,
    action_measurements,
    node_measurements,
)

if TYPE_CHECKING:
    from weevr.config.document import ResolvedDocument
    from weevr.telemetry.redaction import Redactor

logger = logging.getLogger(__name__)

type NodeKind = Literal["loom", "weave", "thread"]
type _Node = LoomNode | WeaveNode | ThreadNode

_NODE_CLASSES: Mapping[str, type[_Node]] = {
    "loom": LoomNode,
    "weave": WeaveNode,
    "thread": ThreadNode,
}


class StartedSpan(Protocol):
    """What the dispatcher reads of a span that just started (a collector's span builder)."""

    @property
    def span_id(self) -> str:
        """The span's id."""
        ...

    @property
    def parent_span_id(self) -> str | None:
        """The parent span's id; ``None`` for a root span."""
        ...

    @property
    def name(self) -> str:
        """The span's name."""
        ...


@dataclass(frozen=True)
class _NodeEntry:
    """What the dispatcher knows of a node whose span has started."""

    kind: NodeKind
    name: str
    path: str
    ordinal: int | None
    document: ResolvedDocument | None


def _json_measurements(measurements: Iterable[Measurement]) -> list[dict[str, Any]]:
    """Measurements as the JSON objects ``weevr.measurements`` carries."""
    return [m.model_dump(mode="json") for m in measurements]


def _span_status(span: ExecutionSpan) -> str:
    """A finished span's outcome: ``failure`` for ERROR, else ``success``."""
    return "failure" if span.status is SpanStatus.ERROR else "success"


def _guarded[**P](
    method: Callable[Concatenate[SinkDispatcher, P], None],
) -> Callable[Concatenate[SinkDispatcher, P], None]:
    """Make a dispatcher entry point swallow its own failures, so a run never sees them."""

    @functools.wraps(method)
    def guarded(self: SinkDispatcher, *args: P.args, **kwargs: P.kwargs) -> None:
        """Run the entry point; a failure is logged, never raised."""
        try:
            method(self, *args, **kwargs)
        except Exception as exc:
            self._telemetry_failed(method.__name__, exc)

    return guarded


class SinkDispatcher:
    """Builds one run's records and delivers each to every sink whose level admits it.

    Args:
        sinks: The run's sinks, in delivery order.
        redactor: The run's redactor, applied to every record.
        trace_id: The run's trace id, carried by every record.
    """

    def __init__(
        self, sinks: Sequence[TelemetrySink], *, redactor: Redactor, trace_id: str
    ) -> None:
        """Bind the sinks and their thresholds to one run."""
        self._sinks = [(sink, sink_threshold(sink.level)) for sink in sinks]
        self._floor = min((t for _, t in self._sinks), default=SeverityNumber.FATAL)
        self._redactor = redactor
        self._trace_id = trace_id
        self._lock = threading.RLock()
        # By sink position: the sink's name and the class of its first error.
        self._failures: dict[int, tuple[str, str]] = {}
        self._reported: set[int] = set()
        self._nodes: dict[str, _NodeEntry] = {}
        self._action_owner: dict[str, str] = {}
        self._started_threads = 0
        self._progress_total: int | None = None
        self._document: ResolvedDocument | None = None
        self._streamed: set[Diagnostic] = set()
        self._failed_entry_points: set[str] = set()
        self._shape_warned: set[tuple[str, str, str]] = set()

    @property
    def trace_id(self) -> str:
        """The run's trace id."""
        return self._trace_id

    @property
    def redactor(self) -> Redactor:
        """The run's redactor, applied to every record."""
        return self._redactor

    def set_redactor(self, redactor: Redactor) -> None:
        """Replace the run's redactor once its config is loaded and its ``redact`` setting known.

        Records emitted earlier (``run_started``) were ruled with the
        redactor the run opened with, which redacts.
        """
        self._redactor = redactor

    @property
    def sink_errors(self) -> int:
        """How many sinks raised so far, each counted once."""
        with self._lock:
            return len(self._failures)

    def wants(self, severity: SeverityNumber) -> bool:
        """Whether any sink's level admits a record of ``severity``."""
        return severity >= self._floor

    def set_document(self, document: ResolvedDocument) -> None:
        """Record the run's resolved document; nodes carry its provenance on ``node_started``."""
        self._document = document

    def set_progress_total(self, total: int) -> None:
        """Record how many threads the run plans; thread records carry it."""
        self._progress_total = total

    def _telemetry_failed(self, entry_point: str, exc: Exception) -> None:
        """Log a failure inside the dispatcher: ERROR the first time per entry point, then DEBUG."""
        with self._lock:
            first = entry_point not in self._failed_entry_points
            self._failed_entry_points.add(entry_point)
        if first:
            logger.error(
                "Telemetry failed in %s; the run goes on: %s",
                entry_point,
                failure_reason(exc),
                exc_info=exc,
            )
        else:
            logger.debug("Telemetry failed again in %s", entry_point, exc_info=exc)

    # ------------------------------------------------------------------
    # Sink calls, each isolated
    # ------------------------------------------------------------------

    def _call(self, index: int, sink: TelemetrySink, phase: str, call: Any, arg: Any) -> None:
        """Run one sink call; an error is logged (once per sink), counted and swallowed."""
        try:
            call(arg)
        except Exception as exc:
            if index in self._failures:
                logger.debug("Telemetry sink %r failed again in %s", sink.name, phase)
                return
            self._failures[index] = (sink.name, type(exc).__name__)
            logger.error(
                "Telemetry sink %r failed in %s; the run goes on: %s",
                sink.name,
                phase,
                failure_reason(exc),
                exc_info=exc,
            )

    def open(self, run: RunContextInfo) -> None:
        """Call every sink's ``open`` with the run's identity."""
        with self._lock:
            for index, (sink, _) in enumerate(self._sinks):
                self._call(index, sink, "open", sink.open, run)

    def close(self, summary: RunSummary) -> None:
        """Call every sink's ``close`` with the run's summary."""
        with self._lock:
            for index, (sink, _) in enumerate(self._sinks):
                self._call(index, sink, "close", sink.close, summary)

    @_guarded
    def emit(self, record: TelemetryRecord) -> None:
        """Apply the attribute rule to ``record`` and deliver it to every sink that wants it."""
        if not self.wants(record.severity_number):
            return
        ruled = apply_record_rules(record, redactor=self._redactor)
        self._check_shape(ruled)
        with self._lock:
            for index, (sink, threshold) in enumerate(self._sinks):
                if ruled.severity_number >= threshold:
                    self._call(index, sink, "emit", sink.emit, ruled)

    def _check_shape(self, record: TelemetryRecord) -> None:
        """Log a record's departures from its event's shape: WARNING once per kind, then DEBUG."""
        event = record.event_name.value
        for problem in validate_record(record):
            key = (event, problem.field, problem.kind)
            with self._lock:
                first = key not in self._shape_warned
                self._shape_warned.add(key)
            level = logging.WARNING if first else logging.DEBUG
            logger.log(
                level, "Telemetry record %s departs from its shape: %s", event, problem.message
            )

    def take_failures(self, node: str | None = None) -> list[Diagnostic]:
        """One ``E120`` per sink that raised and is not reported yet; each is reported once.

        Args:
            node: Path of the run's root node, set on each diagnostic.

        Returns:
            The new warnings, in the order the sinks first failed; empty when
            no sink raised since the last call.
        """
        with self._lock:
            fresh = [(i, f) for i, f in self._failures.items() if i not in self._reported]
            taken = [
                diagnostic(
                    "E120",
                    f"Telemetry sink '{name}' raised ({error}); the run went on without its output",
                    node=node,
                    expected=[error],
                )
                for _, (name, error) in fresh
            ]
            self._reported.update(i for i, _ in fresh)
        return taken

    # ------------------------------------------------------------------
    # Records
    # ------------------------------------------------------------------

    def _record(
        self,
        event: EventName,
        attributes: Mapping[str, Any],
        *,
        span_id: str | None = None,
        severity: SeverityNumber = SeverityNumber.INFO,
    ) -> None:
        """Build and emit one record of ``event`` under the run's trace."""
        self.emit(
            TelemetryRecord.create(
                event, attributes, severity=severity, trace_id=self._trace_id, span_id=span_id
            )
        )

    @_guarded
    def run_started(self, run: RunContextInfo) -> None:
        """Emit ``run_started``."""
        if not self.wants(SeverityNumber.INFO):
            return
        attributes: dict[str, Any] = {
            "weevr.config.kind": run.config_kind,
            "weevr.config.name": run.config_name,
            "weevr.mode": run.mode,
        }
        if run.correlation_id is not None:
            attributes["weevr.correlation_id"] = run.correlation_id
        if run.source_kind is not None:
            attributes["weevr.source_kind"] = run.source_kind
        self._record(EventName.RUN_STARTED, attributes)

    @_guarded
    def run_completed(self, summary: RunSummary) -> None:
        """Emit ``run_completed`` from the run's summary."""
        if not self.wants(SeverityNumber.INFO):
            return
        totals = summary.totals
        attributes: dict[str, Any] = {
            "weevr.config.kind": summary.config_kind,
            "weevr.config.name": summary.config_name,
            "weevr.mode": summary.mode,
            "weevr.status": summary.status,
            "weevr.threads.succeeded": totals.threads_succeeded,
            "weevr.threads.failed": totals.threads_failed,
            "weevr.threads.skipped": totals.threads_skipped,
        }
        if summary.duration_ms is not None:
            attributes["weevr.duration_ms"] = summary.duration_ms
        self._record(EventName.RUN_COMPLETED, attributes)

    def diagnostics(
        self,
        found: Iterable[Diagnostic],
        *,
        span_id: str | None = None,
        path: str | None = None,
    ) -> None:
        """Emit a ``diagnostic`` record per diagnostic not streamed before.

        Each diagnostic is streamed once, however many places hold it (a
        thread's error is on its node and in the run's result). A failure
        building one diagnostic's record is logged and the rest still go.

        Args:
            found: The diagnostics.
            span_id: The span they were raised under.
            path: Node path set on a diagnostic that names no node.
        """
        for diag in found:
            self._diagnostic(diag, span_id=span_id, path=path)

    @_guarded
    def _diagnostic(self, diag: Diagnostic, *, span_id: str | None, path: str | None) -> None:
        """Emit one diagnostic's record, unless it was streamed already or no sink wants it."""
        with self._lock:
            if diag in self._streamed:
                return
            self._streamed.add(diag)
        if not self.wants(diagnostic_severity(diag)):
            return
        record = TelemetryRecord.from_diagnostic(diag, trace_id=self._trace_id, span_id=span_id)
        if path is not None and "weevr.node.path" not in record.attributes:
            record = record.model_copy(
                update={"attributes": {**record.attributes, "weevr.node.path": path}}
            )
        self.emit(record)

    def _progress(self, entry: _NodeEntry) -> dict[str, Any]:
        """The progress attributes of a thread's records."""
        if entry.ordinal is None:
            return {}
        progress: dict[str, Any] = {"weevr.progress.ordinal": entry.ordinal}
        if self._progress_total is not None:
            progress["weevr.progress.total"] = self._progress_total
        return progress

    def _identity(self, entry: _NodeEntry) -> dict[str, Any]:
        """The node attributes every node record carries."""
        return {
            "weevr.node.kind": entry.kind,
            "weevr.node.name": entry.name,
            "weevr.node.path": entry.path,
        }

    @_guarded
    def node_started(
        self, kind: NodeKind, name: str, span_id: str, parent_span_id: str | None
    ) -> None:
        """Register a node whose span just started and emit its ``node_started``.

        The node's path is its parent node's path and its name; a node with
        no known parent is the run's root. A thread is numbered here, in
        start order. With the run's document set, the record carries the
        node's registry tiers, and the root's its param provenance. The node
        is registered even when no sink wants the record.

        Args:
            kind: The node kind.
            name: The node's config name.
            span_id: The node's span id.
            parent_span_id: The span it runs under; ``None`` for a root.
        """
        with self._lock:
            parent = self._nodes.get(parent_span_id) if parent_span_id is not None else None
            if parent is None:
                path, document = name, self._document
            else:
                path = f"{parent.path}/{name}"
                document = (
                    parent.document.children.get(name) if parent.document is not None else None
                )
            ordinal = None
            if kind == "thread":
                self._started_threads += 1
                ordinal = self._started_threads
            entry = _NodeEntry(kind, name, path, ordinal, document)
            self._nodes[span_id] = entry
            if not self.wants(SeverityNumber.INFO):
                return
            attributes: dict[str, Any] = {**self._identity(entry), **self._progress(entry)}
            if document is not None:
                attributes.update(registry_tier_attributes(document))
                if parent is None:
                    attributes["weevr.param_provenance"] = {
                        param: ParamOrigin.of(record).model_dump(mode="json", exclude_none=True)
                        for param, record in document.provenance.params.items()
                    }
            self._record(EventName.NODE_STARTED, attributes, span_id=span_id)

    @_guarded
    def steps_planned(self, span_id: str, steps: Iterable[StepRecord]) -> None:
        """Emit ``step_planned`` for each step a thread's plan holds (at DEBUG)."""
        entry = self._nodes.get(span_id)
        if entry is None or not self.wants(SeverityNumber.DEBUG):
            return
        for step in steps:
            self._record(
                EventName.STEP_PLANNED,
                {
                    **self._step_identity(entry, step),
                    "weevr.step.label": step.label,
                    "weevr.step.settings": step.settings,
                },
                span_id=span_id,
                severity=SeverityNumber.DEBUG,
            )

    @staticmethod
    def _step_identity(entry: _NodeEntry, step: StepRecord) -> dict[str, Any]:
        """The attributes naming one step of a thread."""
        return {
            "weevr.node.path": entry.path,
            "weevr.step.index": step.index,
            "weevr.step.type": step.type,
            "weevr.step.scope": step.scope,
        }

    @_guarded
    def _step_stats(self, entry: _NodeEntry, span_id: str, steps: Iterable[StepRecord]) -> None:
        """Emit ``step_stats`` for each step that has row counts or statistics."""
        if not self.wants(SeverityNumber.INFO):
            return
        for step in steps:
            if step.rows_in is None and step.rows_out is None and not step.extras:
                continue
            attributes = self._step_identity(entry, step)
            if step.rows_in is not None:
                attributes["weevr.step.rows_in"] = step.rows_in
            if step.rows_out is not None:
                attributes["weevr.step.rows_out"] = step.rows_out
            if step.extras:
                attributes["weevr.step.extras"] = step.extras
            self._record(EventName.STEP_STATS, attributes, span_id=span_id)

    @_guarded
    def node_completed(self, node: _Node) -> None:
        """Emit a finished node's step statistics, diagnostics and ``node_completed``.

        A node whose span was never reported to :meth:`node_started` is
        ignored.
        """
        span = node.span
        entry = self._nodes.get(span.span_id)
        if entry is None:
            return
        if isinstance(node, ThreadNode):
            self._step_stats(entry, span.span_id, node.steps)
        self.diagnostics(node.diagnostics, span_id=span.span_id, path=entry.path)
        if not self.wants(SeverityNumber.INFO):
            return
        attributes: dict[str, Any] = {
            **self._identity(entry),
            "weevr.status": node.status or _span_status(span),
            "weevr.measurements": _json_measurements(node.measurements),
            **self._progress(entry),
        }
        if span.duration_ms is not None:
            attributes["weevr.duration_ms"] = span.duration_ms
        if isinstance(node, ThreadNode):
            attributes["weevr.rows.read"] = node.rows_read
            attributes["weevr.rows.quarantined"] = node.rows_quarantined
            if node.rows_written is not None:
                attributes["weevr.rows.written"] = node.rows_written
        self._record(EventName.NODE_COMPLETED, attributes, span_id=span.span_id)

    @_guarded
    def node_ended(self, span: ExecutionSpan) -> None:
        """Emit ``node_completed`` for a node that raised before its node was built.

        Only the span is known: the record carries its status and duration.
        """
        entry = self._nodes.get(span.span_id)
        if entry is None or not self.wants(SeverityNumber.INFO):
            return
        node = _NODE_CLASSES[entry.kind](span=span)
        duration = [m for m in node_measurements(node) if m.name == "weevr.node.duration"]
        node = node.model_copy(update={"measurements": duration})
        self.node_completed(node)

    def _owner_id(self, parent_span_id: str | None) -> str | None:
        """The span id of the node an action with parent ``parent_span_id`` runs under."""
        if parent_span_id is None or parent_span_id in self._nodes:
            return parent_span_id
        return self._action_owner.get(parent_span_id)

    def _action_identity(self, entry: _NodeEntry | None, name: str) -> dict[str, Any]:
        """The attributes naming one action of a node."""
        return {
            "weevr.node.path": entry.path if entry is not None else "",
            "weevr.action.kind": name.partition(":")[0],
            "weevr.action.name": name,
        }

    @_guarded
    def action_started(self, builder: StartedSpan) -> None:
        """Register an action span that just started and emit its ``action_started``."""
        with self._lock:
            owner = self._owner_id(builder.parent_span_id)
            if owner is not None:
                self._action_owner[builder.span_id] = owner
            entry = self._nodes.get(owner) if owner is not None else None
        if not self.wants(SeverityNumber.INFO):
            return
        self._record(
            EventName.ACTION_STARTED,
            self._action_identity(entry, builder.name),
            span_id=builder.span_id,
        )

    @_guarded
    def action_completed(self, span: ExecutionSpan) -> None:
        """Emit ``action_completed`` for an action span that just finished."""
        with self._lock:
            owner = self._action_owner.pop(span.span_id, None)
            entry = self._nodes.get(owner) if owner is not None else None
        if not self.wants(SeverityNumber.INFO):
            return
        measurements = (
            action_measurements(entry.kind, entry.name, span) if entry is not None else []
        )
        attributes: dict[str, Any] = {
            **self._action_identity(entry, span.name),
            "weevr.status": _span_status(span),
            "weevr.measurements": _json_measurements(measurements),
        }
        if span.duration_ms is not None:
            attributes["weevr.duration_ms"] = span.duration_ms
        self._record(EventName.ACTION_COMPLETED, attributes, span_id=span.span_id)
