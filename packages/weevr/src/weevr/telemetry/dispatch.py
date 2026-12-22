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
  (``step_stats``) and diagnostics (``diagnostic``);
- the span collector passes on each check evaluated under one of its spans
  (``check_evaluated``), for the sinks that take them
  (:class:`~weevr.telemetry.sink.CheckResultSink`). A check is not a record:
  no level applies to it and it is not mirrored to logging.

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

Every record delivered is also mirrored to the stdlib logger
:data:`RECORDS_LOGGER` at the Python level of its severity, with the record's
attribution on the ``LogRecord`` (:func:`mirror_extra`). weevr attaches only a
``NullHandler`` to its loggers, so the mirror prints nothing unless the
application attaches a handler; a logger enabled for a record's level makes
the dispatcher build it even when no sink wants it.

Sinks a config declares join after the config loads (:meth:`SinkDispatcher.add_sinks`).
A dispatcher built with ``late_sinks=True`` builds every record until then and
replays those records to the sinks that join, so they see the run from
``run_started``.
"""

from __future__ import annotations

import functools
import logging
import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Concatenate, Literal, ParamSpec, Protocol

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors import failure_reason
from weevr.telemetry.attributes import apply_document_rules, apply_record_rules
from weevr.telemetry.checks import CheckResult
from weevr.telemetry.context import current_attribution
from weevr.telemetry.environment import RunEnvironment
from weevr.telemetry.measurement import Measurement
from weevr.telemetry.provenance import registry_tier_attributes
from weevr.telemetry.record import (
    EventName,
    SeverityNumber,
    TelemetryRecord,
    diagnostic_severity,
    validate_record,
)
from weevr.telemetry.sink import (
    CheckResultSink,
    RunArtifactSink,
    RunContextInfo,
    TelemetrySink,
    sink_threshold,
)
from weevr.telemetry.sinks.cell import render_line
from weevr.telemetry.span import ExecutionSpan, SpanStatus
from weevr.telemetry.summary import RunArtifact, RunSummary
from weevr.telemetry.tree import (
    LoomNode,
    ParamOrigin,
    RunTelemetry,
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

RECORDS_LOGGER = "weevr.telemetry.records"
"""The stdlib logger every delivered record is mirrored to."""

_records_logger = logging.getLogger(RECORDS_LOGGER)


def python_level(severity: SeverityNumber | int) -> int:
    """The stdlib logging level of an OTel severity number.

    TRACE and DEBUG map to ``DEBUG``; INFO, WARN, ERROR and FATAL to
    ``INFO``, ``WARNING``, ``ERROR`` and ``CRITICAL``.
    """
    if severity >= SeverityNumber.FATAL:
        return logging.CRITICAL
    if severity >= SeverityNumber.ERROR:
        return logging.ERROR
    if severity >= SeverityNumber.WARN:
        return logging.WARNING
    if severity >= SeverityNumber.INFO:
        return logging.INFO
    return logging.DEBUG


def mirror_extra(record: TelemetryRecord, run_id: str | None) -> dict[str, Any]:
    """The attributes a mirrored ``LogRecord`` carries for a telemetry record.

    Args:
        record: The record, as the sinks receive it.
        run_id: The run's id; the record's trace id when ``None``.

    Returns:
        ``event_name``, ``trace_id``, ``span_id``, ``run_id``, ``node_path``
        (``None`` when the record names no node), ``attributes`` (the
        record's ``weevr.*`` attributes) and ``telemetry_record`` (the record
        itself).
    """
    return {
        "event_name": record.event_name.value,
        "trace_id": record.trace_id,
        "span_id": record.span_id,
        "run_id": run_id or record.trace_id,
        "node_path": record.attributes.get("weevr.node.path"),
        "attributes": dict(record.attributes),
        "telemetry_record": record,
    }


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
        raise NotImplementedError

    @property
    def parent_span_id(self) -> str | None:
        """The parent span's id; ``None`` for a root span."""

    @property
    def name(self) -> str:
        """The span's name."""
        raise NotImplementedError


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


_P = ParamSpec("_P")


# Module-level type variables: CodeQL misreads PEP 695 function type parameters.
def _guarded(  # noqa: UP047
    method: Callable[Concatenate[SinkDispatcher, _P], None],
) -> Callable[Concatenate[SinkDispatcher, _P], None]:
    """Make a dispatcher entry point swallow its own failures, so a run never sees them."""

    @functools.wraps(method)
    def guarded(self: SinkDispatcher, *args: _P.args, **kwargs: _P.kwargs) -> None:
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
        late_sinks: Whether more sinks join later (:meth:`add_sinks`); until
            they do, every record is built and kept for them.
    """

    def __init__(
        self,
        sinks: Sequence[TelemetrySink],
        *,
        redactor: Redactor,
        trace_id: str,
        late_sinks: bool = False,
    ) -> None:
        """Bind the sinks and their thresholds to one run."""
        self._sinks = [(sink, sink_threshold(sink.level)) for sink in sinks]
        self._floor = self._lowest_threshold()
        # Records built before the late sinks join, replayed to them; None once they did.
        self._before_late: list[TelemetryRecord] | None = [] if late_sinks else None
        self._run: RunContextInfo | None = None
        self._run_started = False
        self._redactor = redactor
        self._trace_id = trace_id
        self._lock = threading.RLock()
        # By sink position (negative for a sink that failed to build): its name and the
        # class of its first error.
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
    def run(self) -> RunContextInfo | None:
        """The open run's identity; ``None`` before :meth:`open`."""
        return self._run

    @property
    def redactor(self) -> Redactor:
        """The run's redactor, applied to every record."""
        return self._redactor

    def set_redactor(self, redactor: Redactor) -> None:
        """Replace the run's redactor once its config is loaded and its ``redact`` setting known.

        Records emitted earlier were ruled with the redactor the run opened
        with, which redacts.
        """
        self._redactor = redactor

    @property
    def sink_errors(self) -> int:
        """How many sinks raised so far, each counted once."""
        with self._lock:
            return len(self._failures)

    def _lowest_threshold(self) -> SeverityNumber:
        """The lowest threshold of the sinks; FATAL without sinks."""
        return min((t for _, t in self._sinks), default=SeverityNumber.FATAL)

    @property
    def has_sinks(self) -> bool:
        """Whether the run has any sink."""
        return bool(self._sinks)

    @property
    def active(self) -> bool:
        """Whether the run has a sink, or the mirror logger is enabled for its warnings.

        WARNING is the lowest level the mirror logs at under Python's default
        root level, so with no sink and no logging configured the warnings and
        errors still reach whatever handler the application has on the root
        logger. Only a dispatcher whose mirror logger was turned off below
        WARNING (and that has no sink) is inactive: it has nowhere to send
        records, and the run skips reporting to it.
        """
        return self.has_sinks or _records_logger.isEnabledFor(logging.WARNING)

    def wants(self, severity: SeverityNumber) -> bool:
        """Whether a sink, the mirror logger or a sink yet to join wants a ``severity`` record."""
        return (
            severity >= self._floor
            or self._before_late is not None
            or _records_logger.isEnabledFor(python_level(severity))
        )

    def sink_build_failed(self, name: str, error: Exception) -> None:
        """Count a sink that could not be built for this run; it is reported as ``E120``.

        Building is the sink's first step, so its failure counts as a sink
        error like one in ``open``, ``emit`` or ``close``.

        Args:
            name: The sink's name.
            error: What building it raised.
        """
        with self._lock:
            self._failures[-1 - len(self._failures)] = (name, type(error).__name__)

    @property
    def awaits_sinks(self) -> bool:
        """Whether sinks are still to join the run (:meth:`add_sinks` not called yet)."""
        return self._before_late is not None

    def add_sinks(self, sinks: Sequence[TelemetrySink]) -> None:
        """Add sinks to the run: open them and replay the records built so far.

        Ends the wait for late sinks: afterwards records are built only for
        the sinks, and the mirror, that want them. Call it once, after the
        config loads, even with no sinks. Each sink is checked as at
        construction: a sink whose ``level`` is invalid is logged and left out.

        Args:
            sinks: The sinks, delivered to after the run's existing ones.
        """
        with self._lock:
            replay = self._before_late or []
            self._before_late = None
            for sink in sinks:
                try:
                    threshold = sink_threshold(sink.level)
                except Exception as exc:
                    self._telemetry_failed("add_sinks", exc)
                    continue
                index = len(self._sinks)
                self._sinks.append((sink, threshold))
                if self._run is not None:
                    self._call(index, sink, "open", sink.open, self._run)
                for record in replay:
                    if record.severity_number >= threshold:
                        self._call(index, sink, "emit", sink.emit, record)
            self._floor = self._lowest_threshold()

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

    def _call(self, index: int, sink: TelemetrySink, phase: str, call: Any, arg: Any) -> Any:
        """Run one sink call and return its result; an error is logged, counted, gives ``None``.

        A sink's error is logged at ERROR once per sink, then at DEBUG.
        """
        try:
            return call(arg)
        except Exception as exc:
            if index in self._failures:
                logger.debug("Telemetry sink %r failed again in %s", sink.name, phase)
                return None
            self._failures[index] = (sink.name, type(exc).__name__)
            logger.error(
                "Telemetry sink %r failed in %s; the run goes on: %s",
                sink.name,
                phase,
                failure_reason(exc),
                exc_info=exc,
            )
            return None

    def open(self, run: RunContextInfo) -> None:
        """Call every sink's ``open`` with the run's identity."""
        with self._lock:
            self._run = run
            for index, (sink, _) in enumerate(self._sinks):
                self._call(index, sink, "open", sink.open, run)

    def artifacts(self) -> list[RunArtifact]:
        """What the run's artifact sinks (:class:`RunArtifactSink`) write, in sink order.

        An artifact two sinks name is listed once; a sink whose ``artifacts``
        raises is counted as failed and lists none.
        """
        found: list[RunArtifact] = []
        with self._lock:
            for index, (sink, _) in enumerate(self._sinks):
                if not isinstance(sink, RunArtifactSink):
                    continue
                listed = self._call(index, sink, "artifacts", lambda s: list(s.artifacts()), sink)
                found.extend(a for a in listed or [] if a not in found)
        return found

    def close(self, summary: RunSummary, telemetry: RunTelemetry | None = None) -> None:
        """Call every sink's ``close`` with the run's summary.

        An artifact sink (:class:`RunArtifactSink`) first receives the run's
        tree (``receive_telemetry``), in a call isolated on its own: the sink
        is closed even when that raises.

        Args:
            summary: The run's summary.
            telemetry: The run's redacted tree; ``None`` without one.
        """
        with self._lock:
            for index, (sink, _) in enumerate(self._sinks):
                if isinstance(sink, RunArtifactSink):
                    self._call(index, sink, "receive_telemetry", sink.receive_telemetry, telemetry)
                self._call(index, sink, "close", sink.close, summary)

    @_guarded
    def check_evaluated(self, parent_span_id: str | None, check: CheckResult) -> None:
        """Hand a check to every sink that takes them, redacted and with its node set.

        Args:
            parent_span_id: The span the check was evaluated under: its
                node's, or an action's of that node. A span of no reported
                node leaves the node path to the running code's attribution.
            check: The check.
        """
        with self._lock:
            takers = [
                (index, sink)
                for index, (sink, _) in enumerate(self._sinks)
                if isinstance(sink, CheckResultSink)
            ]
            if not takers:
                return
            owner = self._owner_id(parent_span_id)
            entry = self._nodes.get(owner) if owner is not None else None
            if entry is not None:
                node = {"node_kind": entry.kind, "node_path": entry.path}
            else:
                where = current_attribution()
                node = {"node_path": where.node_path if where is not None else None}
            ruled = apply_document_rules(check.model_copy(update=node), redactor=self._redactor)
            for index, sink in takers:
                self._call(index, sink, "receive_check", sink.receive_check, ruled)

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
            if self._before_late is not None:
                self._before_late.append(ruled)
        # Outside the lock: application handlers may be slow or log back into
        # weevr. Each thread emits its records in order, so its records reach
        # the mirror in order too; records of parallel threads may interleave
        # differently in the mirror than in the sinks.
        self._mirror_to_logging(ruled)

    def _mirror_to_logging(self, record: TelemetryRecord) -> None:
        """Log ``record`` to :data:`RECORDS_LOGGER` when that logger is enabled for its level."""
        level = python_level(record.severity_number)
        if not _records_logger.isEnabledFor(level):
            return
        run_id = self._run.run_id if self._run is not None else None
        _records_logger.log(level, "%s", render_line(record), extra=mirror_extra(record, run_id))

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
    def run_started(self, run: RunContextInfo, environment: RunEnvironment | None = None) -> None:
        """Emit ``run_started`` once: later calls do nothing.

        Args:
            run: The run's identity.
            environment: The run's environment, read under its telemetry
                settings; its attributes join the record's.
        """
        with self._lock:
            if self._run_started:
                return
            self._run_started = True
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
        attributes.update(run.identity_attributes())
        if environment is not None:
            attributes.update(environment.record_attributes())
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
        environment = summary.environment
        if environment is not None and environment.spark.ansi_enabled_at_end is not None:
            attributes["weevr.spark.ansi_enabled"] = environment.spark.ansi_enabled_at_end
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
        The diagnostics themselves are not changed.

        Args:
            found: The diagnostics.
            span_id: The span they were raised under.
            path: Tree path of the node they belong to, set as each record's
                ``weevr.node.path``; the diagnostic's own ``node`` stays in
                ``weevr.diagnostic.node``. ``None`` keeps the diagnostic's
                node as the path.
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
        # The node's tree path wins over the diagnostic's own node (a thread's is its file,
        # e.g. threads/orders.thread), which stays as weevr.diagnostic.node.
        if path is not None:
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
        """The attributes naming one action of a node.

        An action under no reported node (its node streams on no dispatcher)
        takes the node path of the running code's attribution.
        """
        if entry is not None:
            path = entry.path
        else:
            where = current_attribution()
            path = (where.node_path if where is not None else None) or ""
        return {
            "weevr.node.path": path,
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
