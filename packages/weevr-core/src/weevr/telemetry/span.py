"""Execution span models — OTel-compatible span hierarchy for telemetry."""

import secrets
from datetime import UTC, datetime
from enum import StrEnum

from pydantic import Field, computed_field

from weevr.model.base import FrozenBase


class SpanStatus(StrEnum):
    """Status of an execution span, aligned with OTel conventions."""

    UNSET = "UNSET"
    OK = "OK"
    ERROR = "ERROR"


class SpanKind(StrEnum):
    """The OTel span kind. Every weevr span is ``INTERNAL``; the rest are reserved."""

    INTERNAL = "INTERNAL"
    SERVER = "SERVER"
    CLIENT = "CLIENT"
    PRODUCER = "PRODUCER"
    CONSUMER = "CONSUMER"


class SpanLink(FrozenBase):
    """A causal link from a span to another span, in the same trace or not.

    Attributes:
        trace_id: 32-character hex trace id of the linked span.
        span_id: 16-character hex span id of the linked span.
        attributes: What the link means. weevr sets ``weevr.link.kind`` to
            ``upstream`` (a thread this one depends on) or ``lookup`` (the
            materialization of a lookup this thread read).
        dropped_attributes_count: Attributes dropped at the link; reserved,
            always 0 until attribute caps apply.
    """

    trace_id: str
    span_id: str
    attributes: dict[str, str | int | float | bool] = {}
    dropped_attributes_count: int = 0


class Resource(FrozenBase):
    """The entity that produced the telemetry (OTel Resource).

    weevr populates it on a run's tree with the run's identity and
    environment (:attr:`weevr.telemetry.tree.RunTelemetry.resource`).

    Attributes:
        attributes: Resource attributes.
        dropped_attributes_count: Attributes dropped; reserved, always 0.
    """

    attributes: dict[str, str | int | float | bool] = {}
    dropped_attributes_count: int = 0


class InstrumentationScope(FrozenBase):
    """The instrumentation that produced the telemetry (OTel InstrumentationScope).

    Attributes:
        name: Scope name; ``weevr`` for the engine.
        version: Engine version, or ``None`` when unknown.
        attributes: Scope attributes; reserved, empty for now.
        dropped_attributes_count: Attributes dropped; reserved, always 0.
    """

    name: str
    version: str | None = None
    attributes: dict[str, str | int | float | bool] = {}
    dropped_attributes_count: int = 0


class SpanEvent(FrozenBase):
    """A timestamped event within a span."""

    name: str
    timestamp: datetime
    attributes: dict[str, str | int | float | bool] = {}


class ExecutionSpan(FrozenBase):
    """OTel-compatible execution span for telemetry.

    Represents a unit of work (thread, weave, or loom execution) with timing,
    status, and key-value metric attributes. Field naming follows OTel Span
    semantic conventions for future export compatibility.

    Attributes:
        trace_id: 32-character hex string identifying the execution trace.
        span_id: 16-character hex string identifying this span.
        parent_span_id: span_id of the parent span, or None for root spans.
        name: Human-readable span name (e.g., "thread:customer_dim").
        status: Outcome status of this span.
        start_time: UTC timestamp when the span started.
        end_time: UTC timestamp when the span ended, or None if still open.
        attributes: Key-value metric attributes (row counts, durations, etc.).
        events: Timestamped events that occurred within this span.
        kind: OTel span kind; always ``INTERNAL`` for weevr spans.
        status_message: Description of the failure when ``status`` is ERROR
            (the error message); ``None`` otherwise.
        trace_flags: The OTel TraceFlags byte; 1 means sampled.
        trace_state: The W3C ``tracestate`` string; reserved, ``None``.
        links: Links to other spans — a thread span links to the threads it
            depends on and to the lookups it read.
        dropped_attributes_count: Attributes dropped by caps; reserved, 0.
        dropped_events_count: Events dropped by caps; reserved, 0.
        dropped_links_count: Links dropped by caps; reserved, 0.
        duration_ms: Milliseconds from ``start_time`` to ``end_time``, or None
            while the span is open. Computed; serialized with the span and
            ignored when a span is read back.
    """

    trace_id: str
    span_id: str
    parent_span_id: str | None = None
    name: str
    status: SpanStatus = SpanStatus.UNSET
    start_time: datetime = Field(default_factory=lambda: datetime.now(UTC))
    end_time: datetime | None = None
    attributes: dict[str, str | int | float | bool] = {}
    events: list[SpanEvent] = []
    kind: SpanKind = SpanKind.INTERNAL
    status_message: str | None = None
    trace_flags: int = 1
    trace_state: str | None = None
    links: list[SpanLink] = []
    dropped_attributes_count: int = 0
    dropped_events_count: int = 0
    dropped_links_count: int = 0

    @computed_field  # type: ignore[prop-decorator]
    @property
    def duration_ms(self) -> float | None:
        """Milliseconds from ``start_time`` to ``end_time``; None while the span is open."""
        if self.end_time is None:
            return None
        return (self.end_time - self.start_time).total_seconds() * 1000


def generate_trace_id() -> str:
    """Generate a 32-character hex trace ID (OTel convention)."""
    return secrets.token_hex(16)


def generate_span_id() -> str:
    """Generate a 16-character hex span ID (OTel convention)."""
    return secrets.token_hex(8)
