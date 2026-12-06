"""The ``otlp`` sink: a run's spans and records, exported over OTLP when the run ends.

Each span of the run's telemetry tree becomes an OTel span, and each record
an OTel log record linked to its span, under one ``Resource`` (the run's,
plus ``service.name``) and the ``weevr`` ``InstrumentationScope``. The
mapping is lossless: every field of weevr's spans, links, events and records
reaches the receiver, the dropped counts included. Two OTLP rules apply on
the way back: an exported span is sampled (its trace flags are 1, the only
value weevr sets), and a timestamp of 0 means unset.

The sink adds two attributes of its own. ``service.name`` on the resource
is ``OTEL_SERVICE_NAME`` when set, else ``weevr``; a run resource that
already has one keeps it. ``event.name`` (:data:`EVENT_NAME_ATTRIBUTE`) on
each record repeats the record's event name, for stores with no column for
OTLP's event name field.

The sink holds the run's records and sends everything when the run closes,
once the span tree is known, in batches of :data:`BATCH_SIZE`. Without the
``weevr[otlp]`` extra it fails at ``open`` with an error naming the extra;
like every sink failure that costs the run nothing (``E120``). By default it
builds OTLP/HTTP protobuf exporters for each export, sending to each signal's
URL (``traces_endpoint``, ``logs_endpoint``), else under its ``endpoint``,
else to where the standard ``OTEL_EXPORTER_OTLP_*`` environment variables
point; the headers come from its ``headers_provider``, called per export,
else those variables. Any OTel SDK ``SpanExporter`` and ``LogRecordExporter``
can take the default exporters' place.
"""

from __future__ import annotations

import importlib
import logging
import os
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from functools import cache
from typing import TYPE_CHECKING, Any

from weevr.errors import failure_reason
from weevr.model.execution import LogLevel
from weevr.model.telemetry import OtlpSinkDeclaration, SinkDeclaration
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.sink import RunContextInfo
from weevr.telemetry.span import ExecutionSpan, InstrumentationScope, Resource, SpanStatus
from weevr.telemetry.summary import RunArtifact, RunSummary
from weevr.telemetry.tree import RunTelemetry

if TYPE_CHECKING:
    from opentelemetry.sdk.logs import ReadableLogRecord
    from opentelemetry.sdk.logs.export import LogRecordExporter
    from opentelemetry.sdk.resources import Resource as OtelResource
    from opentelemetry.sdk.trace import ReadableSpan
    from opentelemetry.sdk.trace.export import SpanExporter
    from opentelemetry.sdk.util.instrumentation import (
        InstrumentationScope as OtelScope,
    )
    from opentelemetry.trace import SpanContext

__all__ = [
    "BATCH_SIZE",
    "EVENT_NAME_ATTRIBUTE",
    "EXTRA",
    "OtlpSink",
    "build_otlp_sink",
    "otel_resource",
    "otel_scope",
    "to_otel_record",
    "to_otel_span",
]

EXTRA = "weevr[otlp]"
"""The extra that installs the OpenTelemetry SDK and the OTLP exporter."""

BATCH_SIZE = 512
"""The most spans, or records, sent in one export call."""

SERVICE_NAME = "weevr"
"""``service.name`` when ``OTEL_SERVICE_NAME`` is unset."""

EVENT_NAME_ATTRIBUTE = "event.name"
"""The attribute every exported record also carries its event name in.

OTLP has a field for it; some stores (Azure Monitor's ``OTelLogs``) have no
column for that field but keep every attribute.
"""

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

logger = logging.getLogger(__name__)


def _shutdown_all(exporters: Sequence[SpanExporter | LogRecordExporter]) -> None:
    """Shut down every exporter; one that raises is logged and the rest still shut down."""
    for exporter in exporters:
        try:
            exporter.shutdown()
        except Exception as exc:  # a failed shutdown must not hide the export's outcome
            logger.warning("An OTLP exporter failed to shut down: %s", failure_reason(exc))


def _require_otel() -> None:
    """Import the OpenTelemetry SDK, or fail naming the extra that installs it.

    Raises:
        ImportError: The SDK is not installed.
    """
    try:
        importlib.import_module("opentelemetry.sdk.logs")
        importlib.import_module("opentelemetry.sdk.trace")
    except ImportError as exc:
        raise ImportError(
            f"The otlp telemetry sink needs the OpenTelemetry SDK; install it with: "
            f"pip install '{EXTRA}'"
        ) from exc


def _exporter_missing() -> ImportError:
    """The error for a missing OTLP exporter, naming the extra."""
    return ImportError(
        f"The otlp telemetry sink needs the OTLP exporter; install it with: pip install '{EXTRA}'"
    )


_TRACE_EXPORTER = "opentelemetry.exporter.otlp.proto.http.trace_exporter"
_LOG_EXPORTER = "opentelemetry.exporter.otlp.proto.http.log_exporter"


def _require_exporter() -> None:
    """Import the OTLP/HTTP exporter, or fail naming the extra that installs it.

    Raises:
        ImportError: The OTLP exporter is not installed.
    """
    try:
        importlib.import_module(_TRACE_EXPORTER)
        importlib.import_module(_LOG_EXPORTER)
    except ImportError as exc:
        raise _exporter_missing() from exc


def _signal_endpoint(signal: str | None, endpoint: str | None, path: str) -> str | None:
    """One signal's URL: its own, else ``path`` under ``endpoint``, else ``None`` (environment)."""
    if signal is not None:
        return signal
    return None if endpoint is None else f"{endpoint.rstrip('/')}/{path}"


def _default_span_exporter(url: str | None, headers: Mapping[str, str] | None) -> SpanExporter:
    """An OTLP/HTTP span exporter to ``url``, else to the ``OTEL_EXPORTER_OTLP_*`` settings."""
    exporter = importlib.import_module(_TRACE_EXPORTER).OTLPSpanExporter
    return exporter(endpoint=url, headers=dict(headers) if headers is not None else None)


def _default_log_exporter(url: str | None, headers: Mapping[str, str] | None) -> LogRecordExporter:
    """An OTLP/HTTP log-record exporter to ``url``, else to the environment's settings."""
    exporter = importlib.import_module(_LOG_EXPORTER).OTLPLogExporter
    return exporter(endpoint=url, headers=dict(headers) if headers is not None else None)


def _nanos(moment: datetime) -> int:
    """``moment`` in nanoseconds since the Unix epoch, exactly (a naive time is UTC)."""
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    delta = moment - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


@cache
def _carriers() -> tuple[type[Any], type[Any], type[Any]]:
    """SDK span, link and log-record classes that carry weevr's own dropped counts.

    The SDK computes dropped counts from its own attribute limits, which
    weevr doesn't use; weevr's counts come from its emitter's caps.
    """
    from opentelemetry.sdk.logs import ReadableLogRecord
    from opentelemetry.sdk.trace import ReadableSpan
    from opentelemetry.trace import Link

    class _Span(ReadableSpan):
        """A finished weevr span, with weevr's dropped counts."""

        def __init__(self, *args: Any, dropped: tuple[int, int, int], **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self._weevr_dropped = dropped

        @property
        def dropped_attributes(self) -> int:
            """Attributes weevr dropped."""
            return self._weevr_dropped[0]

        @property
        def dropped_events(self) -> int:
            """Events weevr dropped."""
            return self._weevr_dropped[1]

        @property
        def dropped_links(self) -> int:
            """Links weevr dropped."""
            return self._weevr_dropped[2]

    class _Link(Link):
        """A weevr span link, with weevr's dropped-attribute count."""

        def __init__(self, *args: Any, dropped: int, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self._weevr_dropped = dropped

        @property
        def dropped_attributes(self) -> int:
            """Attributes weevr dropped."""
            return self._weevr_dropped

    class _LogRecord(ReadableLogRecord):
        """A weevr record, with weevr's dropped-attribute count."""

        _weevr_dropped: int

        def __init__(self, *args: Any, dropped: int, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            # The SDK record is a frozen, slotted dataclass; its generated
            # __setattr__ fails for subclasses on older Python 3.13 patch
            # releases (Fabric Runtime 2.0's among them), so bypass it.
            object.__setattr__(self, "_weevr_dropped", dropped)

        @property
        def dropped_attributes(self) -> int:
            """Attributes weevr's emitter dropped."""
            return self._weevr_dropped

        def __eq__(self, other: object) -> bool:
            """Equal as SDK records, with the same dropped-attribute count."""
            same = super().__eq__(other)
            if same is not True:
                return same
            return self._weevr_dropped == getattr(other, "_weevr_dropped", None)

        def __hash__(self) -> int:
            """The SDK record's hash; equal records have equal SDK hashes."""
            return super().__hash__()

    return _Span, _Link, _LogRecord


def _span_context(
    trace_id: str, span_id: str | None, trace_flags: int, trace_state: str | None = None
) -> SpanContext:
    """An OTel span context from weevr's hex ids; a missing span id is the invalid id 0."""
    from opentelemetry.trace import SpanContext, TraceFlags, TraceState

    return SpanContext(
        trace_id=int(trace_id, 16),
        span_id=int(span_id, 16) if span_id else 0,
        is_remote=False,
        trace_flags=TraceFlags(trace_flags),
        trace_state=TraceState.from_header([trace_state]) if trace_state else None,
    )


def otel_resource(resource: Resource) -> OtelResource:
    """The run's resource as an OTel ``Resource``, with ``service.name``."""
    from opentelemetry.sdk.resources import Resource as OtelResource

    service = os.environ.get("OTEL_SERVICE_NAME") or SERVICE_NAME
    return OtelResource({"service.name": service, **resource.attributes})


def otel_scope(scope: InstrumentationScope) -> OtelScope:
    """The run's instrumentation scope as an OTel ``InstrumentationScope``."""
    from opentelemetry.sdk.util.instrumentation import InstrumentationScope as OtelScope

    return OtelScope(scope.name, scope.version, attributes=dict(scope.attributes))


def to_otel_span(span: ExecutionSpan, resource: OtelResource, scope: OtelScope) -> ReadableSpan:
    """One weevr span as a finished OTel span: every field, link and event."""
    from opentelemetry.sdk.trace import Event
    from opentelemetry.trace import SpanKind, Status, StatusCode

    span_cls, link_cls, _ = _carriers()
    code = {
        SpanStatus.UNSET: StatusCode.UNSET,
        SpanStatus.OK: StatusCode.OK,
        SpanStatus.ERROR: StatusCode.ERROR,
    }[span.status]
    parent = (
        _span_context(span.trace_id, span.parent_span_id, span.trace_flags)
        if span.parent_span_id
        else None
    )
    return span_cls(
        name=span.name,
        context=_span_context(span.trace_id, span.span_id, span.trace_flags, span.trace_state),
        parent=parent,
        resource=resource,
        attributes=dict(span.attributes),
        events=[
            Event(event.name, dict(event.attributes), _nanos(event.timestamp))
            for event in span.events
        ],
        links=[
            link_cls(
                _span_context(link.trace_id, link.span_id, 1),
                dict(link.attributes),
                dropped=link.dropped_attributes_count,
            )
            for link in span.links
        ],
        kind=SpanKind[span.kind.value],
        status=Status(code, span.status_message),
        start_time=_nanos(span.start_time),
        end_time=_nanos(span.end_time) if span.end_time is not None else None,
        instrumentation_scope=scope,
        dropped=(
            span.dropped_attributes_count,
            span.dropped_events_count,
            span.dropped_links_count,
        ),
    )


def to_otel_record(
    record: TelemetryRecord, resource: OtelResource, scope: OtelScope
) -> ReadableLogRecord:
    """One weevr record as an OTel log record, linked to its span: every field."""
    from opentelemetry.logs import LogRecord, SeverityNumber
    from opentelemetry.trace import NonRecordingSpan, set_span_in_context

    _, _, record_cls = _carriers()
    context = None
    if record.trace_id:
        span = NonRecordingSpan(_span_context(record.trace_id, record.span_id, record.trace_flags))
        context = set_span_in_context(span)
    log = LogRecord(
        timestamp=_nanos(record.timestamp),
        observed_timestamp=(
            _nanos(record.observed_timestamp) if record.observed_timestamp is not None else None
        ),
        context=context,
        severity_text=record.severity_text,
        severity_number=SeverityNumber(int(record.severity_number)),
        body=record.body,
        attributes={**record.attributes, EVENT_NAME_ATTRIBUTE: record.event_name.value},
        event_name=record.event_name.value,
    )
    if record.observed_timestamp is None:
        log.observed_timestamp = 0  # OTLP's "unset"; the SDK would stamp now
    return record_cls(log, resource, scope, dropped=record.dropped_attributes_count)


class OtlpSink:
    """Exports each run's spans and records over OTLP when the run ends.

    Args:
        name: Names the sink in logs and in ``E120``.
        level: The lowest level of record exported.
        endpoint: Base URL of the OTLP/HTTP receiver; ``/v1/traces`` and
            ``/v1/logs`` are appended. ``None`` uses the
            ``OTEL_EXPORTER_OTLP_*`` environment variables.
        traces_endpoint: Full URL spans are sent to, in place of
            ``endpoint``'s ``/v1/traces``.
        logs_endpoint: Full URL records are sent to, in place of
            ``endpoint``'s ``/v1/logs``.
        headers_provider: Returns the headers of the OTLP/HTTP requests
            (a bearer token, for example); called each time a run is
            exported, so a short-lived token is always fresh. ``None`` uses
            the ``OTEL_EXPORTER_OTLP_*`` headers.
        span_exporter: An OTel SDK span exporter to use instead of the
            OTLP/HTTP one; it stays open across runs (its owner shuts it
            down).
        log_exporter: An OTel SDK log-record exporter to use instead of the
            OTLP/HTTP one; it stays open across runs.
        batch_size: The most spans, or records, sent in one export call.

    Raises:
        ValueError: ``headers_provider`` is given with both exporters, so it
            would apply to none.
    """

    def __init__(
        self,
        *,
        name: str = "otlp",
        level: LogLevel | str = LogLevel.STANDARD,
        endpoint: str | None = None,
        traces_endpoint: str | None = None,
        logs_endpoint: str | None = None,
        headers_provider: Callable[[], Mapping[str, str]] | None = None,
        span_exporter: SpanExporter | None = None,
        log_exporter: LogRecordExporter | None = None,
        batch_size: int = BATCH_SIZE,
    ) -> None:
        """Create the sink; nothing is imported or connected until a run opens."""
        if headers_provider is not None and span_exporter is not None and log_exporter is not None:
            raise ValueError("headers_provider applies to the OTLP/HTTP exporters the sink builds")
        self._name = name
        self._level = LogLevel(level)
        self.endpoint = endpoint
        self.traces_endpoint = traces_endpoint
        self.logs_endpoint = logs_endpoint
        self._headers_provider = headers_provider
        self._given = (span_exporter, log_exporter)
        self._batch_size = batch_size
        self._run: RunContextInfo | None = None
        self._records: list[TelemetryRecord] = []
        self._telemetry: RunTelemetry | None = None

    @property
    def name(self) -> str:
        """Names the sink in logs and in ``E120``."""
        return self._name

    @property
    def level(self) -> str:
        """The sink's level."""
        return self._level.value

    def open(self, run: RunContextInfo) -> None:
        """Start holding the run's records; fails naming the extra without it.

        Raises:
            ImportError: The OpenTelemetry SDK or the OTLP exporter is not
                installed (``pip install 'weevr[otlp]'``).
        """
        self._run, self._records, self._telemetry = None, [], None
        _require_otel()
        if None in self._given:
            _require_exporter()
        self._run = run

    def emit(self, record: TelemetryRecord) -> None:
        """Hold the record until the run closes."""
        if self._run is not None:
            self._records.append(record)

    def artifacts(self) -> Sequence[RunArtifact]:
        """Nothing: the sink writes no run artifacts."""
        return []

    def receive_telemetry(self, telemetry: RunTelemetry | None) -> None:
        """Keep the run's span tree; ``None`` when the run recorded no spans."""
        self._telemetry = telemetry

    def close(self, summary: RunSummary) -> None:
        """Export the run's spans, then its records, and release what the export built.

        Raises:
            RuntimeError: An export failed or raised; spans and records are
                both tried first, and the error names where they were sent.
        """
        run = self._run
        self._run = None
        if run is None:
            return  # open failed, and was reported then
        try:
            exporters, built = self._exporters()
            try:
                failed = self._export(run, exporters)
            finally:
                _shutdown_all(built)
        finally:
            self._records, self._telemetry = [], None
        if failed:
            raise RuntimeError(f"OTLP export to {self._destination()} failed: {'; '.join(failed)}")

    def _exporters(
        self,
    ) -> tuple[tuple[SpanExporter, LogRecordExporter], list[SpanExporter | LogRecordExporter]]:
        """This export's exporters, and those of them built here (to shut down after).

        The headers come from ``headers_provider`` now, so each export sends
        fresh ones. If building the second fails, the first is shut down.
        """
        spans, logs = self._given
        built: list[SpanExporter | LogRecordExporter] = []
        try:
            headers = self._headers_provider() if self._headers_provider is not None else None
            if spans is None:
                url = _signal_endpoint(self.traces_endpoint, self.endpoint, "v1/traces")
                spans = _default_span_exporter(url, headers)
                built.append(spans)
            if logs is None:
                url = _signal_endpoint(self.logs_endpoint, self.endpoint, "v1/logs")
                logs = _default_log_exporter(url, headers)
                built.append(logs)
        except BaseException:
            _shutdown_all(built)
            raise
        return (spans, logs), built

    def _destination(self) -> str:
        """Where the sink sends, for its error messages; never the headers."""
        if all(exporter is not None for exporter in self._given):
            return "the given exporters"
        settings = "the OTEL_EXPORTER_OTLP_* settings"
        if self.traces_endpoint is None and self.logs_endpoint is None:
            return self.endpoint or settings
        sent = [
            "the given exporters" if given is not None else (url or self.endpoint or settings)
            for given, url in zip(
                self._given, (self.traces_endpoint, self.logs_endpoint), strict=True
            )
        ]
        return " and ".join(dict.fromkeys(sent))

    def _export(
        self, run: RunContextInfo, exporters: tuple[SpanExporter, LogRecordExporter]
    ) -> list[str]:
        """Send the run's spans and records; why each kind failed, if it did.

        Every batch of both kinds is tried: a batch that fails, or whose
        exporter raises, doesn't stop the others.
        """
        from opentelemetry.sdk.logs.export import LogRecordExportResult
        from opentelemetry.sdk.trace.export import SpanExportResult

        telemetry = self._telemetry
        resource = otel_resource(
            telemetry.resource
            if telemetry is not None
            else Resource(attributes=dict(run.identity_attributes()))
        )
        scope_model = (
            telemetry.scope
            if telemetry is not None and telemetry.scope is not None
            else InstrumentationScope(name="weevr", version=run.engine_version)
        )
        scope = otel_scope(scope_model)
        spans = (
            [to_otel_span(s, resource, scope) for s in telemetry.to_spans()] if telemetry else []
        )
        records = [to_otel_record(r, resource, scope) for r in self._records]
        span_exporter, log_exporter = exporters
        failed: list[str] = []
        for kind, export, items, success in (
            ("spans", span_exporter.export, spans, SpanExportResult.SUCCESS),
            ("records", log_exporter.export, records, LogRecordExportResult.SUCCESS),
        ):
            reasons: list[str] = []
            for batch in _batches(items, self._batch_size):
                try:
                    if export(batch) is not success:
                        reasons.append("the exporter reported failure")
                except Exception as exc:  # one failed batch must not cost the others
                    reasons.append(failure_reason(exc))
            if reasons:
                failed.append(f"{kind}: {reasons[0]}")
        return failed


def _batches(items: Sequence[Any], size: int) -> list[Sequence[Any]]:
    """``items`` in consecutive slices of at most ``size``."""
    return [items[start : start + size] for start in range(0, len(items), size)]


def build_otlp_sink(name: str, declaration: SinkDeclaration) -> OtlpSink:
    """The otlp sink a ``telemetry.sinks`` entry declares.

    Raises:
        TypeError: ``declaration`` is not an ``otlp`` sink's.
    """
    if not isinstance(declaration, OtlpSinkDeclaration):
        raise TypeError(f"A {declaration.type!r} sink is not an otlp sink")
    return OtlpSink(
        name=name,
        level=declaration.level or LogLevel.STANDARD,
        endpoint=declaration.endpoint,
        traces_endpoint=declaration.traces_endpoint,
        logs_endpoint=declaration.logs_endpoint,
    )
