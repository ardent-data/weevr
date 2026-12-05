"""The otlp sink: a run's spans and records exported over OTLP, losslessly.

The lossless test runs a representative run through the sink into the SDK's
in-memory exporters, encodes what they caught as the OTLP exporters do,
round-trips the protobuf through its wire form, and maps it back into weevr's
models: every span field, link, record field and resource and scope attribute
must come back as it went in.
"""

from __future__ import annotations

import sys
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from opentelemetry.exporter.otlp.proto.common.log_encoder import encode_logs
from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, KeyValue
from opentelemetry.proto.trace.v1.trace_pb2 import Span as PbSpan
from opentelemetry.sdk.logs import ReadableLogRecord
from opentelemetry.sdk.logs.export import (
    InMemoryLogRecordExporter,
    LogRecordExportResult,
)
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from weevr.model.execution import LogLevel
from weevr.model.telemetry import OtlpSinkDeclaration, TelemetryConfig
from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord
from weevr.telemetry.sink import RunArtifactSink, RunContextInfo
from weevr.telemetry.sinks.otlp import EXTRA, OtlpSink, build_otlp_sink
from weevr.telemetry.span import (
    ExecutionSpan,
    InstrumentationScope,
    Resource,
    SpanEvent,
    SpanKind,
    SpanLink,
    SpanStatus,
)
from weevr.telemetry.summary import RunSummary
from weevr.telemetry.tree import RunTelemetry, ThreadNode, WeaveNode

TRACE = "0af7651916cd43dd8448eb211c80319c"
OTHER_TRACE = "4bf92f3577b34da6a3ce929d0e0e4736"
T0 = datetime(2026, 12, 5, 9, 30, 12, 345678, tzinfo=UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


def _info() -> RunContextInfo:
    return RunContextInfo(
        run_id=TRACE,
        trace_id=TRACE,
        mode="execute",
        config_kind="weave",
        config_name="sales",
        project_id="p-1",
        project_name="retail",
        engine_version="2.0.0a3",
        started_at=T0,
    )


def _summary() -> RunSummary:
    return RunSummary(run_id=TRACE, config_name="sales", config_kind="weave", status="failure")


def _spans() -> tuple[ExecutionSpan, ExecutionSpan, ExecutionSpan, ExecutionSpan]:
    weave = ExecutionSpan(
        trace_id=TRACE,
        span_id="00f067aa0ba902b7",
        name="weave:sales",
        status=SpanStatus.ERROR,
        status_message="thread 'orders' failed",
        start_time=_at(0),
        end_time=_at(9.5),
        attributes={"weevr.config.kind": "weave", "weevr.threads": 2, "weevr.ratio": 0.5},
        trace_state="vendor=abc,other=1",
        dropped_attributes_count=1,
        dropped_events_count=2,
        dropped_links_count=3,
    )
    customers = ExecutionSpan(
        trace_id=TRACE,
        parent_span_id=weave.span_id,
        span_id="b7ad6b7169203331",
        name="thread:customers",
        status=SpanStatus.OK,
        start_time=_at(1),
        end_time=_at(4.25),
        attributes={"weevr.rows.written": 1200, "weevr.first_run": True},
        events=[
            SpanEvent(name="watermark", timestamp=_at(4), attributes={"weevr.value": "2026-12-01"}),
        ],
    )
    orders = ExecutionSpan(
        trace_id=TRACE,
        parent_span_id=weave.span_id,
        span_id="c8be7c827a314442",
        name="thread:orders",
        status=SpanStatus.ERROR,
        status_message="Target write failed",
        start_time=_at(4.5),
        end_time=_at(9),
        links=[
            SpanLink(
                trace_id=TRACE,
                span_id=customers.span_id,
                attributes={"weevr.link.kind": "upstream"},
            ),
            SpanLink(
                trace_id=OTHER_TRACE,
                span_id="d9cf8d938b425553",
                attributes={"weevr.link.kind": "lookup"},
                dropped_attributes_count=4,
            ),
        ],
    )
    open_action = ExecutionSpan(
        trace_id=TRACE,
        parent_span_id=orders.span_id,
        span_id="e0d09e049c536664",
        name="action:write",
        start_time=_at(5),
        end_time=None,
    )
    return weave, customers, orders, open_action


def _telemetry() -> RunTelemetry:
    weave, customers, orders, open_action = _spans()
    root = WeaveNode(
        span=weave,
        status="failure",
        threads={
            "customers": ThreadNode(span=customers, status="success"),
            "orders": ThreadNode(span=orders, status="failure", child_spans=[open_action]),
        },
    )
    return RunTelemetry(
        trace_id=TRACE,
        root=root,
        resource=Resource(
            attributes={
                "weevr.project.name": "retail",
                "weevr.engine.version": "2.0.0a3",
                "weevr.native_execution": False,
                "weevr.executor.count": 4,
                "weevr.memory.fraction": 0.6,
            }
        ),
        scope=InstrumentationScope(name="weevr", version="2.0.0a3"),
    )


def _records() -> list[TelemetryRecord]:
    started = TelemetryRecord.create(
        EventName.RUN_STARTED,
        {
            "weevr.config.kind": "weave",
            "weevr.spark.settings": {"spark.sql.shuffle.partitions": "200", "spark.unset": None},
            "weevr.measurements": [
                {"name": "rows", "value": 12, "unit": "{row}", "labels": {}},
                {"name": "ratio", "value": 0.25, "unit": None, "labels": {"k": "v"}},
            ],
            "weevr.empty": [],
        },
        trace_id=TRACE,
        span_id="00f067aa0ba902b7",
        timestamp=_at(0),
    )
    diagnostic = TelemetryRecord(
        timestamp=_at(8),
        observed_timestamp=_at(8.001),
        severity_number=SeverityNumber.ERROR,
        body="Target write failed: table is locked",
        attributes={"weevr.diagnostic.code": "E103", "weevr.node.path": "sales/orders"},
        trace_id=TRACE,
        span_id="c8be7c827a314442",
        trace_flags=1,
        event_name=EventName.DIAGNOSTIC,
        dropped_attributes_count=3,
    )
    structured_body = TelemetryRecord(
        timestamp=_at(8.5),
        severity_number=SeverityNumber.WARN,
        body={"message": "retrying", "attempts": [1, 2], "last": None},
        trace_id=TRACE,
        trace_flags=1,
        event_name=EventName.LOG,
    )
    no_trace = TelemetryRecord(
        timestamp=_at(9.25),
        severity_number=SeverityNumber.DEBUG,
        severity_text="debug",
        body="config not loaded",
        event_name=EventName.LOG,
    )
    return [started, diagnostic, structured_body, no_trace]


# -- mapping OTLP back into weevr's models (what a receiver sees) -------------


def _nanos_to_datetime(nanos: int) -> datetime | None:
    if nanos == 0:
        return None
    return EPOCH + timedelta(microseconds=nanos // 1_000)


def _value(value: AnyValue) -> Any:
    kind = value.WhichOneof("value")
    if kind is None:
        return None
    if kind == "array_value":
        return [_value(item) for item in value.array_value.values]
    if kind == "kvlist_value":
        return _attributes(value.kvlist_value.values)
    return getattr(value, kind)


def _attributes(pairs: Sequence[KeyValue]) -> dict[str, Any]:
    return {pair.key: _value(pair.value) for pair in pairs}


_STATUS = {0: SpanStatus.UNSET, 1: SpanStatus.OK, 2: SpanStatus.ERROR}


def _span_back(pb: PbSpan) -> ExecutionSpan:
    start = _nanos_to_datetime(pb.start_time_unix_nano)
    assert start is not None
    return ExecutionSpan(
        trace_id=pb.trace_id.hex(),
        span_id=pb.span_id.hex(),
        parent_span_id=pb.parent_span_id.hex() or None,
        name=pb.name,
        status=_STATUS[pb.status.code],
        status_message=pb.status.message or None,
        start_time=start,
        end_time=_nanos_to_datetime(pb.end_time_unix_nano),
        attributes=_attributes(pb.attributes),
        events=[
            SpanEvent(
                name=event.name,
                timestamp=_nanos_to_datetime(event.time_unix_nano),
                attributes=_attributes(event.attributes),
            )
            for event in pb.events
        ],
        kind=SpanKind[PbSpan.SpanKind.Name(pb.kind).removeprefix("SPAN_KIND_")],
        trace_flags=1,  # an exported span is a sampled span
        trace_state=pb.trace_state or None,
        links=[
            SpanLink(
                trace_id=link.trace_id.hex(),
                span_id=link.span_id.hex(),
                attributes=_attributes(link.attributes),
                dropped_attributes_count=link.dropped_attributes_count,
            )
            for link in pb.links
        ],
        dropped_attributes_count=pb.dropped_attributes_count,
        dropped_events_count=pb.dropped_events_count,
        dropped_links_count=pb.dropped_links_count,
    )


def _on_the_wire_spans(spans: Sequence[ReadableSpan]) -> ExportTraceServiceRequest:
    request = ExportTraceServiceRequest()
    request.ParseFromString(encode_spans(spans).SerializeToString())
    return request


def _on_the_wire_logs(records: Sequence[ReadableLogRecord]) -> ExportLogsServiceRequest:
    request = ExportLogsServiceRequest()
    request.ParseFromString(encode_logs(records).SerializeToString())
    return request


def _run(
    sink: OtlpSink,
    records: Sequence[TelemetryRecord],
    telemetry: RunTelemetry | None,
) -> None:
    sink.open(_info())
    for record in records:
        sink.emit(record)
    sink.receive_telemetry(telemetry)
    sink.close(_summary())


@pytest.fixture
def exporters() -> tuple[InMemorySpanExporter, InMemoryLogRecordExporter]:
    return InMemorySpanExporter(), InMemoryLogRecordExporter()


def _sink(
    exporters: tuple[InMemorySpanExporter, InMemoryLogRecordExporter], **kwargs: Any
) -> OtlpSink:
    spans, logs = exporters
    return OtlpSink(span_exporter=spans, log_exporter=logs, **kwargs)


class TestLosslessMapping:
    def test_every_span_field_and_link_survives(self, exporters: Any) -> None:
        telemetry = _telemetry()
        _run(_sink(exporters), _records(), telemetry)

        request = _on_the_wire_spans(exporters[0].get_finished_spans())
        [resource_spans] = request.resource_spans
        [scope_spans] = resource_spans.scope_spans
        back = [_span_back(span) for span in scope_spans.spans]

        assert back == telemetry.to_spans()

    def test_every_record_field_survives(self, exporters: Any) -> None:
        records = _records()
        _run(_sink(exporters), records, _telemetry())

        request = _on_the_wire_logs(exporters[1].get_finished_logs())
        [resource_logs] = request.resource_logs
        [scope_logs] = resource_logs.scope_logs
        back = [
            TelemetryRecord(
                timestamp=_nanos_to_datetime(log.time_unix_nano),
                observed_timestamp=_nanos_to_datetime(log.observed_time_unix_nano),
                severity_number=SeverityNumber(log.severity_number),
                severity_text=log.severity_text,
                body=_value(log.body),
                attributes=_attributes(log.attributes),
                trace_id=log.trace_id.hex() or None,
                span_id=log.span_id.hex() or None,
                trace_flags=log.flags,
                event_name=EventName(log.event_name),
                dropped_attributes_count=log.dropped_attributes_count,
            )
            for log in scope_logs.log_records
        ]

        assert back == records

    def test_resource_and_scope_survive_on_spans_and_records(self, exporters: Any) -> None:
        telemetry = _telemetry()
        _run(_sink(exporters), _records(), telemetry)

        spans = _on_the_wire_spans(exporters[0].get_finished_spans()).resource_spans
        logs = _on_the_wire_logs(exporters[1].get_finished_logs()).resource_logs
        expected = {"service.name": "weevr", **telemetry.resource.attributes}
        for resource, scopes in [
            (spans[0].resource, spans[0].scope_spans),
            (logs[0].resource, logs[0].scope_logs),
        ]:
            assert _attributes(resource.attributes) == expected
            [scoped] = scopes
            assert (scoped.scope.name, scoped.scope.version) == ("weevr", "2.0.0a3")
            assert _attributes(scoped.scope.attributes) == {}


class TestResource:
    def test_service_name_comes_from_the_environment(
        self, exporters: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("OTEL_SERVICE_NAME", "nightly-loads")
        _run(_sink(exporters), _records(), _telemetry())

        [span] = exporters[0].get_finished_spans()[:1]
        assert span.resource.attributes["service.name"] == "nightly-loads"

    def test_a_run_without_spans_exports_its_records_with_the_run_identity(
        self, exporters: Any
    ) -> None:
        _run(_sink(exporters), _records(), None)

        assert exporters[0].get_finished_spans() == ()
        logs = exporters[1].get_finished_logs()
        assert len(logs) == len(_records())
        assert dict(logs[0].resource.attributes) == {
            "service.name": "weevr",
            "weevr.project.id": "p-1",
            "weevr.project.name": "retail",
            "weevr.engine.version": "2.0.0a3",
        }
        assert logs[0].instrumentation_scope is not None
        assert logs[0].instrumentation_scope.name == "weevr"
        assert logs[0].instrumentation_scope.version == "2.0.0a3"


class TestDelivery:
    def test_it_is_a_run_artifact_sink_that_writes_no_artifacts(self) -> None:
        sink = OtlpSink()
        assert isinstance(sink, RunArtifactSink)
        assert sink.artifacts() == []

    def test_name_and_level(self) -> None:
        assert (OtlpSink().name, OtlpSink().level) == ("otlp", "standard")
        sink = OtlpSink(name="collector", level=LogLevel.VERBOSE)
        assert (sink.name, sink.level) == ("collector", "verbose")

    def test_records_are_exported_in_batches(self, exporters: Any) -> None:
        class Counting(InMemoryLogRecordExporter):
            batches: list[int] = []

            def export(self, batch: Sequence[ReadableLogRecord]) -> LogRecordExportResult:
                self.batches.append(len(batch))
                return super().export(batch)

        logs = Counting()
        sink = OtlpSink(span_exporter=exporters[0], log_exporter=logs, batch_size=3)
        records = _records() * 2

        _run(sink, records, _telemetry())

        assert logs.batches == [3, 3, 2]
        assert len(logs.get_finished_logs()) == 8

    def test_each_run_exports_only_its_own_records(self, exporters: Any) -> None:
        sink = _sink(exporters)
        _run(sink, _records(), _telemetry())
        exporters[1].clear()

        _run(sink, _records()[:1], None)

        assert len(exporters[1].get_finished_logs()) == 1

    def test_given_exporters_stay_open_across_runs(self, exporters: Any) -> None:
        sink = _sink(exporters)
        _run(sink, _records(), _telemetry())
        _run(sink, _records(), _telemetry())

        assert len(exporters[1].get_finished_logs()) == 2 * len(_records())

    def test_a_failed_export_raises_after_trying_both(self, exporters: Any) -> None:
        class Failing(SpanExporter):
            def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
                return SpanExportResult.FAILURE

        sink = OtlpSink(span_exporter=Failing(), log_exporter=exporters[1])

        with pytest.raises(RuntimeError, match="OTLP export of spans failed"):
            _run(sink, _records(), _telemetry())
        assert len(exporters[1].get_finished_logs()) == len(_records())

    def test_a_failed_log_export_raises(self, exporters: Any) -> None:
        class Failing(InMemoryLogRecordExporter):
            def export(self, batch: Sequence[ReadableLogRecord]) -> LogRecordExportResult:
                return LogRecordExportResult.FAILURE

        sink = OtlpSink(span_exporter=exporters[0], log_exporter=Failing())

        with pytest.raises(RuntimeError, match="OTLP export of records failed"):
            _run(sink, _records(), _telemetry())


class TestDefaultExporters:
    def test_a_declared_endpoint_gets_the_signal_paths(self) -> None:
        sink = OtlpSink(endpoint="http://collector:4318/")
        sink.open(_info())
        try:
            spans, logs = sink.exporters
            assert spans._endpoint == "http://collector:4318/v1/traces"  # type: ignore[attr-defined]
            assert logs._endpoint == "http://collector:4318/v1/logs"  # type: ignore[attr-defined]
        finally:
            sink.receive_telemetry(None)
            sink.close(_summary())

    def test_exporters_it_built_are_shut_down_at_close(self) -> None:
        sink = OtlpSink(endpoint="http://127.0.0.1:9")
        sink.open(_info())
        spans, logs = sink.exporters
        sink.receive_telemetry(None)
        sink.close(_summary())  # nothing to export: no network call

        assert spans._shutdown  # type: ignore[attr-defined]
        assert logs._shutdown  # type: ignore[attr-defined]


class TestMissingExtra:
    @pytest.fixture
    def without_otel(self, monkeypatch: pytest.MonkeyPatch) -> None:
        for name in [n for n in sys.modules if n.startswith("opentelemetry")]:
            monkeypatch.delitem(sys.modules, name)
        monkeypatch.setitem(sys.modules, "opentelemetry", None)

    @pytest.mark.usefixtures("without_otel")
    def test_open_names_the_extra(self) -> None:
        sink = OtlpSink()

        with pytest.raises(ImportError, match=r"pip install 'weevr\[otlp\]'"):
            sink.open(_info())

    @pytest.mark.usefixtures("without_otel")
    def test_after_a_failed_open_the_run_goes_on_quietly(self) -> None:
        sink = OtlpSink()
        with pytest.raises(ImportError):
            sink.open(_info())

        for record in _records():
            sink.emit(record)
        sink.receive_telemetry(_telemetry())
        sink.close(_summary())

    def test_the_extra_is_named_once(self) -> None:
        assert EXTRA == "weevr[otlp]"


class TestDeclaration:
    def test_a_telemetry_block_declares_an_otlp_sink(self) -> None:
        config = TelemetryConfig.model_validate(
            {"sinks": {"traces": {"type": "otlp", "endpoint": "http://c:4318", "level": "verbose"}}}
        )

        declaration = config.sinks["traces"]
        assert isinstance(declaration, OtlpSinkDeclaration)
        assert declaration.endpoint == "http://c:4318"

    def test_endpoint_is_optional(self) -> None:
        assert OtlpSinkDeclaration(type="otlp").endpoint is None

    def test_the_builder_takes_name_level_and_endpoint(self) -> None:
        declaration = OtlpSinkDeclaration(type="otlp", level=LogLevel.MINIMAL, endpoint="http://c")

        sink = build_otlp_sink("traces", declaration)

        assert (sink.name, sink.level, sink.endpoint) == ("traces", "minimal", "http://c")

    def test_the_builder_defaults_to_standard(self) -> None:
        sink = build_otlp_sink("traces", OtlpSinkDeclaration(type="otlp"))

        assert (sink.level, sink.endpoint) == ("standard", None)
