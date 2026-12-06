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
from opentelemetry.sdk.util.instrumentation import InstrumentationScope as OtelScope

from weevr.model.execution import LogLevel
from weevr.model.telemetry import OtlpSinkDeclaration, TelemetryConfig
from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord
from weevr.telemetry.sink import RunArtifactSink, RunContextInfo
from weevr.telemetry.sinks.otlp import (
    EVENT_NAME_ATTRIBUTE,
    EXTRA,
    OtlpSink,
    build_otlp_sink,
    otel_resource,
    to_otel_record,
)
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
        exported = list(scope_logs.log_records)
        names = [_attributes(log.attributes)[EVENT_NAME_ATTRIBUTE] for log in exported]
        assert names == [log.event_name for log in exported]
        back = [
            TelemetryRecord(
                timestamp=_nanos_to_datetime(log.time_unix_nano),
                observed_timestamp=_nanos_to_datetime(log.observed_time_unix_nano),
                severity_number=SeverityNumber(log.severity_number),
                severity_text=log.severity_text,
                body=_value(log.body),
                attributes={
                    k: v
                    for k, v in _attributes(log.attributes).items()
                    if k != EVENT_NAME_ATTRIBUTE
                },
                trace_id=log.trace_id.hex() or None,
                span_id=log.span_id.hex() or None,
                trace_flags=log.flags,
                event_name=EventName(log.event_name),
                dropped_attributes_count=log.dropped_attributes_count,
            )
            for log in exported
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

        with pytest.raises(RuntimeError, match="OTLP export to the given exporters failed: spans"):
            _run(sink, _records(), _telemetry())
        assert len(exporters[1].get_finished_logs()) == len(_records())

    def test_a_failed_log_export_raises(self, exporters: Any) -> None:
        class Failing(InMemoryLogRecordExporter):
            def export(self, batch: Sequence[ReadableLogRecord]) -> LogRecordExportResult:
                return LogRecordExportResult.FAILURE

        sink = OtlpSink(span_exporter=exporters[0], log_exporter=Failing())

        with pytest.raises(
            RuntimeError, match="OTLP export to the given exporters failed: records"
        ):
            _run(sink, _records(), _telemetry())


class _FakeExporter:
    """Stands in for an OTLP/HTTP exporter: records its arguments and shutdown."""

    built: list[_FakeExporter] = []
    fail_on: str | None = None
    success: Any = None  # each subclass's export result

    def __init__(self, **kwargs: Any) -> None:
        if type(self).__name__ == _FakeExporter.fail_on:
            raise ValueError("bad exporter settings")
        self.kwargs = kwargs
        self.shut = False
        _FakeExporter.built.append(self)

    def export(self, batch: Any) -> Any:
        self.exported = getattr(self, "exported", 0) + len(batch)
        return self.success

    def shutdown(self) -> None:
        self.shut = True


class FakeSpanExporter(_FakeExporter):
    success = SpanExportResult.SUCCESS


class FakeLogExporter(_FakeExporter):
    success = LogRecordExportResult.SUCCESS


@pytest.fixture
def fake_exporters(monkeypatch: pytest.MonkeyPatch) -> list[_FakeExporter]:
    _FakeExporter.built = []
    _FakeExporter.fail_on = None
    monkeypatch.setattr(
        "opentelemetry.exporter.otlp.proto.http.trace_exporter.OTLPSpanExporter",
        FakeSpanExporter,
    )
    monkeypatch.setattr(
        "opentelemetry.exporter.otlp.proto.http.log_exporter.OTLPLogExporter", FakeLogExporter
    )
    return _FakeExporter.built


class TestDefaultExporters:
    def test_a_declared_endpoint_gets_the_signal_paths(
        self, fake_exporters: list[_FakeExporter]
    ) -> None:
        _run(OtlpSink(endpoint="http://collector:4318/"), _records(), _telemetry())

        spans, logs = fake_exporters
        assert spans.kwargs == {"endpoint": "http://collector:4318/v1/traces", "headers": None}
        assert logs.kwargs == {"endpoint": "http://collector:4318/v1/logs", "headers": None}

    def test_per_signal_endpoints_take_the_place_of_the_base(
        self, fake_exporters: list[_FakeExporter]
    ) -> None:
        sink = OtlpSink(
            endpoint="http://ignored:4318",
            traces_endpoint="https://dce.example/streams/Microsoft-OTLP-Traces/otlp/v1/traces",
            logs_endpoint="https://dce.example/streams/Microsoft-OTLP-Logs/otlp/v1/logs",
        )
        _run(sink, _records(), _telemetry())

        assert [e.kwargs["endpoint"] for e in fake_exporters] == [
            "https://dce.example/streams/Microsoft-OTLP-Traces/otlp/v1/traces",
            "https://dce.example/streams/Microsoft-OTLP-Logs/otlp/v1/logs",
        ]

    def test_without_an_endpoint_the_environment_decides(
        self, fake_exporters: list[_FakeExporter]
    ) -> None:
        _run(OtlpSink(), _records(), _telemetry())

        assert [e.kwargs for e in fake_exporters] == [
            {"endpoint": None, "headers": None},
            {"endpoint": None, "headers": None},
        ]

    def test_exporters_are_built_per_export_and_shut_down(
        self, fake_exporters: list[_FakeExporter]
    ) -> None:
        sink = OtlpSink(endpoint="http://collector:4318")
        sink.open(_info())
        assert fake_exporters == []  # nothing built until the run is exported

        sink.receive_telemetry(_telemetry())
        sink.close(_summary())

        assert [e.shut for e in fake_exporters] == [True, True]
        assert fake_exporters[0].exported == len(_telemetry().to_spans())

    def test_a_given_exporter_is_used_and_only_the_other_is_built(
        self, fake_exporters: list[_FakeExporter], exporters: Any
    ) -> None:
        _run(OtlpSink(span_exporter=exporters[0]), _records(), _telemetry())

        assert [type(e).__name__ for e in fake_exporters] == ["FakeLogExporter"]
        assert len(exporters[0].get_finished_spans()) == len(_telemetry().to_spans())

    def test_a_half_built_pair_is_shut_down(self, fake_exporters: list[_FakeExporter]) -> None:
        _FakeExporter.fail_on = "FakeLogExporter"

        with pytest.raises(ValueError, match="bad exporter settings"):
            _run(OtlpSink(), _records(), _telemetry())
        [spans] = fake_exporters
        assert spans.shut


class TestHeadersProvider:
    def test_headers_are_fetched_for_each_export(self, fake_exporters: list[_FakeExporter]) -> None:
        tokens = iter(["first", "second"])
        sink = OtlpSink(
            endpoint="https://dce.example",
            headers_provider=lambda: {"Authorization": f"Bearer {next(tokens)}"},
        )
        _run(sink, _records(), _telemetry())
        _run(sink, _records(), _telemetry())

        assert [e.kwargs["headers"] for e in fake_exporters] == [
            {"Authorization": "Bearer first"},
            {"Authorization": "Bearer first"},
            {"Authorization": "Bearer second"},
            {"Authorization": "Bearer second"},
        ]

    def test_a_provider_with_both_exporters_given_is_refused(self, exporters: Any) -> None:
        with pytest.raises(ValueError, match="headers_provider"):
            OtlpSink(
                span_exporter=exporters[0],
                log_exporter=exporters[1],
                headers_provider=lambda: {},
            )

    def test_a_failing_provider_fails_the_export(self, fake_exporters: list[_FakeExporter]) -> None:
        def no_token() -> dict[str, str]:
            raise PermissionError("token request refused")

        with pytest.raises(PermissionError, match="token request refused"):
            _run(OtlpSink(headers_provider=no_token), _records(), _telemetry())
        assert fake_exporters == []

    def test_the_run_after_a_failed_export_exports(
        self, fake_exporters: list[_FakeExporter]
    ) -> None:
        answers = iter([PermissionError("token request refused"), {"Authorization": "Bearer t"}])

        def provider() -> dict[str, str]:
            answer = next(answers)
            if isinstance(answer, Exception):
                raise answer
            return answer

        sink = OtlpSink(headers_provider=provider)
        with pytest.raises(PermissionError):
            _run(sink, _records(), _telemetry())
        _run(sink, _records()[:1], _telemetry())

        spans, logs = fake_exporters
        assert (spans.exported, logs.exported) == (len(_telemetry().to_spans()), 1)


class TestEventNameAttribute:
    def test_every_record_also_carries_its_event_name(self, exporters: Any) -> None:
        _run(_sink(exporters), _records(), _telemetry())

        for log in exporters[1].get_finished_logs():
            assert log.log_record.attributes[EVENT_NAME_ATTRIBUTE] == log.log_record.event_name


class TestFailureMessages:
    def test_an_exporter_that_raises_doesnt_stop_the_other_signal(self, exporters: Any) -> None:
        class Raising(SpanExporter):
            def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
                raise ConnectionError("collector unreachable")

        sink = OtlpSink(span_exporter=Raising(), log_exporter=exporters[1])

        with pytest.raises(RuntimeError, match="spans: collector unreachable"):
            _run(sink, _records(), _telemetry())
        assert len(exporters[1].get_finished_logs()) == len(_records())

    def test_the_error_names_the_endpoint(self, fake_exporters: list[_FakeExporter]) -> None:
        class Failing(SpanExporter):
            def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
                return SpanExportResult.FAILURE

        sink = OtlpSink(endpoint="http://collector:4318", span_exporter=Failing())

        with pytest.raises(
            RuntimeError,
            match=r"OTLP export to http://collector:4318 failed: spans: the exporter reported",
        ):
            _run(sink, [], _telemetry())  # no records: only the span export runs

    def test_without_an_endpoint_the_error_names_the_settings(
        self, fake_exporters: list[_FakeExporter]
    ) -> None:
        class Failing(SpanExporter):
            def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
                return SpanExportResult.FAILURE

        sink = OtlpSink(span_exporter=Failing())

        with pytest.raises(RuntimeError, match=r"to the OTEL_EXPORTER_OTLP_\* settings failed"):
            _run(sink, [], _telemetry())


class TestPartialEndpointsAndShutdown:
    def test_a_signal_without_a_url_is_named_as_the_settings(
        self, fake_exporters: list[_FakeExporter], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(FakeSpanExporter, "success", SpanExportResult.FAILURE)
        sink = OtlpSink(traces_endpoint="https://dce.example/t")

        with pytest.raises(
            RuntimeError,
            match=r"to https://dce\.example/t and the OTEL_EXPORTER_OTLP_\* settings failed",
        ):
            _run(sink, [], _telemetry())

    def test_a_raising_shutdown_neither_stops_the_others_nor_hides_the_outcome(
        self, fake_exporters: list[_FakeExporter], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def broken_shutdown(self: _FakeExporter) -> None:
            raise OSError("socket already closed")

        monkeypatch.setattr(FakeSpanExporter, "shutdown", broken_shutdown)

        _run(OtlpSink(endpoint="http://collector:4318"), _records(), _telemetry())

        spans, logs = fake_exporters
        assert logs.shut
        assert spans.exported == len(_telemetry().to_spans())


class TestLogRecordConstruction:
    def test_it_does_not_rely_on_the_frozen_dataclass_setattr(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Older Python 3.13 patch releases (Fabric Runtime 2.0's 3.13.11) break the
        # generated __setattr__ of a frozen, slotted dataclass for subclasses.
        def broken(self: Any, name: str, value: Any) -> None:
            raise TypeError("super(type, obj): obj is not an instance or subtype of type")

        monkeypatch.setattr(ReadableLogRecord, "__setattr__", broken)
        record = to_otel_record(_records()[0], otel_resource(Resource()), OtelScope("weevr", "1"))

        assert record.dropped_attributes == 0


class TestLogRecordEquality:
    def test_the_dropped_count_is_part_of_equality(self) -> None:
        resource = otel_resource(Resource())
        scope = OtelScope("weevr", "1")
        built = to_otel_record(_records()[0], resource, scope)
        record_cls: Any = type(built)  # the sink's subclass, which takes `dropped`
        inner = built.log_record

        same = record_cls(inner, resource, scope, dropped=2)
        again = record_cls(inner, resource, scope, dropped=2)
        other = record_cls(inner, resource, scope, dropped=5)

        assert same == again
        assert hash(same) == hash(again)
        assert same != other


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

    def test_a_missing_exporter_is_named_at_open(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setitem(
            sys.modules, "opentelemetry.exporter.otlp.proto.http.trace_exporter", None
        )

        with pytest.raises(ImportError, match=r"OTLP exporter.*pip install 'weevr\[otlp\]'"):
            OtlpSink().open(_info())

    def test_given_exporters_need_no_otlp_exporter(
        self, monkeypatch: pytest.MonkeyPatch, exporters: Any
    ) -> None:
        monkeypatch.setitem(
            sys.modules, "opentelemetry.exporter.otlp.proto.http.trace_exporter", None
        )

        _sink(exporters).open(_info())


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

    def test_the_builder_takes_per_signal_endpoints(self) -> None:
        declaration = OtlpSinkDeclaration.model_validate(
            {
                "type": "otlp",
                "traces_endpoint": "https://dce.example/t",
                "logs_endpoint": "https://dce.example/l",
            }
        )

        sink = build_otlp_sink("azmon", declaration)

        assert (sink.traces_endpoint, sink.logs_endpoint) == (
            "https://dce.example/t",
            "https://dce.example/l",
        )

    def test_the_error_names_per_signal_endpoints(
        self, fake_exporters: list[_FakeExporter], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(FakeSpanExporter, "success", SpanExportResult.FAILURE)
        sink = OtlpSink(
            traces_endpoint="https://dce.example/t", logs_endpoint="https://dce.example/l"
        )

        with pytest.raises(
            RuntimeError,
            match=r"to https://dce\.example/t and https://dce\.example/l failed: spans",
        ):
            _run(sink, [], _telemetry())  # the built span exporter reports failure

    def test_the_builder_defaults_to_standard(self) -> None:
        sink = build_otlp_sink("traces", OtlpSinkDeclaration(type="otlp"))

        assert (sink.level, sink.endpoint) == ("standard", None)
