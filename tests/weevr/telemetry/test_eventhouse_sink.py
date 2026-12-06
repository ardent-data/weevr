"""The eventhouse sink: a run's spans and records streamed into two Eventhouse tables."""

from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import ValidationError

from weevr.model.execution import LogLevel
from weevr.model.telemetry import EventhouseSinkDeclaration, TelemetryConfig
from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord
from weevr.telemetry.sink import RunArtifactSink, RunContextInfo
from weevr.telemetry.sinks.eventhouse import (
    EXTRA,
    MAX_REQUEST_BYTES,
    RECORD_COLUMNS,
    SPAN_COLUMNS,
    EventhouseSink,
    build_eventhouse_sink,
)
from weevr.telemetry.span import (
    ExecutionSpan,
    InstrumentationScope,
    Resource,
    SpanEvent,
    SpanLink,
    SpanStatus,
)
from weevr.telemetry.summary import RunSummary
from weevr.telemetry.tree import RunTelemetry, ThreadNode

URI = "https://trd-example.z2.kusto.fabric.microsoft.com"
TRACE = "0af7651916cd43dd8448eb211c80319c"
T0 = datetime(2026, 12, 5, 9, 30, 12, 345678, tzinfo=UTC)


@dataclass
class Response:
    status_code: int = 200
    text: str = ""


@dataclass
class Session:
    """Records every POST; answers each with the next queued response, else 200."""

    calls: list[dict[str, Any]] = field(default_factory=list)
    responses: list[Response] = field(default_factory=list)

    def post(self, url: str, **kwargs: Any) -> Response:
        self.calls.append({"url": url, **kwargs})
        return self.responses.pop(0) if self.responses else Response()

    def ingests(self, table: str) -> list[dict[str, Any]]:
        return [c for c in self.calls if f"/v1/rest/ingest/eh_db/{table}?" in c["url"]]

    def rows(self, table: str) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        for call in self.ingests(table):
            found.extend(json.loads(line) for line in call["data"].decode().splitlines())
        return found

    def commands(self) -> list[str]:
        return [c["json"]["csl"] for c in self.calls if c["url"].endswith("/v1/rest/mgmt")]


def _info(correlation_id: str | None = "nightly-42") -> RunContextInfo:
    return RunContextInfo(
        run_id=TRACE,
        trace_id=TRACE,
        correlation_id=correlation_id,
        mode="execute",
        config_kind="thread",
        config_name="orders",
        started_at=T0,
    )


def _summary() -> RunSummary:
    return RunSummary(run_id=TRACE, config_name="orders", config_kind="thread", status="success")


def _telemetry() -> RunTelemetry:
    span = ExecutionSpan(
        trace_id=TRACE,
        span_id="b7ad6b7169203331",
        name="thread:orders",
        status=SpanStatus.ERROR,
        status_message="Target write failed",
        start_time=T0,
        end_time=T0 + timedelta(seconds=2.5),
        attributes={"weevr.rows.written": 10},
        events=[SpanEvent(name="retry", timestamp=T0, attributes={"weevr.attempt": 2})],
        links=[SpanLink(trace_id=TRACE, span_id="00f067aa0ba902b7")],
    )
    return RunTelemetry(
        trace_id=TRACE,
        root=ThreadNode(span=span, status="failure"),
        resource=Resource(attributes={"weevr.project.name": "retail"}),
        scope=InstrumentationScope(name="weevr", version="2.0.0a3"),
    )


def _records(count: int = 2) -> list[TelemetryRecord]:
    return [
        TelemetryRecord.create(
            EventName.LOG,
            {"weevr.node.path": "orders", "weevr.i": i, "weevr.none": None},
            body={"message": f"line {i}", "list": [1, None]},
            severity=SeverityNumber.WARN,
            trace_id=TRACE,
            span_id="b7ad6b7169203331",
            timestamp=T0 + timedelta(milliseconds=i),
        )
        for i in range(count)
    ]


def _sink(session: Session, **kwargs: Any) -> EventhouseSink:
    return EventhouseSink(
        uri=URI,
        database="eh_db",
        token_provider=lambda: "tok-1",
        session=session,
        **kwargs,
    )


def _run(sink: EventhouseSink, records: list[TelemetryRecord], telemetry: Any) -> None:
    sink.open(_info())
    for record in records:
        sink.emit(record)
    sink.receive_telemetry(telemetry)
    sink.close(_summary())


class TestTables:
    def test_record_columns_cover_every_record_field(self) -> None:
        columns = {name for name, _ in RECORD_COLUMNS}
        assert set(TelemetryRecord.model_fields) <= columns
        assert {"run_id", "correlation_id"} <= columns

    def test_span_columns_cover_every_span_field(self) -> None:
        columns = {name for name, _ in SPAN_COLUMNS}
        assert set(ExecutionSpan.model_fields) | set(ExecutionSpan.model_computed_fields) <= columns
        assert {"resource", "scope_name", "scope_version", "run_id", "correlation_id"} <= columns

    def test_tables_are_created_with_create_merge_once_per_sink(self) -> None:
        session = Session()
        sink = _sink(session)
        _run(sink, _records(), _telemetry())
        _run(sink, _records(), _telemetry())

        commands = session.commands()
        assert len(commands) == 2
        assert commands[0].startswith(".create-merge table ['weevr_records'] (")
        assert "['timestamp']:datetime" in commands[0]
        assert "['attributes']:dynamic" in commands[0]
        assert commands[1].startswith(".create-merge table ['weevr_spans'] (")
        assert "['duration_ms']:real" in commands[1]

    def test_tables_are_named_by_the_declaration(self) -> None:
        session = Session()
        _run(
            _sink(session, records_table="ops_logs", spans_table="ops_spans"),
            _records(),
            _telemetry(),
        )

        assert len(session.ingests("ops_logs")) == 1
        assert len(session.ingests("ops_spans")) == 1


class TestRows:
    def test_records_land_with_their_run(self) -> None:
        session = Session()
        records = _records()
        _run(_sink(session), records, _telemetry())

        rows = session.rows("weevr_records")
        assert len(rows) == 2
        first = rows[0]
        assert first["event_name"] == "log"
        assert first["trace_id"] == TRACE
        assert first["severity_number"] == 13
        assert first["attributes"]["weevr.none"] is None
        assert first["body"] == {"message": "line 0", "list": [1, None]}
        assert first["timestamp"] == "2026-12-05T09:30:12.345678Z"
        assert (first["run_id"], first["correlation_id"]) == (TRACE, "nightly-42")
        assert set(first) == {name for name, _ in RECORD_COLUMNS}

    def test_spans_land_with_resource_and_scope(self) -> None:
        session = Session()
        _run(_sink(session), _records(), _telemetry())

        [row] = session.rows("weevr_spans")
        assert row["name"] == "thread:orders"
        assert row["status"] == "ERROR"
        assert row["duration_ms"] == 2500.0
        assert row["events"][0]["attributes"] == {"weevr.attempt": 2}
        assert row["links"][0]["span_id"] == "00f067aa0ba902b7"
        assert row["resource"] == {"weevr.project.name": "retail"}
        assert (row["scope_name"], row["scope_version"]) == ("weevr", "2.0.0a3")
        assert row["correlation_id"] == "nightly-42"
        assert set(row) == {name for name, _ in SPAN_COLUMNS}

    def test_a_run_without_spans_writes_records_only(self) -> None:
        session = Session()
        _run(_sink(session), _records(), None)

        assert len(session.rows("weevr_records")) == 2
        assert session.ingests("weevr_spans") == []

    def test_each_run_writes_only_its_own_records(self) -> None:
        session = Session()
        sink = _sink(session)
        _run(sink, _records(3), None)
        _run(sink, _records(1), None)

        assert len(session.rows("weevr_records")) == 4

    def test_nothing_to_write_sends_nothing(self) -> None:
        session = Session()
        _run(_sink(session), [], None)

        assert session.calls == []


class TestRequests:
    def test_streaming_ingest_request(self) -> None:
        session = Session()
        _run(_sink(session), _records(), None)

        [call] = session.ingests("weevr_records")
        assert call["url"] == f"{URI}/v1/rest/ingest/eh_db/weevr_records?streamFormat=MultiJSON"
        assert call["headers"]["Authorization"] == "Bearer tok-1"
        assert call["headers"]["Content-Type"] == "application/json"
        assert call["timeout"] > 0

    def test_rows_are_batched_under_the_request_limit(self) -> None:
        session = Session()
        records = _records(40)
        _run(_sink(session, max_request_bytes=2_000), records, None)

        calls = session.ingests("weevr_records")
        assert len(calls) > 1
        assert all(len(c["data"]) <= 2_000 for c in calls)
        assert len(session.rows("weevr_records")) == 40

    def test_the_default_limit_is_under_four_megabytes(self) -> None:
        assert MAX_REQUEST_BYTES < 4 * 1024 * 1024

    def test_the_token_is_fetched_at_export_time(self) -> None:
        tokens = iter(["first", "second"])
        session = Session()
        sink = EventhouseSink(
            uri=URI, database="eh_db", token_provider=lambda: next(tokens), session=session
        )
        _run(sink, _records(), None)

        assert {c["headers"]["Authorization"] for c in session.calls} == {"Bearer first"}

    def test_a_trailing_slash_on_the_uri_is_ignored(self) -> None:
        session = Session()
        sink = EventhouseSink(
            uri=URI + "/", database="eh_db", token_provider=lambda: "t", session=session
        )
        _run(sink, _records(), None)

        assert session.ingests("weevr_records")[0]["url"].startswith(f"{URI}/v1/rest/ingest/")


class TestFailures:
    def test_a_refused_ingest_raises_with_the_service_message(self) -> None:
        session = Session(responses=[Response(), Response(), Response(403, "Forbidden: no access")])

        with pytest.raises(RuntimeError, match="weevr_records.*403.*Forbidden: no access"):
            _run(_sink(session), _records(), _telemetry())

    def test_streaming_turned_off_names_the_policy(self) -> None:
        refused = Response(400, "Streaming ingestion policy is not enabled for the table")
        session = Session(responses=[Response(), Response(), refused])

        with pytest.raises(RuntimeError, match="streaming ingestion policy"):
            _run(_sink(session), _records(), _telemetry())

    def test_spans_are_still_written_when_records_fail(self) -> None:
        session = Session(responses=[Response(), Response(), Response(500, "boom")])

        with pytest.raises(RuntimeError):
            _run(_sink(session), _records(), _telemetry())
        assert len(session.ingests("weevr_spans")) == 1

    def test_a_failed_table_create_raises_and_is_retried_next_run(self) -> None:
        session = Session(responses=[Response(401, "Unauthorized")])
        sink = _sink(session)

        with pytest.raises(RuntimeError, match="401"):
            _run(sink, _records(), None)
        _run(sink, _records(), None)

        assert len(session.commands()) == 3

    def test_after_a_failed_open_the_run_goes_on_quietly(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setitem(sys.modules, "requests", None)
        sink = EventhouseSink(uri=URI, database="eh_db", token_provider=lambda: "t")

        with pytest.raises(ImportError, match=r"pip install 'weevr\[eventhouse\]'"):
            sink.open(_info())
        for record in _records():
            sink.emit(record)
        sink.receive_telemetry(_telemetry())
        sink.close(_summary())

    def test_the_extra_is_named_once(self) -> None:
        assert EXTRA == "weevr[eventhouse]"


class TestTokens:
    def test_without_a_provider_fabric_supplies_the_token(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class Credentials:
            @staticmethod
            def getToken(audience: str) -> str:  # noqa: N802 - Fabric's name
                return f"fabric:{audience}"

        class NotebookUtils:
            credentials = Credentials()

        monkeypatch.setitem(sys.modules, "notebookutils", NotebookUtils())
        session = Session()
        _run(EventhouseSink(uri=URI, database="eh_db", session=session), _records(), None)

        assert session.calls[0]["headers"]["Authorization"] == "Bearer fabric:kusto"

    def test_outside_fabric_without_azure_identity_it_says_what_to_do(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setitem(sys.modules, "notebookutils", None)
        monkeypatch.setitem(sys.modules, "azure.identity", None)
        sink = EventhouseSink(uri=URI, database="eh_db", session=Session())

        with pytest.raises(RuntimeError, match="token_provider"):
            _run(sink, _records(), None)


class TestDelivery:
    def test_it_is_a_run_artifact_sink_that_writes_no_artifacts(self) -> None:
        sink = EventhouseSink(uri=URI, database="eh_db")
        assert isinstance(sink, RunArtifactSink)
        assert sink.artifacts() == []

    def test_name_and_level(self) -> None:
        sink = EventhouseSink(uri=URI, database="eh_db")
        assert (sink.name, sink.level) == ("eventhouse", "standard")


class TestDeclaration:
    def test_a_telemetry_block_declares_an_eventhouse_sink(self) -> None:
        config = TelemetryConfig.model_validate(
            {
                "sinks": {
                    "eh": {
                        "type": "eventhouse",
                        "uri": URI,
                        "database": "eh_db",
                        "records_table": "logs",
                        "level": "verbose",
                    }
                }
            }
        )

        declaration = config.sinks["eh"]
        assert isinstance(declaration, EventhouseSinkDeclaration)
        assert (declaration.records_table, declaration.spans_table) == ("logs", "weevr_spans")

    @pytest.mark.parametrize(
        "changes",
        [
            {"uri": "http://plain.example.com"},
            {"database": ""},
            {"records_table": "bad name;drop"},
            {"spans_table": "x']"},
        ],
    )
    def test_bad_values_are_refused(self, changes: dict[str, str]) -> None:
        fields = {"type": "eventhouse", "uri": URI, "database": "eh_db", **changes}

        with pytest.raises(ValidationError):
            EventhouseSinkDeclaration.model_validate(fields)

    def test_the_builder_takes_every_setting(self) -> None:
        declaration = EventhouseSinkDeclaration(
            type="eventhouse",
            uri=URI,
            database="eh_db",
            records_table="logs",
            spans_table="traces",
            level=LogLevel.MINIMAL,
        )

        sink = build_eventhouse_sink("eh", declaration)

        assert (sink.name, sink.level) == ("eh", "minimal")
        assert (sink.uri, sink.database) == (URI, "eh_db")
        assert (sink.records_table, sink.spans_table) == ("logs", "traces")


class TestTransportErrors:
    def test_a_dropped_connection_doesnt_stop_the_other_table(self) -> None:
        class Dropping(Session):
            def post(self, url: str, **kwargs: Any) -> Response:
                if "/v1/rest/ingest/eh_db/weevr_records" in url:
                    self.calls.append({"url": url, **kwargs})
                    raise ConnectionError("connection reset by peer")
                return super().post(url, **kwargs)

        session = Dropping()

        with pytest.raises(RuntimeError, match="weevr_records failed: connection reset by peer"):
            _run(_sink(session), _records(), _telemetry())
        assert len(session.ingests("weevr_spans")) == 1
