"""Tests for the telemetry record, its event vocabulary and the JSON-line serializer."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from weevr.diagnostics.record import Category, Diagnostic, Severity
from weevr.telemetry.measurement import InstrumentKind, Measurement
from weevr.telemetry.payloads import LookupResult
from weevr.telemetry.record import (
    EVENTS,
    EventName,
    SeverityNumber,
    Stability,
    TelemetryRecord,
    validate_record,
)
from weevr.telemetry.serialize import from_json_line, to_json_line
from weevr.telemetry.span import ExecutionSpan
from weevr.telemetry.tree import ThreadNode, WeaveNode, node_measurements

TRACE = "0" * 31 + "1"
SPAN = "0" * 15 + "2"
T0 = datetime(2026, 12, 4, 9, 0, 0, tzinfo=UTC)
T1 = datetime(2026, 12, 4, 9, 0, 2, tzinfo=UTC)


class TestRecordFields:
    def test_record_mirrors_every_otel_log_record_field(self) -> None:
        assert list(TelemetryRecord.model_fields) == [
            "timestamp",
            "observed_timestamp",
            "severity_number",
            "severity_text",
            "body",
            "attributes",
            "trace_id",
            "span_id",
            "trace_flags",
            "event_name",
            "dropped_attributes_count",
        ]

    def test_record_has_no_status_field(self) -> None:
        assert "status" not in TelemetryRecord.model_fields

    def test_record_is_frozen(self) -> None:
        record = TelemetryRecord.create(EventName.LOG, body="hi")
        with pytest.raises(ValidationError):
            record.body = "changed"  # type: ignore[misc]


class TestVocabulary:
    def test_event_names(self) -> None:
        assert {e.value for e in EventName} == {
            "run_started",
            "node_started",
            "node_completed",
            "run_completed",
            "action_started",
            "action_completed",
            "step_planned",
            "step_stats",
            "diagnostic",
            "log",
        }

    def test_every_event_has_a_spec(self) -> None:
        assert set(EVENTS) == set(EventName)
        for name, spec in EVENTS.items():
            assert spec.name == name

    def test_every_event_starts_stable(self) -> None:
        assert {spec.stability for spec in EVENTS.values()} == {Stability.STABLE}

    @pytest.mark.parametrize(
        ("event", "attribute"),
        [
            (EventName.STEP_STATS, "weevr.step.extras"),
            (EventName.DIAGNOSTIC, "weevr.diagnostic.hint"),
            (EventName.DIAGNOSTIC, "weevr.diagnostic.file"),
        ],
    )
    def test_extras_are_experimental(self, event: EventName, attribute: str) -> None:
        assert EVENTS[event].attribute(attribute).stability is Stability.EXPERIMENTAL

    @pytest.mark.parametrize(
        ("event", "attribute"),
        [
            (EventName.STEP_STATS, "weevr.step.rows_in"),
            (EventName.STEP_STATS, "weevr.step.rows_out"),
            (EventName.DIAGNOSTIC, "weevr.diagnostic.code"),
            (EventName.DIAGNOSTIC, "weevr.diagnostic.name"),
            (EventName.DIAGNOSTIC, "weevr.diagnostic.category"),
        ],
    )
    def test_core_attributes_are_stable(self, event: EventName, attribute: str) -> None:
        assert EVENTS[event].attribute(attribute).stability is Stability.STABLE

    @pytest.mark.parametrize(
        "event",
        [
            EventName.NODE_COMPLETED,
            EventName.RUN_COMPLETED,
            EventName.ACTION_COMPLETED,
        ],
    )
    def test_completed_events_carry_status(self, event: EventName) -> None:
        spec = EVENTS[event].attribute("weevr.status")
        assert spec.required

    @pytest.mark.parametrize("event", [EventName.NODE_COMPLETED, EventName.ACTION_COMPLETED])
    def test_completed_events_carry_measurements(self, event: EventName) -> None:
        assert EVENTS[event].attribute("weevr.measurements").type == "array"

    def test_every_event_declares_the_stability_attribute(self) -> None:
        for spec in EVENTS.values():
            assert spec.attribute("weevr.stability").required

    def test_events_are_read_only(self) -> None:
        with pytest.raises(TypeError):
            EVENTS[EventName.LOG] = EVENTS[EventName.LOG]  # type: ignore[index]

    def test_unknown_attribute_lookup_raises(self) -> None:
        with pytest.raises(KeyError):
            EVENTS[EventName.LOG].attribute("weevr.nope")

    def test_deprecated_event_requires_a_removal_version(self) -> None:
        from weevr.telemetry.record import EventSpec

        with pytest.raises(ValidationError):
            EventSpec(name=EventName.LOG, stability=Stability.DEPRECATED, attributes=())

    def test_non_deprecated_event_rejects_a_removal_version(self) -> None:
        from weevr.telemetry.record import EventSpec

        with pytest.raises(ValidationError):
            EventSpec(
                name=EventName.LOG, stability=Stability.STABLE, removal_version="3.0", attributes=()
            )


class TestCreate:
    def test_stamps_the_stability_marker(self) -> None:
        record = TelemetryRecord.create(EventName.NODE_STARTED, {"weevr.node.kind": "thread"})
        assert record.attributes["weevr.stability"] == "stable"
        assert record.attributes["weevr.node.kind"] == "thread"

    def test_direct_construction_stamps_the_marker(self) -> None:
        record = TelemetryRecord(timestamp=T0, event_name=EventName.LOG)
        assert record.attributes["weevr.stability"] == "stable"

    def test_conflicting_marker_is_rejected(self) -> None:
        with pytest.raises(ValidationError):
            TelemetryRecord(
                timestamp=T0,
                event_name=EventName.LOG,
                attributes={"weevr.stability": "experimental"},
            )

    def test_unknown_event_name_is_rejected(self) -> None:
        with pytest.raises(ValidationError):
            TelemetryRecord(timestamp=T0, event_name="row_seen")  # type: ignore[arg-type]

    def test_defaults(self) -> None:
        record = TelemetryRecord.create(EventName.LOG, body="hello")
        assert record.severity_number is SeverityNumber.INFO
        assert record.severity_text == "INFO"
        assert record.timestamp.tzinfo is not None
        assert record.observed_timestamp == record.timestamp
        assert record.trace_id is None
        assert record.span_id is None
        assert record.trace_flags == 0
        assert record.dropped_attributes_count == 0

    def test_trace_context_marks_the_record_sampled(self) -> None:
        record = TelemetryRecord.create(EventName.LOG, trace_id=TRACE, span_id=SPAN)
        assert (record.trace_id, record.span_id, record.trace_flags) == (TRACE, SPAN, 1)

    def test_severity_text_follows_the_number(self) -> None:
        record = TelemetryRecord.create(EventName.LOG, severity=SeverityNumber.WARN)
        assert (record.severity_number, record.severity_text) == (13, "WARN")

    def test_explicit_timestamp(self) -> None:
        record = TelemetryRecord.create(EventName.LOG, timestamp=T0)
        assert record.timestamp == T0
        assert record.observed_timestamp == T0

    def test_create_does_not_mutate_the_callers_attributes(self) -> None:
        attributes = {"weevr.node.kind": "thread"}
        TelemetryRecord.create(EventName.NODE_STARTED, attributes)
        assert attributes == {"weevr.node.kind": "thread"}


def _completed(**attributes: object) -> TelemetryRecord:
    base: dict[str, object] = {
        "weevr.node.kind": "thread",
        "weevr.node.name": "t",
        "weevr.node.path": "l/w/t",
        "weevr.status": "success",
        "weevr.measurements": [],
    }
    base.update(attributes)
    return TelemetryRecord.create(EventName.NODE_COMPLETED, base, timestamp=T0)


class TestValidateRecord:
    def test_valid_record_has_no_problems(self) -> None:
        assert validate_record(_completed(**{"weevr.rows.read": 3})) == []

    def test_missing_required_attribute(self) -> None:
        attributes = dict(_completed().attributes)
        del attributes["weevr.status"]
        record = TelemetryRecord.create(EventName.NODE_COMPLETED, attributes)
        assert [(p.field, p.kind) for p in validate_record(record)] == [("weevr.status", "missing")]

    @pytest.mark.parametrize(
        ("attribute", "value"),
        [
            ("weevr.rows.read", "3"),
            ("weevr.rows.read", True),
            ("weevr.rows.read", 1.5),
            ("weevr.duration_ms", "fast"),
            ("weevr.status", 1),
            ("weevr.measurements", {}),
            ("weevr.rows.written", None),
        ],
    )
    def test_wrong_attribute_type(self, attribute: str, value: object) -> None:
        problems = validate_record(_completed(**{attribute: value}))
        assert [(p.field, p.kind) for p in problems] == [(attribute, "wrong_type")]

    def test_number_accepts_an_integer(self) -> None:
        assert validate_record(_completed(**{"weevr.duration_ms": 12})) == []

    def test_object_attribute(self) -> None:
        attributes = {
            "weevr.node.path": "l/w/t",
            "weevr.step.index": 0,
            "weevr.step.type": "filter",
            "weevr.step.scope": "main",
            "weevr.step.label": "x > 1",
            "weevr.step.settings": [],
        }
        record = TelemetryRecord.create(EventName.STEP_PLANNED, attributes)
        assert [(p.field, p.kind) for p in validate_record(record)] == [
            ("weevr.step.settings", "wrong_type")
        ]

    def test_body_on_an_event_without_one(self) -> None:
        record = _completed().model_copy(update={"body": "hello"})
        assert [(p.field, p.kind) for p in validate_record(record)] == [("body", "wrong_type")]

    def test_missing_body(self) -> None:
        record = TelemetryRecord.create(EventName.LOG)
        assert [(p.field, p.kind) for p in validate_record(record)] == [("body", "missing")]

    def test_log_and_diagnostic_records_are_valid(self) -> None:
        diagnostic = Diagnostic(
            code="C101", name="missing-field", severity="error", category="config", message="m"
        )
        assert validate_record(TelemetryRecord.create(EventName.LOG, body="hi")) == []
        assert validate_record(TelemetryRecord.from_diagnostic(diagnostic)) == []


class TestSeverity:
    def test_otel_numbers(self) -> None:
        assert [(s.name, int(s)) for s in SeverityNumber] == [
            ("TRACE", 1),
            ("DEBUG", 5),
            ("INFO", 9),
            ("WARN", 13),
            ("ERROR", 17),
            ("FATAL", 21),
        ]


class TestFromDiagnostic:
    def _diagnostic(self, severity: Severity = Severity.ERROR) -> Diagnostic:
        return Diagnostic(
            code="E113",
            name="observation-timeout",
            severity=severity,
            category=Category.PLATFORM,
            message="text that may change",
            node="l/w/t",
            step_index=2,
            step_type="filter",
            expected=("a", "b"),
            hint="retry",
        )

    def test_projects_code_name_and_category(self) -> None:
        record = TelemetryRecord.from_diagnostic(self._diagnostic(), trace_id=TRACE, span_id=SPAN)
        assert record.event_name is EventName.DIAGNOSTIC
        assert record.attributes["weevr.diagnostic.code"] == "E113"
        assert record.attributes["weevr.diagnostic.name"] == "observation-timeout"
        assert record.attributes["weevr.diagnostic.category"] == "platform"
        assert record.attributes["weevr.stability"] == "stable"
        assert record.body == self._diagnostic().message
        assert (record.trace_id, record.span_id) == (TRACE, SPAN)

    @pytest.mark.parametrize(
        ("severity", "number"),
        [
            (Severity.ERROR, SeverityNumber.ERROR),
            (Severity.WARNING, SeverityNumber.WARN),
            (Severity.INFO, SeverityNumber.INFO),
        ],
    )
    def test_maps_severity(self, severity: Severity, number: SeverityNumber) -> None:
        record = TelemetryRecord.from_diagnostic(self._diagnostic(severity))
        assert record.severity_number is number
        assert record.severity_text == number.name

    def test_carries_location_and_extras(self) -> None:
        attrs = TelemetryRecord.from_diagnostic(self._diagnostic()).attributes
        assert attrs["weevr.node.path"] == "l/w/t"
        assert attrs["weevr.diagnostic.step_index"] == 2
        assert attrs["weevr.diagnostic.step_type"] == "filter"
        assert attrs["weevr.diagnostic.expected"] == ["a", "b"]
        assert attrs["weevr.diagnostic.hint"] == "retry"

    def test_omits_unknown_fields(self) -> None:
        bare = Diagnostic(
            code="C101", name="missing-field", severity="error", category="config", message="m"
        )
        attrs = TelemetryRecord.from_diagnostic(bare).attributes
        assert "weevr.diagnostic.file" not in attrs
        assert "weevr.node.path" not in attrs

    def test_projected_attributes_are_declared(self) -> None:
        spec = EVENTS[EventName.DIAGNOSTIC]
        declared = {a.name for a in spec.attributes}
        attrs = TelemetryRecord.from_diagnostic(self._diagnostic()).attributes
        assert set(attrs) <= declared


class TestJsonLine:
    def _record(self) -> TelemetryRecord:
        return TelemetryRecord.create(
            EventName.NODE_COMPLETED,
            {
                "weevr.status": "success",
                "weevr.node.kind": "thread",
                "weevr.measurements": [
                    Measurement(
                        name="weevr.rows.read", value=3, unit="{row}", kind=InstrumentKind.COUNTER
                    ).model_dump(mode="json")
                ],
            },
            trace_id=TRACE,
            span_id=SPAN,
            timestamp=T0,
        )

    def test_is_one_line_of_json(self) -> None:
        line = to_json_line(self._record())
        assert "\n" not in line
        assert json.loads(line)["event_name"] == "node_completed"

    def test_top_level_keys_follow_field_order(self) -> None:
        assert list(json.loads(to_json_line(self._record()))) == list(TelemetryRecord.model_fields)

    def test_attribute_keys_are_sorted(self) -> None:
        attrs = json.loads(to_json_line(self._record()))["attributes"]
        assert list(attrs) == sorted(attrs)

    def test_is_deterministic_whatever_the_insertion_order(self) -> None:
        a = TelemetryRecord.create(EventName.LOG, {"b": 1, "a": {"y": 1, "x": 2}}, timestamp=T0)
        b = TelemetryRecord.create(EventName.LOG, {"a": {"x": 2, "y": 1}, "b": 1}, timestamp=T0)
        assert to_json_line(a) == to_json_line(b)

    def test_non_finite_floats_become_null(self) -> None:
        record = TelemetryRecord.create(
            EventName.LOG,
            {
                "weevr.x": float("nan"),
                "weevr.measurements": [{"value": float("inf"), "labels": {"v": float("-inf")}}],
            },
            body="hi",
            timestamp=T0,
        )
        line = to_json_line(record)
        data = json.loads(line, parse_constant=lambda c: pytest.fail(f"non-JSON {c}"))
        assert data["attributes"]["weevr.x"] is None
        assert data["attributes"]["weevr.measurements"] == [{"labels": {"v": None}, "value": None}]
        assert to_json_line(record) == line

    def test_finite_floats_are_kept(self) -> None:
        record = TelemetryRecord.create(EventName.LOG, {"weevr.x": 1.5}, timestamp=T0)
        assert json.loads(to_json_line(record))["attributes"]["weevr.x"] == 1.5

    def test_round_trips(self) -> None:
        record = self._record()
        assert from_json_line(to_json_line(record)) == record

    def test_diagnostic_record_round_trips(self) -> None:
        record = TelemetryRecord.from_diagnostic(
            Diagnostic(
                code="C101",
                name="missing-field",
                severity="error",
                category="config",
                message="m",
                expected=("x",),
            ),
            timestamp=T0,
        )
        assert from_json_line(to_json_line(record)) == record


class TestMeasurement:
    def test_name_must_be_under_weevr(self) -> None:
        with pytest.raises(ValidationError):
            Measurement(name="rows.read", value=1, unit="{row}", kind=InstrumentKind.COUNTER)

    def test_instrument_kinds(self) -> None:
        assert {k.value for k in InstrumentKind} == {"counter", "gauge", "histogram"}

    def test_labels_default_empty(self) -> None:
        m = Measurement(name="weevr.x", value=1.5, unit="ms", kind="histogram")
        assert m.labels == {}
        assert m.kind is InstrumentKind.HISTOGRAM


def _span(name: str, end: datetime | None = T1) -> ExecutionSpan:
    return ExecutionSpan(trace_id=TRACE, span_id=SPAN, name=name, start_time=T0, end_time=end)


class TestNodeMeasurements:
    def test_nodes_carry_measurements_defaulting_empty(self) -> None:
        node = ThreadNode(span=_span("thread:t"))
        assert node.measurements == []

    def test_stored_node_without_measurements_loads(self) -> None:
        data = ThreadNode(span=_span("thread:t")).model_dump(mode="json")
        del data["measurements"]
        assert ThreadNode.model_validate(data).measurements == []

    def test_thread_rows_and_duration(self) -> None:
        node = ThreadNode(
            span=_span("thread:orders"),
            rows_read=10,
            rows_written=8,
            rows_quarantined=2,
        )
        by_name = {m.name: m for m in node_measurements(node)}
        labels = {"weevr.node.kind": "thread", "weevr.node.name": "orders"}
        assert by_name["weevr.rows.read"] == Measurement(
            name="weevr.rows.read", value=10, unit="{row}", kind="counter", labels=labels
        )
        assert by_name["weevr.rows.written"].value == 8
        assert by_name["weevr.rows.quarantined"].value == 2
        duration = by_name["weevr.node.duration"]
        assert (duration.value, duration.unit, duration.kind) == (2000.0, "ms", "histogram")
        assert duration.labels == labels

    def test_unknown_rows_written_and_open_span_are_skipped(self) -> None:
        node = ThreadNode(span=_span("thread:t", end=None), rows_written=None)
        names = {m.name for m in node_measurements(node)}
        assert "weevr.rows.written" not in names
        assert "weevr.node.duration" not in names

    def test_action_durations_from_child_spans(self) -> None:
        node = ThreadNode(
            span=_span("thread:t"),
            child_spans=[_span("read:orders"), _span("write"), _span("cte:x", end=None)],
        )
        actions = [m for m in node_measurements(node) if m.name == "weevr.action.duration"]
        pairs = [(m.labels["weevr.action.kind"], m.labels["weevr.action.name"]) for m in actions]
        assert pairs == [("read", "read:orders"), ("write", "write")]
        assert all(m.labels["weevr.node.name"] == "t" for m in actions)

    def test_weave_lookup_materialize_time(self) -> None:
        node = WeaveNode(
            span=_span("weave:w"),
            lookup_results=[
                LookupResult(name="dim", materialized=True, strategy="broadcast", duration_ms=12.5),
                LookupResult(name="lazy", materialized=False),
            ],
        )
        name = "weevr.lookup.materialize.duration"
        lookups = [m for m in node_measurements(node) if m.name == name]
        assert len(lookups) == 1
        assert lookups[0].value == 12.5
        assert lookups[0].labels["weevr.lookup.name"] == "dim"
        assert lookups[0].labels["weevr.lookup.strategy"] == "broadcast"
        assert "weevr.rows.read" not in {m.name for m in node_measurements(node)}

    def test_labels_are_bounded_values(self) -> None:
        node = ThreadNode(span=_span("thread:t"), child_spans=[_span("hook:pre:h")])
        for m in node_measurements(node):
            assert all(isinstance(v, str | int | float | bool) for v in m.labels.values())
