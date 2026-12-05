"""Tests for the published attribute list, the caps, and the one attribute rule."""

from __future__ import annotations

import collections.abc
import json
import time
import types
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Union, get_args, get_origin
from unittest.mock import patch

import pytest
from pydantic import BaseModel

from telemetry_attributes import attribute_problems, tree_measurements
from telemetry_goldens import STORED_RUN
from weevr.diagnostics.record import Category, Diagnostic, Severity
from weevr.model.base import FrozenBase
from weevr.telemetry.attributes import (
    ATTRIBUTES,
    MAX_COLLECTION_ITEMS,
    MAX_STRING_BYTES,
    SPAN_ATTRIBUTES,
    _build,
    _field_holds_any,
    _holds_any,
    apply_attribute_rules,
    apply_document_rules,
    apply_record_rules,
    attribute_catalog,
    attribute_spec,
    cap_string,
    cap_value,
)
from weevr.telemetry.record import (
    EVENTS,
    AttributeSpec,
    AttributeTier,
    EventName,
    SeverityNumber,
    TelemetryRecord,
)
from weevr.telemetry.redaction import REDACTED, Redactor, SecretRegistry
from weevr.telemetry.serialize import to_json_line
from weevr.telemetry.span import ExecutionSpan, SpanEvent, SpanLink
from weevr.telemetry.summary import RunSummary, SummaryError
from weevr.telemetry.tree import RunTelemetry, StepRecord, ThreadNode, WeaveNode

REPO = Path(__file__).resolve().parents[3]
SECRET = "Zq8-known-secret-77"
TRACE = "0" * 31 + "1"
T0 = datetime(2026, 12, 4, 9, 0, 0, tzinfo=UTC)
T1 = datetime(2026, 12, 4, 9, 0, 2, tzinfo=UTC)


def _redactor(*, enabled: bool = True) -> Redactor:
    return Redactor(enabled=enabled, secrets=SecretRegistry([SECRET]))


def _marker(n: int) -> str:
    return f"…[truncated {n}]"


# ---------------------------------------------------------------------------
# The published list
# ---------------------------------------------------------------------------


class TestPublishedList:
    def test_every_name_is_under_weevr(self) -> None:
        assert all(name.startswith("weevr.") for name in ATTRIBUTES)

    def test_every_event_attribute_is_published_with_its_type_and_tier(self) -> None:
        for event in EVENTS.values():
            for spec in event.attributes:
                published = ATTRIBUTES[spec.name]
                assert (published.type, published.tier) == (spec.type, spec.tier), spec.name

    def test_every_span_attribute_is_published(self) -> None:
        assert {spec.name for spec in SPAN_ATTRIBUTES} <= set(ATTRIBUTES)

    def test_unbounded_values_are_tier_two(self) -> None:
        for name in ("weevr.step.settings", "weevr.step.label", "weevr.event.message"):
            assert ATTRIBUTES[name].tier is AttributeTier.UNBOUNDED

    def test_bounded_values_are_tier_one(self) -> None:
        for name in ("weevr.node.name", "weevr.status", "weevr.step.index", "weevr.lookup.name"):
            assert ATTRIBUTES[name].tier is AttributeTier.BOUNDED

    def test_a_template_matches_its_names(self) -> None:
        spec = attribute_spec("weevr.registry.connections.lake_main.tier")
        assert spec is not None
        assert spec.name == "weevr.registry.<block>.<name>.tier"
        assert attribute_spec("weevr.registry.connections") is None
        assert attribute_spec("weevr.nope") is None

    def test_a_name_declared_twice_must_agree(self) -> None:
        one = AttributeSpec(name="weevr.x", type="string")
        assert set(_build((one, one))) == {"weevr.x"}
        with pytest.raises(ValueError, match="two types or tiers"):
            _build((one, AttributeSpec(name="weevr.x", type="integer")))
        with pytest.raises(ValueError, match="two types or tiers"):
            _build((one, one.model_copy(update={"tier": AttributeTier.UNBOUNDED})))

    def test_a_name_outside_weevr_is_refused(self) -> None:
        with pytest.raises(ValueError, match="not under"):
            _build((AttributeSpec(name="lookup.name", type="string"),))

    def test_attributes_json_is_the_catalog(self) -> None:
        published = json.loads(
            (REPO / "docs" / "schema" / "output" / "attributes.json").read_text(encoding="utf-8")
        )
        assert published == attribute_catalog()
        assert set(published["attributes"]) == set(ATTRIBUTES)
        assert published["string_max_bytes"] == MAX_STRING_BYTES
        assert published["collection_max_items"] == MAX_COLLECTION_ITEMS
        assert {entry["tier"] for entry in published["attributes"].values()} == {1, 2}


def test_stored_run_emits_only_published_attributes() -> None:
    """Every attribute on the stored run's spans, links, events and metric labels is published.

    Span and link attributes and metric labels must be tier 1.
    """
    run = RunTelemetry.model_validate_json((STORED_RUN / "telemetry.json").read_text())
    measurements = tree_measurements(run.root)
    assert measurements
    assert attribute_problems(spans=run.to_spans(), measurements=measurements) == []


class TestAttributeProblems:
    def test_flags_unpublished_wrong_type_and_tier_two_on_a_span(self) -> None:
        span = ExecutionSpan(
            trace_id=TRACE,
            span_id="0" * 16,
            name="thread:t",
            attributes={"lookup.name": "x", "weevr.step.label": "f", "weevr.status": 3},
            links=[SpanLink(trace_id=TRACE, span_id="1" * 16, attributes={"weevr.cte.from": 1})],
        )
        problems = attribute_problems(spans=[span])
        assert len(problems) == 4

    def test_tier_two_is_fine_on_span_events_and_records(self) -> None:
        span = ExecutionSpan(
            trace_id=TRACE,
            span_id="0" * 16,
            name="thread:t",
            events=[SpanEvent(name="error", timestamp=T0, attributes={"weevr.event.message": "x"})],
        )
        record = TelemetryRecord.create(
            EventName.STEP_PLANNED, {"weevr.step.settings": {"expr": "a"}}
        )
        assert attribute_problems(spans=[span], records=[record]) == []


# ---------------------------------------------------------------------------
# Caps
# ---------------------------------------------------------------------------


class TestCaps:
    def test_a_string_within_the_cap_is_unchanged(self) -> None:
        text = "a" * MAX_STRING_BYTES
        assert cap_string(text) is text

    def test_a_long_string_is_cut_to_the_byte_cap_with_its_marker(self) -> None:
        text = "a" * (MAX_STRING_BYTES + 500)
        out = cap_string(text)
        assert len(out.encode("utf-8")) <= MAX_STRING_BYTES
        kept = out.split("…")[0]
        assert out == kept + _marker(len(text) - len(kept))

    def test_multibyte_text_is_cut_on_a_character_boundary(self) -> None:
        text = "é" * MAX_STRING_BYTES
        out = cap_string(text)
        assert len(out.encode("utf-8")) <= MAX_STRING_BYTES
        kept = out.split("…")[0]
        assert set(kept) == {"é"}
        assert out.endswith(_marker(len(text) - len(kept)))

    def test_a_long_list_keeps_its_first_items_and_a_marker(self) -> None:
        out = cap_value(list(range(MAX_COLLECTION_ITEMS + 7)))
        assert out == [*range(MAX_COLLECTION_ITEMS), _marker(7)]

    def test_a_long_mapping_keeps_its_first_entries_and_a_marker_key(self) -> None:
        value = {f"k{i}": i for i in range(MAX_COLLECTION_ITEMS + 3)}
        out = cap_value(value)
        assert len(out) == MAX_COLLECTION_ITEMS + 1
        assert out[_marker(3)] is None
        assert out["k0"] == 0

    def test_caps_apply_at_every_depth(self) -> None:
        out = cap_value({"a": [{"b": "x" * (MAX_STRING_BYTES * 2)}]})
        assert len(out["a"][0]["b"].encode("utf-8")) <= MAX_STRING_BYTES

    def test_strings_only_leaves_collections_whole(self) -> None:
        value = ["x"] * (MAX_COLLECTION_ITEMS + 1)
        assert cap_value(value, collections=False) == value

    def test_a_list_at_the_cap_is_unchanged(self) -> None:
        value = list(range(MAX_COLLECTION_ITEMS))
        assert cap_value(value) == value


# ---------------------------------------------------------------------------
# The rule on attribute maps and records
# ---------------------------------------------------------------------------


class TestApplyAttributeRules:
    def test_unpublished_names_are_dropped_and_counted(self) -> None:
        kept, dropped = apply_attribute_rules(
            {"weevr.node.name": "t", "lookup.name": "x", "weevr.nope": 1},
            destination="record",
            redactor=_redactor(),
        )
        assert kept == {"weevr.node.name": "t"}
        assert dropped == 2

    def test_tier_two_is_dropped_from_a_span_and_kept_on_a_record(self) -> None:
        attributes = {"weevr.step.index": 0, "weevr.step.label": "amount > 0"}
        on_span, span_dropped = apply_attribute_rules(
            attributes, destination="span", redactor=_redactor()
        )
        on_record, record_dropped = apply_attribute_rules(
            attributes, destination="record", redactor=_redactor()
        )
        assert (on_span, span_dropped) == ({"weevr.step.index": 0}, 1)
        assert (on_record, record_dropped) == (attributes, 0)

    def test_values_are_redacted_and_capped(self) -> None:
        settings = {
            "expr": f"ssn = '{SECRET}'",
            "options": {"password": "pw", "business_key": ["id"]},
            "columns": [f"c{i}" for i in range(MAX_COLLECTION_ITEMS + 2)],
        }
        kept, _ = apply_attribute_rules(
            {"weevr.step.settings": settings}, destination="record", redactor=_redactor()
        )
        out = kept["weevr.step.settings"]
        assert SECRET not in json.dumps(out)
        assert out["options"] == {"password": REDACTED, "business_key": ["id"]}
        assert out["columns"][-1] == _marker(2)

    def test_published_names_holding_a_sensitive_word_are_not_redacted(self) -> None:
        kept, _ = apply_attribute_rules(
            {"weevr.lookup.key_columns": "id,code", "weevr.lookup.unique_key_checked": True},
            destination="span",
            redactor=_redactor(),
        )
        assert kept == {
            "weevr.lookup.key_columns": "id,code",
            "weevr.lookup.unique_key_checked": True,
        }

    def test_redaction_off_still_caps(self) -> None:
        kept, _ = apply_attribute_rules(
            {"weevr.step.label": SECRET + "x" * MAX_STRING_BYTES},
            destination="record",
            redactor=_redactor(enabled=False),
        )
        assert kept["weevr.step.label"].startswith(SECRET)
        assert len(kept["weevr.step.label"].encode("utf-8")) <= MAX_STRING_BYTES


def _step_record(label: str, settings: dict[str, Any]) -> TelemetryRecord:
    return TelemetryRecord.create(
        EventName.STEP_PLANNED,
        {
            "weevr.node.path": "w/t",
            "weevr.step.index": 0,
            "weevr.step.type": "filter",
            "weevr.step.scope": "main",
            "weevr.step.label": label,
            "weevr.step.settings": settings,
            "stray": 1,
        },
        severity=SeverityNumber.DEBUG,
    )


class TestApplyRecordRules:
    @pytest.mark.parametrize("severity", list(SeverityNumber))
    def test_a_known_secret_never_reaches_the_json_line(self, severity: SeverityNumber) -> None:
        """At every level, debug included, in the label, the settings and the body."""
        record = TelemetryRecord.create(
            EventName.LOG,
            {"weevr.log.logger": "weevr"},
            body=f"failed: {SECRET}",
            severity=severity,
        )
        step = _step_record(f"ssn = '{SECRET}'", {"expr": f"ssn = '{SECRET}'"})
        for built in (record, step):
            line = to_json_line(apply_record_rules(built, redactor=_redactor()))
            assert SECRET not in line

    def test_a_diagnostic_message_is_masked(self) -> None:
        diag = Diagnostic(
            code="E103",
            name="execution-failed",
            severity=Severity.ERROR,
            category=Category.PLATFORM,
            message=f"cannot cast '{SECRET}'",
            hint=f"check {SECRET}",
        )
        record = TelemetryRecord.from_diagnostic(diag)
        line = to_json_line(apply_record_rules(record, redactor=_redactor()))
        assert SECRET not in line

    def test_dropped_attributes_are_counted_on_the_record(self) -> None:
        out = apply_record_rules(_step_record("a", {}), redactor=_redactor())
        assert "stray" not in out.attributes
        assert out.dropped_attributes_count == 1

    def test_a_long_body_is_capped(self) -> None:
        record = TelemetryRecord.create(EventName.LOG, body="x" * (MAX_STRING_BYTES * 2))
        out = apply_record_rules(record, redactor=_redactor())
        assert len(out.body.encode("utf-8")) <= MAX_STRING_BYTES


# ---------------------------------------------------------------------------
# The rule on the run's documents
# ---------------------------------------------------------------------------


def _tree() -> RunTelemetry:
    step = StepRecord.planned(0, _filter_step(f"ssn = '{SECRET}'"))
    big_settings = step.settings | {"wide": list(range(MAX_COLLECTION_ITEMS + 5))}
    error = f"cannot read '{SECRET}'"
    thread_span = ExecutionSpan(
        trace_id=TRACE,
        span_id="1" * 16,
        name="thread:t",
        start_time=T0,
        end_time=T1,
        attributes={
            "weevr.registry.connections.storage_key.tier": "project",
            "spark.token": SECRET,
        },
        events=[SpanEvent(name="error", timestamp=T0, attributes={"weevr.event.message": error})],
        status_message=error,
    )
    thread = ThreadNode(
        span=thread_span,
        steps=[step.model_copy(update={"settings": big_settings})],
        resolved_params={"db_password": "pw", "region": SECRET, "business_key": "id"},
        error=error,
        output_schema=[(f"c{i}", "int") for i in range(MAX_COLLECTION_ITEMS + 1)],
        drift_columns=[f"c{i}" for i in range(MAX_COLLECTION_ITEMS + 1)],
        diagnostics=[
            Diagnostic(
                code="E103",
                name="execution-failed",
                severity=Severity.ERROR,
                category=Category.PLATFORM,
                message=error,
                expected=(SECRET,),
            )
        ],
        status="failure",
    )
    weave = WeaveNode(
        span=ExecutionSpan(trace_id=TRACE, span_id="2" * 16, name="weave:w", start_time=T0),
        threads={f"t{i}": thread for i in range(MAX_COLLECTION_ITEMS + 2)},
        variables={"api_token": "tok", "label": SECRET},
        status="failure",
    )
    return RunTelemetry(trace_id=TRACE, root=weave)


def _filter_step(expr: str) -> Any:
    from weevr.model.pipeline import FilterStep

    return FilterStep.model_validate({"filter": {"expr": expr}})


class TestApplyDocumentRules:
    def test_a_known_secret_never_reaches_telemetry_json(self) -> None:
        text = apply_document_rules(_tree(), redactor=_redactor()).model_dump_json()
        assert SECRET not in text
        assert '"pw"' not in text
        assert '"tok"' not in text

    def test_the_tree_structure_is_kept_whole(self) -> None:
        tree = _tree()
        out = apply_document_rules(tree, redactor=_redactor())
        assert isinstance(out.root, WeaveNode)
        assert len(out.root.threads) == MAX_COLLECTION_ITEMS + 2
        thread = out.root.threads["t0"]
        assert thread.output_schema is not None
        assert len(thread.output_schema) == MAX_COLLECTION_ITEMS + 1
        assert len(thread.drift_columns) == MAX_COLLECTION_ITEMS + 1
        assert RunTelemetry.model_validate_json(out.model_dump_json()) == out

    def test_free_form_values_are_redacted_by_name_and_capped(self) -> None:
        out = apply_document_rules(_tree(), redactor=_redactor())
        thread = out.root.threads["t0"]  # type: ignore[union-attr]
        assert thread.resolved_params == {
            "db_password": REDACTED,
            "region": REDACTED,
            "business_key": "id",
        }
        assert thread.steps[0].settings["wide"][-1] == _marker(5)
        assert out.root.variables["api_token"] == REDACTED  # type: ignore[union-attr]

    def test_span_attributes_are_redacted_unless_published(self) -> None:
        out = apply_document_rules(_tree(), redactor=_redactor())
        attributes = out.root.threads["t0"].span.attributes  # type: ignore[union-attr]
        assert attributes == {
            "weevr.registry.connections.storage_key.tier": "project",
            "spark.token": REDACTED,
        }

    def test_the_run_summary_is_redacted(self) -> None:
        tree = _tree()
        summary = RunSummary.from_telemetry(tree, config_name="w", config_kind="weave")
        assert SECRET in summary.model_dump_json()
        out = apply_document_rules(summary, redactor=_redactor())
        assert SECRET not in out.model_dump_json()
        assert RunSummary.model_validate_json(out.model_dump_json()) == out

    def test_long_strings_are_capped(self) -> None:
        tree = _tree()
        thread = tree.root.threads["t0"]  # type: ignore[union-attr]
        long_error = "e" * (MAX_STRING_BYTES * 3)
        root = tree.root.model_copy(
            update={"threads": {"t0": thread.model_copy(update={"error": long_error})}}
        )
        out = apply_document_rules(tree.model_copy(update={"root": root}), redactor=_redactor())
        error = out.root.threads["t0"].error  # type: ignore[union-attr]
        assert error is not None
        assert len(error.encode("utf-8")) <= MAX_STRING_BYTES

    def test_redaction_off_keeps_secrets(self) -> None:
        text = apply_document_rules(_tree(), redactor=_redactor(enabled=False)).model_dump_json()
        assert SECRET in text

    def test_the_stored_run_round_trips(self) -> None:
        run = RunTelemetry.model_validate_json((STORED_RUN / "telemetry.json").read_text())
        out = apply_document_rules(run, redactor=_redactor())
        assert out.model_dump(mode="json") == run.model_dump(mode="json")


class _Holder(FrozenBase):
    """A model whose models sit in shapes beyond a plain list or dict."""

    grouped: dict[str, list[SummaryError]] = {}
    pairs: list[tuple[str, SummaryError]] = []
    nested: list[list[Diagnostic]] = []


def _diagnostic(message: str) -> Diagnostic:
    return Diagnostic(
        code="E103",
        name="execution-failed",
        severity=Severity.ERROR,
        category=Category.PLATFORM,
        message=message,
    )


class TestDocumentWalk:
    def test_models_in_nested_shapes_are_walked(self) -> None:
        text = f"failed on {SECRET}" + "x" * (MAX_STRING_BYTES * 2)
        holder = _Holder(
            grouped={"g": [SummaryError(message=text)]},
            pairs=[("p", SummaryError(message=text))],
            nested=[[_diagnostic(text)]],
        )
        out = apply_document_rules(holder, redactor=_redactor())
        for message in (
            out.grouped["g"][0].message,
            out.pairs[0][1].message,
            out.nested[0][0].message,
        ):
            assert SECRET not in message
            assert len(message.encode("utf-8")) <= MAX_STRING_BYTES

    @pytest.mark.parametrize("root", [RunTelemetry, RunSummary])
    def test_every_model_bearing_field_has_a_walked_shape(self, root: type[BaseModel]) -> None:
        """A field that holds models in a container the walk does not enter fails here."""
        problems: list[str] = []
        seen: set[type] = set()

        def bears_models(annotation: Any) -> bool:
            if isinstance(annotation, type) and issubclass(annotation, BaseModel | Diagnostic):
                return True
            return any(bears_models(arg) for arg in get_args(annotation))

        def check(where: str, annotation: Any) -> None:
            if isinstance(annotation, type) and issubclass(annotation, BaseModel):
                visit(annotation)
                return
            if isinstance(annotation, type) and issubclass(annotation, Diagnostic):
                return
            origin = get_origin(annotation)
            if bears_models(annotation) and origin not in _WALKED_ORIGINS:
                problems.append(f"{where}: {annotation}")
            for arg in get_args(annotation):
                check(where, arg)

        def visit(model: type[BaseModel]) -> None:
            if model in seen:
                return
            seen.add(model)
            for name, field in model.model_fields.items():
                check(f"{model.__name__}.{name}", field.annotation)

        visit(root)
        assert len(seen) > 3
        assert problems == []


_WALKED_ORIGINS = {
    list,
    tuple,
    dict,
    Union,
    types.UnionType,
    Annotated,
    collections.abc.Mapping,
    collections.abc.Sequence,
}
"""Container origins the document walk enters."""


class TestCapStringBoundary:
    def test_four_byte_characters_at_the_cap_are_kept(self) -> None:
        text = "\U0001f600" * (MAX_STRING_BYTES // 4)
        assert cap_string(text) is text

    def test_one_more_four_byte_character_is_cut(self) -> None:
        text = "\U0001f600" * (MAX_STRING_BYTES // 4 + 1)
        out = cap_string(text)
        assert out != text
        assert len(out.encode("utf-8")) <= MAX_STRING_BYTES


# ---------------------------------------------------------------------------
# Credentials written inside emitted text
# ---------------------------------------------------------------------------

EMBEDDED = "Pw-embedded-4417"
"""A credential no registry knows: only the value pass can mask it."""

JDBC_URL = f"jdbc:sqlserver://h:1433;database=d;user=u;password={EMBEDDED};encrypt=true"
CONNECTION_ERROR = (
    "cannot open 'DefaultEndpointsProtocol=https;AccountName=a;"
    f"AccountKey={EMBEDDED};EndpointSuffix=core.windows.net'"
)
USERINFO_TEXT = f"fetch failed: https://u:{EMBEDDED}@h/path"


def _embedded_tree() -> RunTelemetry:
    step = StepRecord.planned(0, _filter_step("a = 1"))
    settings = step.settings | {"url": JDBC_URL}
    span = ExecutionSpan(
        trace_id=TRACE,
        span_id="1" * 16,
        name="thread:t",
        start_time=T0,
        end_time=T1,
        events=[
            SpanEvent(name="error", timestamp=T0, attributes={"weevr.event.message": USERINFO_TEXT})
        ],
        status_message=CONNECTION_ERROR,
    )
    thread = ThreadNode(
        span=span,
        steps=[step.model_copy(update={"settings": settings})],
        error=CONNECTION_ERROR,
        diagnostics=[_diagnostic(USERINFO_TEXT)],
        status="failure",
    )
    weave = WeaveNode(
        span=ExecutionSpan(trace_id=TRACE, span_id="2" * 16, name="weave:w", start_time=T0),
        threads={"t": thread},
        status="failure",
    )
    return RunTelemetry(trace_id=TRACE, root=weave)


class TestEmbeddedSecretsInEmittedText:
    def test_a_step_setting_and_a_body_are_masked_in_the_json_line(self) -> None:
        step = _step_record(f"url = '{JDBC_URL}'", {"url": JDBC_URL})
        log = TelemetryRecord.create(
            EventName.LOG, {"weevr.log.logger": "weevr"}, body=CONNECTION_ERROR
        )
        for built in (step, log):
            line = to_json_line(apply_record_rules(built, redactor=_redactor()))
            assert EMBEDDED not in line
            assert REDACTED in line

    def test_a_diagnostic_record_is_masked(self) -> None:
        record = TelemetryRecord.from_diagnostic(_diagnostic(USERINFO_TEXT))
        line = to_json_line(apply_record_rules(record, redactor=_redactor()))
        assert EMBEDDED not in line

    def test_no_credential_reaches_telemetry_json(self) -> None:
        tree = _embedded_tree()
        assert EMBEDDED in tree.model_dump_json()
        out = apply_document_rules(tree, redactor=_redactor())
        assert EMBEDDED not in out.model_dump_json()
        thread = out.root.threads["t"]  # type: ignore[union-attr]
        assert thread.steps[0].settings["url"].startswith("jdbc:sqlserver://h:1433;")
        assert thread.span.events[0].attributes["weevr.event.message"].startswith("fetch failed")

    def test_no_credential_reaches_the_run_summary(self) -> None:
        summary = RunSummary.from_telemetry(_embedded_tree(), config_name="w", config_kind="weave")
        assert EMBEDDED in summary.model_dump_json()
        out = apply_document_rules(summary, redactor=_redactor())
        assert EMBEDDED not in out.model_dump_json()

    def test_ordinary_text_is_unchanged(self) -> None:
        text = "cannot resolve column 'amount' in a = 1; see https://host.example/docs?x=1"
        record = TelemetryRecord.create(EventName.LOG, {"weevr.log.logger": "weevr"}, body=text)
        assert apply_record_rules(record, redactor=_redactor()).body == text

    def test_redaction_off_keeps_the_credential(self) -> None:
        out = apply_document_rules(_embedded_tree(), redactor=_redactor(enabled=False))
        assert EMBEDDED in out.model_dump_json()

    def test_field_annotations_are_walked_once_per_model_class(self) -> None:
        """Rebuilding many models of one class reads each field's annotation once."""

        def walks(step_count: int) -> int:
            tree = _embedded_tree()
            thread = tree.root.threads["t"]  # type: ignore[union-attr]
            steps = [thread.steps[0].model_copy(update={"index": i}) for i in range(step_count)]
            root = tree.root.model_copy(
                update={"threads": {"t": thread.model_copy(update={"steps": steps})}}
            )
            _field_holds_any.cache_clear()
            with patch("weevr.telemetry.attributes._holds_any", side_effect=_holds_any) as walk:
                apply_document_rules(tree.model_copy(update={"root": root}), redactor=_redactor())
            return walk.call_count

        assert walks(1) > 0
        assert walks(50) == walks(1)

    @pytest.mark.parametrize(
        "error",
        [
            "Password=" * 15_000,
            "Pwd='" * 25_000,
            "https://" + "u" * 140_000 + ":",
            '-Dx="' + " -Dy=" * 25_000,
        ],
        ids=["segments", "unterminated-quotes", "userinfo", "options"],
    )
    def test_a_long_adversarial_error_is_quick(self, error: str) -> None:
        tree = _embedded_tree()
        thread = tree.root.threads["t"]  # type: ignore[union-attr]
        root = tree.root.model_copy(
            update={"threads": {"t": thread.model_copy(update={"error": error})}}
        )
        started = time.perf_counter()
        apply_document_rules(tree.model_copy(update={"root": root}), redactor=_redactor())
        # A generous bound: it catches super-linear (backtracking) regex
        # behaviour, which takes minutes on this input, not ordinary slowness.
        assert time.perf_counter() - started < 5.0
