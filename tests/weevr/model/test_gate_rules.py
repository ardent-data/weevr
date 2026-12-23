"""Which quality gate configs load: the rules each check has kept since 1.x."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel, TypeAdapter, ValidationError

from documents import write_document
from weevr.config import load_config
from weevr.diagnostics import Diagnostic
from weevr.diagnostics.pydantic import from_validation_error
from weevr.errors import ModelValidationError
from weevr.model import (
    ExpressionGate,
    LogMessageStep,
    Loom,
    QualityGateBase,
    RowCountDeltaGate,
    RowCountGate,
    SourceFreshnessGate,
    SqlStatementStep,
    TableExistsGate,
    Thread,
    Weave,
)
from weevr.model.hooks import HookStep

_ADAPTER: TypeAdapter[Any] = TypeAdapter(HookStep)

VALID: dict[str, dict[str, Any]] = {
    "source_freshness": {"source": "raw.orders", "max_age": "24h"},
    "table_exists": {"source": "raw.orders"},
    "row_count_delta": {"target": "silver.orders", "max_decrease_pct": 10.0},
    "row_count": {"target": "silver.orders", "min_count": 1},
    "expression": {"expr": "1 = 1", "message": "never"},
}
REQUIRED = [
    ("source_freshness", "source"),
    ("source_freshness", "max_age"),
    ("table_exists", "source"),
    ("row_count_delta", "target"),
    ("row_count", "target"),
    ("expression", "expr"),
]


def _gate(check: str, **changes: Any) -> dict[str, Any]:
    return {"type": "quality_gate", "check": check, **VALID[check], **changes}


@pytest.mark.parametrize("check", VALID)
def test_a_valid_gate_loads_with_its_values(check: str) -> None:
    data = _gate(check, name="g", on_failure="warn")
    step = _ADAPTER.validate_python(data)
    assert {key: getattr(step, key) for key in data} == data


@pytest.mark.parametrize(
    "bound", ["max_decrease_pct", "max_increase_pct", "min_delta", "max_delta"]
)
def test_any_one_delta_bound_is_enough(bound: str) -> None:
    data = {"type": "quality_gate", "check": "row_count_delta", "target": "t", bound: 0}
    assert getattr(_ADAPTER.validate_python(data), bound) == 0


@pytest.mark.parametrize("bound", ["min_count", "max_count"])
def test_any_one_count_bound_is_enough(bound: str) -> None:
    data = {"type": "quality_gate", "check": "row_count", "target": "t", bound: 0}
    assert getattr(_ADAPTER.validate_python(data), bound) == 0


def _problems(gate: dict[str, Any]) -> list[Diagnostic]:
    """The diagnostics of a thread whose only post-step is ``gate``."""
    data = {
        "name": "t",
        "config_version": "2.0",
        "sources": {"a": {"type": "delta", "alias": "x.y"}},
        "target": {"alias": "x.z"},
        "post_steps": [gate],
    }
    with pytest.raises(ValidationError) as exc_info:
        Thread.model_validate(data)
    return from_validation_error(exc_info.value, data)


@pytest.mark.parametrize(("empty", "code"), [("absent", "C101"), (None, "C102"), ("", "C105")])
@pytest.mark.parametrize(("check", "field"), REQUIRED)
def test_a_required_field_must_have_a_value(
    check: str, field: str, empty: str | None, code: str
) -> None:
    data = _gate(check, **{field: empty})
    if empty == "absent":
        del data[field]
    [diag] = _problems(data)
    assert (diag.code, diag.resolved_path) == (code, f"/post_steps/0/{field}")


@pytest.mark.parametrize(
    ("check", "bounds"),
    [
        ("row_count", ("min_count", "max_count")),
        ("row_count_delta", ("max_decrease_pct", "max_increase_pct", "min_delta", "max_delta")),
    ],
)
def test_a_counting_gate_needs_a_bound(check: str, bounds: tuple[str, ...]) -> None:
    [diag] = _problems({"type": "quality_gate", "check": check, "target": "t"})
    assert (diag.code, diag.resolved_path) == ("C403", "/post_steps/0")
    assert diag.expected == bounds


@pytest.mark.parametrize(
    ("check", "code"), [({}, "C101"), ({"check": "nope"}, "C103"), ({"check": None}, "C103")]
)
def test_a_gate_needs_a_known_check(check: dict[str, Any], code: str) -> None:
    [diag] = _problems({"type": "quality_gate", "source": "t", **check})
    assert (diag.code, diag.resolved_path) == (code, "/post_steps/0/check")
    if code == "C103":
        assert set(diag.expected or ()) == set(VALID)


@pytest.mark.parametrize(
    ("owner", "steps"), [(Thread, "pre_steps"), (Weave, "post_steps"), (Loom, "pre_steps")]
)
def test_the_schema_has_one_branch_per_check(owner: type[BaseModel], steps: str) -> None:
    schema = owner.model_json_schema()
    [array] = [s for s in schema["properties"][steps]["anyOf"] if s["type"] == "array"]
    [gate] = [b for b in array["items"]["oneOf"] if "oneOf" in b]
    assert gate["discriminator"]["propertyName"] == "check"
    branches = {
        check: schema["$defs"][ref.rsplit("/", 1)[1]]
        for check, ref in gate["discriminator"]["mapping"].items()
    }
    required = {
        check: {"type", "check", *(field for c, field in REQUIRED if c == check)} for check in VALID
    }
    assert {check: set(branch["required"]) for check, branch in branches.items()} == required
    shared = {"type", "name", "on_failure", "severity", "check"}
    assert {check: set(b["properties"]) - shared for check, b in branches.items()} == {
        "source_freshness": {"source", "max_age"},
        "table_exists": {"source"},
        "row_count_delta": {
            "target",
            "max_decrease_pct",
            "max_increase_pct",
            "min_delta",
            "max_delta",
        },
        "row_count": {"target", "min_count", "max_count"},
        "expression": {"expr", "message"},
    }


_MEMBERS: dict[str, type[QualityGateBase]] = {
    "source_freshness": SourceFreshnessGate,
    "table_exists": TableExistsGate,
    "row_count_delta": RowCountDeltaGate,
    "row_count": RowCountGate,
    "expression": ExpressionGate,
}
_FOREIGN = [
    (check, field)
    for check, model in _MEMBERS.items()
    for field in sorted({f for m in _MEMBERS.values() for f in m.model_fields})
    if field not in model.model_fields
]


class TestForeignFields:
    """A field the gate's check doesn't use fails the load instead of being ignored."""

    @pytest.mark.parametrize("value", [1, None])
    @pytest.mark.parametrize(("check", "field"), _FOREIGN)
    def test_a_field_of_another_check(self, check: str, field: str, value: int | None) -> None:
        [diag] = _problems(_gate(check, **{field: value}))
        assert (diag.code, diag.resolved_path) == ("C404", "/post_steps/0")
        assert f"'{field}'" in diag.message
        assert set(diag.expected or ()) == set(_MEMBERS[check].model_fields)

    def test_several_are_named_together(self) -> None:
        [diag] = _problems(_gate("table_exists", max_delta=1, expr="1 = 1"))
        assert diag.code == "C404"
        assert "'max_delta'" in diag.message
        assert "'expr'" in diag.message

    def test_a_key_no_gate_has(self) -> None:
        [diag] = _problems(_gate("table_exists", sorce="raw.orders"))
        assert (diag.code, diag.resolved_path) == ("C110", "/post_steps/0/sorce")

    def test_every_problem_of_a_gate_is_reported(self) -> None:
        gate = {
            "type": "quality_gate",
            "check": "row_count",
            "target": "t",
            "sorce": 1,
            "max_delta": 5,
        }
        found = {(d.code, d.resolved_path) for d in _problems(gate)}
        assert found == {("C110", "/post_steps/0/sorce"), ("C404", "/post_steps/0")}

    def test_a_foreign_field_does_not_hide_a_broken_rule(self) -> None:
        gate = {"type": "quality_gate", "check": "row_count", "target": "t", "max_delta": 5}
        diagnostics = _problems(gate)
        assert [d.code for d in diagnostics] == ["C403", "C404"]
        assert diagnostics[0].expected == ("min_count", "max_count")

    def test_errors_with_context_survive_beside_it(self) -> None:
        gate = _gate("table_exists", source="", on_failure="stop", max_delta=1)
        found = {(d.code, d.resolved_path): d for d in _problems(gate)}
        assert set(found) == {
            ("C105", "/post_steps/0/source"),
            ("C103", "/post_steps/0/on_failure"),
            ("C404", "/post_steps/0"),
        }
        assert found["C103", "/post_steps/0/on_failure"].expected == ("abort", "warn")
        assert "1" in found["C105", "/post_steps/0/source"].message

    def test_a_constructor_rejects_it_too(self) -> None:
        with pytest.raises(ValidationError) as exc_info:
            TableExistsGate(
                type="quality_gate",
                check="table_exists",
                source="t",
                max_delta=1,  # type: ignore[call-arg]
            )
        assert [e["type"] for e in exc_info.value.errors()] == ["C404"]

    @pytest.mark.parametrize("model", _MEMBERS.values())
    def test_the_schema_is_closed(self, model: type[QualityGateBase]) -> None:
        assert model.model_json_schema()["additionalProperties"] is False


class TestMaxAge:
    """A freshness gate's max_age is a duration, checked at load."""

    @pytest.mark.parametrize("value", ["24h", "30m", "7d", "1d12h", "1d6h30m", " 2h "])
    def test_a_duration_loads_as_written(self, value: str) -> None:
        step = _ADAPTER.validate_python(_gate("source_freshness", max_age=value))
        assert step.max_age == value

    @pytest.mark.parametrize("value", ["24", "24 hours", "P1D", "-1h", "30m1h", " "])
    def test_anything_else_is_rejected(self, value: str) -> None:
        [diag] = _problems(_gate("source_freshness", max_age=value))
        assert (diag.code, diag.resolved_path) == ("C103", "/post_steps/0/max_age")
        assert "24h" in (diag.hint or "")

    @pytest.mark.parametrize(("value", "loads"), [("36h", True), ("soon", False)])
    def test_a_param_is_checked_by_its_value(self, tmp_path: Path, value: str, loads: bool) -> None:
        path = tmp_path / "t.thread"
        write_document(
            path,
            {
                "config_version": "2.0",
                "params": {"age": {"name": "age", "type": "string"}},
                "sources": {"a": {"type": "delta", "alias": "x.y"}},
                "target": {"alias": "x.z"},
                "pre_steps": [_gate("source_freshness", max_age="${param.age}")],
            },
        )
        if loads:
            loaded = load_config(path, runtime_params={"age": value})
            assert isinstance(loaded, Thread)
            assert loaded.pre_steps is not None
            assert isinstance(loaded.pre_steps[0], SourceFreshnessGate)
            assert loaded.pre_steps[0].max_age == value
            return
        with pytest.raises(ModelValidationError) as exc_info:
            load_config(path, runtime_params={"age": value})
        assert [(d.code, d.pointer) for d in exc_info.value.diagnostics] == [
            ("C103", "/pre_steps/0/max_age")
        ]


class TestSeverity:
    """severity says how bad a failure is; it is reported and never stops anything."""

    @pytest.mark.parametrize("check", VALID)
    @pytest.mark.parametrize("severity", ["info", "warn", "error"])
    def test_every_gate_takes_one(self, check: str, severity: str) -> None:
        step = _ADAPTER.validate_python(_gate(check, severity=severity))
        assert step.severity == severity

    def test_unset_by_default(self) -> None:
        assert _ADAPTER.validate_python(_gate("table_exists")).severity is None

    def test_fatal_points_to_on_failure(self) -> None:
        [diag] = _problems(_gate("table_exists", severity="fatal"))
        assert (diag.code, diag.resolved_path) == ("C103", "/post_steps/0/severity")
        assert diag.expected == ("info", "warn", "error")
        assert "on_failure: abort" in (diag.hint or "")

    @pytest.mark.parametrize("model", [SqlStatementStep, LogMessageStep])
    def test_other_hook_steps_have_none(self, model: type[BaseModel]) -> None:
        assert "severity" not in model.model_fields
