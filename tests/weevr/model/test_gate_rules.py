"""Which quality gate configs load: the rules each check has kept since 1.x."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel, TypeAdapter, ValidationError

from weevr.diagnostics import Diagnostic
from weevr.diagnostics.pydantic import from_validation_error
from weevr.model import Loom, Thread, Weave
from weevr.model.hooks import HookStep

_ADAPTER: TypeAdapter[Any] = TypeAdapter(HookStep)

VALID: dict[str, dict[str, Any]] = {
    "source_freshness": {"source": "raw.orders", "max_age": "24h"},
    "table_exists": {"source": "raw.orders"},
    "row_count_delta": {"target": "silver.orders", "max_decrease_pct": 10.0},
    "row_count": {"target": "silver.orders", "min_count": 1},
    "expression": {"sql": "1 = 1", "message": "never"},
}
REQUIRED = [
    ("source_freshness", "source"),
    ("source_freshness", "max_age"),
    ("table_exists", "source"),
    ("row_count_delta", "target"),
    ("row_count", "target"),
    ("expression", "sql"),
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
    shared = {"type", "name", "on_failure", "check"}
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
        "expression": {"sql", "message"},
    }
