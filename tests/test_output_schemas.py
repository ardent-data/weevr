"""The published output-artifact schemas describe what a run writes.

``docs/schema/output/`` holds the JSON Schemas of the run summary and the run
telemetry tree. The stored characterization run (``tests/fixtures/telemetry/``)
must validate against them. ``jsonschema`` is not a dependency, so a small
validator below checks the keywords pydantic emits.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from typing import Any

import pytest

from weevr.telemetry.summary import RunSummary
from weevr.telemetry.tree import RunTelemetry

REPO = Path(__file__).resolve().parents[1]
OUTPUT = REPO / "docs" / "schema" / "output"
FIXTURES = REPO / "tests" / "fixtures" / "telemetry"

_TYPES: dict[str, tuple[type, ...]] = {
    "string": (str,),
    "integer": (int,),
    "number": (int, float),
    "boolean": (bool,),
    "null": (type(None),),
    "object": (dict,),
    "array": (list,),
}


_VALIDATED = {
    "$ref",
    "$defs",
    "anyOf",
    "oneOf",
    "type",
    "const",
    "enum",
    "properties",
    "required",
    "additionalProperties",
    "items",
    "prefixItems",
    "minItems",
    "maxItems",
}
"""Keywords the validator below checks."""

_ANNOTATIONS = {
    "title",
    "description",
    "default",
    "examples",
    "readOnly",
    # Checked by the oneOf branches it maps; nothing more to validate.
    "discriminator",
    # Not asserted: the only format emitted is date-time, a string by its type.
    "format",
    "x-weevr-stability",
}
"""Keywords that only annotate, or that the checked keywords already cover."""

# Keys whose values are maps of names to subschemas, not keywords.
_NAME_MAPS = {"properties", "$defs"}


def _unsupported(schema: Any, at: str = "") -> list[str]:
    """Every keyword in ``schema`` the validator neither checks nor may ignore."""
    found: list[str] = []
    if isinstance(schema, list):
        for index, item in enumerate(schema):
            found.extend(_unsupported(item, f"{at}/{index}"))
        return found
    if not isinstance(schema, dict):
        return found
    for key, value in schema.items():
        if key not in _VALIDATED | _ANNOTATIONS:
            found.append(f"{at}/{key}")
            continue
        if key in _NAME_MAPS:
            for name, sub in value.items():
                found.extend(_unsupported(sub, f"{at}/{key}/{name}"))
        elif key in ("anyOf", "oneOf", "prefixItems", "items", "additionalProperties"):
            found.extend(_unsupported(value, f"{at}/{key}"))
    return found


def _errors(instance: Any, schema: dict[str, Any], root: dict[str, Any], at: str) -> list[str]:
    """Every way ``instance`` breaks ``schema``, as ``path: reason`` strings."""
    if "$ref" in schema:
        name = schema["$ref"].removeprefix("#/$defs/")
        return _errors(instance, root["$defs"][name], root, at)
    if "anyOf" in schema:
        branches = [_errors(instance, s, root, at) for s in schema["anyOf"]]
        return [] if any(not b for b in branches) else [f"{at}: matches no anyOf branch"]
    if "oneOf" in schema:
        matched = sum(1 for s in schema["oneOf"] if not _errors(instance, s, root, at))
        return [] if matched == 1 else [f"{at}: matches {matched} oneOf branches"]
    found: list[str] = []
    kind = schema.get("type")
    if kind is not None:
        is_bool = isinstance(instance, bool)
        ok = isinstance(instance, _TYPES[kind]) and (kind == "boolean" or not is_bool)
        if not ok:
            return [f"{at}: expected {kind}, got {type(instance).__name__}"]
    if "const" in schema and instance != schema["const"]:
        found.append(f"{at}: expected const {schema['const']!r}")
    if "enum" in schema and instance not in schema["enum"]:
        found.append(f"{at}: {instance!r} not in enum")
    if isinstance(instance, dict):
        props = schema.get("properties", {})
        found.extend(f"{at}: missing {k}" for k in schema.get("required", []) if k not in instance)
        extra = schema.get("additionalProperties", True)
        for key, value in instance.items():
            if key in props:
                found.extend(_errors(value, props[key], root, f"{at}/{key}"))
            elif extra is False:
                found.append(f"{at}: unexpected key {key}")
            elif isinstance(extra, dict):
                found.extend(_errors(value, extra, root, f"{at}/{key}"))
    if isinstance(instance, list):
        if len(instance) < schema.get("minItems", 0):
            found.append(f"{at}: fewer than {schema['minItems']} items")
        if "maxItems" in schema and len(instance) > schema["maxItems"]:
            found.append(f"{at}: more than {schema['maxItems']} items")
        prefix = schema.get("prefixItems", [])
        for index, value in enumerate(instance):
            item_schema = prefix[index] if index < len(prefix) else schema.get("items")
            if item_schema is not None:
                found.extend(_errors(value, item_schema, root, f"{at}/{index}"))
    return found


def _validate(instance: Any, schema: dict[str, Any]) -> list[str]:
    unsupported = _unsupported(schema)
    assert not unsupported, f"schema keywords the validator does not check: {unsupported}"
    return _errors(instance, schema, schema, "")


@pytest.mark.parametrize(
    "schema_file",
    [
        "run-summary.json",
        "telemetry.json",
        "execution-history.json",
        "validation-results.json",
        "quarantine.json",
        "delta-sink.json",
    ],
)
def test_published_schema_uses_only_checked_keywords(schema_file: str) -> None:
    schema = json.loads((OUTPUT / schema_file).read_text(encoding="utf-8"))
    assert _unsupported(schema) == []


def test_guard_rejects_an_unchecked_keyword() -> None:
    schema = {
        "type": "object",
        "properties": {"n": {"type": "integer", "minimum": 0}},
        "$defs": {"X": {"pattern": "^a"}},
    }
    assert _unsupported(schema) == ["/properties/n/minimum", "/$defs/X/pattern"]
    with pytest.raises(AssertionError, match="minimum"):
        _validate({"n": 1}, schema)


@pytest.mark.parametrize(
    ("schema_file", "fixture"),
    [("run-summary.json", "run-summary.json"), ("telemetry.json", "telemetry.json")],
)
def test_stored_run_validates_against_published_schema(schema_file: str, fixture: str) -> None:
    schema = json.loads((OUTPUT / schema_file).read_text(encoding="utf-8"))
    instance = json.loads((FIXTURES / fixture).read_text(encoding="utf-8"))
    assert _validate(instance, schema) == []


def test_stored_summary_round_trips_through_the_model() -> None:
    text = (FIXTURES / "run-summary.json").read_text(encoding="utf-8")
    summary = RunSummary.model_validate_json(text)
    assert summary.version == "1"
    assert [t.target for t in summary.threads] == [
        RunTelemetry.model_validate_json((FIXTURES / "telemetry.json").read_text(encoding="utf-8"))
        .root.weaves["l_weave"]
        .threads[name]
        .target_path  # type: ignore[union-attr]
        for name in ("l_a", "l_b")
    ]


def test_validator_rejects_a_broken_summary() -> None:
    schema = json.loads((OUTPUT / "run-summary.json").read_text(encoding="utf-8"))
    instance = json.loads((FIXTURES / "run-summary.json").read_text(encoding="utf-8"))
    instance["status"] = "exploded"
    instance["surprise"] = True
    del instance["config_name"]
    errors = _validate(instance, schema)
    assert any("missing config_name" in e for e in errors)
    assert any("unexpected key surprise" in e for e in errors)
    assert any(e.startswith("/status") for e in errors)


def _generator() -> Any:
    spec = importlib.util.spec_from_file_location(
        "generate_schema", REPO / "scripts" / "generate_schema.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_check_fails_on_output_schema_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gen = _generator()
    monkeypatch.setattr(gen, "OUTPUT_DIR", tmp_path)
    schemas = gen.generate_output()
    assert set(schemas) == {
        "run-summary",
        "telemetry",
        "execution-history",
        "validation-results",
        "quarantine",
        "delta-sink",
        "record",
        "attributes",
    }
    gen.write_output_schemas(schemas)
    assert gen.check_output_schemas(schemas)
    (tmp_path / "run-summary.json").write_text("{}\n", encoding="utf-8")
    assert not gen.check_output_schemas(schemas)
    (tmp_path / "telemetry.json").unlink()
    assert not gen.check_output_schemas(schemas)
