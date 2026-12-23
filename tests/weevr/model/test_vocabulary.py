"""Config options and keys follow one vocabulary."""

from __future__ import annotations

from typing import Any

import pytest
import yaml
from pydantic import TypeAdapter, ValidationError

from weevr.diagnostics.pydantic import from_validation_error
from weevr.model.column_set import ColumnSet, ReservedWordConfig
from weevr.model.naming import NamingConfig
from weevr.model.pipeline import (
    DateOpsParams,
    FormatSpec,
    MapParams,
    ResolveBatchItem,
    ResolveParams,
    StringOpsParams,
)
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.validation import Assertion, ValidationRule
from weevr.model.write import WriteConfig

_COLUMN_OP = {"columns": ["a"], "expr": "trim({col})"}

RETIRED_OPTIONS: list[tuple[Any, dict[str, Any], str, str]] = [
    (ColumnSet, {"param": "p"}, "on_unmapped", "pass_through"),
    (ColumnSet, {"param": "p"}, "on_unmapped", "error"),
    (ColumnSet, {"param": "p"}, "on_extra", "error"),
    (ColumnSet, {"param": "p"}, "on_failure", "skip"),
    (NamingConfig, {}, "on_collision", "error"),
    (ReservedWordConfig, {}, "strategy", "error"),
    (ReservedWordConfig, {}, "strategy", "drop"),
    (ReservedWordConfig, {"strategy": "rename", "rename_map": {"a": "b"}}, "fallback", "error"),
    (ReservedWordConfig, {"strategy": "rename", "rename_map": {"a": "b"}}, "fallback", "drop"),
    (StringOpsParams, _COLUMN_OP, "on_empty", "error"),
    (DateOpsParams, _COLUMN_OP, "on_empty", "error"),
    (FormatSpec, {"pattern": "{1:3}"}, "on_short", "null"),
    (MapParams, {"column": "a", "values": {"x": "y"}}, "on_unmapped", "null"),
    (MapParams, {"column": "a", "values": {"x": "y"}}, "on_unmapped", "validate"),
    (ResolveParams, {}, "on_duplicate", "error"),
    (ResolveBatchItem, {"name": "a", "lookup": "b"}, "on_duplicate", "error"),
    (
        Thread,
        {"config_version": "2.0", "sources": {}, "target": {"alias": "a.b"}},
        "on_failure",
        "continue",
    ),
    (Target, {"alias": "a.b"}, "on_warp_violation", "enforce"),
    (Target, {"alias": "a.b"}, "on_warp_violation", "off"),
    (WriteConfig, {"mode": "merge", "match_keys": ["id"]}, "on_no_match_source", "delete"),
    (ValidationRule, {"name": "r", "expr": "x > 0"}, "severity", "fatal"),
    (Assertion, {"type": "row_count"}, "severity", "fatal"),
]
"""Option values 1.x accepted: model, the other fields it needs, field, value."""


@pytest.mark.parametrize(("model", "fields", "option", "value"), RETIRED_OPTIONS)
def test_retired_option_values_are_rejected(
    model: Any, fields: dict[str, Any], option: str, value: str
) -> None:
    with pytest.raises(ValidationError) as caught:
        TypeAdapter(model).validate_python({**fields, option: value})
    data = {**fields, option: value}
    found = from_validation_error(caught.value, data)
    assert ("C103", f"/{option}") in [(d.code, d.pointer or d.resolved_path) for d in found]


@pytest.mark.parametrize(
    ("model", "text", "option", "value"),
    [
        (
            MapParams,
            "{column: a, values: {x: y}, on_unmapped: set_null}",
            "on_unmapped",
            "set_null",
        ),
        (FormatSpec, "{pattern: '{1:3}', on_short: set_null}", "on_short", "set_null"),
    ],
)
def test_no_option_needs_quotes_in_yaml(model: Any, text: str, option: str, value: str) -> None:
    """An option spelled ``null`` would be read as no value."""
    assert getattr(model.model_validate(yaml.safe_load(text)), option) == value
