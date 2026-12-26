"""Config options and keys follow one vocabulary.

The words and their meanings are in ``docs/reference/configuration-keys.md``
(Option words). A new option either uses one of them or, when it names
something only its own feature has, joins ``FEATURE_WORDS`` here.
"""

from __future__ import annotations

import enum
from collections.abc import Iterator
from typing import Any, Literal, get_args, get_origin

import pytest
import yaml
from pydantic import BaseModel, TypeAdapter, ValidationError

from weevr.diagnostics.pydantic import from_validation_error
from weevr.model.column_set import ColumnSet, ReservedWordConfig
from weevr.model.drift import DriftConfig
from weevr.model.loom import Loom
from weevr.model.naming import NamingConfig
from weevr.model.pipeline import (
    DateOpsParams,
    FormatSpec,
    MapParams,
    ResolveBatchItem,
    ResolveParams,
    StringOpsParams,
)
from weevr.model.project import Project
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.validation import Assertion, ValidationRule
from weevr.model.warp import WarpConfig
from weevr.model.weave import Weave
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


ACTION_WORDS = frozenset(
    {
        "abort",
        "warn",
        "ignore",
        "keep",
        "set_null",
        "quarantine",
        "discard",
        "discard_row",
        "hard_delete",
        "soft_delete",
        "abort_weave",
        "skip_downstream",
    }
)
"""What an ``on_<event>`` option can do, one meaning each."""

FEATURE_WORDS = frozenset(
    {
        "version",  # dimension on_change: a new history row
        "overwrite",  # dimension on_change: update in place
        "static",  # dimension on_change: never updated
        "update",  # write.on_match
        "insert",  # write.on_no_match_target
        "first",  # resolve.on_duplicate: take the first match
        "suffix",  # naming.on_collision: number the later column
        "partial",  # format.on_short: format what is there
    }
)
"""Words for something only one feature does."""

SEVERITIES = frozenset({"info", "warn", "error"})

EXCEPTIONS: dict[tuple[str, str], str] = {}
"""``on_*`` fields outside the vocabulary, each with why it is still allowed."""


def _models(annotation: Any) -> Iterator[type[BaseModel]]:
    """The model classes an annotation reaches, through unions, containers and aliases."""
    if hasattr(annotation, "__value__"):
        annotation = annotation.__value__
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        yield annotation
        return
    for argument in get_args(annotation):
        yield from _models(argument)


def _options(annotation: Any) -> list[Any] | None:
    """The fixed options an annotation allows; ``None`` when it allows anything else."""
    if hasattr(annotation, "__value__"):
        annotation = annotation.__value__
    if annotation is type(None):
        return []
    if get_origin(annotation) is Literal:
        return list(get_args(annotation))
    if isinstance(annotation, type):
        return [m.value for m in annotation] if issubclass(annotation, enum.Enum) else None
    found: list[Any] = []
    for argument in get_args(annotation):
        options = _options(argument)
        if options is None:
            return None
        found += options
    return found


def _config_models() -> list[type[BaseModel]]:
    """Every model a config document can contain."""
    seen: dict[str, type[BaseModel]] = {}
    pending: list[type[BaseModel]] = [Project, Loom, Weave, Thread, WarpConfig]
    while pending:
        model = pending.pop()
        if model.__name__ in seen:
            continue
        seen[model.__name__] = model
        for info in model.model_fields.values():
            pending += _models(info.annotation)
    return sorted(seen.values(), key=lambda model: model.__name__)


DRIFT_WORDS = {
    "tables": frozenset({"create", "abort"}),
    "columns": frozenset({"discard", "add", "abort"}),
    "data_type": frozenset({"abort", "widen", "set_null", "quarantine", "discard_row"}),
}
"""The options of each ``drift:`` setting, which names a kind of drift, not an event."""


def _problem(model: type[BaseModel], name: str, annotation: Any) -> str | None:
    """How a field breaks the vocabulary, or ``None``."""
    options = _options(annotation)
    if model is DriftConfig:
        return None if set(options or ()) == DRIFT_WORDS.get(name) else f"drift options {options}"
    if name == "severity":
        return None if options and set(options) <= SEVERITIES else f"severities {options}"
    if not name.startswith("on_"):
        return None
    if not options:
        return "an on_<event> key takes an action from a fixed set of options"
    unknown = sorted(set(options) - ACTION_WORDS - FEATURE_WORDS)
    return f"options outside the vocabulary: {unknown}" if unknown else None


def test_the_walk_reaches_nested_models() -> None:
    names = {model.__name__ for model in _config_models()}
    assert {"ResolveBatchItem", "ExpressionGate", "WriteConfig", "DriftConfig"} <= names


def test_every_option_is_in_the_vocabulary() -> None:
    problems = {
        (model.__name__, name): problem
        for model in _config_models()
        for name, info in model.model_fields.items()
        if (problem := _problem(model, name, info.annotation))
    }
    unexpected = {key: text for key, text in problems.items() if key not in EXCEPTIONS}
    assert not unexpected, f"use an option word (see this module's docstring): {unexpected}"
    assert set(EXCEPTIONS) == set(problems), "an exception no field needs any more"


@pytest.mark.parametrize(
    ("name", "annotation"),
    [
        ("on_failure", Literal["error"]),
        ("on_failure", Literal["abort", "stop"] | None),
        ("on_unknown", int),
        ("severity", Literal["warn", "fatal"]),
    ],
)
def test_a_field_outside_the_vocabulary_is_found(name: str, annotation: Any) -> None:
    assert _problem(Target, name, annotation) is not None
