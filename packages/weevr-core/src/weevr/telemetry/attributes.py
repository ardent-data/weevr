"""The published attribute list, and the one rule every emitted attribute passes.

Every attribute weevr emits — on a record, a span, a span link, a span event
or as a metric label — is named under ``weevr.*`` and listed in
:data:`ATTRIBUTES` with its JSON type and tier, published as
``docs/schema/output/attributes.json``. There is one source of truth per
attribute: a record attribute is declared once in the event vocabulary
(:data:`weevr.telemetry.record.EVENTS`, type and tier on its
:class:`~weevr.telemetry.record.AttributeSpec`); an attribute only the engine
puts on spans is declared in :data:`SPAN_ATTRIBUTES` here. :data:`ATTRIBUTES`
is built from both and refuses a name declared twice with different types or
tiers.

Tiers (:class:`~weevr.telemetry.record.AttributeTier`):

- tier 1, bounded: allowed everywhere, including span attributes, span link
  attributes and metric labels;
- tier 2, unbounded config-derived values: never on span or link attributes
  or metric labels. Span-event attributes may be tier 2, capped and redacted
  like records; so may records, ``telemetry.json`` and the run summary.

Row-level data values never appear (counts only), with one named exception:
a thread's watermark values (``watermark_previous_value``,
``watermark_new_value``) are run state, not row data. They are kept in
``telemetry.json`` as tier-2 values (the run summary does not carry them),
and never reach a span or link attribute or a metric label. Error text is
kept verbatim apart from secret masking, so an error raised by Spark may quote
a data value. Secrets are redacted in every string
(:mod:`weevr.telemetry.redaction`): by key name, by known value, and where a
credential is written inside the text.

Caps: a string is cut to :data:`MAX_STRING_BYTES` UTF-8 bytes and a list or
mapping to :data:`MAX_COLLECTION_ITEMS` entries. What was cut is replaced by
the marker ``…[truncated N]`` (:data:`TRUNCATION_MARKER`): appended to the
string, with ``N`` the characters dropped and the whole result within the
byte cap; appended as one more list item, or added as one more mapping key
(value ``null``), with ``N`` the entries dropped. Mapping keys are not cut.

The rule runs once, where telemetry is emitted:

- :func:`apply_attribute_rules` checks, redacts and caps one attribute map
  for a destination and counts what it dropped (the record's or span's
  ``dropped_attributes_count``);
- :func:`apply_record_rules` does that for a whole record, body included;
- :func:`apply_document_rules` redacts and caps a run's telemetry tree or
  run summary before it is serialized.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import fields as dataclass_fields
from dataclasses import replace
from enum import Enum
from functools import lru_cache
from types import MappingProxyType
from typing import Any, Literal, get_args

from pydantic import BaseModel

from weevr.diagnostics.record import Diagnostic
from weevr.telemetry.record import (
    EVENTS,
    AttributeSpec,
    AttributeTier,
    AttributeType,
    TelemetryRecord,
)
from weevr.telemetry.redaction import Redactor

MAX_STRING_BYTES = 4096
"""Longest string value kept, in UTF-8 bytes, marker included."""

MAX_COLLECTION_ITEMS = 100
"""Most list items or mapping entries kept before the truncation marker."""

TRUNCATION_MARKER = "…[truncated {n}]"
"""What replaces the cut part; ``{n}`` is the count of characters or entries dropped."""

type Destination = Literal["span", "record"]
"""Where an attribute map goes: ``span`` admits tier 1 only (span, link and
metric-label attributes); ``record`` admits both tiers (records, span events)."""


def _span(
    name: str,
    type_: AttributeType,
    description: str,
    tier: AttributeTier = AttributeTier.BOUNDED,
) -> AttributeSpec:
    """An attribute the engine sets on spans, span links or span events."""
    return AttributeSpec(name=name, type=type_, tier=tier, description=description)


SPAN_ATTRIBUTES: tuple[AttributeSpec, ...] = (
    # read:<alias>
    _span("weevr.source.alias", "string", "Alias of the source a read span reads."),
    _span("weevr.source.type", "string", "Type of that source: delta, csv, ..."),
    _span("weevr.load.mode", "string", "Load mode of the read: full, incremental_watermark, ..."),
    # validation, write, export
    _span("weevr.validation.rule_count", "integer", "Validation rules evaluated."),
    _span("weevr.write.mode", "string", "Write mode: overwrite, append or merge."),
    _span("weevr.write.route", "string", "How the write was carried out."),
    _span("weevr.write.scope.form", "string", "Form of the write's scope: columns or where."),
    _span("weevr.write.scope.columns", "string", "Comma-joined columns of a columns scope."),
    _span(
        "weevr.write.scope.values",
        "integer",
        "Combinations of values a columns scope took from the batch.",
    ),
    _span(
        "weevr.write.scope.rows_removed",
        "integer",
        "Rows of the scope the write replaced, deleted or flagged; absent when unknown.",
    ),
    _span("weevr.export.name", "string", "Name of the export."),
    _span("weevr.export.type", "string", "Export format."),
    _span("weevr.export.status", "string", "Outcome of the export."),
    # cte:<name>
    _span("weevr.cte.from", "string", "The source or CTE a with: CTE reads from."),
    _span("weevr.cte.step_count", "integer", "Steps in the CTE's pipeline."),
    _span("weevr.cte.row_count", "integer", "Rows the CTE produced."),
    # hook:<phase>:...
    _span("weevr.hook.phase", "string", "Hook phase: pre or post."),
    _span("weevr.hook.step_type", "string", "Hook step type."),
    _span("weevr.hook.step_index", "integer", "Zero-based position of the hook step."),
    _span("weevr.hook.step_name", "string", "Name of the hook step."),
    # lookup:materialize:<name>, and a read of a lookup-bound source
    _span("weevr.lookup.name", "string", "Name of the lookup."),
    _span("weevr.lookup.strategy", "string", "Materialization strategy of the lookup."),
    _span("weevr.lookup.row_count", "integer", "Rows the lookup materialized."),
    _span("weevr.lookup.key_columns", "string", "Comma-joined key columns of the lookup."),
    _span("weevr.lookup.value_columns", "string", "Comma-joined value columns of the lookup."),
    _span("weevr.lookup.filter_applied", "boolean", "Whether the lookup's filter ran."),
    _span("weevr.lookup.unique_key_checked", "boolean", "Whether key uniqueness was checked."),
    # column_set:resolve:<name>
    _span("weevr.column_set.name", "string", "Name of the column set."),
    _span("weevr.column_set.source_type", "string", "Where the column set was read from."),
    _span("weevr.column_set.mappings_loaded", "integer", "Mappings the column set loaded."),
    _span("weevr.column_set.skipped", "boolean", "Whether resolving the column set was skipped."),
    # thread and weave spans
    _span("weevr.thread.template_ref", "string", "The template a thread was built from."),
    _span(
        "weevr.execution.max_parallel_threads", "integer", "Thread parallelism cap of the weave."
    ),
    _span(
        "weevr.execution.group_thread_counts",
        "string",
        "Comma-joined thread count of each execution group, in order.",
    ),
    _span(
        "weevr.registry.<block>.<name>.tier",
        "string",
        "Declaring tier (project, loom, weave or thread) of a registry entry the node sees.",
    ),
    # span links
    _span("weevr.link.kind", "string", "What a span link means: upstream or lookup."),
    # span events
    _span("weevr.event.level", "string", "Level of a hook log event."),
    _span(
        "weevr.event.message",
        "string",
        "Message of a span event: the error, warning or hook log text.",
        AttributeTier.UNBOUNDED,
    ),
)
"""Attributes only the engine sets: on spans, span links and span events."""


def _build(specs: tuple[AttributeSpec, ...]) -> Mapping[str, AttributeSpec]:
    """Index specs by name; a repeated name must agree on type and tier.

    Raises:
        ValueError: If a name is declared twice with a different type or tier,
            or is not under ``weevr.``.
    """
    by_name: dict[str, AttributeSpec] = {}
    for spec in specs:
        if not spec.name.startswith("weevr."):
            raise ValueError(f"attribute {spec.name!r} is not under weevr.*")
        known = by_name.get(spec.name)
        if known is None:
            by_name[spec.name] = spec
        elif (known.type, known.tier) != (spec.type, spec.tier):
            raise ValueError(f"attribute {spec.name!r} is declared with two types or tiers")
    return MappingProxyType(dict(sorted(by_name.items())))


ATTRIBUTES: Mapping[str, AttributeSpec] = _build(
    (
        *(spec for event in EVENTS.values() for spec in event.attributes),
        *SPAN_ATTRIBUTES,
    )
)
"""Every published attribute, by name (read-only). A name holding ``<...>``
is a template: each placeholder stands for one config-defined name."""

_PLACEHOLDER = re.compile(r"<[^>]+>")


def _template_pattern(template: str) -> re.Pattern[str]:
    """A regex matching every name a ``<...>`` template stands for."""
    parts = _PLACEHOLDER.split(template)
    return re.compile(".+".join(re.escape(part) for part in parts) + r"\Z")


_TEMPLATES: tuple[tuple[re.Pattern[str], AttributeSpec], ...] = tuple(
    (_template_pattern(name), spec) for name, spec in ATTRIBUTES.items() if "<" in name
)


def attribute_spec(name: str) -> AttributeSpec | None:
    """The published spec of an emitted attribute name.

    Args:
        name: The attribute name as emitted.

    Returns:
        Its spec, matched exactly or through a ``<...>`` template; ``None``
        when the name is not published.
    """
    spec = ATTRIBUTES.get(name)
    if spec is not None:
        return spec
    for pattern, template in _TEMPLATES:
        if pattern.match(name):
            return template
    return None


def attribute_catalog() -> dict[str, Any]:
    """The published attribute list, as written to ``attributes.json``.

    Returns:
        The caps and the marker, and per attribute name its tier, JSON type
        and description.
    """
    return {
        "string_max_bytes": MAX_STRING_BYTES,
        "collection_max_items": MAX_COLLECTION_ITEMS,
        "truncation_marker": TRUNCATION_MARKER.format(n="N"),
        "tiers": {
            "1": "Bounded values; allowed on spans, span links, metric labels, records, "
            "telemetry.json and the run summary.",
            "2": "Unbounded config-derived values; never on span or link attributes or "
            "metric labels. Span-event attributes may be tier 2, capped and redacted like "
            "records; so may records, telemetry.json and the run summary.",
        },
        "attributes": {
            name: {"tier": int(spec.tier), "type": spec.type, "description": spec.description}
            for name, spec in ATTRIBUTES.items()
        },
    }


# ---------------------------------------------------------------------------
# Caps
# ---------------------------------------------------------------------------


def _marker(dropped: int) -> str:
    """The truncation marker for ``dropped`` characters or entries."""
    return TRUNCATION_MARKER.format(n=dropped)


def cap_string(text: str) -> str:
    """Cut ``text`` to :data:`MAX_STRING_BYTES` UTF-8 bytes, marker included.

    Args:
        text: Any string.

    Returns:
        ``text`` when it fits; else its longest prefix that fits with the
        marker, followed by ``…[truncated N]`` (``N`` characters dropped).
    """
    if len(text) * 4 <= MAX_STRING_BYTES:
        return text  # a character is at most 4 UTF-8 bytes
    encoded = text.encode("utf-8")
    if len(encoded) <= MAX_STRING_BYTES:
        return text
    budget = MAX_STRING_BYTES - len(_marker(len(text)).encode("utf-8"))
    kept = encoded[:budget].decode("utf-8", errors="ignore")
    return kept + _marker(len(text) - len(kept))


def cap_value(value: Any, *, collections: bool = True) -> Any:
    """Cap every string, and every list and mapping, inside a JSON-like value.

    Args:
        value: The value.
        collections: Whether to cut lists and mappings too; ``False`` cuts
            strings only, for typed fields whose shape a marker would break.

    Returns:
        The capped copy; scalars other than strings unchanged.
    """
    if isinstance(value, Enum):
        return value
    if isinstance(value, str):
        return cap_string(value)
    if isinstance(value, Mapping):
        items = list(value.items())
        capped: dict[Any, Any] = {
            key: cap_value(item, collections=collections)
            for key, item in (items[:MAX_COLLECTION_ITEMS] if collections else items)
        }
        if collections and len(items) > MAX_COLLECTION_ITEMS:
            capped[_marker(len(items) - MAX_COLLECTION_ITEMS)] = None
        return capped
    if isinstance(value, list | tuple):
        kept = list(value[:MAX_COLLECTION_ITEMS] if collections else value)
        result = [cap_value(item, collections=collections) for item in kept]
        if collections and len(value) > MAX_COLLECTION_ITEMS:
            result.append(_marker(len(value) - MAX_COLLECTION_ITEMS))
        return type(value)(result) if isinstance(value, tuple) else result
    return value


# ---------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------


def apply_attribute_rules(
    attributes: Mapping[str, Any], *, destination: Destination, redactor: Redactor
) -> tuple[dict[str, Any], int]:
    """Check, redact and cap one attribute map for its destination.

    An attribute is dropped when its name is not published, or when it is
    tier 2 and the destination is ``span``. Every kept value has its known
    secrets masked, and its nested keys checked by name
    (:mod:`weevr.telemetry.redaction`), then is capped. Published names
    themselves are never redacted by name.

    Args:
        attributes: The attributes, by name.
        destination: ``span`` or ``record``.
        redactor: The run's redactor.

    Returns:
        The kept attributes, and how many were dropped.
    """
    kept: dict[str, Any] = {}
    dropped = 0
    for name, value in attributes.items():
        spec = attribute_spec(name)
        if spec is None or (destination == "span" and spec.tier is not AttributeTier.BOUNDED):
            dropped += 1
            continue
        kept[name] = cap_value(redactor.redact(value))
    return kept, dropped


def apply_record_rules(record: TelemetryRecord, *, redactor: Redactor) -> TelemetryRecord:
    """Apply the attribute rule to a record, and redact and cap its body.

    Args:
        record: The record as built.
        redactor: The run's redactor.

    Returns:
        A copy whose ``dropped_attributes_count`` adds what the rule dropped.
    """
    attributes, dropped = apply_attribute_rules(
        record.attributes, destination="record", redactor=redactor
    )
    return record.model_copy(
        update={
            "attributes": attributes,
            "body": cap_value(redactor.redact(record.body)),
            "dropped_attributes_count": record.dropped_attributes_count + dropped,
        }
    )


def _holds_any(annotation: Any) -> bool:
    """Whether a field annotation admits ``Any`` anywhere: a free-form value."""
    if annotation is Any:
        return True
    return any(_holds_any(arg) for arg in get_args(annotation))


@lru_cache(maxsize=512)
def _field_holds_any(model: type[BaseModel], name: str) -> bool:
    """Whether a model class's field admits ``Any``; walked once per class and field."""
    return _holds_any(model.model_fields[name].annotation)


def _bears_models(value: Any) -> bool:
    """Whether a model or a diagnostic is reachable inside ``value``."""
    if isinstance(value, BaseModel | Diagnostic):
        return True
    if isinstance(value, Mapping):
        return any(_bears_models(item) for item in value.values())
    if isinstance(value, list | tuple):
        return any(_bears_models(item) for item in value)
    return False


def _document_attributes(attributes: Mapping[str, Any], redactor: Redactor) -> dict[str, Any]:
    """Redact and cap a span's, link's or event's attribute map, keeping every entry.

    A published name is never redacted by name; any other name is.
    """
    return {
        name: cap_value(
            redactor.redact(value)
            if attribute_spec(name) is not None
            else redactor.redact_named(name, value)
        )
        for name, value in attributes.items()
    }


def _document_diagnostic(diag: Diagnostic, redactor: Redactor) -> Diagnostic:
    """A diagnostic with its strings redacted and capped."""
    update: dict[str, Any] = {}
    for field in dataclass_fields(diag):
        value = getattr(diag, field.name)
        if isinstance(value, str) and not isinstance(value, Enum):
            update[field.name] = cap_string(redactor.mask(value))
        elif isinstance(value, tuple):
            update[field.name] = tuple(cap_string(redactor.mask(str(v))) for v in value)
    return replace(diag, **update)


def _document_value(value: Any, redactor: Redactor, *, collections: bool) -> Any:
    """Apply the rule to one field value, walking every model it holds.

    A container holding a model or a diagnostic at any depth is structure:
    it is kept whole (keys unchanged) and each element walked. Anything else
    is a value, redacted and capped.
    """
    if isinstance(value, BaseModel):
        return _document_model(value, redactor)
    if isinstance(value, Diagnostic):
        return _document_diagnostic(value, redactor)
    if not _bears_models(value):
        return cap_value(redactor.redact(value), collections=collections)
    if isinstance(value, Mapping):
        return {
            key: _document_value(item, redactor, collections=collections)
            for key, item in value.items()
        }
    walked = [_document_value(item, redactor, collections=collections) for item in value]
    return tuple(walked) if isinstance(value, tuple) else walked


def _document_model[M: BaseModel](model: M, redactor: Redactor) -> M:
    """Rebuild ``model`` with the rule applied to every field."""
    data: dict[str, Any] = {}
    for name in type(model).model_fields:
        value = getattr(model, name)
        if name == "attributes" and isinstance(value, Mapping) and not _bears_models(value):
            data[name] = _document_attributes(value, redactor)
        else:
            collections = _field_holds_any(type(model), name)
            data[name] = _document_value(value, redactor, collections=collections)
    return type(model).model_validate(data)


def apply_document_rules[M: BaseModel](document: M, *, redactor: Redactor) -> M:
    """Redact and cap a run's telemetry tree or run summary, whole.

    The tree's structure — nodes, spans, steps, diagnostics, and the maps
    and lists that hold them — is kept entire. Every string is redacted and
    capped; every free-form value (step settings and extras, resolved
    params, variables) is redacted by key name and by known secret, and has
    its lists and mappings capped too. Span, link and event attributes are
    redacted by known secret, and by name unless the name is published.

    Args:
        document: A :class:`~weevr.telemetry.tree.RunTelemetry`, a
            :class:`~weevr.telemetry.summary.RunSummary`, or any model of
            either.
        redactor: The run's redactor.

    Returns:
        A rebuilt copy of ``document``.
    """
    return _document_model(document, redactor)
