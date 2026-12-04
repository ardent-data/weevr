"""The telemetry record: one type for lifecycle events, log lines and diagnostics.

A :class:`TelemetryRecord` mirrors OpenTelemetry's ``LogRecord`` field for
field, so the OTLP mapping is lossless. Every record names its event in
``event_name``, drawn from a fixed vocabulary (:class:`EventName`); what an
event carries lives in ``attributes`` under ``weevr.*`` names. A lifecycle
event's outcome is the attribute ``weevr.status``, never a field.

Each event has a published stability marker (:class:`Stability`), declared
in :data:`EVENTS` and stamped on every record as ``weevr.stability``. A
``stable`` event's shape changes only at a major release; an
``experimental`` one may change in a minor; a ``deprecated`` one names the
version that removes it. Attributes can be experimental inside a stable
event (``step_stats`` extras, diagnostic location detail).

The record constructor checks only the event name and its marker.
:func:`validate_record` checks the rest of an event's published shape
(required attributes, attribute types, body); the emitter calls it on each
record it builds, so a record that drifts from :data:`EVENTS` is caught
where it is made.

Each attribute also declares its tier (:class:`AttributeTier`): whether
it is bounded enough for span attributes and metric labels. The published
list of every attribute is :data:`weevr.telemetry.attributes.ATTRIBUTES`.

The run-level OTel ``Resource`` and ``InstrumentationScope`` are not on the
record: they sit once on :class:`~weevr.telemetry.tree.RunTelemetry`.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from enum import IntEnum, StrEnum
from types import MappingProxyType
from typing import Any, Literal

from pydantic import model_validator

from weevr.diagnostics.record import Diagnostic, Severity
from weevr.model.base import FrozenBase

STABILITY_ATTRIBUTE = "weevr.stability"
"""The attribute every record carries its event's stability marker in."""


class Stability(StrEnum):
    """How firmly an event's or attribute's shape is promised."""

    STABLE = "stable"
    EXPERIMENTAL = "experimental"
    DEPRECATED = "deprecated"


class SeverityNumber(IntEnum):
    """OTel severity numbers: the first of each range of four."""

    TRACE = 1
    DEBUG = 5
    INFO = 9
    WARN = 13
    ERROR = 17
    FATAL = 21


class EventName(StrEnum):
    """The fixed vocabulary of record events."""

    RUN_STARTED = "run_started"
    NODE_STARTED = "node_started"
    NODE_COMPLETED = "node_completed"
    RUN_COMPLETED = "run_completed"
    ACTION_STARTED = "action_started"
    ACTION_COMPLETED = "action_completed"
    STEP_PLANNED = "step_planned"
    STEP_STATS = "step_stats"
    DIAGNOSTIC = "diagnostic"
    LOG = "log"


AttributeType = Literal["string", "integer", "number", "boolean", "object", "array"]


class AttributeTier(IntEnum):
    """Where an attribute may go, by how bounded its values are.

    Attributes:
        BOUNDED: Tier 1 — bounded values only (config-defined names, step
            index and type, enums, run and trace ids, counts). Allowed
            everywhere: span attributes, metric labels, records and
            ``telemetry.json``.
        UNBOUNDED: Tier 2 — unbounded config-derived values (resolved
            settings, expressions, paths, error text). Records, span events
            and ``telemetry.json`` only; never a span attribute or a metric
            label.
    """

    BOUNDED = 1
    UNBOUNDED = 2


class AttributeSpec(FrozenBase):
    """One attribute an event may carry.

    Attributes:
        name: The ``weevr.*`` attribute name.
        type: JSON type of the value.
        tier: Where the attribute may go (:class:`AttributeTier`).
        required: Whether every record of the event carries it.
        stability: Its own stability; an experimental attribute may change
            in a minor even inside a stable event.
        description: What the value means.
    """

    name: str
    type: AttributeType
    tier: AttributeTier = AttributeTier.BOUNDED
    required: bool = False
    stability: Stability = Stability.STABLE
    description: str = ""


class EventSpec(FrozenBase):
    """The published shape of one event.

    Attributes:
        name: The event name.
        stability: The event's stability marker.
        removal_version: The version that removes a deprecated event;
            ``None`` for any other marker.
        body: JSON type of the record body, or ``None`` when the event has
            no body.
        attributes: The attributes the event may carry.
        description: When the event is written.
    """

    name: EventName
    stability: Stability
    removal_version: str | None = None
    body: Literal["string"] | None = None
    attributes: tuple[AttributeSpec, ...]
    description: str = ""

    @model_validator(mode="after")
    def _removal_version_matches_marker(self) -> EventSpec:
        """A deprecated event names its removal version; no other event does."""
        deprecated = self.stability is Stability.DEPRECATED
        if deprecated != (self.removal_version is not None):
            raise ValueError("removal_version is required for, and only for, deprecated events")
        return self

    def attribute(self, name: str) -> AttributeSpec:
        """Return the spec of attribute ``name``.

        Raises:
            KeyError: If the event declares no such attribute.
        """
        for spec in self.attributes:
            if spec.name == name:
                return spec
        raise KeyError(f"{self.name.value} declares no attribute {name!r}")


def _a(
    name: str,
    type_: AttributeType,
    description: str,
    *,
    required: bool = False,
    stability: Stability = Stability.STABLE,
    tier: AttributeTier = AttributeTier.BOUNDED,
) -> AttributeSpec:
    """Shorthand for an attribute spec."""
    return AttributeSpec(
        name=name,
        type=type_,
        tier=tier,
        required=required,
        stability=stability,
        description=description,
    )


_UNBOUNDED = AttributeTier.UNBOUNDED


_EXPERIMENTAL = Stability.EXPERIMENTAL

_STABILITY = _a(STABILITY_ATTRIBUTE, "string", "The event's stability marker.", required=True)
_STATUS = _a("weevr.status", "string", "Outcome: success, failure or partial.", required=True)
_DURATION = _a("weevr.duration_ms", "number", "Elapsed milliseconds.")
_MEASUREMENTS = _a(
    "weevr.measurements",
    "array",
    "Measurement objects (name, value, unit, kind, labels).",
    required=True,
    tier=_UNBOUNDED,
)
_RUN = (
    _a("weevr.config.kind", "string", "Kind of config run: loom, weave or thread.", required=True),
    _a("weevr.config.name", "string", "Name of the config run.", required=True),
    _a("weevr.mode", "string", "Run mode: execute, validate, plan or preview.", required=True),
)
_NODE_PATH = _a("weevr.node.path", "string", "Path of the loom, weave and thread.", required=True)
_NODE = (
    _a("weevr.node.kind", "string", "Node kind: loom, weave or thread.", required=True),
    _a("weevr.node.name", "string", "Config name of the node.", required=True),
    _NODE_PATH,
)
_PROGRESS = (
    _a(
        "weevr.progress.ordinal",
        "integer",
        "A thread's 1-based start order in the run.",
        stability=Stability.EXPERIMENTAL,
    ),
    _a(
        "weevr.progress.total",
        "integer",
        "Threads the run plans to run, when known.",
        stability=Stability.EXPERIMENTAL,
    ),
)
_ACTION = (
    _NODE_PATH,
    _a("weevr.action.kind", "string", "Action kind: read, lookup, cte, hook, ...", required=True),
    _a("weevr.action.name", "string", "The action's span name.", required=True),
)
_STEP = (
    _NODE_PATH,
    _a("weevr.step.index", "integer", "Zero-based position in the pipeline.", required=True),
    _a("weevr.step.type", "string", "Step type key as written in config.", required=True),
    _a("weevr.step.scope", "string", "'main' or the CTE name.", required=True),
)
_ROWS = (
    _a("weevr.rows.read", "integer", "Rows the thread read."),
    _a("weevr.rows.written", "integer", "Rows the thread wrote, when known."),
    _a("weevr.rows.quarantined", "integer", "Rows the thread quarantined."),
)


_ANSI = _a(
    "weevr.spark.ansi_enabled",
    "boolean",
    "spark.sql.ansi.enabled: at run start on run_started, at run end on run_completed.",
    stability=Stability.EXPERIMENTAL,
)


def _environment(
    name: str, type_: AttributeType, description: str, tier: AttributeTier = AttributeTier.BOUNDED
) -> AttributeSpec:
    """An experimental run-identity or run-environment attribute of ``run_started``."""
    return _a(name, type_, description, stability=Stability.EXPERIMENTAL, tier=tier)


_RUN_IDENTITY = (
    _environment("weevr.project.id", "string", "The project's id."),
    _environment("weevr.project.name", "string", "The project's name."),
    _environment("weevr.engine.version", "string", "The engine version that runs."),
    _environment("weevr.config.version", "string", "The executed document's config_version."),
)
_ENVIRONMENT = (
    _environment("weevr.spark.app_id", "string", "The Spark application id."),
    _environment("weevr.spark.version", "string", "The Spark version."),
    _environment("weevr.delta.version", "string", "The Delta Lake version."),
    _environment("weevr.python.version", "string", "The driver's Python version."),
    _environment("weevr.spark.image", "string", "The Fabric runtime image."),
    _environment(
        "weevr.spark.native_enabled", "boolean", "Whether the native execution engine is on."
    ),
    _environment("weevr.spark.resource_profile", "string", "The Fabric resource profile."),
    _ANSI,
    _environment("weevr.fabric.workspace.id", "string", "The Fabric workspace id."),
    _environment("weevr.fabric.workspace.name", "string", "The Fabric workspace name."),
    _environment(
        "weevr.fabric.item.id", "string", "The notebook or Spark Job Definition that runs."
    ),
    _environment("weevr.fabric.item.name", "string", "That item's name."),
    _environment(
        "weevr.fabric.is_for_interactive", "boolean", "Whether the session is interactive."
    ),
    _environment("weevr.fabric.is_for_pipeline", "boolean", "Whether a pipeline started it."),
    _environment("weevr.fabric.activity_id", "string", "The Fabric activity id."),
    _environment("weevr.fabric.run_id", "string", "The Fabric item run's id."),
    _environment("weevr.fabric.parent_run_id", "string", "The Fabric parent run's id."),
    _environment("weevr.fabric.root_run_id", "string", "The Fabric root run's id."),
    _environment("weevr.user.id", "string", "The running user's or service principal's id."),
    _environment("weevr.user.name", "string", "Its display name."),
    _environment(
        "weevr.spark.sizing",
        "object",
        "Driver and executor sizing, by field name.",
        tier=AttributeTier.UNBOUNDED,
    ),
    _environment(
        "weevr.spark.conf",
        "object",
        "The curated Spark settings and those telemetry.spark_conf adds: name to value or null.",
        tier=AttributeTier.UNBOUNDED,
    ),
    _environment(
        "weevr.spark.conf_dump",
        "object",
        "Every Spark setting, redacted; at debug or with telemetry.spark_conf_dump only.",
        tier=AttributeTier.UNBOUNDED,
    ),
)


def _diagnostic_extra(field: str, type_: AttributeType, tier: AttributeTier) -> AttributeSpec:
    """An experimental diagnostic attribute copied from ``Diagnostic.<field>``."""
    return _a(
        f"weevr.diagnostic.{field}",
        type_,
        f"Diagnostic.{field}.",
        stability=_EXPERIMENTAL,
        tier=tier,
    )


_BOUNDED = AttributeTier.BOUNDED

_DIAGNOSTIC_EXTRAS: tuple[tuple[str, AttributeType, AttributeTier], ...] = (
    ("node", "string", _BOUNDED),
    ("file", "string", _UNBOUNDED),
    ("pointer", "string", _UNBOUNDED),
    ("line", "integer", _BOUNDED),
    ("column", "integer", _BOUNDED),
    ("resolved_path", "string", _UNBOUNDED),
    ("location_fallback", "boolean", _BOUNDED),
    ("step_index", "integer", _BOUNDED),
    ("step_type", "string", _BOUNDED),
    ("expected", "array", _UNBOUNDED),
    ("hint", "string", _UNBOUNDED),
    ("docs_url", "string", _BOUNDED),
)


def _event(
    name: EventName,
    description: str,
    *attributes: AttributeSpec,
    body: Literal["string"] | None = None,
) -> EventSpec:
    """A stable event spec with the stability attribute first."""
    return EventSpec(
        name=name,
        stability=Stability.STABLE,
        body=body,
        attributes=(_STABILITY, *attributes),
        description=description,
    )


EVENTS: Mapping[EventName, EventSpec] = MappingProxyType(
    {
        spec.name: spec
        for spec in (
            _event(
                EventName.RUN_STARTED,
                "A run opens.",
                *_RUN,
                _a("weevr.correlation_id", "string", "The caller's correlation id."),
                _a("weevr.source_kind", "string", "Where the project was loaded from."),
                *_RUN_IDENTITY,
                *_ENVIRONMENT,
            ),
            _event(
                EventName.NODE_STARTED,
                "A loom, weave or thread starts.",
                *_NODE,
                *_PROGRESS,
                _a(
                    "weevr.param_provenance",
                    "object",
                    "On the run's root: by param name, where its value came from "
                    "(source, tier, file, pointer); never the value.",
                    stability=Stability.EXPERIMENTAL,
                    tier=_UNBOUNDED,
                ),
            ),
            _event(
                EventName.NODE_COMPLETED,
                "A loom, weave or thread ends.",
                *_NODE,
                _STATUS,
                _DURATION,
                *_ROWS,
                _MEASUREMENTS,
                *_PROGRESS,
            ),
            _event(
                EventName.RUN_COMPLETED,
                "A run closes, whatever its outcome.",
                *_RUN,
                _STATUS,
                _DURATION,
                _a("weevr.threads.succeeded", "integer", "Threads that succeeded.", required=True),
                _a("weevr.threads.failed", "integer", "Threads that failed.", required=True),
                _a("weevr.threads.skipped", "integer", "Threads that were skipped.", required=True),
                _ANSI,
            ),
            _event(EventName.ACTION_STARTED, "A Spark action of a node starts.", *_ACTION),
            _event(
                EventName.ACTION_COMPLETED,
                "A Spark action of a node ends.",
                *_ACTION,
                _STATUS,
                _DURATION,
                _MEASUREMENTS,
            ),
            _event(
                EventName.STEP_PLANNED,
                "A pipeline step joins the plan. Timestamps cluster at plan time; not timings.",
                *_STEP,
                _a(
                    "weevr.step.label",
                    "string",
                    "Short human label of the step.",
                    required=True,
                    tier=_UNBOUNDED,
                ),
                _a(
                    "weevr.step.settings",
                    "object",
                    "The step's resolved settings.",
                    required=True,
                    tier=_UNBOUNDED,
                ),
            ),
            _event(
                EventName.STEP_STATS,
                "Rows that flowed through a step, read after the thread's write.",
                *_STEP,
                _a("weevr.step.rows_in", "integer", "Rows into the step, when counted."),
                _a("weevr.step.rows_out", "integer", "Rows out of the step, when counted."),
                _a(
                    "weevr.step.extras",
                    "object",
                    "Step-specific statistics keyed by name.",
                    stability=_EXPERIMENTAL,
                    tier=_UNBOUNDED,
                ),
            ),
            _event(
                EventName.DIAGNOSTIC,
                "A coded problem; the body is its message, which may be reworded.",
                _a("weevr.diagnostic.code", "string", "Stable diagnostic code.", required=True),
                _a(
                    "weevr.diagnostic.name", "string", "Kebab-case name of the code.", required=True
                ),
                _a(
                    "weevr.diagnostic.category",
                    "string",
                    "config, data or platform.",
                    required=True,
                ),
                _a("weevr.node.path", "string", "Path of the node the problem belongs to."),
                *(
                    _diagnostic_extra(field, type_, tier)
                    for field, type_, tier in _DIAGNOSTIC_EXTRAS
                ),
                body="string",
            ),
            _event(
                EventName.LOG,
                "A log line; the body is its message.",
                _a("weevr.log.logger", "string", "Name of the Python logger."),
                _a("weevr.node.path", "string", "Path of the node the line belongs to."),
                body="string",
            ),
        )
    }
)
"""Every event's published spec, keyed by name (read-only)."""


def stable_shapes() -> dict[str, Any]:
    """The shapes the stability contract freezes within a major.

    Returns:
        ``record_fields`` (the record's field names in order) and, for each
        stable event, its body type and its stable attributes with their
        type and whether they are required.
    """
    return {
        "record_fields": list(TelemetryRecord.model_fields),
        "events": {
            name.value: {
                "body": spec.body,
                "attributes": {
                    a.name: {"type": a.type, "required": a.required}
                    for a in spec.attributes
                    if a.stability is Stability.STABLE
                },
            }
            for name, spec in EVENTS.items()
            if spec.stability is Stability.STABLE
        },
    }


def event_catalog() -> dict[str, Any]:
    """Every event with its marker and attribute shape, as published in ``record.json``."""
    return {
        name.value: {
            "stability": spec.stability.value,
            "removal_version": spec.removal_version,
            "description": spec.description,
            "body": spec.body,
            "attributes": {
                a.name: {
                    "type": a.type,
                    "required": a.required,
                    "stability": a.stability.value,
                    "description": a.description,
                }
                for a in spec.attributes
            },
        }
        for name, spec in EVENTS.items()
    }


_DIAGNOSTIC_SEVERITY = {
    Severity.ERROR: SeverityNumber.ERROR,
    Severity.WARNING: SeverityNumber.WARN,
    Severity.INFO: SeverityNumber.INFO,
}


def diagnostic_severity(diagnostic: Diagnostic) -> SeverityNumber:
    """The OTel severity a diagnostic's record carries: ERROR, WARN or INFO."""
    return _DIAGNOSTIC_SEVERITY[diagnostic.severity]


class TelemetryRecord(FrozenBase):
    """One telemetry record: a lifecycle event, a log line or a diagnostic.

    Field for field an OTel ``LogRecord``. Build one with :meth:`create` or
    :meth:`from_diagnostic`; constructing directly also works, and stamps
    ``weevr.stability`` from the event.

    Attributes:
        timestamp: When the event happened (UTC).
        observed_timestamp: When weevr recorded it; the same as
            ``timestamp`` for weevr's own records.
        severity_number: OTel severity number.
        severity_text: Severity name; defaults to ``severity_number``'s name.
        body: The human message of a log line or diagnostic; ``None`` for
            lifecycle events. Any JSON value is accepted (OTel ``AnyValue``).
        attributes: ``weevr.*`` attributes, including ``weevr.stability``
            and, on completed events, ``weevr.status``. JSON values.
        trace_id: 32-character hex id of the run's trace, when known.
        span_id: 16-character hex id of the active span, when known.
        trace_flags: OTel TraceFlags; 1 (sampled) when the record carries a
            trace context, else 0.
        event_name: The event, from the fixed vocabulary.
        dropped_attributes_count: Attributes the emitter's attribute rule
            dropped (:func:`weevr.telemetry.attributes.apply_record_rules`):
            unpublished names; 0 for a record built directly.
    """

    timestamp: datetime
    observed_timestamp: datetime | None = None
    severity_number: SeverityNumber = SeverityNumber.INFO
    severity_text: str | None = None
    body: Any = None
    attributes: dict[str, Any] = {}
    trace_id: str | None = None
    span_id: str | None = None
    trace_flags: int = 0
    event_name: EventName
    dropped_attributes_count: int = 0

    @model_validator(mode="before")
    @classmethod
    def _stamp(cls, data: Any) -> Any:
        """Fill ``severity_text`` and stamp the event's stability marker.

        Raises:
            ValueError: If the attributes carry a marker other than the event's.
        """
        if not isinstance(data, Mapping):
            return data
        data = dict(data)
        try:
            event = EventName(data.get("event_name"))
        except ValueError:
            return data  # field validation reports the unknown name
        marker = EVENTS[event].stability.value
        attributes = dict(data.get("attributes") or {})
        given = attributes.setdefault(STABILITY_ATTRIBUTE, marker)
        if given != marker:
            raise ValueError(f"{event.value} is {marker}; attributes say {given!r}")
        data["attributes"] = attributes
        if data.get("severity_text") is None:
            number = data.get("severity_number", SeverityNumber.INFO)
            data["severity_text"] = SeverityNumber(number).name
        return data

    @classmethod
    def create(
        cls,
        event_name: EventName,
        attributes: Mapping[str, Any] | None = None,
        *,
        body: Any = None,
        severity: SeverityNumber = SeverityNumber.INFO,
        trace_id: str | None = None,
        span_id: str | None = None,
        timestamp: datetime | None = None,
    ) -> TelemetryRecord:
        """Build a record of ``event_name`` stamped now (or at ``timestamp``).

        Args:
            event_name: The event.
            attributes: The event's ``weevr.*`` attributes; copied.
            body: The message, for log lines and diagnostics.
            severity: OTel severity number.
            trace_id: The run's trace id.
            span_id: The active span's id.
            timestamp: When it happened; now (UTC) when omitted.

        Returns:
            The record, with ``observed_timestamp`` equal to ``timestamp``.
        """
        when = timestamp or datetime.now(UTC)
        return cls(
            timestamp=when,
            observed_timestamp=when,
            severity_number=severity,
            body=body,
            attributes=dict(attributes or {}),
            trace_id=trace_id,
            span_id=span_id,
            trace_flags=1 if trace_id is not None else 0,
            event_name=event_name,
        )

    @classmethod
    def from_diagnostic(
        cls,
        diagnostic: Diagnostic,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
        timestamp: datetime | None = None,
    ) -> TelemetryRecord:
        """Project a diagnostic onto a ``diagnostic`` record.

        Code, name and category become stable attributes, the node becomes
        ``weevr.node.path`` (the emitter replaces it with the tree path of the
        node it streams the diagnostic for) and is kept as
        ``weevr.diagnostic.node``, the location and hint fields that are set
        become experimental ``weevr.diagnostic.*`` attributes, the severity
        maps to the OTel severity, and the message is the body.

        Args:
            diagnostic: The diagnostic.
            trace_id: The run's trace id.
            span_id: The active span's id.
            timestamp: When it was raised; now (UTC) when omitted.

        Returns:
            The record.
        """
        attributes: dict[str, Any] = {
            "weevr.diagnostic.code": diagnostic.code,
            "weevr.diagnostic.name": diagnostic.name,
            "weevr.diagnostic.category": diagnostic.category.value,
        }
        if diagnostic.node is not None:
            attributes["weevr.node.path"] = diagnostic.node
        for field, _, _ in _DIAGNOSTIC_EXTRAS:
            value = getattr(diagnostic, field)
            if field == "location_fallback" and not value:
                continue
            if value is not None:
                attributes[f"weevr.diagnostic.{field}"] = (
                    list(value) if isinstance(value, tuple) else value
                )
        return cls.create(
            EventName.DIAGNOSTIC,
            attributes,
            body=diagnostic.message,
            severity=diagnostic_severity(diagnostic),
            trace_id=trace_id,
            span_id=span_id,
            timestamp=timestamp,
        )


_JSON_TYPES: Mapping[str, tuple[type, ...]] = MappingProxyType(
    {
        "string": (str,),
        "integer": (int,),
        "number": (int, float),
        "boolean": (bool,),
        "object": (dict,),
        "array": (list,),
    }
)


def is_attribute_type(value: Any, type_: AttributeType) -> bool:
    """Whether ``value`` is a JSON value of ``type_`` (a bool is never a number)."""
    if isinstance(value, bool) and type_ != "boolean":
        return False
    return isinstance(value, _JSON_TYPES[type_])


class RecordProblem(FrozenBase):
    """One way a record departs from its event's published shape.

    Attributes:
        field: The attribute name, or ``"body"``.
        kind: ``missing`` (a required attribute or body is absent) or
            ``wrong_type`` (the value is not the declared JSON type, or a
            body is set on an event that has none).
        message: Human-readable description.
    """

    field: str
    kind: Literal["missing", "wrong_type"]
    message: str


def validate_record(record: TelemetryRecord) -> list[RecordProblem]:
    """Check a record against its event's spec in :data:`EVENTS`.

    Required attributes must be present; every declared attribute present
    must have its declared JSON type (``None`` is no type: leave an unknown
    value out); the body must be a string when the event has one and absent
    otherwise. Attributes the event does not declare are not checked here.

    Args:
        record: The record.

    Returns:
        The problems found, attributes in declaration order then the body;
        empty when the record conforms.
    """
    spec = EVENTS[record.event_name]
    event = spec.name.value
    problems: list[RecordProblem] = []
    for attribute in spec.attributes:
        if attribute.name not in record.attributes:
            if attribute.required:
                problems.append(
                    RecordProblem(
                        field=attribute.name,
                        kind="missing",
                        message=f"{event} requires {attribute.name}",
                    )
                )
            continue
        value = record.attributes[attribute.name]
        if not is_attribute_type(value, attribute.type):
            problems.append(
                RecordProblem(
                    field=attribute.name,
                    kind="wrong_type",
                    message=f"{attribute.name} must be {attribute.type}, got {value!r}",
                )
            )
    if spec.body is None and record.body is not None:
        problems.append(
            RecordProblem(field="body", kind="wrong_type", message=f"{event} has no body")
        )
    elif spec.body is not None and record.body is None:
        problems.append(
            RecordProblem(field="body", kind="missing", message=f"{event} requires a body")
        )
    elif spec.body is not None and not is_attribute_type(record.body, spec.body):
        problems.append(
            RecordProblem(
                field="body", kind="wrong_type", message=f"{event} body must be {spec.body}"
            )
        )
    return problems
