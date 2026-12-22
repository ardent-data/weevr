"""The ``telemetry:`` block: where a run's records go, and how much of them.

Declarable on a project (``weevr.yaml``), loom, weave or thread. Two cascade
rules apply, outermost tier first:

- ``sinks`` is a named registry: every tier's sinks are seen below it, and a
  sink declared again under the same name at a nearer tier replaces the
  outer one whole. A run builds its sinks from its root config's effective
  ``sinks`` only; sinks a weave or thread below the root declares are not
  used and warn ``C494``.
- Every other key is a value: the nearest tier that sets it wins
  (:func:`resolve_effective_telemetry`).

A sink's ``type`` names one of the built-in sinks (:data:`BUILTIN_SINK_TYPES`).
Sinks of other types are passed to ``Context(sinks=...)`` as objects.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import ConfigDict, Discriminator, Field, Tag, field_validator
from pydantic.json_schema import SkipJsonSchema

from weevr.diagnostics.rules import rule_error
from weevr.model.base import FrozenBase
from weevr.model.execution import LogLevel

BUILTIN_SINK_TYPES: tuple[str, ...] = (
    "cell",
    "stdout",
    "log4j",
    "file",
    "run_store",
    "delta",
    "otlp",
    "eventhouse",
)
"""The sink ``type`` names a ``telemetry.sinks`` entry may declare."""


class _SinkDeclarationBase(FrozenBase):
    """What every sink declaration carries."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    level: LogLevel | None = Field(
        default=None,
        description=(
            "Lowest level of record the sink receives; unset means the sink's own default."
        ),
    )


class CellSinkDeclaration(_SinkDeclarationBase):
    """Concise progression in the notebook cell running the run."""

    type: Literal["cell"] = Field(description="Sink type.")


class StdoutSinkDeclaration(_SinkDeclarationBase):
    """A short plain opening line, then one JSON line per record, on standard output."""

    type: Literal["stdout"] = Field(description="Sink type.")


class Log4jSinkDeclaration(_SinkDeclarationBase):
    """One JSON line per record in the Spark driver log."""

    type: Literal["log4j"] = Field(description="Sink type.")


class FileSinkDeclaration(_SinkDeclarationBase):
    """Run files written at the end of each run."""

    type: Literal["file"] = Field(description="Sink type.")
    path: str | None = Field(
        default=None,
        description="Folder the run files are written under; unset means the Run Store's.",
    )


class RunStoreSinkDeclaration(_SinkDeclarationBase):
    """The run's files, history row and check results in the project's Run Store."""

    type: Literal["run_store"] = Field(description="Sink type.")


class DeltaSinkDeclaration(_SinkDeclarationBase):
    """Records and one summary row per run, appended to a Delta table."""

    type: Literal["delta"] = Field(description="Sink type.")
    table: str = Field(
        description=(
            "The table the records are appended to: a metastore table name (schema.table) "
            "or a Delta path. Created if absent; never a Target of the run."
        ),
    )


class OtlpSinkDeclaration(_SinkDeclarationBase):
    """The run's spans and records, exported over OTLP/HTTP when the run ends.

    Needs the ``weevr[otlp]`` extra. Headers, credentials among them, come
    from the standard ``OTEL_EXPORTER_OTLP_*`` environment variables, never
    from config.
    """

    type: Literal["otlp"] = Field(description="Sink type.")
    endpoint: str | None = Field(
        default=None,
        description=(
            "Base URL of the OTLP/HTTP receiver, such as http://collector:4318; /v1/traces "
            "and /v1/logs are appended. Unset means the standard OTEL_EXPORTER_OTLP_* "
            "environment variables."
        ),
    )
    traces_endpoint: str | None = Field(
        default=None,
        description="Full URL spans are sent to, in place of endpoint's /v1/traces.",
    )
    logs_endpoint: str | None = Field(
        default=None,
        description="Full URL records are sent to, in place of endpoint's /v1/logs.",
    )


_KUSTO_TABLE = r"^[A-Za-z0-9_][A-Za-z0-9_.-]*$"
"""A table name the sink can quote in a management command: no spaces or quotes."""


class EventhouseSinkDeclaration(_SinkDeclarationBase):
    """The run's records and spans, streamed into two tables of an Eventhouse when the run ends.

    Uses the Eventhouse's streaming ingestion, which is on by default. In
    Fabric the token is the running user's; elsewhere pass the sink to
    ``Context(sinks=...)`` with a token provider.
    """

    type: Literal["eventhouse"] = Field(description="Sink type.")
    uri: str = Field(
        pattern=r"^https://\S+$",
        description="The Eventhouse's query URI (https://…kusto.fabric.microsoft.com).",
    )
    database: str = Field(
        min_length=1,
        pattern=r"^[A-Za-z0-9_][A-Za-z0-9_ .-]*$",
        description="The KQL database the tables are in.",
    )
    records_table: str = Field(
        default="weevr_records",
        pattern=_KUSTO_TABLE,
        description="Table the records are written to; created when absent.",
    )
    spans_table: str = Field(
        default="weevr_spans",
        pattern=_KUSTO_TABLE,
        description="Table the spans are written to; created when absent.",
    )


class _UnknownSinkDeclaration(FrozenBase):
    """A sink entry whose ``type`` is missing or names no built-in sink; never validates."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    type: str = Field(description="Sink type.")

    @field_validator("type")
    @classmethod
    def _reject(cls, value: str) -> str:
        """Report the unknown type (C103), naming the built-in ones."""
        raise rule_error(
            "C103",
            f"Unknown telemetry sink type '{value}'",
            expected=BUILTIN_SINK_TYPES,
            hint="Pass a sink of another type to Context(sinks=...) instead.",
        )


_UNKNOWN = "unknown"
"""The tag of :class:`_UnknownSinkDeclaration` in the sink union."""


def _sink_tag(value: Any) -> str:
    """The union member a sink entry validates as: its ``type`` when built in."""
    kind = value.get("type") if isinstance(value, dict) else getattr(value, "type", None)
    return kind if kind in BUILTIN_SINK_TYPES else _UNKNOWN


SinkDeclaration = Annotated[
    Annotated[CellSinkDeclaration, Tag("cell")]
    | Annotated[StdoutSinkDeclaration, Tag("stdout")]
    | Annotated[Log4jSinkDeclaration, Tag("log4j")]
    | Annotated[FileSinkDeclaration, Tag("file")]
    | Annotated[RunStoreSinkDeclaration, Tag("run_store")]
    | Annotated[DeltaSinkDeclaration, Tag("delta")]
    | Annotated[OtlpSinkDeclaration, Tag("otlp")]
    | Annotated[EventhouseSinkDeclaration, Tag("eventhouse")]
    | SkipJsonSchema[Annotated[_UnknownSinkDeclaration, Tag(_UNKNOWN)]],
    Discriminator(_sink_tag),
]
"""One ``telemetry.sinks`` entry, by its ``type``.

A missing ``type`` fails as a missing field (``C101``) and one that names no
built-in sink as an invalid value (``C103``), both at the entry's ``type``.
"""


class TelemetryConfig(FrozenBase):
    """The ``telemetry:`` block of a project, loom, weave or thread.

    Attributes:
        sinks: Named sink declarations; merged by name across tiers, the
            nearest winning. A run uses its root config's; below the root
            they warn ``C494``.
        level: The console (notebook cell) log level.
        spans: Whether execution spans are kept in the run's result. Off,
            span collection still runs to report node and action boundaries
            to the sinks; spans are not kept in the result.
        spark_conf: Spark settings recorded with the run, beyond the
            curated set.
        spark_conf_dump: Whether every Spark setting is recorded with the
            run, redacted. ``debug`` records them too.
        user_identity: Whether the running user is recorded.
        redact: Whether secrets are masked in telemetry output. ``false`` is
            an explicit opt-out and warns (``E123``) once per run.
        defaults: Whether the run keeps the default sinks of its invocation
            (in a notebook ``cell``, ``log4j`` and ``run_store``; otherwise
            ``stdout`` and ``run_store``) beside the declared ones. A
            declared sink of a default's name replaces that default either
            way.
        step_rows: Whether each pipeline step's rows in and out are counted
            into its step record. Unset, the run's console level decides:
            ``verbose`` and ``debug`` count them (:meth:`counts_step_rows`).
            Applied once per run, from its root config.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    sinks: dict[str, SinkDeclaration] | None = Field(
        default=None,
        description=(
            "Named telemetry sinks. A sink of the same name declared lower down replaces "
            "this one; every other name is inherited. A run uses the sinks of the config "
            "it runs; sinks on a weave or thread below it are not used (C494)."
        ),
    )
    level: LogLevel = Field(
        default=LogLevel.STANDARD,
        description="Console (notebook cell) log level.",
    )
    spans: bool = Field(
        default=True,
        description=(
            "Whether execution spans are kept in the run's result. When off, span "
            "collection still runs to report node and action boundaries to the sinks; "
            "spans are not kept in the result."
        ),
    )
    spark_conf: list[str] | None = Field(
        default=None,
        description="Spark settings recorded with each run, in addition to the curated set.",
    )
    spark_conf_dump: bool = Field(
        default=False,
        description=(
            "Whether every Spark setting is recorded with each run, redacted. The debug "
            "level records them too."
        ),
    )
    user_identity: bool = Field(
        default=True,
        description="Whether the running user is recorded with each run.",
    )
    redact: bool = Field(
        default=True,
        description=(
            "Whether secret values are masked in telemetry output. false turns masking "
            "off and warns once per run."
        ),
    )
    defaults: bool = Field(
        default=True,
        description=(
            "Whether the run keeps the default sinks of its invocation beside the declared "
            "ones. A declared sink with a default's name replaces that default either way."
        ),
    )
    step_rows: bool = Field(
        default=False,
        description=(
            "Whether each pipeline step's rows in and out are counted. Unset, the verbose "
            "and debug levels count them; an explicit value wins over the level. Each "
            "counted step adds a metrics stage to the Spark plan."
        ),
    )

    def counts_step_rows(self, console_level: LogLevel | None = None) -> bool:
        """Whether a run with these settings counts each step's rows in and out.

        An explicit ``step_rows`` (set on any tier) wins. Unset, the run's
        console level decides: ``verbose`` and ``debug`` count the rows.

        Args:
            console_level: The run's console level when something overrides
                the config's (``Context(log_level=...)`` or
                ``WEEVR_LOG_LEVEL``); ``None`` to use ``level``.

        Returns:
            Whether per-step row counting is on.
        """
        if "step_rows" in self.model_fields_set:
            return self.step_rows
        level = console_level or self.level
        return level in (LogLevel.VERBOSE, LogLevel.DEBUG)


def resolve_effective_telemetry(*tiers: TelemetryConfig | None) -> TelemetryConfig:
    """The effective telemetry settings of a scope, from its tiers outermost first.

    ``sinks`` merge by name, a nearer tier's sink replacing an outer one of
    the same name. Every other field takes the nearest tier that set it
    (read from ``model_fields_set``), else its default. The result's
    ``model_fields_set`` holds what some tier set.

    Args:
        *tiers: The ``telemetry:`` blocks of each tier, outermost first
            (project, loom, weave, thread); ``None`` for a tier with none.

    Returns:
        The effective settings.
    """
    values: dict[str, Any] = {}
    sinks: dict[str, Any] = {}
    for tier in tiers:
        if tier is None:
            continue
        for name in tier.model_fields_set:
            if name != "sinks":
                values[name] = getattr(tier, name)
        sinks.update(tier.sinks or {})
    if sinks:
        values["sinks"] = sinks
    return TelemetryConfig.model_validate(values)
