"""Weave domain model."""

from pathlib import PurePath
from typing import Any, Literal

from pydantic import Field, field_validator, model_validator

from weevr.model.audit import AuditTemplate
from weevr.model.base import FrozenBase
from weevr.model.column_set import ColumnSet
from weevr.model.connection import OneLakeConnection
from weevr.model.execution import ExecutionConfig
from weevr.model.hooks import HookStep, reject_pre_step_baseline_checks
from weevr.model.lookup import Lookup
from weevr.model.naming import NamingConfig
from weevr.model.params import STRICT_PARAMS_DESCRIPTION, ParamSpec
from weevr.model.telemetry import TelemetryConfig
from weevr.model.variable import VariableSpec


class ConditionSpec(FrozenBase):
    """A condition expression for conditional execution.

    Attributes:
        when: Condition expression string. Supports parameter references
            (``${param.x}``), built-in checks (``table_exists()``,
            ``table_empty()``, ``row_count()``), and simple boolean operators.
    """

    when: str = Field(
        description=(
            "Condition expression string. Supports parameter references "
            "(${param.x}), built-in checks (table_exists(), table_empty(), "
            "row_count()), and simple boolean operators."
        ),
    )


class ThreadEntry(FrozenBase):
    """A thread reference within a weave, with optional per-thread overrides.

    Attributes:
        name: Thread name. Required for inline definitions; derived from
            filename stem for external references.
        ref: Path to an external ``.thread`` file, relative to project root.
            Mutually exclusive with inline definition (name + body).
        as_: Alias that overrides the thread's effective name for all downstream
            consumers (planner, executor, telemetry, watermark, display).
            Required when the same ref appears multiple times in a weave.
        params: Key-value dict injected into the thread's parameter resolution
            context under the ``param`` namespace, enabling ``${param.x}``
            references in the thread config.
        dependencies: Explicit upstream thread names. When set, these are merged
            with any auto-inferred dependencies from source/target path matching.
        condition: Optional condition for conditional execution. When set, the
            thread is only executed if the condition evaluates to True.
    """

    model_config = {"frozen": True, "populate_by_name": True}

    name: str = Field(
        default="",
        description=(
            "Thread name. Required for inline definitions; derived from "
            "filename stem for external references."
        ),
    )
    ref: str | None = Field(
        default=None,
        description=(
            "Path to an external .thread file, relative to project root. "
            "Mutually exclusive with inline definition."
        ),
    )
    as_: str | None = Field(
        default=None,
        alias="as",
        description=(
            "Alias that overrides the thread's effective name. Required "
            "when the same ref appears multiple times in a weave."
        ),
    )
    params: dict[str, Any] | None = Field(
        default=None,
        description=(
            "Key-value dict injected into the thread's parameter context "
            "under the param namespace, enabling ${param.x} references."
        ),
    )
    dependencies: list[str] | None = Field(
        default=None,
        description=(
            "Explicit upstream thread names. Merged with auto-inferred "
            "dependencies from source/target path matching."
        ),
    )
    condition: ConditionSpec | None = Field(
        default=None,
        description=(
            "Optional condition for conditional execution. Thread runs "
            "only if the condition evaluates to True."
        ),
    )

    @property
    def effective_name(self) -> str:
        """The name this entry is known by downstream (planner, runner).

        ``as`` aliasing overrides the raw name; ref-only entries fall
        back to the file stem. Anything keyed by thread name (plan
        states, condition maps, telemetry) MUST use this — keying an
        aliased entry by its raw name silently misses it.
        """
        if self.as_:
            return self.as_
        if self.name:
            return self.name
        return PurePath(self.ref).stem if self.ref else ""


class Weave(FrozenBase):
    """A collection of thread references with optional shared defaults.

    ``strict_params`` overrides the loom's setting for the weave and its
    threads, unless a thread sets its own.
    """

    name: str = Field(
        default="",
        description="Weave name, derived from filename stem for external references.",
    )
    qualified_key: str = Field(
        default="",
        description=(
            "Path of the weave file relative to the project root "
            "(e.g. weaves/orders.weave). Set by the loader. An inline weave uses its name."
        ),
    )
    kind: Literal["weave"] = Field(
        default="weave",
        description="Document kind. A weave document declares 'weave'.",
    )
    config_version: str = Field(
        description="Configuration schema version, 'major.minor'. This release reads '2.0'.",
    )
    threads: list[ThreadEntry] = Field(
        description="Ordered list of thread references in this weave.",
    )
    defaults: dict[str, Any] | None = Field(
        default=None,
        description="Default values inherited by all threads in this weave.",
    )
    params: dict[str, ParamSpec] | None = Field(
        default=None,
        description="Typed parameter declarations with defaults and validation.",
    )
    strict_params: bool | None = Field(
        default=None,
        description=STRICT_PARAMS_DESCRIPTION,
    )
    execution: ExecutionConfig | None = Field(
        default=None,
        description="Runtime execution settings (thread parallelism, sample capture).",
    )
    telemetry: TelemetryConfig | None = Field(
        default=None,
        description=(
            "Telemetry settings: named sinks, log level, span collection and redaction. "
            "Sinks merge by name with the enclosing scopes'; other keys override theirs."
        ),
    )
    naming: NamingConfig | None = Field(
        default=None,
        description="Naming normalization rules for columns and tables.",
    )
    lookups: dict[str, Lookup] | None = Field(
        default=None,
        description="Named reference datasets shared across threads in this weave.",
    )
    column_sets: dict[str, ColumnSet] | None = Field(
        default=None,
        description="Named external column mappings for bulk rename operations.",
    )
    variables: dict[str, VariableSpec] | None = Field(
        default=None,
        description="Typed variable declarations set by hook steps via set_var.",
    )
    pre_steps: list[HookStep] | None = Field(
        default=None,
        description="Hook steps executed before threads in this weave run.",
    )
    post_steps: list[HookStep] | None = Field(
        default=None,
        description="Hook steps executed after all threads in this weave complete.",
    )
    audit_templates: dict[str, AuditTemplate] | None = Field(
        default=None,
        description="Named audit column templates inherited by threads.",
    )
    connections: dict[str, OneLakeConnection] | None = Field(
        default=None,
        description="Named connection definitions for resolving source and target paths.",
    )

    @field_validator("pre_steps")
    @classmethod
    def _reject_pre_step_baseline_checks(cls, v: list[HookStep] | None) -> list[HookStep] | None:
        return reject_pre_step_baseline_checks(v)

    @model_validator(mode="before")
    @classmethod
    def _normalize_thread_entries(cls, data: Any) -> Any:
        """Normalize thread list to ThreadEntry objects.

        Accepts both plain string entries and dict entries, ensuring backward
        compatibility with existing ``list[str]`` configs.
        """
        if not isinstance(data, dict):
            return data
        threads = data.get("threads")
        if not isinstance(threads, list):
            return data
        normalized = []
        for entry in threads:
            if isinstance(entry, str):
                normalized.append({"name": entry})
            elif isinstance(entry, dict):
                normalized.append(entry)
            else:
                normalized.append(entry)
        return {**data, "threads": normalized}
