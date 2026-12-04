"""Loom domain model."""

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
from weevr.model.weave import ConditionSpec


class WeaveEntry(FrozenBase):
    """A weave reference within a loom, with optional condition.

    Attributes:
        name: Weave name. Required for inline definitions; derived from
            filename stem for external references.
        ref: Path to an external ``.weave`` file, relative to project root.
            Mutually exclusive with inline definition (name + body).
        params: Values pinned for the referenced weave's whole subtree, under
            the ``param`` namespace. Each value resolves in the loom's scope
            first, then binds in the weave, where it beats runtime params. On
            an inline weave, ``params`` holds the weave's own declarations.
        condition: Optional condition for conditional execution.
    """

    name: str = Field(
        default="",
        description=(
            "Weave name. Required for inline definitions; derived from "
            "filename stem for external references."
        ),
    )
    ref: str | None = Field(
        default=None,
        description=(
            "Path to an external .weave file, relative to project root. "
            "Mutually exclusive with inline definition."
        ),
    )
    params: dict[str, Any] | None = Field(
        default=None,
        description=(
            "Values pinned for the referenced weave and everything beneath it, "
            "under the param namespace. Resolved in the loom's scope; they beat "
            "runtime params within the subtree."
        ),
    )
    condition: ConditionSpec | None = Field(
        default=None,
        description="Optional condition for conditional execution.",
    )

    @property
    def effective_name(self) -> str:
        """The name this weave is known by downstream (planner, runner, results).

        An explicit ``name`` wins; a ref-only entry falls back to the file
        stem. Anything keyed by weave name MUST use this.
        """
        if self.name:
            return self.name
        return PurePath(self.ref).stem if self.ref else ""


class Loom(FrozenBase):
    """A deployment unit containing weave references with optional shared defaults.

    ``strict_params: true`` makes the params warnings errors for the loom and
    everything beneath it, unless a weave or thread sets its own.
    """

    name: str = Field(
        default="",
        description="Loom name, derived from filename stem for external references.",
    )
    qualified_key: str = Field(
        default="",
        description=(
            "Path of the loom file relative to the project root "
            "(e.g. looms/daily.loom). Set by the loader."
        ),
    )
    kind: Literal["loom"] = Field(
        default="loom",
        description="Document kind. A loom document declares 'loom'.",
    )
    config_version: str = Field(
        description="Configuration schema version, 'major.minor'. This release reads '2.0'.",
    )
    weaves: list[WeaveEntry] = Field(
        description="Ordered list of weave references in this loom.",
    )
    defaults: dict[str, Any] | None = Field(
        default=None,
        description=("Default values inherited by all weaves and threads in this loom."),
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
    column_sets: dict[str, ColumnSet] | None = Field(
        default=None,
        description="Named external column mappings for bulk rename operations.",
    )
    lookups: dict[str, Lookup] | None = Field(
        default=None,
        description="Named reference datasets shared across all weaves.",
    )
    variables: dict[str, VariableSpec] | None = Field(
        default=None,
        description="Typed variable declarations set by hook steps via set_var.",
    )
    pre_steps: list[HookStep] | None = Field(
        default=None,
        description="Hook steps executed before weaves in this loom run.",
    )
    post_steps: list[HookStep] | None = Field(
        default=None,
        description="Hook steps executed after all weaves in this loom complete.",
    )
    audit_templates: dict[str, AuditTemplate] | None = Field(
        default=None,
        description="Named audit column templates inherited by all weaves and threads.",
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
    def _normalize_weave_entries(cls, data: Any) -> Any:
        """Normalize weave list to WeaveEntry objects.

        Accepts both plain string entries and dict entries, ensuring backward
        compatibility with existing ``list[str]`` configs.
        """
        if not isinstance(data, dict):
            return data
        weaves = data.get("weaves")
        if not isinstance(weaves, list):
            return data
        normalized = []
        for entry in weaves:
            if isinstance(entry, str):
                normalized.append({"name": entry})
            elif isinstance(entry, dict):
                normalized.append(entry)
            else:
                normalized.append(entry)
        return {**data, "weaves": normalized}
