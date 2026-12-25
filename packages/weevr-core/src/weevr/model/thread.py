"""Thread domain model."""

import logging
from collections.abc import Mapping
from typing import Any, Literal

from pydantic import Field, PrivateAttr, field_validator, model_validator

from weevr.diagnostics.rules import rule_error
from weevr.model.audit import AuditTemplate
from weevr.model.base import FrozenBase
from weevr.model.column_set import ColumnSet
from weevr.model.connection import OneLakeConnection
from weevr.model.execution import ExecutionConfig
from weevr.model.export import Export
from weevr.model.hooks import HookStep, reject_pre_step_baseline_checks
from weevr.model.keys import KeyConfig
from weevr.model.load import LoadConfig
from weevr.model.lookup import Lookup
from weevr.model.params import STRICT_PARAMS_DESCRIPTION, ParamSpec
from weevr.model.pipeline import JoinStep, Step, UnionStep
from weevr.model.source import Source
from weevr.model.sub_pipeline import SubPipeline
from weevr.model.target import Target
from weevr.model.telemetry import TelemetryConfig
from weevr.model.validation import Assertion, ValidationRule
from weevr.model.variable import VariableSpec
from weevr.model.warp import WarpBinding
from weevr.model.write import WriteConfig

logger = logging.getLogger(__name__)


class Thread(FrozenBase):
    """Complete domain model for a thread configuration.

    A thread is the smallest unit of work: one or more sources, a sequence
    of transformation steps, and a single target. ``strict_params``
    overrides the enclosing weave's or loom's setting for the thread.
    """

    model_config = {"frozen": True, "populate_by_name": True}

    name: str = Field(
        default="",
        description="Thread name, derived from filename stem for external references.",
    )
    qualified_key: str = Field(
        default="",
        description=(
            "Path of the thread file relative to the project root "
            "(e.g. threads/orders.thread). Set by the loader."
        ),
    )
    template_ref: str | None = Field(
        default=None,
        description=(
            "Raw ref string from the ThreadEntry that loaded this thread. "
            "Populated during hydration for telemetry and display."
        ),
    )
    kind: Literal["thread"] = Field(
        default="thread",
        description="Document kind. A thread document declares 'thread'.",
    )
    config_version: str = Field(
        description="Configuration schema version, 'major.minor'. This release reads '2.0'.",
    )
    sources: dict[str, Source] = Field(
        description="Named data source declarations. At least one entry required.",
    )

    # Set by the config loader; never part of the serialized config.
    _warp_binding: WarpBinding | None = PrivateAttr(default=None)
    _setting_sources: Mapping[str, str] = PrivateAttr(default_factory=dict)

    @property
    def setting_sources(self) -> Mapping[str, str]:
        """Where each cascading ``target`` setting was declared, for messages.

        By setting (``storage.v_order``), its tier and file (``weave,
        w.weave``). Empty for a thread built without the loader.
        """
        return self._setting_sources

    def bind_setting_sources(self, sources: Mapping[str, str]) -> None:
        """Attach where the loader found each ``target`` setting.

        Args:
            sources: The label of each setting's declaration.
        """
        self._setting_sources = dict(sources)

    @property
    def warp_binding(self) -> WarpBinding | None:
        """The warp the loader resolved for this thread.

        ``None`` for a thread built without the loader; the executor then
        falls back to looking up an explicit ``target.warp`` beside the
        target.
        """
        return self._warp_binding

    def bind_warp(self, binding: WarpBinding) -> None:
        """Attach the loader's warp resolution to this thread.

        Args:
            binding: The resolved warp and its locations.
        """
        self._warp_binding = binding

    @field_validator("pre_steps")
    @classmethod
    def _reject_pre_step_baseline_checks(cls, v: list[HookStep] | None) -> list[HookStep] | None:
        return reject_pre_step_baseline_checks(v)

    @field_validator("sources")
    @classmethod
    def _sources_non_empty(cls, v: dict[str, Source]) -> dict[str, Source]:
        if not v:
            raise rule_error("C401", "sources must contain at least one entry")
        return v

    @field_validator("exports")
    @classmethod
    def _drop_disabled_exports(cls, v: list[Export] | None) -> list[Export] | None:
        # A disabled export is never run, whichever path built the thread.
        if v is None:
            return None
        return [export for export in v if export.enabled]

    with_: dict[str, SubPipeline] | None = Field(
        default=None,
        alias="with",
        description=(
            "Named sub-pipelines (CTEs) evaluated before the main pipeline. "
            "Each entry declares an intermediate DataFrame by name."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _remap_with_key(cls, data: Any) -> Any:
        """Remap YAML ``with`` to Python ``with_``."""
        if isinstance(data, dict) and "with" in data and "with_" not in data:
            data = {**data, "with_": data["with"]}  # a copy: the caller's dict stays as given
        return data

    steps: list[Step] = Field(
        default=[],
        description="Ordered list of transformation steps applied to source data.",
    )
    target: Target = Field(
        description="Write destination with column mapping and partitioning.",
    )
    write: WriteConfig | None = Field(
        default=None,
        description="Write mode and merge parameters for the target.",
    )
    keys: KeyConfig | None = Field(
        default=None,
        description="Business key, surrogate key, and change detection configuration.",
    )
    validations: list[ValidationRule] | None = Field(
        default=None,
        description="Pre-write data quality rules evaluated as Spark SQL expressions.",
    )
    assertions: list[Assertion] | None = Field(
        default=None,
        description="Post-execution assertions on the target dataset.",
    )
    load: LoadConfig | None = Field(
        default=None,
        description="Incremental load mode and watermark parameters.",
    )
    tags: list[str] | None = Field(
        default=None,
        description="User-defined tags for filtering and grouping threads.",
    )
    params: dict[str, ParamSpec] | None = Field(
        default=None,
        description="Typed parameter declarations with defaults and validation.",
    )
    strict_params: bool | None = Field(
        default=None,
        description=STRICT_PARAMS_DESCRIPTION,
    )
    defaults: dict[str, Any] | None = Field(
        default=None,
        description="Default values inherited by nested configuration blocks.",
    )
    on_failure: Literal["abort_weave", "skip_downstream"] = Field(
        default="abort_weave",
        description=(
            "What this thread's failure does to the rest of its weave. ``abort_weave`` skips "
            "every thread that has not run; ``skip_downstream`` skips only the threads that "
            "depend on it."
        ),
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
    cache: bool | None = Field(
        default=None,
        description="Whether to cache the thread's DataFrame after transformation.",
    )
    exports: list[Export] | None = Field(
        default=None,
        description="Secondary output destinations for thread data.",
    )
    lookups: dict[str, Lookup] | None = Field(
        default=None,
        description="Named reference datasets shared across this thread.",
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
        description="Hook steps executed before the thread's pipeline runs.",
    )
    post_steps: list[HookStep] | None = Field(
        default=None,
        description="Hook steps executed after the thread's pipeline completes.",
    )
    audit_templates: dict[str, AuditTemplate] | None = Field(
        default=None,
        description="Named audit column templates for reuse across threads.",
    )
    connections: dict[str, OneLakeConnection] | None = Field(
        default=None,
        description="Named connection definitions for resolving source and target paths.",
    )

    @model_validator(mode="after")
    def _validate_incremental_dedup(self) -> "Thread":
        """Require incremental dedup to keep the latest row by the watermark column.

        The high-water mark comes from the newest watermark value read; a
        dedup that keeps any other row per key drops that key's later
        changes for good, since the next run starts after them.
        """
        if self.load is None or self.load.mode != "incremental_watermark":
            return self
        wm_col = self.load.watermark_column
        alias, primary = next(iter(self.sources.items()))
        if primary.dedup is None or wm_col is None:
            return self
        required = f"{wm_col} DESC"
        actual = " ".join((primary.dedup.order_by or "").split())
        if actual.lower() != required.lower():
            raise rule_error(
                "C441",
                f"source '{alias}' dedups an incremental_watermark read without keeping "
                f"the latest row by the watermark column, so later changes would be "
                f'lost; set dedup order_by: "{required}"',
            )
        return self

    @model_validator(mode="after")
    def _validate_cdc_thread(self) -> "Thread":
        """Reject what a CDC read would silently ignore or mis-route.

        CDC reads never apply a primary-source dedup, and a dimension target
        takes the dimension merge, which ignores the operation column.
        """
        if self.load is None or self.load.mode != "cdc":
            return self
        alias, primary = next(iter(self.sources.items()))
        if primary.dedup is not None:
            raise rule_error(
                "C404",
                f"source '{alias}' sets dedup, which is not supported with load.mode: cdc; "
                f"remove it, since the CDC merge keeps the latest change per key",
            )
        if self.target.dimension is not None:
            raise rule_error(
                "C404",
                "target.dimension is not supported with load.mode: cdc; the dimension merge "
                "ignores the operation column, so deletes would become upserts",
            )
        return self

    @model_validator(mode="after")
    def _validate_with_block(self) -> "Thread":
        """Validate the with: block for name collisions, forward refs, and alias uniqueness."""
        if self.with_ is None:
            # Still check join alias uniqueness even without a with: block
            self._check_join_alias_uniqueness(set(self.sources.keys()))
            return self

        source_names = set(self.sources.keys())
        cte_names = set(self.with_.keys())

        # 1. Name collision: CTE names must not overlap with source names
        collisions = cte_names & source_names
        if collisions:
            collision_list = ", ".join(sorted(collisions))
            raise rule_error(
                "C442", f"with: CTE name(s) collide with source name(s): {collision_list}"
            )

        # 2. Forward reference check: iterate CTEs in declaration order
        available: set[str] = set(source_names)
        for cte_name, sub_pipeline in self.with_.items():
            if sub_pipeline.from_ not in available:
                raise rule_error(
                    "C443",
                    f"with: CTE '{cte_name}' references '{sub_pipeline.from_}' which is not "
                    f"declared above it (forward reference or unknown name)",
                )
            available.add(cte_name)

        # 3. Unused CTE warning: collect all source references from join/union steps
        #    AND sibling CTE from: references (CTE-to-CTE chaining).
        referenced: set[str] = set()
        for sub_pipeline in self.with_.values():
            if sub_pipeline.from_ in cte_names:
                referenced.add(sub_pipeline.from_)
        all_step_lists = list(self.with_.values()) + [self]
        for container in all_step_lists:
            steps_list = container.steps if hasattr(container, "steps") else []
            for step in steps_list:
                if isinstance(step, JoinStep):
                    referenced.add(step.join.source)
                if isinstance(step, UnionStep):
                    for src in step.union.sources:
                        referenced.add(src)

        for cte_name in cte_names:
            if cte_name not in referenced:
                logger.warning("with: CTE '%s' is declared but never referenced", cte_name)

        # 4. Join alias uniqueness across all steps (CTE pipelines + main steps)
        namespace = source_names | cte_names
        self._check_join_alias_uniqueness(namespace)

        return self

    def _check_join_alias_uniqueness(self, namespace: set[str]) -> None:
        """Check that join aliases are unique and do not collide with the source/CTE namespace."""
        seen_aliases: set[str] = set()

        step_containers: list[list[Any]] = [list(self.steps)]
        if self.with_ is not None:
            for sub in self.with_.values():
                step_containers.append(list(sub.steps))

        for steps in step_containers:
            for step in steps:
                if isinstance(step, JoinStep) and step.join.alias is not None:
                    alias = step.join.alias
                    if alias in namespace:
                        raise rule_error(
                            "C442", f"join alias '{alias}' collides with a source or CTE name"
                        )
                    if alias in seen_aliases:
                        raise rule_error(
                            "C442", f"join alias '{alias}' is used more than once across the thread"
                        )
                    seen_aliases.add(alias)
