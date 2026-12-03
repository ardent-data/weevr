"""The run telemetry tree — one typed record of an execute run.

A run's telemetry is a :class:`RunTelemetry` whose ``root`` is the node of the
config that ran: a :class:`LoomNode`, :class:`WeaveNode` or
:class:`ThreadNode`, told apart by ``kind``. Each node carries its execution
span, its typed results and its children keyed by name, so the tree
serializes to JSON, reads back in weevr-core without the engine, and flattens
to OTel-shaped spans with :meth:`RunTelemetry.to_spans`.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import Field

from weevr.model.base import FrozenBase
from weevr.telemetry.payloads import HookResult, LookupResult
from weevr.telemetry.results import (
    AssertionResult,
    ColumnSetResult,
    ExportResult,
    ValidationResult,
)
from weevr.telemetry.span import ExecutionSpan, InstrumentationScope, Resource


class _Node(FrozenBase):
    """Fields and behavior every tree node shares.

    Attributes:
        span: The execution span of this node.
        child_spans: Spans recorded under this node that are not another
            node's span — hook, lookup, CTE and column-set spans.
    """

    span: ExecutionSpan
    child_spans: list[ExecutionSpan] = []

    @property
    def duration_ms(self) -> float | None:
        """The span's duration in milliseconds; None while the span is open."""
        return self.span.duration_ms

    def _children(self) -> list[_Node]:
        """Child nodes in insertion order; none for a leaf."""
        return []

    def to_spans(self) -> list[ExecutionSpan]:
        """Flatten this subtree into spans in tree order.

        Returns:
            This node's span, then its child spans, then each child node's
            spans in insertion order.
        """
        spans = [self.span, *self.child_spans]
        for child in self._children():
            spans.extend(child.to_spans())
        return spans


class ThreadNode(_Node):
    """Telemetry of one thread execution.

    Attributes:
        kind: Node discriminator, always ``"thread"``.
        validation_results: Results of pre-write validation rules.
        assertion_results: Results of post-write assertions.
        rows_read: Total rows read from sources.
        rows_written: Rows written to the target, or ``None`` when a
            successful write's count could not be attributed (unknown).
        rows_quarantined: Source rows sent to quarantine: rows that failed at
            least one error-severity rule, each counted once. The quarantine
            table holds one row per failed rule, so it can hold more.
        rows_after_transforms: Row count after transforms, before validation.
        load_mode: Load mode used (full, incremental_watermark, etc.).
        watermark_column: Watermark column name, if applicable.
        watermark_previous_value: Prior HWM value before this run.
        watermark_new_value: New HWM value captured during this run.
        watermark_persisted: Whether watermark state was successfully persisted.
        watermark_first_run: Whether this was the first run (no prior state).
        cdc_inserts: Target rows the CDC merge inserted.
        cdc_updates: Target rows the CDC merge updated.
        cdc_deletes: Target rows the CDC merge deleted or soft-deleted.
        resolved_params: Runtime parameter values that drove this execution.
            Populated on the outermost node only (thread-level runs).
        audit_columns_applied: Names of audit columns injected into the output
            DataFrame for this thread.
        export_results: Per-export write results, one per export configured
            on the thread.
        warp_name: The warp enforced on the target, if any.
        warp_source: ``"explicit"`` when the target names its warp,
            ``"auto"`` when one was discovered; ``None`` without a warp.
        warp_enforcement: Warp enforcement mode applied.
        drift_detected: Whether schema drift was detected against the target.
        drift_columns: Columns present in the output but not the target.
        drift_missing_columns: Columns present in the target but not the output.
        drift_mode: Configured schema drift handling mode.
        drift_action_taken: What the engine did about the drift.
        step_stats: Per-step pipeline statistics harvested after the write,
            keyed ``<scope>.<step>.<name>``. Engine-internal — the key set
            and value shapes are unstable and may change without notice.
    """

    kind: Literal["thread"] = "thread"
    validation_results: list[ValidationResult] = []
    assertion_results: list[AssertionResult] = []
    rows_read: int = 0
    rows_written: int | None = 0
    rows_quarantined: int = 0
    rows_after_transforms: int = 0
    load_mode: str | None = None
    watermark_column: str | None = None
    watermark_previous_value: str | None = None
    watermark_new_value: str | None = None
    watermark_persisted: bool = False
    watermark_first_run: bool = False
    cdc_inserts: int | None = None
    cdc_updates: int | None = None
    cdc_deletes: int | None = None
    resolved_params: dict[str, Any] | None = None
    audit_columns_applied: list[str] = []
    export_results: list[ExportResult] = []
    warp_name: str | None = None
    warp_source: str | None = None
    warp_enforcement: str | None = None
    drift_detected: bool = False
    drift_columns: list[str] = []
    drift_missing_columns: list[str] = []
    drift_mode: str | None = None
    drift_action_taken: str | None = None
    step_stats: dict[str, dict[str, Any]] | None = None


class WeaveNode(_Node):
    """Telemetry of one weave execution.

    Attributes:
        kind: Node discriminator, always ``"weave"``.
        threads: Per-thread nodes keyed by thread name.
        hook_results: Results from pre/post hook step execution.
        lookup_results: Results from lookup materialization.
        column_set_results: Results from column set resolution.
        variables: Final variable values at end of weave execution.
        resolved_params: Runtime parameter values that drove this execution.
            Populated on the outermost node only (weave-level runs).
    """

    kind: Literal["weave"] = "weave"
    threads: dict[str, ThreadNode] = {}
    hook_results: list[HookResult] = []
    lookup_results: list[LookupResult] = []
    column_set_results: list[ColumnSetResult] = []
    variables: dict[str, Any] = {}
    resolved_params: dict[str, Any] | None = None

    def _children(self) -> list[_Node]:
        """Thread nodes in insertion order."""
        return list(self.threads.values())


class LoomNode(_Node):
    """Telemetry of one loom execution.

    Attributes:
        kind: Node discriminator, always ``"loom"``.
        weaves: Per-weave nodes keyed by weave name.
        resolved_params: Runtime parameter values that drove this execution.
            Populated on the outermost node only (loom-level runs).
    """

    kind: Literal["loom"] = "loom"
    weaves: dict[str, WeaveNode] = {}
    resolved_params: dict[str, Any] | None = None

    def _children(self) -> list[_Node]:
        """Weave nodes in insertion order."""
        return list(self.weaves.values())


TelemetryNode = Annotated[LoomNode | WeaveNode | ThreadNode, Field(discriminator="kind")]
"""Any tree node, discriminated by its ``kind``."""


class RunTelemetry(FrozenBase):
    """The telemetry of one execute run.

    Attributes:
        trace_id: 32-character hex id of the run's trace; every span in the
            tree belongs to it.
        root: The node of the config that ran — a loom, weave or thread.
        source_kind: The kind of source the project was loaded from
            (``"local"``, ``"remote"`` or ``"in_memory"``); ``None`` when
            not recorded.
        correlation_id: The id the caller passed to ``Context.run`` to join
            this run to the one that started it; ``None`` when none was given.
        resource: The OTel Resource of the run. Reserved: no attributes are
            populated yet.
        scope: The OTel InstrumentationScope — ``weevr`` and the engine
            version; ``None`` when the run was not built by the engine.
    """

    trace_id: str
    root: TelemetryNode
    source_kind: str | None = None
    correlation_id: str | None = None
    resource: Resource = Resource()
    scope: InstrumentationScope | None = None

    def to_spans(self) -> list[ExecutionSpan]:
        """Flatten the whole tree into spans in tree order (see :meth:`_Node.to_spans`)."""
        return self.root.to_spans()
