"""The run telemetry tree — one typed record of an execute run.

A run's telemetry is a :class:`RunTelemetry` whose ``root`` is the node of the
config that ran: a :class:`LoomNode`, :class:`WeaveNode` or
:class:`ThreadNode`, told apart by ``kind``. Each node carries its execution
span, its typed results and its children keyed by name, so the tree
serializes to JSON, reads back in weevr-core without the engine, and flattens
to OTel-shaped spans with :meth:`RunTelemetry.to_spans`.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Any, Literal

from pydantic import Field, PlainSerializer, PlainValidator, WithJsonSchema

from weevr.config.param_provenance import ParamProvenance, ParamSource, ParamTier
from weevr.diagnostics.record import Diagnostic
from weevr.model.base import FrozenBase
from weevr.model.drift import DriftOutcome
from weevr.telemetry.environment import RunEnvironment
from weevr.telemetry.measurement import InstrumentKind, Measurement
from weevr.telemetry.payloads import HookResult, LookupResult
from weevr.telemetry.results import (
    AssertionResult,
    ColumnSetResult,
    ExportResult,
    ValidationResult,
)
from weevr.telemetry.span import ExecutionSpan, InstrumentationScope, Resource


def _load_diagnostic(value: Any) -> Diagnostic:
    """Accept a Diagnostic, or the dict :meth:`Diagnostic.to_dict` wrote.

    Raises:
        ValueError: If ``value`` is neither.
    """
    if isinstance(value, Diagnostic):
        return value
    if isinstance(value, Mapping):
        return Diagnostic.from_dict(value)
    raise ValueError(f"expected a Diagnostic or its dict form, got {type(value).__name__}")


def _dump_diagnostic(value: Diagnostic) -> dict[str, Any]:
    """Serialize a Diagnostic to its JSON-ready dict."""
    return value.to_dict()


type NodeDiagnostic = Annotated[
    Diagnostic,
    PlainValidator(_load_diagnostic),
    PlainSerializer(_dump_diagnostic),
    WithJsonSchema({"type": "object"}),
]
"""A :class:`~weevr.diagnostics.Diagnostic` held on a tree node; JSON round-trips via its dict."""


_LABEL_FIELDS = (
    "name",
    "output_column",
    "fields",
    "column",
    "source",
    "sources",
    "pivot_column",
    "keys",
    "columns",
    "functions",
    "measures",
    "group_by",
    "column_set",
    "expr",
)
"""Params fields a step's label is read from, first non-empty wins."""

_LABEL_MAX = 80


def _label_text(value: Any) -> str:
    """Render one params value as label text: strings as-is, collections by their names."""
    if isinstance(value, str):
        return value
    if isinstance(value, Mapping):
        return ", ".join(str(key) for key in value)
    if isinstance(value, list):
        names = (
            item
            if isinstance(item, str)
            else item.get("name")
            if isinstance(item, Mapping)
            else None
            for item in value
        )
        return ", ".join(name for name in names if isinstance(name, str) and name)
    return ""


def _step_label(step_type: str, settings: Mapping[str, Any]) -> str:
    """A short human label for a step, read from its resolved settings.

    A batch resolve is labelled by its item names. Otherwise the first
    non-empty field of :data:`_LABEL_FIELDS` wins; with none, the step type.
    Labels longer than 80 characters end in an ellipsis.
    """
    text = ""
    batch = settings.get("batch")
    if isinstance(batch, list) and batch:
        text = ", ".join(str(item.get("name", "")) for item in batch if isinstance(item, Mapping))
    text = text or next(
        (found for name in _LABEL_FIELDS if (found := _label_text(settings.get(name)))), ""
    )
    text = text or step_type
    if len(text) > _LABEL_MAX:
        text = text[: _LABEL_MAX - 1] + "\u2026"
    return text


class StepRecord(FrozenBase):
    """One pipeline step of a thread: what was planned and what flowed through it.

    Steps are lazy, so a step has no span and no timing. Its row counts are
    collected only when per-step counting is on (``telemetry.step_rows``, or
    a verbose or debug level); they then come from Spark observed metrics
    fulfilled by the thread's write, at no extra Spark job.

    ``index``, ``type``, ``label``, ``scope``, ``rows_in`` and ``rows_out``
    are the stable core. ``extras`` is experimental: its keys and value
    shapes may change in a minor release.

    Attributes:
        index: Zero-based position of the step in its pipeline, the same base
            as ``Diagnostic.step_index``.
        type: Step type key as written in config (``filter``, ``case_when``).
        label: Short human label read from the settings (a resolve's name,
            a derive's columns, a filter's expression), capped at 80
            characters.
        scope: The pipeline the step belongs to: ``"main"`` for the thread's
            ``steps``, the CTE name for a ``with:`` sub-pipeline.
        settings: The step's resolved settings as JSON-safe values
            (``model_dump(mode="json", by_alias=True, exclude_none=True)`` of
            its params). Config-derived and unbounded: never a span
            attribute.
        rows_in: Rows that entered the step; ``None`` when per-step counting
            is off or the count could not be read.
        rows_out: Rows that left the step; ``None`` when per-step counting
            is off or the count could not be read.
        extras: Step-specific statistics (resolve match counts, map unmapped
            counts), keyed by the stat's name. Experimental.
    """

    index: int
    type: str
    label: str
    scope: str = "main"
    settings: dict[str, Any] = {}
    rows_in: int | None = None
    rows_out: int | None = None
    extras: dict[str, dict[str, Any]] = {}

    @classmethod
    def planned(cls, index: int, step: Any, scope: str = "main") -> StepRecord:
        """Build the planned record of a pipeline step, without row counts.

        Args:
            index: Zero-based position of the step in its pipeline.
            step: A pipeline step model (``FilterStep``, ``DeriveStep``, ...),
                whose single field is named by its step type.
            scope: ``"main"`` or the CTE name.

        Returns:
            The record with type, label and resolved settings filled in.
        """
        step_type = next(iter(type(step).model_fields))
        params = getattr(step, step_type)
        settings = params.model_dump(mode="json", by_alias=True, exclude_none=True)
        return cls(
            index=index,
            type=step_type,
            label=_step_label(step_type, settings),
            scope=scope,
            settings=settings,
        )


class ParamOrigin(FrozenBase):
    """Where the run root's value for one param came from. Holds no value.

    Read from the load's param provenance
    (:class:`weevr.config.param_provenance.ParamProvenance`): names, tiers
    and locations only.

    Attributes:
        source: Where the value came from: ``runtime``, ``pin``,
            ``inherited``, ``default`` or ``fallback``.
        tier: The kind of config whose declaration won (``project``,
            ``loom``, ``weave`` or ``thread``); ``None`` when no config
            declares the name or the tier is unknown.
        file: The declaring file; ``None`` when undeclared or unknown.
        pointer: The JSON pointer of the declaration in ``file``; ``None``
            when undeclared.
        pin_entry: The entry that pinned the value, when it traces to a
            pin; else ``None``.
        pin_file: The file holding that entry; ``None`` without a pin or
            when unknown.
        pin_pointer: The JSON pointer of the pin in ``pin_file``; ``None``
            without a pin.
    """

    source: ParamSource
    tier: ParamTier | None = None
    file: str | None = None
    pointer: str | None = None
    pin_entry: str | None = None
    pin_file: str | None = None
    pin_pointer: str | None = None

    @classmethod
    def of(cls, record: ParamProvenance) -> ParamOrigin:
        """Copy a load-time param provenance record into its telemetry form.

        Args:
            record: The param's provenance at the run root.

        Returns:
            The origin, with the declaration and pin flattened.
        """
        spec, pin = record.spec, record.pin
        return cls(
            source=record.source,
            tier=spec.tier if spec else None,
            file=spec.file if spec else None,
            pointer=spec.pointer if spec else None,
            pin_entry=pin.entry if pin else None,
            pin_file=pin.file if pin else None,
            pin_pointer=pin.pointer if pin else None,
        )


class _Node(FrozenBase):
    """Fields and behavior every tree node shares.

    Attributes:
        span: The execution span of this node.
        child_spans: Spans recorded under this node that are not another
            node's span — hook, lookup, CTE and column-set spans.
        diagnostics: Coded problems raised while this node ran, such as an
            observation read that timed out (E113) on a thread or the error
            that failed it (E103).
        measurements: Metric values recorded for this node (row counts,
            node, action and lookup durations); empty when none were
            recorded. :func:`node_measurements` derives them from the node.
    """

    span: ExecutionSpan
    child_spans: list[ExecutionSpan] = []
    diagnostics: list[NodeDiagnostic] = []
    measurements: list[Measurement] = []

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

    def all_diagnostics(self) -> list[Diagnostic]:
        """Every diagnostic in this subtree, depth-first.

        Returns:
            This node's diagnostics, then each child node's in insertion order.
        """
        found = list(self.diagnostics)
        for child in self._children():
            found.extend(child.all_diagnostics())
        return found


class ThreadNode(_Node):
    """Telemetry of one thread execution.

    Attributes:
        kind: Node discriminator, always ``"thread"``.
        validation_results: Results of pre-write validation rules.
        assertion_results: Results of post-write assertions.
        hook_results: Results of the thread's own pre- and post-steps, in
            execution order; a failed thread's include the step that
            stopped it.
        rows_read: Total rows read from sources.
        rows_written: Rows written to the target, or ``None`` when a
            successful write's count could not be attributed (unknown). A
            merge writes the rows it inserts, updates and deletes; a
            dimension reports its input rows.
        rows_unchanged: Matched rows a merge left as they were, or ``None``
            when unknown: for other writes, change feeds, dimensions, a merge
            that ignores matched or new rows, and one that made no commit.
        rows_quarantined: Source rows kept in the Run Store because a rule
            rejected them or a value didn't fit its column's type, each
            counted once: the sum of ``rows`` over the lines this run of the
            thread added to the ``quarantine`` table. 0 for a thread that
            failed, though lines it added before that stay.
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
        param_provenance: By param name, where the run root's value came
            from (names and locations, never values). Set on the outermost
            node of a run started through ``Context.run``; ``None``
            otherwise.
        audit_columns_applied: Names of audit columns injected into the output
            DataFrame for this thread.
        export_results: Per-export write results, one per export configured
            on the thread.
        warp_name: The warp enforced on the target, if any.
        warp_source: ``"explicit"`` when the target names its warp,
            ``"auto"`` when one was discovered; ``None`` without a warp.
        warp_enforcement: The target's ``on_warp_violation`` action, when a warp applied.
        drift_detected: Whether schema drift was detected against the target.
        drift_columns: Columns present in the output but not the target.
        drift_missing_columns: Columns present in the target but not the output.
        drift: Each kind of drift met, with the setting in force, what was
            done, and the rows concerned; empty without drift.
        variant_columns: Output columns that are VARIANT or hold one. In
            Fabric, Direct Lake can't load a table with one.
        variant_allowed: The target's ``allow_variant``; ``None`` without
            such columns.
        key_strategies: Each generated key column (surrogate and additional
            keys) mapped to its derivation strategy (a hash algorithm,
            ``concat``, ``copy`` or ``none``); ``None`` when the thread
            generates no key columns.
        hash_encoding: The ``hash_encoding`` its key and change-detection
            hashes used; ``None`` when the thread computes no hash.
        steps: The thread's pipeline steps in plan order — ``with:`` CTE
            steps first, then the main pipeline; row counts only when
            per-step counting is on.
        status: Outcome of the thread: ``"success"`` or ``"failure"``
            (a skipped thread has no node; its weave lists it in
            ``threads_skipped``). ``None`` for a node built outside the
            engine.
        error: The error text of a failed thread (the coded error is in
            ``diagnostics``); ``None`` otherwise.
        write_mode: The write mode used (``overwrite``, ``append``,
            ``merge``); ``None`` when the thread did not write.
        target_path: Physical path of the table written; ``None`` when the
            thread did not write.
        output_schema: Column names and Spark type strings of the output,
            captured before the write; ``None`` when not captured.

    A thread's connections and the other registry entries it sees carry
    their declaring tier as ``weevr.registry.<block>.<name>.tier``
    attributes on its span (``weevr.registry.connections.<name>.tier`` for
    a connection), set when the run's tree is assembled by ``Context.run``.
    """

    kind: Literal["thread"] = "thread"
    validation_results: list[ValidationResult] = []
    assertion_results: list[AssertionResult] = []
    hook_results: list[HookResult] = []
    rows_read: int = 0
    rows_written: int | None = 0
    rows_unchanged: int | None = None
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
    param_provenance: dict[str, ParamOrigin] | None = None
    audit_columns_applied: list[str] = []
    export_results: list[ExportResult] = []
    warp_name: str | None = None
    warp_source: str | None = None
    warp_enforcement: str | None = None
    drift_detected: bool = False
    drift_columns: list[str] = []
    drift_missing_columns: list[str] = []
    drift: list[DriftOutcome] = []
    variant_columns: list[str] = []
    variant_allowed: bool | None = None
    key_strategies: dict[str, str] | None = None
    hash_encoding: str | None = None
    steps: list[StepRecord] = []
    status: Literal["success", "failure"] | None = None
    error: str | None = None
    write_mode: str | None = None
    target_path: str | None = None
    output_schema: list[tuple[str, str]] | None = None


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
        param_provenance: By param name, where the run root's value came
            from; see :attr:`ThreadNode.param_provenance`.
        status: Outcome of the weave: ``"success"``, ``"failure"`` or
            ``"partial"`` (a weave skipped by its condition has no node; its
            loom lists it in ``weaves_skipped``). ``None`` for a node built
            outside the engine.
        threads_skipped: Names of the threads that did not run — skipped by
            their condition or after an upstream failure — in skip order.
            They have no node.
        skip_reasons: By thread name, the condition expression that skipped
            the thread; threads skipped after a failure are not listed.
    """

    kind: Literal["weave"] = "weave"
    threads: dict[str, ThreadNode] = {}
    hook_results: list[HookResult] = []
    lookup_results: list[LookupResult] = []
    column_set_results: list[ColumnSetResult] = []
    variables: dict[str, Any] = {}
    resolved_params: dict[str, Any] | None = None
    param_provenance: dict[str, ParamOrigin] | None = None
    status: Literal["success", "failure", "partial"] | None = None
    threads_skipped: list[str] = []
    skip_reasons: dict[str, str] = {}

    def _children(self) -> list[_Node]:
        """Thread nodes in insertion order."""
        return list(self.threads.values())


class LoomNode(_Node):
    """Telemetry of one loom execution.

    Attributes:
        kind: Node discriminator, always ``"loom"``.
        weaves: Per-weave nodes keyed by weave name.
        hook_results: Results of the loom's own pre- and post-steps, in
            execution order.
        resolved_params: Runtime parameter values that drove this execution.
            Populated on the outermost node only (loom-level runs).
        param_provenance: By param name, where the run root's value came
            from; see :attr:`ThreadNode.param_provenance`.
        status: Outcome of the loom: ``"success"``, ``"failure"`` or
            ``"partial"``; ``None`` for a node built outside the engine.
        weaves_skipped: Names of the weaves their condition skipped, in
            loom order. They have no node.
        skip_reasons: By weave name, the condition expression that skipped
            the weave.
    """

    kind: Literal["loom"] = "loom"
    weaves: dict[str, WeaveNode] = {}
    hook_results: list[HookResult] = []
    resolved_params: dict[str, Any] | None = None
    param_provenance: dict[str, ParamOrigin] | None = None
    status: Literal["success", "failure", "partial"] | None = None
    weaves_skipped: list[str] = []
    skip_reasons: dict[str, str] = {}

    def _children(self) -> list[_Node]:
        """Weave nodes in insertion order."""
        return list(self.weaves.values())


def _span_name_parts(span_name: str) -> tuple[str, str]:
    """Split a span name at its first colon: ``read:orders`` -> ``("read", "orders")``.

    A name without a colon (``write``) is its own prefix and its own rest.
    """
    prefix, sep, rest = span_name.partition(":")
    return prefix, rest if sep else span_name


def _duration(name: str, value: float, labels: dict[str, str]) -> Measurement:
    """A millisecond histogram measurement."""
    return Measurement(
        name=name, value=value, unit="ms", kind=InstrumentKind.HISTOGRAM, labels=dict(labels)
    )


def _rows(name: str, value: int, labels: dict[str, str]) -> Measurement:
    """A row-count counter measurement."""
    return Measurement(
        name=name, value=value, unit="{row}", kind=InstrumentKind.COUNTER, labels=dict(labels)
    )


def action_measurements(node_kind: str, node_name: str, span: ExecutionSpan) -> list[Measurement]:
    """The measurements of one action span of a node: its duration, once finished.

    Args:
        node_kind: Kind of the node the action ran under.
        node_name: Config name of that node.
        span: The action's span (``read:orders``, ``write``, ...).

    Returns:
        One ``weevr.action.duration`` histogram measurement labelled with
        the node and the action; empty while the span is open.
    """
    if span.duration_ms is None:
        return []
    kind, _ = _span_name_parts(span.name)
    labels = {
        "weevr.node.kind": node_kind,
        "weevr.node.name": node_name,
        "weevr.action.kind": kind,
        "weevr.action.name": span.name,
    }
    return [_duration("weevr.action.duration", span.duration_ms, labels)]


def node_measurements(node: LoomNode | WeaveNode | ThreadNode) -> list[Measurement]:
    """Derive a node's measurements from the fields it already carries.

    Covers this node only, not its children: the node's duration, each
    finished action span's duration (``weevr.action.duration``, one per
    child span), a thread's rows read, written and quarantined, and a
    weave's lookup materialize times. Open spans and an unknown
    ``rows_written`` produce no measurement.

    Args:
        node: A loom, weave or thread node.

    Returns:
        The measurements, node duration first, then rows, lookups and
        actions in span order.
    """
    labels = {"weevr.node.kind": node.kind, "weevr.node.name": _span_name_parts(node.span.name)[1]}
    found: list[Measurement] = []
    if node.span.duration_ms is not None:
        found.append(_duration("weevr.node.duration", node.span.duration_ms, labels))
    if isinstance(node, ThreadNode):
        found.append(_rows("weevr.rows.read", node.rows_read, labels))
        if node.rows_written is not None:
            found.append(_rows("weevr.rows.written", node.rows_written, labels))
        found.append(_rows("weevr.rows.quarantined", node.rows_quarantined, labels))
    if isinstance(node, WeaveNode):
        for lookup in node.lookup_results:
            if lookup.materialized:
                found.append(
                    _duration(
                        "weevr.lookup.materialize.duration",
                        lookup.duration_ms,
                        {
                            **labels,
                            "weevr.lookup.name": lookup.name,
                            "weevr.lookup.strategy": lookup.strategy,
                        },
                    )
                )
    for span in node.child_spans:
        found.extend(action_measurements(node.kind, labels["weevr.node.name"], span))
    return found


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
        resource: The OTel Resource of the run: the project, the engine
            and config versions and the bounded facts of ``environment``
            (:meth:`RunEnvironment.bounded_attributes`).
        scope: The OTel InstrumentationScope — ``weevr`` and the engine
            version; ``None`` when the run was not built by the engine.
        diagnostics: Run-level diagnostics that belong to no single node,
            such as a thread filter that matched nothing in one of a loom's
            weaves (E115).
        environment: Where the run ran, on what and as whom; ``None`` when
            the run was not built by the engine. Experimental.
    """

    trace_id: str
    root: TelemetryNode
    source_kind: str | None = None
    correlation_id: str | None = None
    resource: Resource = Resource()
    scope: InstrumentationScope | None = None
    diagnostics: list[NodeDiagnostic] = []
    environment: RunEnvironment | None = Field(
        default=None, json_schema_extra={"x-weevr-stability": "experimental"}
    )

    def to_spans(self) -> list[ExecutionSpan]:
        """Flatten the whole tree into spans in tree order (see :meth:`_Node.to_spans`)."""
        return self.root.to_spans()

    def all_diagnostics(self) -> list[Diagnostic]:
        """Every diagnostic of the run: run-level ones, then the tree's depth-first."""
        return [*self.diagnostics, *self.root.all_diagnostics()]
