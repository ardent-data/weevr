"""Thread executor — orchestrates the full read → transform → write pipeline."""

from __future__ import annotations

import logging
import re
import uuid
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import Observation, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, FloatType, StructType, TimestampNTZType

from weevr.config.audit_templates import AuditContext
from weevr.config.connection_registry import ConnectionRegistry
from weevr.config.document import ScopeRegistries
from weevr.config.paths import resolve_fuse_path
from weevr.delta import read_delta
from weevr.diagnostics import Diagnostic, diagnostic
from weevr.engine.cache_manager import CacheManager
from weevr.engine.column_sets import materialize_column_sets
from weevr.engine.hooks import run_hook_steps, snapshot_row_counts
from weevr.engine.lookups import (
    UniqueKeyMemo,
    build_lookup_meta,
    cleanup_lookups,
    materialize_lookups,
    resolve_lookup_frames,
)
from weevr.engine.result import ThreadResult
from weevr.engine.target_identity import resolve_target_identity
from weevr.engine.variables import VariableContext
from weevr.errors import failure_reason
from weevr.errors.exceptions import (
    ConfigLocationError,
    DataValidationError,
    ExecutionError,
    ExportError,
    SchemaDriftError,
    StateError,
    WarpEnforcementError,
)
from weevr.model.audit import AuditEntry
from weevr.model.column_set import ColumnSet
from weevr.model.drift import DriftOutcome
from weevr.model.load import CdcConfig, LoadConfig
from weevr.model.lookup import Lookup
from weevr.model.seed import SeedConfig
from weevr.model.thread import Thread
from weevr.model.warp import DriftReport, WarpColumn, WarpConfig
from weevr.model.write import WriteConfig
from weevr.operations.assertions import evaluate_assertions
from weevr.operations.audit import build_sources_json, inject_audit_columns
from weevr.operations.batch_keys import require_merge_keys
from weevr.operations.dimension import (
    DimensionMergeBuilder,
    add_previous_columns,
    execute_dimension_merge,
)
from weevr.operations.drift import (
    DriftBaseline,
    Widening,
    conform_types,
    folded,
    generated_type_error,
    handle_drift,
    missing_table_error,
    new_columns,
    plan_widening,
    record_added_columns,
    record_widening,
    retyped_columns,
    silently_widened,
    stuck_columns,
    widening_failed,
)
from weevr.operations.exports import resolve_exports, write_export
from weevr.operations.fact import (
    check_fact_sentinels,
    sentinel_check_failed,
    validate_fact_schema,
)
from weevr.operations.hashing import StoredHash, compute_dimension_keys, compute_keys
from weevr.operations.key_types import (
    KeyInput,
    KeyInputs,
    copies_value,
    generated_columns,
    generated_keys,
    judged_copies,
    key_inputs,
    settle_copies,
    source_column,
    with_key_inputs,
)
from weevr.operations.merge_update import ColumnRoles, check_merge, rule_for
from weevr.operations.naming import normalize_columns
from weevr.operations.pipeline import LookupMeta, ObservationRegistry, run_pipeline
from weevr.operations.pipeline._observations import (
    ObservationReader,
    read_observation,
    timeout_diagnostic,
)
from weevr.operations.pipeline.value_mapping import unmapped_value_warnings
from weevr.operations.quarantine import (
    QuarantineStore,
    Rejects,
    save_rejects,
)
from weevr.operations.readers import (
    apply_source_dedup,
    compute_generic_cdc_hwm,
    read_cdc_source,
    read_source,
    read_source_incremental,
)
from weevr.operations.safe_cast import CastChecks
from weevr.operations.seeding import build_system_member_rows, execute_seeds
from weevr.operations.stored_keys import check_stored_keys
from weevr.operations.table_storage import TableLayout, check_storage, widen_column
from weevr.operations.target_handle import CommitStamp, TargetHandle
from weevr.operations.validation import validate_dataframe
from weevr.operations.value_fit import (
    loadable_rows,
    null_unfit_values,
    quarantined,
    reject_unfit_rows,
)
from weevr.operations.variant_guard import (
    variant_columns,
    variant_in_target,
    variant_upgrade_blocked,
)
from weevr.operations.warp import (
    append_warp_only_columns,
    auto_generate_warp,
    check_warp_defaults,
    enforce_warp,
    pre_initialize_table,
    warp_table_schema,
)
from weevr.operations.write_scope import OwnedRows, owned_rows_of, require_rows_inside
from weevr.operations.writers import (
    CDC_MARKS,
    MergeCounts,
    apply_target_mapping,
    check_cdc_operations,
    execute_cdc_merge,
    existing_target_schema,
    narrow_to_target,
    require_cdc_keys,
    resolve_cdc_columns,
    seed_cdc_target,
    write_target,
)
from weevr.state import WatermarkState, WatermarkStore, resolve_store
from weevr.telemetry.checks import CheckResult
from weevr.telemetry.collector import SpanBuilder, SpanCollector, action_span
from weevr.telemetry.context import (
    Attribution,
    current_attribution,
    restores_attribution,
    set_attribution,
)
from weevr.telemetry.payloads import HookResult
from weevr.telemetry.quarantine import QuarantineReason
from weevr.telemetry.results import ExportResult, ValidationResult
from weevr.telemetry.span import (
    ExecutionSpan,
    SpanLink,
    SpanStatus,
    generate_span_id,
    generate_trace_id,
)
from weevr.telemetry.tree import StepRecord, ThreadNode, node_measurements

logger = logging.getLogger(__name__)


@dataclass
class _ThreadCleanup:
    """Resources a thread run must release, registered the moment they exist.

    Phase helpers record what they create here, so a helper that fails after
    persisting a frame still has it released by ``execute_thread``'s
    ``finally``.
    """

    thread_lookups: dict[str, Any] = field(default_factory=dict)
    cdc_window: Any = None
    working_frame: Any = None
    quarantine_frame: Any = None
    drift_frame: Any = None

    def release(self) -> None:
        """Release thread-level lookups, then every persisted frame.

        Lookup cleanup is not suppressed; each frame release suppresses its
        own failure, logged at debug with its traceback.
        """
        if self.thread_lookups:
            cleanup_lookups(self.thread_lookups)
        for frame in (
            self.cdc_window,
            self.working_frame,
            self.quarantine_frame,
            self.drift_frame,
        ):
            if frame is not None:
                try:
                    frame.unpersist()
                except Exception:
                    # Best-effort: a frame left cached costs memory, never correctness.
                    logger.debug("Unpersisting a thread frame failed", exc_info=True)


@dataclass(frozen=True)
class RunObservation:
    """How a thread's run is observed: what it measures and how it links and reads.

    Attributes:
        step_rows: Count the rows in and out of every pipeline step into
            ``ThreadNode.steps``. Off by default: each count adds a
            ``CollectMetrics`` node to the plan. The run sets it from
            its config's ``telemetry.step_rows`` (or a verbose or debug level).
        reader: The run's observation reader. The thread reads through its
            own ``scope()`` of it, so a timed-out read parks at most one
            worker per run and the thread's E113 names only its own reads.
            ``None`` gives the thread a reader of its own.
        links: Links the thread span carries to the spans it depends on or
            read — upstream threads and lookup materializations. Ignored
            without a collector.
    """

    step_rows: bool = False
    reader: ObservationReader | None = None
    links: tuple[SpanLink, ...] = ()


@dataclass
class _ThreadResources:
    """Weave-level resources merged with the thread's own (thread wins)."""

    cached_lookups: dict[str, Any] | None
    weave_lookups: dict[str, Lookup] | None
    column_sets: dict[str, dict[str, str]] | None
    column_set_defs: dict[str, ColumnSet] | None
    lookup_meta: dict[str, LookupMeta] | None


@restores_attribution
def execute_thread(
    spark: SparkSession,
    thread: Thread,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
    cached_lookups: dict[str, Any] | None = None,
    weave_lookups: dict[str, Lookup] | None = None,
    resolved_params: dict[str, Any] | None = None,
    loom_name: str = "",
    weave_name: str = "",
    column_sets: dict[str, dict[str, str]] | None = None,
    column_set_defs: dict[str, ColumnSet] | None = None,
    unresolved_column_sets: Mapping[str, ColumnSet] | None = None,
    registry: ConnectionRegistry | None = None,
    lookup_meta: dict[str, LookupMeta] | None = None,
    capture_samples: bool = False,
    cache_registry: CacheManager | None = None,
    uk_memo: UniqueKeyMemo | None = None,
    scope: ScopeRegistries | None = None,
    observation: RunObservation | None = None,
    attribution: Attribution | None = None,
    quarantine_store: QuarantineStore | None = None,
) -> ThreadResult:
    """Execute a single thread from sources through transforms to a Delta target.

    Spans: with a ``collector``, the thread span gets a child span at each
    place Spark executes work — ``read:<alias>`` per source read,
    ``lookup:materialize:<name>``, ``column_set:resolve:<name>``,
    ``cte:<name>``, ``hook:<phase>:...``, ``validation``, ``write``,
    ``check:fact_sentinel``, ``check:auto_warp``, ``watermark:persist``,
    ``assert``, ``export:<name>`` and ``snapshot:row_count_delta``. Pipeline
    steps get none: they are lazy, so their work runs inside the action that
    consumes the frame (usually ``write``).

    Records: when the collector carries the run's sink dispatcher, the
    thread reports its ``node_started`` when its span opens, its planned
    steps once the plan is built, and its node when it is built; the
    collector reports the action spans.

    Job description: while the thread runs, the calling Python thread's
    ``spark.job.description`` local property reads
    ``weevr <loom>/<weave>/<thread>`` (an empty segment for a run outside a
    loom or weave, e.g. ``weevr //orders``), so Spark jobs show the thread
    that started them. The previous value is restored afterwards.

    Attribution: the thread's run, loom, weave and node path
    (:mod:`weevr.telemetry.context`) is set when its span opens, so every
    weevr log record of the thread says where it came from, and is reset
    when the thread returns or raises: a pool worker reused for the next
    thread starts empty.

    Execution order:
    1. Initialize thread-level resources (variables, lookups, column_sets).
    2. Run thread-level pre_steps.
    3. Resolve the target write path and Warp (pre-initializing the table
       when ``warp_init`` is set), and load prior watermark state.
    4. Resolve lookup-based sources and read all remaining declared sources.
       - For ``incremental_watermark``: apply the prior HWM filter, capture new HWM.
       - For ``cdc``: read via CDF or generic CDC source.
    5. Set the primary (first) source as the working DataFrame.
    6. Run pipeline steps against the working DataFrame.
    7. Run validation rules (if configured) — quarantine or abort on failures.
    8. Apply naming normalization (if configured).
    9. Compute business keys and hashes if configured.
    10. Apply target column mapping.
    11. Inject audit columns (if configured; bypasses mapping mode).
    12. Seed and write to the Delta target.
        - For dimensions: dimension merge; for ``cdc``: CDC merge routing.
    13. Run the fact sentinel advisory and auto warp generation.
    14. Persist watermark state (if applicable).
    15. Run post-write assertions (if configured).
    16. Write exports (secondary outputs, if configured).
    17. Run thread-level post_steps.
    18. Build telemetry and return ThreadResult.

    Args:
        spark: Active SparkSession.
        thread: Thread configuration to execute.
        collector: Optional span collector for telemetry. When provided,
            a thread span is created and finalized.
        parent_span_id: Optional parent span ID for trace tree linkage.
        cached_lookups: Pre-materialized lookup DataFrames keyed by lookup name.
            Runtime type is ``dict[str, DataFrame]``; ``Any`` avoids coupling
            the signature to PySpark types.
        weave_lookups: The enclosing weave's effective lookup definitions.
            Used only when ``scope`` is not given.
        resolved_params: Runtime parameter values for telemetry capture.
            Stored on the ThreadNode for thread-level runs.
        loom_name: Loom name for audit column context variables.
        weave_name: Weave name for audit column context variables.
            Derived from the prefix of ``thread.qualified_key`` when not
            provided. Falls back to empty string if no dot separator exists.
        column_sets: Pre-resolved column set mappings keyed by name. Passed
            through to ``run_pipeline`` so rename steps can look up their
            resolved dictionaries.
        column_set_defs: The enclosing weave's effective column set models.
            Used only when ``scope`` is not given.
        unresolved_column_sets: Column sets of an enclosing scope that runs
            no span of its own (a standalone thread's project), resolved
            under the thread span before the thread's own. The
            ``column_sets`` mappings win over them, the thread's own over
            both.
        scope: The thread's effective lookups and column sets from the
            resolved config tree (its own over its weave's and loom's). When
            omitted, they are computed from ``thread`` and the weave-level
            ``weave_lookups`` / ``column_set_defs`` by the same rule.
        registry: The thread's connection registry: its effective connections
            and the run's session seed. Sources, lookups, column sets, the
            target, exports and hook steps resolve connections through it.
            ``None`` uses the thread's own connections with no seed.
        lookup_meta: Materialization-time lookup facts inherited from the
            weave/loom scope; thread-level facts merge on top.
        capture_samples: Whether to capture 10-row output/quarantine
            samples for display (effective ``execution.capture_samples``).
            Off by default — sampling re-executes the pipeline lineage.
        cache_registry: Weave-level cache registry; Delta-backed sources
            whose canonical identity matches a registered producer are
            served the post-write snapshot instead of a storage read.
            A miss falls back to a direct read.
        uk_memo: Per-weave validate-exactly-once memo for non-materialized
            ``unique_key`` lookups.
        observation: Per-step counting, the run's observation reader and
            the thread span's links (:class:`RunObservation`); ``None``
            observes with the defaults.
        attribution: The enclosing weave's attribution, handed over by a
            weave that runs the thread on a pool worker (workers do not
            inherit it). ``None`` uses the calling thread's.
        quarantine_store: Where rejected rows are kept: the project's Run
            Store (:class:`~weevr.operations.quarantine.QuarantineStore`).
            Without one, a thread that rejects rows fails with ``E134``; one
            that rejects none doesn't need it.

    Returns:
        :class:`ThreadResult` with status, row count, write mode, target path,
        and optional telemetry.

    Raises:
        ExecutionError: If any step fails, with ``thread_name`` set on the error.
        DataValidationError: If a validation rule with ``on_failure: abort`` fails.
        ExportError: If an export with ``on_failure: abort`` fails.
    """
    registry = registry if registry is not None else ConnectionRegistry(thread.connections)
    observation = observation if observation is not None else RunObservation()
    reader = observation.reader
    dispatch = collector.dispatch if collector is not None else None
    # Generate per-execution run context (shared across audit columns and exports)
    run_timestamp = datetime.now(UTC).isoformat()
    run_id = str(uuid.uuid4())

    span_builder = None
    if collector is not None:
        # For aliased template threads, prefer the effective name (alias)
        # over qualified_key (which retains the raw ref path).
        span_label = thread.name if thread.template_ref else thread.qualified_key or thread.name
        span_builder = collector.start_span(f"thread:{span_label}", parent_span_id=parent_span_id)
        if thread.template_ref:
            span_builder.set_attribute("weevr.thread.template_ref", thread.template_ref)
        for link in observation.links:
            span_builder.add_link(link.span_id, dict(link.attributes))
    parent = attribution if attribution is not None else current_attribution()
    set_attribution(
        (parent or Attribution()).for_node(
            "thread",
            thread.name,
            span_id=span_builder.span_id if span_builder is not None else None,
            trace_id=collector.trace_id if collector is not None else None,
        )
    )
    if dispatch is not None and span_builder is not None:
        dispatch.node_started("thread", thread.name, span_builder.span_id, parent_span_id)

    load_mode = thread.load.mode if thread.load else "full"

    # The load rejects these settings for every config it loads; this guard
    # covers threads built in code and passed here directly, where an
    # incremental slice could otherwise overwrite the whole target.
    if load_mode != "full":
        _reject_invalid_incremental(thread)
    _reject_unused_merge_settings(thread)

    # Action spans go under the thread span; without a collector there is none.
    thread_span_id = span_builder.span_id if span_builder is not None else None

    # --- Thread-level resource lifecycle ---
    thread_variable_ctx = _build_thread_variable_context(thread)
    cleanup = _ThreadCleanup()
    # Pre-step gates that failed without stopping the thread.
    gate_diagnostics: list[Diagnostic] = []
    hook_results: list[HookResult] = []
    previous_description = _set_job_description(
        spark, f"weevr {loom_name}/{weave_name}/{thread.name}"
    )

    try:
        # Resources and pre-steps raise their own error types (a column set's
        # ConfigError stays a ConfigError); the thread span still closes as ERROR.
        try:
            if scope is None:
                scope = ScopeRegistries.declared_by(thread).under(
                    ScopeRegistries(lookups=weave_lookups, column_sets=column_set_defs),
                    "weave",
                    "thread",
                )
            resources = _prepare_thread_resources(
                spark,
                thread,
                cleanup,
                cached_lookups=cached_lookups,
                scope=scope,
                weave_lookups=weave_lookups,
                column_sets=column_sets,
                column_set_defs=column_set_defs,
                lookup_meta=lookup_meta,
                resolved_params=resolved_params,
                registry=registry,
                unresolved_column_sets=unresolved_column_sets,
                collector=collector,
                parent_span_id=thread_span_id,
            )

            # Run thread-level pre_steps
            if thread.pre_steps:
                hook_results.extend(
                    run_hook_steps(
                        spark,
                        thread.pre_steps,
                        "pre",
                        thread_variable_ctx,
                        params=resolved_params,
                        collector=collector,
                        parent_span_id=thread_span_id,
                        registry=registry,
                        diagnostics=gate_diagnostics,
                    )
                )
        except Exception as exc:
            _finish_error_span(span_builder, collector, failure_reason(exc))
            raise

        # Baseline for row_count_delta post-steps, before the core pipeline runs.
        post_row_counts = snapshot_row_counts(
            spark, thread.post_steps, collector=collector, parent_span_id=thread_span_id
        )

        # --- Core execution pipeline ---
        casts = CastChecks()
        try:
            # Resolve target path early (needed for watermark store resolution)
            target_path = resolve_target_path(thread, registry, spark)

            # One existence/identity resolution per thread. Refreshed after
            # every engine-internal commit (warp pre-init, seeds) so
            # downstream consumers observe post-commit state exactly as
            # their previous independent probes did.
            target_handle = TargetHandle(spark, target_path)
            if (
                thread.target.drift.tables == "abort"
                and not target_handle.exists()
                and not target_handle.exists_uncertain()
            ):
                raise missing_table_error(target_path)

            write_mode = thread.write.mode if thread.write else "overwrite"
            # Lineage stamp for the engine's own commits — carries the same run
            # identity as audit columns and exports, so table history joins to
            # telemetry via run_id.
            stamp = CommitStamp(
                run_id=run_id,
                thread=thread.name,
                loom=loom_name or None,
                weave=weave_name or None,
                mode=write_mode,
            )
            resolved_warp, table_created = _resolve_warp(
                spark, thread, target_path, target_handle, stamp
            )
            watermark_store, prior_state = _load_watermark_state(
                spark, thread, load_mode, target_path, target_handle
            )

            # --- Steps 3-4: Resolve lookup-based sources, read the rest ---
            source_read = _read_sources(
                spark,
                thread,
                load_mode,
                prior_state,
                cleanup,
                cached_lookups=resources.cached_lookups,
                weave_lookups=resources.weave_lookups,
                lookup_meta=resources.lookup_meta,
                registry=registry,
                cache_registry=cache_registry,
                uk_memo=uk_memo,
                collector=collector,
                parent_span_id=thread_span_id,
            )
            new_hwm = source_read.new_hwm

            # Step statistics attach as Observations (harvested after the
            # write); CTE sub-pipelines contribute under their own scopes.
            obs_registry = ObservationRegistry(scope="main", step_rows=observation.step_rows)

            # Merge-terminal paths (dimension, CDC, merge write mode) fix
            # observations with ZERO rows — the merge's internal execution
            # fires observed nodes without flowing source rows through them
            # (locked in test_merge_observation_semantics). Those paths keep
            # eager counts, which double as the action that fixes the step
            # observations with true full-scale values. Single-pass write
            # paths (overwrite/append) go fully lazy.
            merge_terminal = (
                thread.target.dimension is not None
                or load_mode == "cdc"
                or (thread.write is not None and thread.write.mode == "merge")
            )

            # Steps 5-6 — CTEs, primary DataFrame, pipeline steps, counts
            transformed = _run_transforms(
                thread,
                source_read.sources_map,
                merge_terminal,
                obs_registry,
                column_sets=resources.column_sets,
                column_set_defs=resources.column_set_defs,
                resolve_lookups=source_read.resolve_lookups,
                resolve_meta=source_read.resolve_meta,
                casts=casts,
                collector=collector,
                span_builder=span_builder,
            )
            if dispatch is not None and thread_span_id is not None:
                dispatch.steps_planned(thread_span_id, obs_registry.planned_steps())

            if load_mode == "cdc" and thread.load is not None and thread.load.cdc is not None:
                # The merge compares the column as the steps leave it.
                check_cdc_operations(transformed.df, thread.load.cdc)

            # Steps 7-9b — validation and quarantine, naming, keys, SCD columns,
            # fact schema check
            shaped = _validate_and_key(
                spark,
                thread,
                transformed.df,
                target_path,
                cleanup,
                capture_samples,
                run_timestamp,
                run_id=run_id,
                quarantine_store=quarantine_store,
                target_handle=target_handle,
                resolved_warp=resolved_warp,
                casts=casts,
                collector=collector,
                parent_span_id=thread_span_id,
            )

            # Step 10 — resolve and prepare audit columns
            audit_columns = thread.target.audit_columns or {}
            audit_ctx: AuditContext | None = None
            if audit_columns:
                audit_ctx = _build_audit_context(
                    thread, weave_name, loom_name, run_timestamp, run_id
                )

            # Step 11/12/13 — write to Delta

            commit_stamp = replace(
                stamp,
                # An incremental append records its new HWM atomically with the
                # data, so a failed state save is recoverable from the commit
                hwm=new_hwm
                if load_mode == "incremental_watermark" and write_mode == "append"
                else None,
            )

            write_ctx = _WriteContext(
                target_path=target_path,
                target_handle=target_handle,
                resolved_warp=resolved_warp,
                audit_columns=audit_columns,
                audit_ctx=audit_ctx,
                commit_stamp=commit_stamp,
                run_timestamp=run_timestamp,
                capture_samples=capture_samples,
                cleanup=cleanup,
                collector=collector,
                span_id=thread_span_id,
                quarantine_store=quarantine_store,
                layout=TableLayout.of_thread(thread),
                key_inputs=shaped.key_inputs,
                casts=casts,
                table_created=table_created,
            )
            # The route and its writer are decided together, so the span's route
            # attribute always names the branch taken.
            dim_builder = shaped.dim_builder
            cdc_config = thread.load.cdc if thread.load is not None else None
            if thread.target.dimension is not None and dim_builder is not None:
                route = "dimension"

                def write_route() -> _WriteOutcome:
                    return _write_dimension(
                        spark,
                        thread,
                        shaped.df,
                        dim_builder,
                        write_ctx,
                        rows_quarantined=shaped.rows_quarantined,
                        rows_after_transforms=transformed.rows_after_transforms,
                    )

            elif load_mode == "cdc" and thread.load is not None and cdc_config is not None:
                route = "cdc"
                load = thread.load

                def write_route() -> _WriteOutcome:
                    return _write_cdc(spark, thread, shaped.df, load, cdc_config, write_ctx)

            else:
                route = "standard"

                def write_route() -> _WriteOutcome:
                    return _write_standard(spark, thread, shaped.df, write_ctx)

            storage = thread.target.storage
            if write_ctx.layout.declares_settings() and target_handle.exists():
                changes: list[Diagnostic] = []
                try:
                    check_storage(
                        spark,
                        target_path,
                        write_ctx.layout,
                        reconcile=storage is not None and storage.reconcile,
                        handle=target_handle,
                        found=changes,
                    )
                finally:
                    # Also what was changed before Delta rejected a change.
                    _keep_for_failure(thread, write_ctx, changes)
                write_ctx.diagnostics.extend(
                    _for_thread(thread, thread.qualified_key or thread.name, changes)
                )

            with action_span(
                collector,
                "write",
                thread_span_id,
                {"weevr.write.mode": write_mode, "weevr.write.route": route},
            ) as write_span:
                written = write_route()
                if write_span is not None and written.rows_written is not None:
                    write_span.set_attribute("weevr.rows.written", written.rows_written)
                if write_span is not None:
                    for name, value in written.scope_attributes.items():
                        write_span.set_attribute(name, value)
            # A route that raises after its own commit leaves an added column unreported;
            # the next run finds it in the table.
            if (
                written.drift_report is not None
                and not written.skipped
                and (added := record_added_columns(written.drift_report))
            ):
                _keep_for_failure(thread, write_ctx, [added])

            # Diagnostics raised while the thread runs land on its node.
            node_path = thread.qualified_key or thread.name
            thread_diagnostics: list[Diagnostic] = [
                *gate_diagnostics,
                *shaped.diagnostics,
                *write_ctx.diagnostics,
            ]
            # A successful write whose count could not be attributed reads
            # as unknown, never as zero — surface it to the caller.
            if written.rows_written is None:
                thread_diagnostics.append(
                    diagnostic(
                        "E119",
                        f"Thread '{thread.name}': rows written to '{target_path}' "
                        f"could not be attributed to the engine's commit; "
                        f"reported as unknown",
                        node=node_path,
                    )
                )

            variants = variant_columns(written.df.schema)
            if variants and not thread.target.allow_variant:
                thread_diagnostics.append(
                    variant_in_target(thread.name, target_path, variants, node_path)
                )

            if written.drift_report is not None:
                thread_diagnostics.extend(
                    _for_thread(thread, node_path, written.drift_report.diagnostics)
                )

            # Steps 13b-13c — fact sentinel advisory, auto warp generation
            thread_diagnostics.extend(
                _run_post_write_checks(
                    spark,
                    thread,
                    written,
                    target_path,
                    resolved_warp,
                    node=node_path,
                    collector=collector,
                    parent_span_id=thread_span_id,
                )
            )

            # Step 14 — persist watermark state
            watermark_persisted = _persist_watermark(
                spark,
                thread,
                load_mode,
                watermark_store,
                new_hwm,
                collector=collector,
                parent_span_id=thread_span_id,
            )

            # Step 15 — run post-write assertions
            assertion_results: list[Any] = []
            if thread.assertions:
                with action_span(collector, "assert", thread_span_id):
                    assertions = evaluate_assertions(spark, thread.assertions, target_path)
                assertion_results = assertions.results
                if collector is not None:
                    for declared, result in zip(thread.assertions, assertion_results, strict=True):
                        expression = str(declared.expr) if declared.expr else None
                        collector.record_check(
                            thread_span_id, CheckResult.from_assertion(result, expression)
                        )
                # E111 on the thread's node, prefixed so the message names the thread.
                thread_diagnostics.extend(_for_thread(thread, node_path, assertions.diagnostics))

            # Step 16 — write exports (secondary outputs)
            export_results: list[ExportResult] = []
            if thread.exports:
                # Build AuditContext for export path resolution if not already built
                export_ctx = (
                    audit_ctx
                    if audit_ctx is not None
                    else _build_audit_context(thread, weave_name, loom_name, run_timestamp, run_id)
                )
                export_results = _write_exports(
                    spark,
                    thread,
                    written,
                    export_ctx,
                    registry,
                    collector=collector,
                    parent_span_id=thread_span_id,
                )

            # Run thread-level post_steps (after core execution, before result)
            if thread.post_steps:
                hook_results.extend(
                    run_hook_steps(
                        spark,
                        thread.post_steps,
                        "post",
                        thread_variable_ctx,
                        params=resolved_params,
                        collector=collector,
                        parent_span_id=thread_span_id,
                        row_counts=post_row_counts,
                        registry=registry,
                        diagnostics=thread_diagnostics,
                    )
                )

            # Step 18 — build result. Harvest step observations — fulfilled
            # by the write (or the first action that executed the plan).
            # Best-effort by design: one reader per run, so a read that times
            # out parks at most one worker and later reads are skipped (E113).
            with reader.scope() if reader is not None else ObservationReader() as thread_reader:
                steps = obs_registry.harvest_steps(thread_reader)
                rows_read, rows_after_transforms = _harvest_row_counts(transformed, thread_reader)
            harvest_timeout = timeout_diagnostic(
                thread_reader.timed_out, timeout=thread_reader.timeout, node=node_path
            )
            if harvest_timeout is not None:
                thread_diagnostics.append(harvest_timeout)
            thread_diagnostics.extend(
                _for_thread(thread, node_path, unmapped_value_warnings(steps, node_path))
            )
            drift_report = written.drift_report
            key_strategies, hash_encoding = _key_telemetry(thread)
            telemetry = _build_telemetry(
                span_builder,
                shaped.validation_results,
                assertion_results,
                rows_read,
                written.rows_written,
                shaped.rows_quarantined + write_ctx.rows_quarantined,
                collector=collector,
                steps=steps,
                diagnostics=thread_diagnostics,
                hook_results=hook_results,
                load_mode=load_mode,
                watermark_column=thread.load.watermark_column if thread.load else None,
                watermark_previous_value=prior_state.last_value if prior_state else None,
                watermark_new_value=new_hwm,
                watermark_persisted=watermark_persisted,
                watermark_first_run=watermark_store is not None and prior_state is None,
                cdc_counts=written.cdc_counts,
                rows_unchanged=written.rows_unchanged,
                rows_after_transforms=rows_after_transforms,
                resolved_params=resolved_params,
                audit_columns_applied=written.audit_columns_applied,
                export_results=export_results,
                warp_name=resolved_warp.description if resolved_warp else None,
                warp_source="explicit"
                if isinstance(thread.target.warp, str)
                else ("auto" if resolved_warp is not None else None),
                warp_enforcement_mode=thread.target.on_warp_violation if resolved_warp else None,
                drift_detected=drift_report.has_drift if drift_report else False,
                drift_columns=drift_report.extra_columns if drift_report else None,
                drift_missing_columns=drift_report.missing_columns if drift_report else None,
                drift=drift_report.outcomes if drift_report else None,
                variant_columns=variants,
                variant_allowed=thread.target.allow_variant if variants else None,
                key_strategies=key_strategies,
                hash_encoding=hash_encoding,
                write_mode=write_mode,
                target_path=target_path,
                output_schema=written.output_schema,
            )

            return ThreadResult(
                status="success",
                thread_name=thread.name,
                rows_written=written.rows_written,
                write_mode=write_mode,
                target_path=target_path,
                telemetry=telemetry,
                output_schema=written.output_schema,
                samples=_result_samples(written.output_sample, shaped.quarantine_sample),
                drift_report=_drift_report_dict(drift_report),
                warp_findings=written.warp_findings or None,
            )

        except Exception as exc:
            # A failed cast surfaces wherever Spark first reads the column, behind
            # whatever error that place raises; the cast is what to report.
            found = casts.failure_behind(exc, thread.name) or exc
            _finish_error_span(span_builder, collector, failure_reason(found))
            error = _thread_error(thread, found)
            if error is exc:
                raise
            raise error from exc

    finally:
        # Thread-level resources only; weave-level cleanup is the caller's job
        cleanup.release()
        _restore_job_description(spark, previous_description)


def _thread_error(thread: Thread, exc: Exception) -> Exception:
    """``exc`` as the thread raises it: naming the thread, and with a code if it has no type."""
    if isinstance(exc, DataValidationError):
        return exc
    if isinstance(exc, WarpEnforcementError | SchemaDriftError):
        if exc.thread_name is None:
            exc.thread_name = thread.name
        return exc
    if isinstance(exc, ExecutionError):
        if exc.thread_name is not None:
            return exc
        return ExecutionError(
            exc.message,
            cause=exc.cause,
            thread_name=thread.name,
            step_index=exc.step_index,
            step_type=exc.step_type,
            source_name=exc.source_name,
            diagnostics=exc.diagnostics,
        )
    message = f"Thread '{thread.name}' failed unexpectedly"
    # The diagnostic stands alone: it names the underlying reason, not just the failure.
    reason = failure_reason(exc)
    return ExecutionError(
        message,
        cause=exc,
        thread_name=thread.name,
        diagnostics=[diagnostic("E103", f"{message}: {reason}", expected=[type(exc).__name__])],
    )


_JOB_DESCRIPTION = "spark.job.description"
# Marks a session whose local properties can't be read (Spark Connect has no
# SparkContext): nothing was set, so nothing is restored.
_NO_JOB_DESCRIPTION = object()


def _set_job_description(spark: SparkSession, description: str) -> object:
    """Set the calling thread's Spark job description; return the previous value.

    Local properties are per Python thread under PySpark's pinned-thread
    mode (the default), so concurrent threads of a weave each see their own.
    With pinned threads turned off they are shared across Python threads, so
    one thread's description can show on another's jobs; that is accepted as
    best-effort. A session without a SparkContext is left alone.

    Returns:
        The previous description (``None`` when unset), or a marker that
        nothing was set.
    """
    try:
        context = spark.sparkContext
        previous = context.getLocalProperty(_JOB_DESCRIPTION)
        context.setLocalProperty(_JOB_DESCRIPTION, description)
    except Exception:
        logger.debug("Spark job description not set", exc_info=True)
        return _NO_JOB_DESCRIPTION
    return previous


def _restore_job_description(spark: SparkSession, previous: object) -> None:
    """Put back the job description :func:`_set_job_description` replaced."""
    if previous is _NO_JOB_DESCRIPTION:
        return
    try:
        # None removes the property, which is what it was before the thread.
        spark.sparkContext.setLocalProperty(_JOB_DESCRIPTION, previous)  # type: ignore[arg-type]
    except Exception:
        logger.debug("Spark job description not restored", exc_info=True)


@dataclass
class _SourceRead:
    """Sources read for a thread run, keyed by alias, plus resolve-step context."""

    sources_map: dict[str, Any]
    new_hwm: str | None
    resolve_lookups: dict[str, Any]
    resolve_meta: dict[str, LookupMeta] | None


@dataclass
class _Transformed:
    """The working DataFrame after pipeline steps, with its row counts.

    Merge-terminal paths count eagerly; single-pass paths carry
    observations that the write fulfils.
    """

    df: Any
    rows_read: int
    rows_read_obs: Observation | None
    rows_after_transforms: int
    rows_after_transforms_obs: Observation | None


@dataclass
class _Shaped:
    """The working DataFrame after validation, naming, keys, and SCD columns."""

    df: Any
    validation_results: list[Any]
    rows_quarantined: int
    diagnostics: list[Diagnostic]
    quarantine_sample: list[dict[str, Any]] | None
    dim_builder: DimensionMergeBuilder | None
    key_inputs: KeyInputs = field(default_factory=dict)


@dataclass
class _WriteContext:
    """What every write route needs besides the working DataFrame."""

    target_path: str
    target_handle: TargetHandle
    resolved_warp: WarpConfig | None
    audit_columns: Mapping[str, AuditEntry]
    audit_ctx: AuditContext | None
    commit_stamp: CommitStamp
    run_timestamp: str
    capture_samples: bool
    cleanup: _ThreadCleanup
    # Diagnostics a write route raises without failing, for the thread's node.
    diagnostics: list[Diagnostic] = field(default_factory=list)
    collector: SpanCollector | None = None
    span_id: str | None = None
    # Rows left out because a value didn't fit its column, and how many were kept aside.
    rows_rejected: int = 0
    rows_quarantined: int = 0
    # Columns the output lacked, which hold the warp's default or null.
    warp_filled: list[str] = field(default_factory=list)
    # Where rejected rows are kept.
    quarantine_store: QuarantineStore | None = None
    # What a table this thread creates is created with.
    layout: TableLayout = field(default_factory=TableLayout)
    # How the target stores the columns the keys were made from.
    key_inputs: KeyInputs = field(default_factory=dict)
    # The casts that stop the thread when a value can't be cast.
    casts: CastChecks = field(default_factory=CastChecks)
    # Whether this run created the target from its warp, so nothing reads it yet.
    table_created: bool = False

    def seed_stamp(self) -> CommitStamp:
        """The stamp for seed rows: without the watermark, which only the data write reaches."""
        return replace(self.commit_stamp, hwm=None)


@dataclass
class _WriteOutcome:
    """The result of one write route."""

    df: Any
    rows_written: int | None
    warp_findings: list[dict[str, str]]
    drift_report: DriftReport | None
    audit_columns_applied: list[str]
    output_schema: list[tuple[str, str]]
    output_sample: list[dict[str, Any]] | None
    cdc_counts: dict[str, int] | None = None
    rows_unchanged: int | None = None
    # Span attributes of the write's scope.
    scope_attributes: Mapping[str, str | int] = field(default_factory=dict)
    # Whether the write was left out, so that the table is as it was.
    skipped: bool = False


def _prepare_thread_resources(
    spark: SparkSession,
    thread: Thread,
    cleanup: _ThreadCleanup,
    *,
    cached_lookups: dict[str, Any] | None,
    scope: ScopeRegistries,
    weave_lookups: dict[str, Lookup] | None,
    column_sets: dict[str, dict[str, str]] | None,
    column_set_defs: dict[str, ColumnSet] | None,
    lookup_meta: dict[str, LookupMeta] | None,
    resolved_params: dict[str, Any] | None,
    registry: ConnectionRegistry,
    unresolved_column_sets: Mapping[str, ColumnSet] | None = None,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
) -> _ThreadResources:
    """Materialize the thread's own lookups and column sets over the weave's.

    Only the thread's declared lookups and column sets materialize here,
    plus ``unresolved_column_sets`` (an enclosing scope's sets that no
    weave resolved); definitions are looked up in ``scope``, the thread's
    effective registries. Where the scope has none, the weave-level values
    pass through as given (an empty mapping still switches lookup resolution
    on). Materialized thread lookups are registered with ``cleanup`` before
    any later step can fail. Their spans go under ``parent_span_id``.
    """
    resources = _ThreadResources(
        cached_lookups=cached_lookups,
        weave_lookups=dict(scope.lookups) if scope.lookups is not None else weave_lookups,
        column_sets=column_sets,
        column_set_defs=(
            dict(scope.column_sets) if scope.column_sets is not None else column_set_defs
        ),
        lookup_meta=lookup_meta,
    )

    # Materialize thread-level lookups and merge with weave-level
    if thread.lookups:
        thread_cached_lookups, thread_lookup_results = materialize_lookups(
            spark,
            thread.lookups,
            collector=collector,
            parent_span_id=parent_span_id,
            registry=registry,
        )
        cleanup.thread_lookups = thread_cached_lookups
        all_cached: dict[str, Any] = {}
        if cached_lookups:
            all_cached.update(cached_lookups)
        all_cached.update(thread_cached_lookups)  # thread wins
        # A thread lookup that isn't materialized must not be served an
        # inherited frame of the same name
        for name in thread.lookups:
            if name not in thread_cached_lookups:
                all_cached.pop(name, None)
        resources.cached_lookups = all_cached or None
        # Thread-scoped materialization facts join the inherited map so
        # resolve steps can reuse unique-key outcomes at every scope
        resources.lookup_meta = build_lookup_meta(thread_lookup_results, base=lookup_meta)

    # A standalone thread's project sets resolve here, under the thread span,
    # where a weave would resolve them; the weave's mappings win over them.
    if unresolved_column_sets:
        inherited_cs, _ = materialize_column_sets(
            spark,
            dict(unresolved_column_sets),
            resolved_params or {},
            collector=collector,
            parent_span_id=parent_span_id,
            registry=registry,
        )
        resources.column_sets = {**inherited_cs, **(column_sets or {})}

    # Merge thread-level column_sets with weave-level (thread wins).
    # Only the THREAD's defs materialize here — the weave's mappings
    # arrive already resolved and merge as plain dicts, so a weave set
    # resolves once per weave regardless of thread count
    if thread.column_sets:
        thread_resolved_cs, _ = materialize_column_sets(
            spark,
            dict(thread.column_sets),
            resolved_params or {},
            collector=collector,
            parent_span_id=parent_span_id,
            registry=registry,
        )
        resources.column_sets = {**(resources.column_sets or {}), **thread_resolved_cs}

    return resources


def resolve_target_path(thread: Thread, registry: ConnectionRegistry, spark: SparkSession) -> str:
    """Resolve the Target's write location from alias, path, or connection.

    A ``/lakehouse/<mount>/...`` path resolves to the session's mounted
    lakehouse, as it does for a source (:func:`resolve_fuse_path`).

    Raises:
        ExecutionError: If connection resolution fails or no location is set.
    """
    target_path = thread.target.alias or (
        resolve_fuse_path(thread.target.path, spark) if thread.target.path else None
    )
    if target_path is None and thread.target.connection:
        conn_name = thread.target.connection
        try:
            target_path = registry.location(
                conn_name, thread.target.schema_override, thread.target.table
            )
        except ValueError as exc:
            raise ExecutionError(
                f"Target connection resolution failed: {exc}",
                thread_name=thread.name,
            ) from exc
        logger.debug(
            "Thread '%s': resolved target connection '%s' → %s",
            thread.name,
            conn_name,
            target_path,
        )
    if target_path is None:
        raise ExecutionError(
            "Target has no 'alias', 'path', or 'connection' — cannot resolve write location",
            thread_name=thread.name,
        )
    return target_path


def _resolve_warp(
    spark: SparkSession,
    thread: Thread,
    target_path: str,
    target_handle: TargetHandle,
    stamp: CommitStamp,
) -> tuple[WarpConfig | None, bool]:
    """Resolve the Thread's Warp and pre-initialize the target when asked.

    The loader resolves warps from the thread file and project root. A
    thread built without the loader has no binding; it keeps the original
    lookup beside the target, explicit references only.

    Returns:
        The warp, if any, and whether the target was created from it just now.
    """
    created = False
    resolved_warp: WarpConfig | None = None
    if thread.warp_binding is not None:
        resolved_warp = thread.warp_binding.warp
    elif isinstance(thread.target.warp, str):
        from weevr.config.warp import resolve_warp

        thread_dir = Path(target_path).parent if target_path else Path(".")
        config_root = thread_dir
        resolved_warp = resolve_warp(
            warp_ref=thread.target.warp,
            thread_dir=thread_dir,
            config_root=config_root,
            target_alias=thread.target.alias,
        )

    if resolved_warp is not None:
        check_warp_defaults(spark, resolved_warp)

    # --- Warp pre-initialization ---
    # Note: SCD and soft-delete columns are not yet known at this
    # point. Dimension targets using warp_init should declare SCD
    # columns in the warp itself.
    if resolved_warp is not None and thread.target.warp_init:
        from weevr.config.warp import build_effective_warp

        engine_col_names = list((thread.target.audit_columns or {}).keys())
        effective_warp = build_effective_warp(resolved_warp.columns, [], engine_col_names)
        created = pre_initialize_table(
            spark, target_path, effective_warp, layout=TableLayout.of_thread(thread), stamp=stamp
        )
        target_handle.refresh()

    return resolved_warp, created


def _load_watermark_state(
    spark: SparkSession,
    thread: Thread,
    load_mode: str,
    target_path: str,
    target_handle: TargetHandle,
) -> tuple[WatermarkStore | None, WatermarkState | None]:
    """Load the prior Watermark state for incremental and CDC threads.

    Returns ``(None, None)`` for load modes that keep no state.
    """
    if load_mode not in ("incremental_watermark", "cdc") or thread.load is None:
        return None, None
    watermark_store = resolve_store(thread.load, target_path)
    prior_state = watermark_store.read(spark, thread.name)
    if (
        load_mode == "incremental_watermark"
        and thread.write is not None
        and thread.write.mode == "append"
    ):
        prior_state = _reconcile_stamped_hwm(spark, thread, prior_state, target_handle, target_path)
    logger.debug(
        "Thread '%s': load_mode=%s, first_run=%s, prior_value=%s",
        thread.name,
        load_mode,
        prior_state is None,
        prior_state.last_value if prior_state else None,
    )
    return watermark_store, prior_state


def _read_sources(
    spark: SparkSession,
    thread: Thread,
    load_mode: str,
    prior_state: WatermarkState | None,
    cleanup: _ThreadCleanup,
    *,
    cached_lookups: dict[str, Any] | None,
    weave_lookups: dict[str, Lookup] | None,
    lookup_meta: dict[str, LookupMeta] | None,
    registry: ConnectionRegistry,
    cache_registry: CacheManager | None,
    uk_memo: UniqueKeyMemo | None,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
) -> _SourceRead:
    """Resolve lookup-bound sources and read every other declared Source.

    The primary (first) Source is read per load mode — watermark-filtered,
    as a CDC change window, or in full; the new high-water mark is captured
    alongside.

    Each read is a ``read:<alias>`` span under ``parent_span_id`` (a lookup
    served from a materialized cache has none). Spark reads lazily, so a
    span covers what the read itself executes — resolving the table, its
    metadata and schema, and any action the read runs (a CDC window is
    persisted and its high-water mark computed; an incremental read
    computes its new high-water mark). The scan of the rows themselves runs
    in the action that consumes the frame, usually the ``write`` span.
    """
    # lookup_dfs: frames for lookup-bound sources, by source alias.
    # resolve_lookups: what resolve steps see — every visible lookup
    # they name, by lookup name, with bound aliases winning a clash.
    lookup_dfs: dict[str, Any] = {}
    resolve_lookups: dict[str, Any] = {}
    resolve_meta = lookup_meta
    if cached_lookups is not None or weave_lookups is not None:
        lookup_dfs, resolve_lookups = resolve_lookup_frames(
            thread,
            weave_lookups or {},
            cached_lookups or {},
            spark,
            registry=registry,
            uk_memo=uk_memo,
            collector=collector,
            parent_span_id=parent_span_id,
        )
        resolve_meta = _meta_for_resolve(thread, lookup_meta)

    new_hwm: str | None = None
    if load_mode == "incremental_watermark" and thread.load is not None:
        # Read primary source with watermark filter
        primary_alias = next(iter(thread.sources))
        primary_source = thread.sources[primary_alias]
        with action_span(
            collector,
            f"read:{primary_alias}",
            parent_span_id,
            _read_attributes(primary_alias, primary_source, load_mode),
        ):
            primary_df, new_hwm = read_source_incremental(
                spark,
                primary_alias,
                primary_source,
                thread.load,
                prior_state,
                registry=registry,
            )
        sources_map = _with_secondary_sources(
            spark,
            thread,
            primary_alias,
            primary_df,
            lookup_dfs,
            registry,
            cache_registry,
            collector=collector,
            parent_span_id=parent_span_id,
        )
    elif load_mode == "cdc" and thread.load is not None and thread.load.cdc is not None:
        primary_alias = next(iter(thread.sources))
        with action_span(
            collector,
            f"read:{primary_alias}",
            parent_span_id,
            _read_attributes(primary_alias, thread.sources[primary_alias], load_mode),
        ):
            primary_df, new_hwm = _read_cdc_window(
                spark, thread, thread.load, thread.load.cdc, prior_state, cleanup, registry
            )
        sources_map = _with_secondary_sources(
            spark,
            thread,
            primary_alias,
            primary_df,
            lookup_dfs,
            registry,
            cache_registry,
            collector=collector,
            parent_span_id=parent_span_id,
        )
    else:
        # Full mode or incremental_parameter — read non-lookup
        # sources, serving registered cache snapshots when the
        # source's identity matches a same-run producer
        sources_map = {}
        for alias_name, src in thread.sources.items():
            if alias_name in lookup_dfs:
                continue
            with action_span(
                collector,
                f"read:{alias_name}",
                parent_span_id,
                _read_attributes(alias_name, src, load_mode),
            ):
                sources_map[alias_name] = _read_source_via_registry(
                    spark, alias_name, src, registry, cache_registry
                )
        sources_map.update(lookup_dfs)

    return _SourceRead(
        sources_map=sources_map,
        new_hwm=new_hwm,
        resolve_lookups=resolve_lookups,
        resolve_meta=resolve_meta,
    )


def _with_secondary_sources(
    spark: SparkSession,
    thread: Thread,
    primary_alias: str,
    primary_df: Any,
    lookup_dfs: dict[str, Any],
    registry: ConnectionRegistry,
    cache_registry: CacheManager | None,
    *,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
) -> dict[str, Any]:
    """Build the sources map around an already-read primary Source.

    Secondary sources (the primary keeps its filtered read — snapshot
    semantics don't apply to it) consult the cache registry like any
    full-mode source, each as a ``read:<alias>`` span; lookup-bound frames
    are added last.
    """
    sources_map = {primary_alias: primary_df}
    for alias, source in thread.sources.items():
        if alias != primary_alias and alias not in lookup_dfs:
            # Secondary sources are read in full whatever the load mode.
            with action_span(
                collector,
                f"read:{alias}",
                parent_span_id,
                _read_attributes(alias, source, "full"),
            ):
                sources_map[alias] = _read_source_via_registry(
                    spark, alias, source, registry, cache_registry
                )
    sources_map.update(lookup_dfs)
    return sources_map


def _read_attributes(alias: str, source: Any, load_mode: str) -> dict[str, str]:
    """Tier-1 attributes of a ``read:<alias>`` span: alias, source type, load mode."""
    attributes = {"weevr.source.alias": alias, "weevr.load.mode": load_mode}
    if source.type is not None:
        attributes["weevr.source.type"] = source.type
    return attributes


def _read_cdc_window(
    spark: SparkSession,
    thread: Thread,
    load: LoadConfig,
    cdc: CdcConfig,
    prior_state: WatermarkState | None,
    cleanup: _ThreadCleanup,
    registry: ConnectionRegistry,
) -> tuple[Any, str | None]:
    """Read and persist the primary Source's CDC change window.

    The window is registered with ``cleanup`` as soon as it is persisted.

    Returns:
        The persisted change window and the new high-water mark (``None``
        when the window yields none).

    Raises:
        StateError: If a stored Delta CDF version is not an integer.
    """
    primary_source = thread.sources[next(iter(thread.sources))]

    # last_version is only meaningful for the CDF preset path,
    # where prior_state.last_value is a stringified commit version.
    # For generic CDC, the persisted value is a watermark string
    # (timestamp / date / int / long) and must not be coerced to int.
    last_version: int | None = None
    if cdc.preset == "delta_cdf" and prior_state is not None:
        try:
            last_version = int(prior_state.last_value)
        except (ValueError, TypeError) as exc:
            raise StateError(
                f"Stored CDF version {prior_state.last_value!r} is not an "
                f"integer; seed or reset the watermark",
                cause=exc,
                thread_name=thread.name,
            ) from exc

    primary_df, cdc_new_hwm = read_cdc_source(
        spark,
        primary_source,
        cdc,
        last_version,
        load_config=load,
        prior_state=prior_state,
        registry=registry,
        compute_hwm=False,
    )
    # Persist the change window: the version capture, the
    # op-code counts, and the merge itself all execute this
    # lineage — window-scale, cached once, released in the
    # thread's finally block
    primary_df = primary_df.persist(StorageLevel.MEMORY_AND_DISK)
    cleanup.cdc_window = primary_df
    # Generic-preset HWM computes against the persisted window,
    # reusing the cache the op counts and the merge read. The
    # captured value matches the applied rows because the read
    # is pinned to one Delta version; persist alone does not
    # pin it (a same-session commit can recache a wider plan).
    if cdc.preset != "delta_cdf":
        cdc_new_hwm = compute_generic_cdc_hwm(primary_df, load)

    new_hwm: str | None = None
    # Capture new CDF version if Delta CDF
    if cdc.preset == "delta_cdf" and "_commit_version" in primary_df.columns:
        max_row = primary_df.agg(F.max("_commit_version").alias("mv")).collect()
        if max_row and max_row[0]["mv"] is not None:
            new_hwm = str(max_row[0]["mv"])
    elif cdc_new_hwm is not None:
        # Generic CDC + watermark composition: HWM was captured
        # from the persisted window above. Persistence
        # still goes through the save_watermark path, which keys on
        # `new_hwm is not None`.
        new_hwm = cdc_new_hwm
        logger.debug(
            "Thread '%s': CDC watermark captured on %s (prior=%s, new=%s, filter_applied=%s)",
            thread.name,
            load.watermark_column,
            prior_state.last_value if prior_state is not None else None,
            cdc_new_hwm,
            prior_state is not None,
        )
    return primary_df, new_hwm


def _run_transforms(
    thread: Thread,
    sources_map: dict[str, Any],
    merge_terminal: bool,
    obs_registry: ObservationRegistry,
    *,
    column_sets: dict[str, dict[str, str]] | None,
    column_set_defs: dict[str, ColumnSet] | None,
    resolve_lookups: dict[str, Any],
    resolve_meta: dict[str, LookupMeta] | None,
    casts: CastChecks,
    collector: SpanCollector | None,
    span_builder: SpanBuilder | None,
) -> _Transformed:
    """Resolve ``with`` CTEs, run the pipeline steps, and count rows."""
    # Resolve with: block CTEs before the primary DataFrame is set
    if thread.with_:
        sources_map = resolve_with_block(
            thread,
            sources_map,
            collector=collector if span_builder else None,
            parent_span_id=span_builder.span_id if span_builder else None,
            observations=obs_registry,
            lookup_meta=resolve_meta,
            lookups=resolve_lookups or None,
            casts=casts,
        )

    # Step 5 — primary DataFrame is the first declared source
    df = next(iter(sources_map.values()))
    rows_read = 0
    rows_read_obs: Observation | None = None
    if merge_terminal:
        rows_read = df.count()
    else:
        rows_read_obs = Observation()
        df = df.observe(rows_read_obs, F.count(F.lit(1)).alias("n"))

    # Step 6 — run pipeline steps
    df = run_pipeline(
        df,
        thread.steps,
        sources_map,
        column_sets,
        column_set_defs,
        lookups=resolve_lookups or None,
        observations=obs_registry,
        lookup_meta=resolve_meta,
        casts=casts,
    )

    # Intermediate row count for waterfall visualization. On
    # merge-terminal paths this eager count is ALSO the first action
    # over the plan — the one that fixes every observation with true
    # full-scale values before the merge can zero-fire them. On
    # single-pass paths it becomes an observation fixed by the write.
    rows_after_transforms = 0
    rows_after_transforms_obs: Observation | None = None
    if merge_terminal:
        rows_after_transforms = df.count()
    else:
        observation = Observation()
        df = df.observe(observation, F.count(F.lit(1)).alias("n"))
        rows_after_transforms_obs = observation

    return _Transformed(
        df=df,
        rows_read=rows_read,
        rows_read_obs=rows_read_obs,
        rows_after_transforms=rows_after_transforms,
        rows_after_transforms_obs=rows_after_transforms_obs,
    )


def _record_rules(
    collector: SpanCollector | None,
    parent_span_id: str | None,
    results: list[ValidationResult],
    diagnostics: list[Diagnostic],
) -> None:
    """Pass each validation rule's outcome to the run's sinks.

    A rule Spark could not evaluate takes its reason from the ``Q201`` or
    ``Q202`` that names it in ``expected``.
    """
    if collector is None:
        return
    reasons = {name: d.message for d in diagnostics for name in d.expected or ()}
    for result in results:
        reason = None if result.applied else reasons.get(result.rule_name)
        collector.record_check(parent_span_id, CheckResult.from_validation(result, reason))


def _validate_and_key(
    spark: SparkSession,
    thread: Thread,
    df: Any,
    target_path: str,
    cleanup: _ThreadCleanup,
    capture_samples: bool,
    run_timestamp: str,
    *,
    run_id: str,
    quarantine_store: QuarantineStore | None,
    target_handle: TargetHandle,
    resolved_warp: WarpConfig | None,
    casts: CastChecks,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
) -> _Shaped:
    """Apply ValidationRules, naming, keys, and SCD columns; check fact schema.

    Rule evaluation and the quarantine write run as one ``validation`` span
    under ``parent_span_id``.

    Raises:
        DataValidationError: If a rule with ``on_failure: abort`` fails (before any write).
        ExecutionError: If rejected rows can't be kept (``E134``, ``E135``), stored
            keys were made from other types (``E136``), or a fact target's schema
            is invalid.
    """
    validation_results: list[Any] = []
    rows_quarantined = 0
    unapplied: list[Diagnostic] = []
    capture_problems: list[Diagnostic] = []
    quarantine_sample: list[dict[str, Any]] | None = None

    # Step 7 — run validation rules
    if thread.validations:
        with action_span(
            collector,
            "validation",
            parent_span_id,
            {"weevr.validation.rule_count": len(thread.validations)},
        ) as validation_span:
            try:
                outcome = validate_dataframe(df, thread.validations)
            except DataValidationError as exc:
                _record_rules(collector, parent_span_id, exc.results, exc.diagnostics)
                raise
            validation_results = outcome.validation_results
            # Before an aborting rule stops the thread, so its result and its siblings' are kept.
            _record_rules(collector, parent_span_id, validation_results, outcome.diagnostics)
            # Q202 on the thread's node, prefixed so the message names the thread.
            unapplied = _for_thread(
                thread, thread.qualified_key or thread.name, outcome.diagnostics
            )

            if outcome.must_abort:
                raise DataValidationError(
                    f"A validation rule with on_failure: abort failed in thread '{thread.name}'",
                )

            # Rejected rows are saved before anything of the batch is written.
            # The counts come from the rules' own aggregation.
            rows_quarantined = outcome.rows_quarantined
            if outcome.quarantine_df is not None and rows_quarantined:
                rejected = outcome.quarantine_df
                if capture_samples:
                    # The sample reads the rows again; released in finally.
                    rejected = rejected.persist(StorageLevel.MEMORY_AND_DISK)
                    cleanup.quarantine_frame = rejected
                save_rejects(
                    spark,
                    quarantine_store,
                    Rejects(
                        frame=rejected,
                        kind="rule",
                        rows=rows_quarantined,
                        reasons=[
                            QuarantineReason(
                                name=result.rule_name,
                                rows=result.rows_failed,
                                severity=result.severity,
                            )
                            for result in validation_results
                            if result.on_failure == "quarantine" and result.rows_failed
                        ],
                    ),
                    thread=thread.name,
                    target=target_path,
                    audit_run_id=run_id,
                )
                if capture_samples:
                    try:
                        quarantine_sample = rejected.limit(10).toPandas().to_dict("records")
                    except Exception as exc:
                        capture_problems.append(_capture_failed(thread, "quarantine sample", exc))

            # Continue with clean_df
            df = outcome.clean_df
            if validation_span is not None:
                validation_span.set_attribute("weevr.rows.quarantined", rows_quarantined)

    # Step 8 — apply naming normalization (before target mapping)
    if thread.target.naming is not None:
        df = normalize_columns(df, thread.target.naming)

    # Step 9 — compute keys and hashes
    dim_config = thread.target.dimension
    # Audit column names are engine-managed: auto hashes and the overwrite
    # column set both exclude them.
    audit_col_names = (
        set(thread.target.audit_columns.keys()) if thread.target.audit_columns else None
    )
    inputs: dict[str, KeyInput] = {}
    table_types: dict[str, DataType] = {}
    if dim_config is not None or thread.keys is not None:
        # Keys are read as the target stores their inputs, which are mapped and cast later.
        baseline = _drift_baseline(spark, target_path, target_handle, resolved_warp)
        inputs = key_inputs(df, thread, baseline, casts)
        table_types = {f.name.lower(): f.dataType for f in baseline.table or ()}
        if baseline.table is not None:
            stored = partial(read_delta, spark, target_path)
            check_stored_keys(thread, inputs, baseline.table.names, stored)
    if dim_config is not None:
        # Dimension mode: use dimension-aware key computation.
        df = compute_dimension_keys(
            df,
            dim_config,
            audit_columns=audit_col_names,
            discarded_columns=_discarded_columns(
                spark, thread, df.columns, target_path, target_handle, resolved_warp
            ),
            inputs=inputs,
            table_types=table_types,
        )
    elif thread.keys is not None:
        df = compute_keys(df, thread.keys, inputs, table_types)

    # Step 9b — inject SCD columns for versioned dimensions
    dim_builder: DimensionMergeBuilder | None = None
    if dim_config is not None:
        dim_builder = DimensionMergeBuilder(
            dim_config,
            thread.write,
            audit_columns=audit_col_names,
            kept_audit_columns=thread.target.kept_audit_columns(),
        )
        df = dim_builder.inject_scd_columns(df, run_timestamp)

    # Step 10b — validate fact target schema (if fact mode).
    # Schema-only, no Spark actions; the sentinel advisory runs
    # post-write against the written table (step 13b).
    if thread.target.fact is not None:
        fact_diags = validate_fact_schema(df, thread.target.fact)
        if fact_diags:
            raise ExecutionError(fact_diags[0].message, diagnostics=fact_diags)

    return _Shaped(
        df=df,
        validation_results=validation_results,
        rows_quarantined=rows_quarantined,
        diagnostics=unapplied + capture_problems,
        quarantine_sample=quarantine_sample,
        dim_builder=dim_builder,
        key_inputs=inputs,
    )


def _capture_output(
    df: Any, thread: Thread, ctx: _WriteContext
) -> tuple[Any, list[tuple[str, str]], list[dict[str, Any]] | None]:
    """Persist the write-ready frame when it is read twice, and capture its schema and sample.

    Exports reuse one compute of the working DataFrame: the persist anchors
    after warp/drift, before the route-specific write — the point common to
    all routes (the CDC route deliberately skips target mapping, so mapping
    is not a valid anchor). A ``columns`` scope reads the frame for its values, which
    have to be those of the rows written. Routes call this before their merge key check and
    seeds, so the rows checked are the rows written. Released in
    ``execute_thread``'s finally.

    Returns:
        The (possibly persisted) frame, its output schema, and the optional
        10-row sample.
    """
    scope = thread.write.scope if thread.write is not None else None
    if thread.exports or (scope is not None and scope.columns is not None):
        df = df.persist(StorageLevel.MEMORY_AND_DISK)
        ctx.cleanup.working_frame = df
    output_schema = [(name, str(dtype)) for name, dtype in df.dtypes]
    output_sample: list[dict[str, Any]] | None = None
    if ctx.capture_samples:
        try:
            output_sample = df.limit(10).toPandas().to_dict("records")
        except Exception as exc:
            ctx.diagnostics.append(_capture_failed(thread, "output sample", exc))
    return df, output_schema, output_sample


def _owned_rows(
    spark: SparkSession,
    thread: Thread,
    df: Any,
    ctx: _WriteContext,
    unsent: Collection[str],
    *,
    seeding: bool,
) -> OwnedRows | None:
    """The target rows the thread's ``write.scope`` names; ``None`` without a scope.

    With ``seeding``, the batch is checked against the scope now, so that a batch
    that is refused leaves no seed rows behind.
    """
    if thread.write is None or thread.write.scope is None:
        return None
    owned = owned_rows_of(spark, df, thread.write.scope, ctx.target_handle, unsent=unsent)
    return require_rows_inside(df, owned) if seeding else owned


def _capture_failed(thread: Thread, what: str, exc: Exception) -> Diagnostic:
    """E112 for a sample capture that failed; the run degrades to no sample.

    Args:
        thread: The thread whose capture failed.
        what: What was being captured, for the message.
        exc: The exception the capture raised.

    Returns:
        The ``E112`` diagnostic for the thread's node.
    """
    logger.debug("Thread '%s': %s capture failed", thread.name, what, exc_info=True)
    return diagnostic(
        "E112",
        f"Thread '{thread.name}': {what} capture failed; it is absent: {failure_reason(exc)}",
        node=thread.qualified_key or thread.name,
        expected=[type(exc).__name__],
    )


def _write_dimension(
    spark: SparkSession,
    thread: Thread,
    df: Any,
    dim_builder: DimensionMergeBuilder,
    ctx: _WriteContext,
    *,
    rows_quarantined: int,
    rows_after_transforms: int,
) -> _WriteOutcome:
    """Shape, seed, and merge into a dimension target."""
    dim_config = dim_builder.config
    seed_config = thread.target.seed
    df, warp_findings, drift_report, audit_columns_applied = _shape_for_target(
        df,
        thread,
        spark,
        ctx.target_handle,
        ctx.target_path,
        ctx.resolved_warp,
        ctx.audit_columns,
        ctx.audit_ctx,
        _writer_managed_columns(thread, dim_builder),
        ctx,
    )
    df, output_schema, output_sample = _capture_output(df, thread, ctx)

    # Seed phase (before merge)
    seeding = seed_config is not None or dim_config.seed_system_members
    unsent = _whole_columns_unsent(df.columns, drift_report, ctx)
    owned = _owned_rows(spark, thread, df, ctx, unsent, seeding=seeding)
    keys_checked = False
    if seeding:
        all_seed_rows: list[dict[str, Any]] = []
        if seed_config is not None:
            all_seed_rows.extend(seed_config.rows)
        if dim_config.seed_system_members:
            all_seed_rows.extend(build_system_member_rows(dim_config, df))
        if all_seed_rows:
            # Ahead of the seeds, so a rejected batch leaves no seed rows behind.
            require_merge_keys(df, list(dim_config.business_key), "business key")
            keys_checked = True
            df = add_previous_columns(spark, df, dim_config, ctx.target_path, ctx.target_handle)
            combined_seed = SeedConfig(
                on=seed_config.on if seed_config else "first_write",
                rows=all_seed_rows,
            )
            execute_seeds(
                spark,
                combined_seed,
                ctx.target_path,
                df.schema,
                handle=ctx.target_handle,
                layout=ctx.layout,
                stamp=ctx.seed_stamp(),
            )
            ctx.target_handle.refresh()

    was_first_write = not ctx.target_handle.exists()
    merge_result = execute_dimension_merge(
        spark,
        df,
        dim_builder,
        ctx.target_path,
        ctx.run_timestamp,
        handle=ctx.target_handle,
        stamp=ctx.commit_stamp,
        evolve=thread.target.drift.columns == "add",
        keys_checked=keys_checked,
        missing_columns=[*_unsent_columns(df.columns, drift_report), *ctx.warp_filled],
        layout=ctx.layout,
        owned=owned,
    )
    # Input-rows semantic. Quarantine-free merges need no new
    # action: transforms after the eager rows_after_transforms
    # count are column-only, so write-input rows equal it. With
    # quarantined rows the subtraction would lie — quarantine
    # frames are exploded one row per FAILED RULE, so a source
    # row failing two rules subtracts twice — and the input df
    # must be counted directly (exact beats cheap here). First
    # writes report the commit's own numOutputRows.
    if was_first_write:
        rows_written: int | None = merge_result.rows_inserted
    elif rows_quarantined or ctx.rows_rejected:
        rows_written = df.count()
    else:
        rows_written = rows_after_transforms

    return _WriteOutcome(
        df=df,
        rows_written=rows_written,
        warp_findings=warp_findings,
        drift_report=drift_report,
        audit_columns_applied=audit_columns_applied,
        output_schema=output_schema,
        output_sample=output_sample,
        scope_attributes={}
        if owned is None
        else owned.attributes(merge_result.rows_deleted if merge_result.counted else None),
    )


def _write_cdc(
    spark: SparkSession,
    thread: Thread,
    df: Any,
    load: LoadConfig,
    cdc: CdcConfig,
    ctx: _WriteContext,
) -> _WriteOutcome:
    """Apply a CDC change window to the target by merge.

    Skips target column mapping because ``execute_cdc_merge`` handles
    column selection internally (it retains the operation column).
    """
    audit_columns_applied: list[str] = []
    if ctx.audit_columns and ctx.audit_ctx is not None:
        df = inject_audit_columns(df, ctx.audit_columns, ctx.audit_ctx)
        audit_columns_applied = list(ctx.audit_columns)

    # Warp enforcement, drift detection, warp-only append
    engine_col_names = audit_columns_applied + _writer_managed_columns(thread, None)
    table = existing_target_schema(spark, ctx.target_path, ctx.target_handle)
    _check_merge(thread, df, table, ctx.resolved_warp, ctx)
    df, warp_findings, drift_report = _apply_warp_and_drift(
        spark, df, ctx.resolved_warp, thread, engine_col_names, ctx, table=table
    )

    cdc_write = _validate_cdc_write_config(thread)
    settle, output = None, df
    if table is not None and drift_report.type_mismatches:
        if thread.target.drift.data_type == "set_null":
            df = output = _settle_values(spark, thread, df, table, drift_report, ctx)
        else:
            # The merge judges each key's latest change; exports get every change that fits.
            settle = partial(_settle_window, spark, thread, table, drift_report, ctx)
            columns = resolve_cdc_columns(cdc)
            op, delete = columns["operation_column"], columns["delete_value"]
            deletes = F.col(op) == delete if op and delete else None
            retyped = retyped_columns(df, table, drift_report)
            output = loadable_rows(df, retyped, deletes, _settled_keys(thread, ctx))
            output = settle_copies(output, thread, ctx.key_inputs)

    output, output_schema, output_sample = _capture_output(output, thread, ctx)
    if settle is None:
        df = output
    seed_config = thread.target.seed
    if seed_config is not None:
        # Ahead of the seeds, so a rejected window leaves no seed rows behind.
        require_cdc_keys(df, cdc_write, cdc, load)
    seeded_first_write = seed_config is not None and seed_cdc_target(
        spark,
        df,
        seed_config,
        ctx.target_path,
        cdc_write,
        cdc,
        ctx.target_handle,
        layout=ctx.layout,
        stamp=ctx.seed_stamp(),
    )
    cdc_counts = execute_cdc_merge(
        spark,
        df,
        ctx.target_path,
        cdc_write,
        cdc,
        load_config=load,
        handle=ctx.target_handle,
        evolve=thread.target.drift.columns == "add",
        seeded_first_write=seeded_first_write,
        keys_checked=seed_config is not None,
        settle=settle,
        layout=ctx.layout,
        stamp=ctx.commit_stamp,
        roles=_column_roles(
            thread, ctx.key_inputs, _whole_columns_unsent(df.columns, drift_report, ctx)
        ),
    )
    return _WriteOutcome(
        df=output,
        rows_written=sum(cdc_counts.values()),
        warp_findings=warp_findings,
        drift_report=drift_report,
        audit_columns_applied=audit_columns_applied,
        output_schema=output_schema,
        output_sample=output_sample,
        cdc_counts=cdc_counts,
    )


def _write_standard(
    spark: SparkSession, thread: Thread, df: Any, ctx: _WriteContext
) -> _WriteOutcome:
    """Shape, seed, and write the target with the thread's write mode."""
    df, warp_findings, drift_report, audit_columns_applied = _shape_for_target(
        df,
        thread,
        spark,
        ctx.target_handle,
        ctx.target_path,
        ctx.resolved_warp,
        ctx.audit_columns,
        ctx.audit_ctx,
        _writer_managed_columns(thread, None),
        ctx,
    )
    df, output_schema, output_sample = _capture_output(df, thread, ctx)

    # General seed phase (non-dimension)
    seed_config = thread.target.seed
    unsent = _whole_columns_unsent(df.columns, drift_report, ctx)
    owned = _owned_rows(spark, thread, df, ctx, unsent, seeding=seed_config is not None)
    keys_checked = False
    if seed_config is not None:
        if thread.write is not None and thread.write.mode == "merge" and thread.write.match_keys:
            # Ahead of the seeds, so a rejected batch leaves no seed rows behind.
            require_merge_keys(df, thread.write.match_keys, "match key")
            keys_checked = True
        execute_seeds(
            spark,
            seed_config,
            ctx.target_path,
            df.schema,
            handle=ctx.target_handle,
            layout=ctx.layout,
            stamp=ctx.seed_stamp(),
        )
        ctx.target_handle.refresh()

    counts = MergeCounts()
    rows_written = write_target(
        spark,
        df,
        thread.target,
        thread.write,
        ctx.target_path,
        handle=ctx.target_handle,
        stamp=ctx.commit_stamp,
        keys_checked=keys_checked,
        layout=ctx.layout,
        roles=_column_roles(thread, ctx.key_inputs, unsent),
        counts=counts,
        owned=owned,
    )
    return _WriteOutcome(
        df=df,
        rows_written=rows_written,
        rows_unchanged=counts.unchanged,
        scope_attributes={} if owned is None else owned.attributes(counts.removed),
        skipped=counts.skipped,
        warp_findings=warp_findings,
        drift_report=drift_report,
        audit_columns_applied=audit_columns_applied,
        output_schema=output_schema,
        output_sample=output_sample,
    )


def _run_post_write_checks(
    spark: SparkSession,
    thread: Thread,
    written: _WriteOutcome,
    target_path: str,
    resolved_warp: WarpConfig | None,
    *,
    node: str,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
) -> list[Diagnostic]:
    """Run the fact sentinel advisory and auto Warp generation after a write.

    Each runs under its own action span, ``check:fact_sentinel`` and
    ``check:auto_warp``; an advisory that fails finishes its span as ERROR
    and is reported, never raised.

    Returns:
        The advisory diagnostics for the thread's node: ``E114`` per FK
        column with no sentinel values, ``E124`` when the advisory could not
        run.
    """
    found: list[Diagnostic] = []
    # Step 13b — post-write fact sentinel advisory. Runs against
    # the written table, where columnar stats make per-column
    # scans cheap. Advisory only: failures never block the run.
    fact_config = thread.target.fact
    if fact_config is not None and target_path:
        try:
            with action_span(collector, "check:fact_sentinel", parent_span_id):
                written_df = read_delta(spark, target_path)
                found = check_fact_sentinels(written_df, fact_config)
        except Exception as exc:
            logger.warning(
                "Post-write fact sentinel advisory failed for thread '%s'",
                thread.name,
                exc_info=True,
            )
            found = [sentinel_check_failed(exc)]

    # Auto-generate warp after successful write (all paths)
    if thread.target.warp_mode == "auto" and not written.skipped:
        destination = _auto_warp_destination(thread, target_path)
        if destination is not None:
            with action_span(collector, "check:auto_warp", parent_span_id):
                auto_generate_warp(
                    written.df,
                    resolved_warp,
                    written.drift_report,
                    destination[1],
                    destination[0],
                    mark_new=thread.target.drift.columns == "add",
                )
    return _for_thread(thread, node, found)


def _for_thread(thread: Thread, node: str, found: Iterable[Diagnostic]) -> list[Diagnostic]:
    """Move diagnostics onto the thread's node, their messages naming the thread.

    Args:
        thread: The thread the diagnostics belong to.
        node: The thread's node path.
        found: Diagnostics raised below the thread (assertions, validation, checks).

    Returns:
        Copies with ``node`` set and the message prefixed ``Thread '<name>': ``.
    """
    return [
        replace(problem, message=f"Thread '{thread.name}': {problem.message}", node=node)
        for problem in found
    ]


def _persist_watermark(
    spark: SparkSession,
    thread: Thread,
    load_mode: str,
    watermark_store: WatermarkStore | None,
    new_hwm: str | None,
    *,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
) -> bool:
    """Persist the new high-water mark after a successful write.

    The store write runs under a ``watermark:persist`` action span.

    Returns:
        Whether a Watermark state was written.

    Raises:
        StateError: If the store write fails.
    """
    if (
        watermark_store is None
        or load_mode not in ("incremental_watermark", "cdc")
        or thread.load is None
        or new_hwm is None
    ):
        return False
    try:
        wm_type = thread.load.watermark_type or "timestamp"
        wm_col = thread.load.watermark_column or "_commit_version"

        new_state = WatermarkState(
            thread_name=thread.name,
            watermark_column=wm_col,
            watermark_type=wm_type,
            last_value=new_hwm,
            last_updated=datetime.now(UTC),
        )
        with action_span(collector, "watermark:persist", parent_span_id):
            watermark_store.write(spark, new_state)
        logger.debug(
            "Thread '%s': persisted HWM %s=%s",
            thread.name,
            wm_col,
            new_hwm,
        )
    except StateError:
        raise
    except Exception as e:
        raise StateError(
            f"Failed to persist watermark for thread '{thread.name}'",
            cause=e,
            thread_name=thread.name,
        ) from e
    return True


def _write_exports(
    spark: SparkSession,
    thread: Thread,
    written: _WriteOutcome,
    audit_ctx: AuditContext,
    registry: ConnectionRegistry,
    *,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
) -> list[ExportResult]:
    """Write the thread's exports from the write-ready frame.

    Each export is an ``export:<name>`` span under ``parent_span_id``; a
    failed export with ``on_failure: warn`` stays OK with a ``warning`` event.

    Raises:
        ExportError: If an export's connection can't be resolved (its cause
            carries the code: ``R201``, ``R203``, ``R207``, ``C403``) or an
            export aborts on failure.
    """
    # What a merge changed in the target isn't what an export holds; it counts its own rows.
    row_count = None if _merge_settings(thread) is not None else written.rows_written
    export_results: list[ExportResult] = []
    for export in resolve_exports(thread.exports or [], audit_ctx):
        with action_span(
            collector,
            f"export:{export.name}",
            parent_span_id,
            {"weevr.export.name": export.name, "weevr.export.type": export.type},
        ) as export_span:
            exp = export
            if export.connection:
                try:
                    path = registry.location(
                        export.connection, export.schema_override, export.table
                    )
                except ConfigLocationError as exc:
                    raise ExportError(
                        f"Export '{export.name}': {exc}",
                        thread_name=thread.name,
                        export_name=export.name,
                        export_type=export.type,
                    ) from exc
                exp = export.model_copy(update={"path": path})
            elif export.path:
                exp = export.model_copy(update={"path": resolve_fuse_path(export.path, spark)})
            result = write_export(spark, written.df, exp, row_count=row_count)
            export_results.append(result)
            if export_span is not None:
                export_span.set_attribute("weevr.export.status", result.status)
                if result.status == "warned":
                    export_span.add_event("warning", {"weevr.event.message": result.error or ""})
            if result.status == "aborted":
                raise ExportError(
                    f"Export '{export.name}' failed: {result.error}",
                    thread_name=thread.name,
                    export_name=export.name,
                    export_type=export.type,
                )
    return export_results


def _harvest_row_counts(
    transformed: _Transformed, reader: ObservationReader | None = None
) -> tuple[int, int]:
    """Rows read and rows after transforms, from eager counts or observations."""
    rows_read = transformed.rows_read
    rows_after_transforms = transformed.rows_after_transforms
    if transformed.rows_read_obs is not None:
        rr = read_observation(transformed.rows_read_obs, reader, "rows_read")
        rows_read = int(rr["n"]) if rr and rr.get("n") is not None else 0
    if transformed.rows_after_transforms_obs is not None:
        rat = read_observation(
            transformed.rows_after_transforms_obs, reader, "rows_after_transforms"
        )
        rows_after_transforms = int(rat["n"]) if rat and rat.get("n") is not None else 0
    return rows_read, rows_after_transforms


def _result_samples(
    output_sample: list[dict[str, Any]] | None,
    quarantine_sample: list[dict[str, Any]] | None,
) -> dict[str, list[dict[str, Any]]] | None:
    """Samples for display: output first, quarantine only alongside output."""
    if not output_sample:
        return None
    samples = {"output": output_sample}
    if quarantine_sample:
        samples["quarantine"] = quarantine_sample
    return samples


def _drift_report_dict(drift_report: DriftReport | None) -> dict[str, Any] | None:
    """The ThreadResult drift summary, present only when drift was detected."""
    if drift_report is None or not drift_report.has_drift:
        return None
    return {
        "extra_columns": drift_report.extra_columns,
        "missing_columns": drift_report.missing_columns,
        "type_mismatches": drift_report.type_mismatches,
        "widened_columns": drift_report.widened_columns,
        "baseline_source": drift_report.baseline_source,
        "outcomes": [outcome.model_dump() for outcome in drift_report.outcomes],
    }


def _finish_error_span(
    span_builder: SpanBuilder | None,
    collector: SpanCollector | None,
    message: str | None = None,
) -> None:
    """Close the thread span as ERROR with *message* and record it with the collector."""
    if span_builder is not None:
        span = span_builder.finish(status=SpanStatus.ERROR, status_message=message)
        if collector is not None:
            collector.add_span(span)


def _meta_for_resolve(
    thread: Thread, lookup_meta: dict[str, LookupMeta] | None
) -> dict[str, LookupMeta] | None:
    """Lookup facts keyed the way resolve steps look them up.

    Resolve steps fetch facts by the name they reference. A lookup-bound
    source alias that shadows a definition of the same name serves a
    different lookup's frame, so the definition's facts must not apply.
    """
    if not lookup_meta:
        return lookup_meta
    shadowing = {
        alias
        for alias, src in thread.sources.items()
        if src.lookup is not None and src.lookup != alias and alias in lookup_meta
    }
    if not shadowing:
        return lookup_meta
    return {name: meta for name, meta in lookup_meta.items() if name not in shadowing}


def resolve_with_block(
    thread: Thread,
    sources_map: dict[str, Any],
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
    observations: ObservationRegistry | None = None,
    lookup_meta: dict[str, LookupMeta] | None = None,
    lookups: dict[str, Any] | None = None,
    casts: CastChecks | None = None,
) -> dict[str, Any]:
    """Resolve with: block CTEs, registering each result in the source registry.

    Each CTE is evaluated in declaration order. The result of each CTE is
    added to the registry so that later CTEs (and the main pipeline) can
    reference it by name.

    When a ``collector`` is provided, a child span is emitted per CTE with
    ``weevr.cte.row_count``, ``weevr.cte.from`` and ``weevr.cte.step_count``
    attributes recorded on each. The row count is the CTE's cache action
    (collector-gated); a CTE that fails finishes its span as ERROR with the
    error as its status message.

    Args:
        thread: Thread configuration with a populated ``with_`` block.
        sources_map: Current source registry (sources + lookup DataFrames).
        collector: Optional span collector for telemetry.
        parent_span_id: Parent span ID to link CTE spans into the thread span.
        observations: Thread-level registry; each CTE's observations attach
            under its own scope and merge in for plan-wide unique names.
        lookup_meta: Materialization-time lookup facts for resolve steps.
        lookups: Lookup DataFrames visible to resolve steps, by name.
        casts: The thread's casts, to trace a Spark error to the one behind it.

    Returns:
        An enriched copy of ``sources_map`` with each CTE result registered
        under its declared name.
    """
    enriched: dict[str, Any] = dict(sources_map)
    for cte_name, cte in thread.with_.items():  # type: ignore[union-attr]
        with action_span(
            collector,
            f"cte:{cte_name}",
            parent_span_id,
            {"weevr.cte.from": cte.from_, "weevr.cte.step_count": len(cte.steps)},
        ) as cte_span:
            if cte.from_ not in enriched:
                raise ExecutionError(
                    f"with: CTE '{cte_name}' references '{cte.from_}' "
                    f"which is not in loaded sources. "
                    f"Available: {sorted(enriched)}"
                )
            cte_df = enriched[cte.from_]
            cte_registry = (
                ObservationRegistry(scope=cte_name, step_rows=observations.step_rows)
                if observations is not None
                else None
            )
            cte_df = run_pipeline(
                cte_df,
                cte.steps,
                enriched,
                lookups=lookups,
                observations=cte_registry,
                lookup_meta=lookup_meta,
                casts=casts,
                scope=cte_name,
            )
            if observations is not None and cte_registry is not None:
                observations.merge(cte_registry)
            enriched[cte_name] = cte_df

            if cte_span is not None:
                # Collector-gated: the count exists only for the CTE span
                # attribute — collector-less runs pay no CTE action at all
                cte_span.set_attribute("weevr.cte.row_count", cte_df.count())

    return enriched


SEED_WATERMARK_DOCS = (
    "https://ardent-data.github.io/weevr/concepts/idempotency/#seed-or-reset-a-watermark"
)


def _reconcile_stamped_hwm(
    spark: SparkSession,
    thread: Thread,
    prior_state: WatermarkState | None,
    target_handle: TargetHandle,
    target_path: str,
) -> WatermarkState | None:
    """Recover the HWM from the target's commit when the state store lags it.

    An incremental append stamps its new HWM into the commit. When the
    state save after that commit failed, the store is older than the commit
    and its value is behind; the stamped value is used instead. A store
    updated after the commit (a normal run, or a manual reset) wins.

    A first run with no stored and no stamped HWM into a target that already
    holds rows would re-append everything, so it fails before writing.

    Args:
        spark: Active SparkSession.
        thread: Thread configuration (incremental_watermark, append).
        prior_state: The state store's value, or None.
        target_handle: Pre-resolved target handle.
        target_path: Resolved target path or alias.

    Returns:
        The state to read from.

    Raises:
        StateError: On a first run into a non-empty target with no HWM.
    """
    from weevr.state.hwm import as_utc, hwm_is_newer

    load = thread.load
    if load is None or not target_handle.exists():
        return prior_state
    wm_type = load.watermark_type or "timestamp"
    stamped = target_handle.latest_stamped_hwm(thread.name)
    if stamped is not None:
        value, committed_at = stamped
        if prior_state is None or (
            as_utc(committed_at) > as_utc(prior_state.last_updated)
            and hwm_is_newer(value, prior_state.last_value, wm_type)
        ):
            logger.info(
                "Thread '%s': watermark recovered from the target commit at %s: %s "
                "(state store had %s)",
                thread.name,
                committed_at,
                value,
                prior_state.last_value if prior_state else None,
            )
            return WatermarkState(
                thread_name=thread.name,
                watermark_column=load.watermark_column or "",
                watermark_type=wm_type,
                last_value=value,
                last_updated=as_utc(committed_at),
            )
        return prior_state
    if prior_state is None and _target_has_rows(spark, target_path):
        history_note = (
            " Its commit history can't be read, so a stamped watermark may exist; retry "
            "once the history is readable. Otherwise:"
            if target_handle.history_read_failed()
            else ""
        )
        raise StateError(
            f"Thread '{thread.name}' has no stored watermark, but its append target "
            f"'{target_path}' already holds rows; a first run would re-append the whole "
            f"source.{history_note} Seed the watermark, or truncate the target for a full "
            f"reload: {SEED_WATERMARK_DOCS}",
            thread_name=thread.name,
        )
    return prior_state


def _target_has_rows(spark: SparkSession, target_path: str) -> bool:
    """Whether the target table holds at least one row (a one-row probe)."""
    from weevr.delta import is_table_alias

    reader = spark.read.format("delta")
    table = reader.table(target_path) if is_table_alias(target_path) else reader.load(target_path)
    return table.limit(1).count() > 0


def _writer_managed_columns(thread: Thread, dim_builder: Any) -> list[str]:
    """Columns the writer adds or consumes itself, which are never drift.

    The soft-delete column (from ``write`` or the dimension's overrides)
    exists in the table but not in the working DataFrame, and so do
    ``previous_columns`` outputs; generated keys, hashes and SCD columns are in
    both once the table has them; CDC operation and
    change-feed metadata columns exist in the DataFrame but not the table.

    Args:
        thread: Thread configuration.
        dim_builder: The dimension merge builder, or None.

    Returns:
        Column names to exclude from drift detection.
    """
    managed = generated_columns(thread)
    if thread.write is not None and thread.write.soft_delete_column:
        managed.append(thread.write.soft_delete_column)
    if dim_builder is not None:
        dim_soft_delete = dim_builder.build_write_config().soft_delete_column
        if dim_soft_delete:
            managed.append(dim_soft_delete)
    return managed + _change_columns(thread)


def _change_columns(thread: Thread) -> list[str]:
    """The columns of a change feed that describe the change and aren't written."""
    if thread.load is None or thread.load.mode != "cdc" or thread.load.cdc is None:
        return []
    op_col = resolve_cdc_columns(thread.load.cdc)["operation_column"]
    metadata = ["_change_type", "_commit_version", "_commit_timestamp"]
    return [*metadata, op_col] if op_col else metadata


def _column_roles(thread: Thread, inputs: KeyInputs, unsent: Collection[str] = ()) -> ColumnRoles:
    """The columns a merge treats by what they are."""
    detection = thread.keys.change_detection if thread.keys is not None else None
    roles = ColumnRoles(
        audit=tuple(thread.target.audit_columns or ()),
        kept_audit=thread.target.kept_audit_columns(),
        change_hash=detection.name if detection is not None else None,
        unsent=unsent,
    )
    write = _merge_settings(thread)
    if detection is None or thread.keys is None or write is None:
        return roles
    # The hash names the output's columns; the mapping can store one under another name.
    homes = tuple(
        inputs[name].home if name in inputs else name for name in dict.fromkeys(detection.columns)
    )
    if all(rule_for(home, write, roles) is None for home in homes):
        return roles
    return replace(roles, stored_hash=StoredHash(detection, thread.keys.hash_encoding, homes))


def _merge_settings(thread: Thread) -> WriteConfig | None:
    """The ``write`` block of a plain or change-feed merge; ``None`` for any other write."""
    write = thread.write
    merges = write is not None and write.mode == "merge" and thread.target.dimension is None
    return write if merges else None


def _check_merge(
    thread: Thread,
    df: Any,
    table: StructType | None,
    resolved_warp: WarpConfig | None,
    ctx: _WriteContext,
) -> None:
    """Stop a merge that can't follow its ``write`` settings, before drift handling saves rows."""
    from weevr.config.warp import build_effective_warp

    write = _merge_settings(thread)
    if write is None:
        return
    consumed = folded(_change_columns(thread))
    output = StructType([f for f in df.schema.fields if f.name.lower() not in consumed])
    added = None
    if resolved_warp is not None:
        added = warp_table_schema(build_effective_warp(resolved_warp.columns, [], []))
    stored = None
    if thread.target.drift.columns == "add":
        stored = [name for schema in (output, table, added) if schema for name in schema.names]
    elif table is None and added is not None:
        # The warp says which columns a new table gets; drift handling drops the others.
        own = [*_writer_managed_columns(thread, None), *(thread.target.audit_columns or ())]
        stored = [*added.names, *own]
    roles = _column_roles(thread, ctx.key_inputs)
    check_merge(write, output, table, roles, added=added, stored=stored)


def _ruled_columns(thread: Thread, table: StructType | None) -> list[str]:
    """The table's columns that an update rule of the thread's merge covers."""
    write = _merge_settings(thread)
    if write is None or table is None:
        return []
    roles = _column_roles(thread, {})
    return [name for name in table.names if rule_for(name, write, roles) is not None]


def _whole_columns_unsent(
    columns: list[str], drift_report: DriftReport, ctx: _WriteContext
) -> list[str]:
    """The columns the output lacked altogether, filled with null or the warp's default.

    A struct that lacks only a field was sent.
    """
    names = folded(columns)
    return [
        *(name for name in drift_report.missing_columns if name.lower() in names),
        *ctx.warp_filled,
    ]


def _unsent_columns(columns: list[str], drift_report: DriftReport) -> list[str]:
    """The columns the output lacked, in whole or in part.

    A struct with a missing field is only partly known, so the whole column counts.
    """
    names = folded(columns)
    return [
        path if path.lower() in names else re.split(r"[.\[{]", path)[0]
        for path in drift_report.missing_columns
    ]


def _keep_for_failure(thread: Thread, ctx: _WriteContext, found: list[Diagnostic]) -> None:
    """Keep drift diagnostics for the thread's node in case the write then fails.

    A failed thread's node is built from its collector; a successful one gets
    them from the drift report.
    """
    if ctx.collector is not None:
        for problem in _for_thread(thread, thread.qualified_key or thread.name, found):
            ctx.collector.add_diagnostic(ctx.span_id, problem)


def _settle_values(
    spark: SparkSession,
    thread: Thread,
    df: Any,
    table: StructType,
    drift_report: DriftReport,
    ctx: _WriteContext,
    always_load: Any = None,
) -> Any:
    """Apply ``drift.data_type`` to the columns whose type doesn't fit.

    Rejected rows are saved before the target is written, so rows that can't
    be kept stop the thread first, and are reported only once they are saved.

    Returns:
        The rows to load, with the target's types.
    """
    columns = retyped_columns(df, table, drift_report)
    option = thread.target.drift.data_type
    if option == "set_null":
        fitted = null_unfit_values(df, columns)
    else:
        fitted = reject_unfit_rows(
            df,
            columns,
            keep=option == "quarantine",
            always_load=always_load,
            keys=_settled_keys(thread, ctx),
        )
    # A key that copies its column's value holds what the column does.
    fitted.df = settle_copies(fitted.df, thread, ctx.key_inputs)
    ctx.cleanup.drift_frame = fitted.cached
    drift_report.outcomes.append(
        DriftOutcome(
            kind="data_type",
            setting=option,
            action=option,
            columns=[column.name for column in columns],
            rows=fitted.rows_unfit,
        )
    )
    ctx.rows_rejected = fitted.rows_rejected
    found = list(fitted.diagnostics)
    if fitted.rejected is not None:
        folder = save_rejects(
            spark,
            ctx.quarantine_store,
            Rejects(
                # A CDC window carries marks of the engine's own.
                frame=fitted.rejected.drop(*CDC_MARKS),
                kind="type",
                rows=fitted.rows_rejected,
                reasons=[QuarantineReason(name=name, rows=n) for name, n in fitted.unfit.items()],
            ),
            thread=thread.name,
            target=ctx.target_path,
            audit_run_id=ctx.commit_stamp.run_id,
        )
        ctx.rows_quarantined = fitted.rows_rejected
        found.append(quarantined(fitted, folder))
    drift_report.diagnostics += found
    _keep_for_failure(thread, ctx, found)
    for problem in found:
        logger.warning("Thread '%s': %s", thread.name, problem.message)
    return fitted.df


def _settled_keys(thread: Thread, ctx: _WriteContext) -> set[str]:
    """The columns every change must fit: the match keys, and what they are made from."""
    match_keys = thread.write.match_keys if thread.write is not None else None
    return with_key_inputs(match_keys or [], thread, ctx.key_inputs)


def _settle_window(
    spark: SparkSession,
    thread: Thread,
    table: StructType,
    drift_report: DriftReport,
    ctx: _WriteContext,
    window: Any,
    deletes: Any,
) -> Any:
    """:func:`_settle_values` for a CDC window reduced to one row per key; deletes always apply."""
    return _settle_values(spark, thread, window, table, drift_report, ctx, deletes)


def _drift_baseline(
    spark: SparkSession,
    target_path: str,
    target_handle: TargetHandle,
    resolved_warp: WarpConfig | None,
) -> DriftBaseline:
    """The existing table and the warp, as the output is compared with them."""
    return DriftBaseline(
        table=existing_target_schema(spark, target_path, target_handle),
        warp=None if resolved_warp is None else [c.name for c in resolved_warp.columns],
    )


def _discarded_columns(
    spark: SparkSession,
    thread: Thread,
    columns: list[str],
    target_path: str,
    target_handle: TargetHandle,
    resolved_warp: WarpConfig | None,
) -> set[str]:
    """Columns drift handling will leave out of the load, known before hashes are computed.

    A column ``target.columns`` declares, or names in an expression, isn't
    one of them: it reaches the target through the mapping. The names are
    looked up as words in the expression's text, so a column is at worst kept
    in the hash without need.

    Returns:
        The columns; empty unless ``drift.columns`` is ``discard`` and a
        change-detection group picks its columns automatically.
    """
    dimension = thread.target.dimension
    groups = (dimension.change_detection or {}).values() if dimension is not None else ()
    if thread.target.drift.columns != "discard" or all(g.columns != "auto" for g in groups):
        return set()
    baseline = _drift_baseline(spark, target_path, target_handle, resolved_warp)
    mapped = thread.target.columns or {}
    used = " ".join(str(mapping.expr) for mapping in mapped.values() if mapping.expr is not None)
    managed = {*_writer_managed_columns(thread, None), *(thread.target.audit_columns or {})}
    return {
        name
        for name in new_columns(columns, thread.target.drift, baseline, managed)
        if name.lower() not in folded(mapped)
        and not re.search(rf"(?<!\w){re.escape(name)}(?!\w)", used, re.IGNORECASE)
    }


def _shape_for_target(
    df: Any,
    thread: Thread,
    spark: SparkSession,
    target_handle: TargetHandle,
    target_path: str,
    resolved_warp: Any,
    audit_columns: Mapping[str, AuditEntry] | None,
    audit_ctx: Any,
    managed_columns: list[str],
    ctx: _WriteContext,
) -> tuple[Any, list[dict[str, str]], Any, list[str]]:
    """Map, audit, and drift-check the working DataFrame for a mapped write.

    Auto mapping's narrowing to the existing table's columns is deferred
    until after drift handling, so drift sees new output columns on an
    existing table. Columns added after mapping (audit, warp-only) are kept.

    Args:
        df: Working DataFrame.
        thread: Thread configuration.
        spark: Active SparkSession.
        target_handle: Pre-resolved target handle.
        target_path: Resolved target path or alias.
        resolved_warp: Resolved WarpConfig, or None.
        audit_columns: Audit column expressions, if configured.
        audit_ctx: Audit context for expression resolution.
        managed_columns: Writer-managed columns excluded from drift.
        ctx: The write context, for the rows whose values don't fit.

    Returns:
        ``(df, warp findings, drift report, audit columns applied)``.
    """
    # One read of the existing table's schema serves drift and narrowing
    table = existing_target_schema(spark, target_path, target_handle)
    df = apply_target_mapping(
        df, thread.target, spark, handle=target_handle, narrow=False, casts=ctx.casts
    )
    mapped_cols = set(df.columns)
    audit_applied: list[str] = []
    if audit_columns and audit_ctx is not None:
        df = inject_audit_columns(df, audit_columns, audit_ctx)
        audit_applied = list(audit_columns)
    _check_merge(thread, df, table, resolved_warp, ctx)

    # Warp enforcement, drift detection, warp-only append
    df, warp_findings, drift_report = _apply_warp_and_drift(
        spark,
        df,
        resolved_warp,
        thread,
        audit_applied + managed_columns,
        ctx,
        table=table,
    )
    if table is not None and drift_report.type_mismatches:
        df = _settle_values(spark, thread, df, table, drift_report, ctx)
    keep = [c for c in df.columns if c not in mapped_cols]
    if thread.target.drift.columns == "add":
        # The write adds these to the table
        keep += drift_report.extra_columns
    df = narrow_to_target(df, thread.target, None if table is None else table.names, keep=keep)
    return df, warp_findings, drift_report, audit_applied


def _auto_warp_destination(thread: Thread, target_path: str | None) -> tuple[str, str] | None:
    """Return the ``(directory, file stem)`` an auto-generated warp is written to.

    A loaded thread updates the warp it loaded, else writes
    ``<target name>.warp`` beside its config file, where the next load
    discovers it. The loader rejects ``warp_mode: auto`` on a read-only
    source (C493), so a read-only binding here comes from a thread built by
    hand and is skipped with a warning. A thread built without the loader
    writes beside a local path target and is skipped with a warning for an
    alias or remote target.

    Args:
        thread: Thread configuration, with the loader's warp binding if any.
        target_path: Resolved target path or alias.

    Returns:
        ``(directory, stem)``, or None when nothing should be written.
    """
    from weevr.config.warp import target_warp_name

    binding = thread.warp_binding
    if binding is None:
        # Only a local path target has a meaningful directory to write beside;
        # an alias or a remote URI would land in the working directory or a
        # mangled path.
        if thread.target.alias or not target_path or "://" in target_path:
            logger.warning(
                "Thread '%s': warp_mode 'auto' skipped — load the config through "
                "Context or load_config to write the warp beside the thread file",
                thread.name,
            )
            return None
        return (str(Path(target_path).parent), thread.name)
    if not binding.writable:
        logger.warning(
            "Thread '%s': warp_mode 'auto' skipped — the project location %s is not "
            "writable from the engine",
            thread.name,
            binding.thread_dir,
        )
        return None
    if binding.warp_file is not None:
        warp_file = Path(binding.warp_file)
        return (str(warp_file.parent), warp_file.stem)
    return (binding.thread_dir, target_warp_name(thread.target) or thread.name)


def _apply_warp_and_drift(
    spark: SparkSession,
    df: Any,
    resolved_warp: WarpConfig | None,
    thread: Thread,
    engine_col_names: list[str],
    ctx: _WriteContext,
    table: StructType | None = None,
) -> tuple[Any, list[dict[str, str]], DriftReport]:
    """Fill in the warp's defaults, handle drift, and check the output against the warp.

    Called after audit column injection, before writing. The defaults come
    first, so a column the warp adds follows the same column and type rules as
    one the output sends. The warp check reads the output as the thread
    produced it.

    Args:
        spark: Active SparkSession.
        df: Working DataFrame.
        resolved_warp: Resolved WarpConfig, or None.
        thread: Thread configuration.
        engine_col_names: Engine-managed column names (audit, SCD, etc.).
        ctx: The write context, which keeps what is found if the thread fails.
        table: The existing target table's schema; None when it doesn't exist.

    Returns:
        Tuple of (modified df, warp findings, drift report).
    """
    from weevr.config.warp import build_effective_warp

    # Include _weevr_-prefixed engine columns (SCD, soft-delete)
    # consistently across all write paths
    weevr_cols = [c for c in df.schema.names if c.startswith("_weevr_")]
    all_engine = list(set(engine_col_names + weevr_cols))

    produced = df
    warp_only: list[WarpColumn] = []
    if resolved_warp is not None:
        warp_only = build_effective_warp(resolved_warp.columns, df.columns, all_engine).warp_only
        # A generated column the output doesn't have yet is the writer's to add. It
        # creates a previous_columns output too, in the type the warp gives it here.
        dimension = thread.target.dimension
        previous = folded((dimension.previous_columns or {}) if dimension is not None else ())
        managed = folded(all_engine) - previous
        payload = [c for c in warp_only if c.name.lower() not in managed]
        ctx.warp_filled = [c.name for c in payload]
        df = append_warp_only_columns(df, payload, table)

    df, drift_report = handle_drift(
        df,
        thread.target.drift,
        DriftBaseline(
            table=table,
            warp=None if resolved_warp is None else [c.name for c in resolved_warp.columns],
        ),
        engine_columns=all_engine,
        kept_columns=_ruled_columns(thread, table),
    )
    _keep_for_failure(thread, ctx, drift_report.diagnostics)

    warp_findings: list[dict[str, str]] = []
    if resolved_warp is not None:
        warp_findings = enforce_warp(
            produced,
            resolved_warp,
            thread.target.on_warp_violation,
            engine_columns=all_engine,
            warp_only_columns=[c.name for c in warp_only],
        )
    if table is not None:
        # Ahead of the widening and the write. Settings changed by storage.reconcile stay.
        _require_variants_allowed(thread, df, table, ctx)
    if table is not None and thread.target.drift.data_type == "widen":
        table = _widen_columns(spark, thread, df, table, drift_report, ctx, all_engine)
    elif (
        table is not None
        and thread.target.drift.columns == "add"
        and (grown := silently_widened(df, table, _unsettled(all_engine, thread, ctx)))
        and ctx.target_handle.can_widen()
    ):
        raise generated_type_error(grown, drift_report, thread.target.drift.data_type)
    skip = [*all_engine, *drift_report.type_mismatches]
    return conform_types(df, table, skip), warp_findings, drift_report


def _require_variants_allowed(
    thread: Thread, df: Any, table: StructType, ctx: _WriteContext
) -> None:
    """Stop before the output gives an existing table its first VARIANT column.

    The table's columns decide, not its Delta features: a table keeps the
    feature after its last such column is gone, and is read by everyone again.

    Raises:
        ExecutionError: ``E143``, unless the target allows it, the table has
            such a column already, or this run created it.
    """
    variants = variant_columns(df.schema)
    if not variants or thread.target.allow_variant or ctx.table_created:
        return
    if not variant_columns(table):
        raise variant_upgrade_blocked(thread.name, ctx.target_path, variants)


def _unsettled(columns: list[str], thread: Thread, ctx: _WriteContext) -> list[str]:
    """``columns`` without the copied keys that are cast with their column before the write."""
    settled = folded(judged_copies(thread, ctx.key_inputs))
    return [name for name in columns if name.lower() not in settled]


def _widen_columns(
    spark: SparkSession,
    thread: Thread,
    df: Any,
    table: StructType,
    report: DriftReport,
    ctx: _WriteContext,
    engine_col_names: list[str],
) -> StructType:
    """Change the table's columns that are too narrow for the output, before the write.

    A ``previous_columns`` output widens with the column it tracks, and so does a
    key that copies its column's value. The changes
    are commits of their own. The batch's keys are checked first, so a batch the
    merge would refuse changes nothing; a write that fails later leaves the
    table widened.

    Returns:
        The table's schema after the changes.

    Raises:
        SchemaDriftError: ``E127`` when the table doesn't allow it: type
            widening is off, the change could alter a generated key, or Delta
            rejects it.
        ExecutionError: When a key column of a merge is null or repeated.
    """
    dimension = thread.target.dimension
    followers = (dimension.previous_columns if dimension is not None else None) or {}
    # A copied key holds its column's own value, so it widens like any other column.
    copied = _copied_keys(thread)
    others = [name for name in engine_col_names if name.lower() not in copied]
    plan = plan_widening(df, table, others, followers)
    carried = _carried_columns(thread, table, report, ctx)
    # A column that repeats another's value may have a type of its own already. That is only
    # in the way when the other column changes, or isn't there to hold the value.
    repeats = {key: column for key, column in copied.items() if column in carried}
    kept = folded(table.names)
    repeats |= {n.lower(): c.lower() for n, c in followers.items() if c.lower() in kept}
    widened = folded(change.column for change in plan)
    stuck = [
        change
        for change in stuck_columns(df, table, others, followers)
        if change.column.lower() not in repeats or repeats[change.column.lower()] in widened
    ]
    if stuck:
        raise widening_failed(stuck, report, "Delta can't change the column to such a type")
    if not plan:
        return table
    if not ctx.target_handle.can_widen():
        reason = "type widening is off on the table; turn it on, or set storage.reconcile: true"
        raise widening_failed(plan, report, reason)
    rekeyed, hidden = _widenings_that_change_keys(thread, plan, carried)
    if rekeyed:
        made = "a generated key is made from it"
        if hidden:
            made = (
                f"a generated key is made from {', '.join(hidden)}, which no column of the target "
                f"holds as it is"
            )
        reason = (
            f"{made}, and stored rows might no longer match; only a whole number can grow there, "
            f"so cast the column to the target's type in the thread"
        )
        raise widening_failed(rekeyed, report, reason)
    matched = _matched_columns(thread)
    unequal = [c for c in plan if c.column.lower() in matched and isinstance(c.old, FloatType)]
    if unequal:
        reason = (
            "rows are matched on it, and a double isn't equal to the float it was stored as (0.1); "
            "cast it to the target's type in the thread"
        )
        raise widening_failed(unequal, report, reason)
    timed = [c for c in plan if isinstance(c.new, TimestampNTZType)]
    if timed and not ctx.target_handle.has_feature("timestampNtz"):
        raise widening_failed(timed, report, "the table doesn't have the timestampNtz feature")
    _require_batch_keys(thread, df)
    done: list[Widening] = []
    try:
        for change in plan:
            widen_column(spark, ctx.target_path, change.path, change.new.simpleString())
            done.append(change)
    except Exception as exc:
        made = [record_widening(done, report)] if done else []
        failed = widening_failed(plan[len(done) :], report, failure_reason(exc), made)
        raise failed from exc
    _keep_for_failure(thread, ctx, [record_widening(done, report)])
    return existing_target_schema(spark, ctx.target_path, ctx.target_handle) or table


def _copied_keys(thread: Thread) -> dict[str, str]:
    """Each key that is its column's own value, with that column; names folded."""
    return {
        key.output_column.lower(): key.input_columns[0].lower()
        for key in generated_keys(thread)
        if copies_value(key)
    }


def _carried_columns(
    thread: Thread, table: StructType, report: DriftReport, ctx: _WriteContext
) -> dict[str, set[str]]:
    """The output's columns whose own value reaches the table, with the columns that get it.

    Named as the output has them before ``target.columns`` maps it, folded. A
    column is left out when it is discarded, only used in an expression, or cast
    under another name; so is a table column the output doesn't send, which is
    null or a warp default.
    """
    unsent = folded([*report.missing_columns, *ctx.warp_filled])
    added = report.extra_columns if thread.target.drift.columns == "add" else []
    mapped = {name.lower(): m for name, m in (thread.target.columns or {}).items()}
    carried: dict[str, set[str]] = {}
    for name in folded([*table.names, *added]) - unsent:
        mapping = mapped.get(name)
        source = source_column(name, mapping)
        if mapping is not None and mapping.type is not None and source != name:
            continue
        carried.setdefault(source, set()).add(name)
    return carried


def _widenings_that_change_keys(
    thread: Thread, plan: Sequence[Widening], carried: dict[str, set[str]]
) -> tuple[list[Widening], list[str]]:
    """The changes that could alter a key made from a column's text: a hash, or joined text.

    Only an integer that becomes a larger integer is sure to read the same. When
    no column of the target carries a key's input, nothing shows the input's
    type, and any change could be the input's.

    Args:
        thread: Thread configuration.
        plan: The changes the output needs.
        carried: What :func:`_carried_columns` returns.

    Returns:
        The changes, and the key inputs the target doesn't carry. The changes
        are to any column when there are such inputs.
    """
    copied = _copied_keys(thread)
    made = [k for k in generated_keys(thread) if not copies_value(k)]
    outputs = folded(key.output_column for key in made)
    inputs: set[str] = set()
    hidden: list[str] = []
    for column in dict.fromkeys(column for key in made for column in key.input_columns):
        # The input, what it was copied from, and its copies: one value under several names.
        names = {column.lower()}
        while more := {n for pair in copied.items() if names & set(pair) for n in pair} - names:
            names |= more
        if names & outputs:
            continue  # Another made key, whose own inputs are looked at.
        shown = set().union(*(carried.get(name, set()) for name in names))
        inputs |= shown
        if not shown:
            hidden.append(column)
    changes = [c for c in plan if not c.grows_a_whole_number]
    if not hidden:
        changes = [c for c in changes if c.column.lower() in inputs]
    return changes, hidden


def _matched_columns(thread: Thread) -> set[str]:
    """The columns a merge finds the stored row by."""
    if thread.target.dimension is not None:
        return folded(thread.target.dimension.business_key)
    write = thread.write
    merges = write is not None and write.mode == "merge"
    return folded(write.match_keys or ()) if write is not None and merges else set()


def _require_batch_keys(thread: Thread, df: Any) -> None:
    """Run the write route's own key checks on the batch, before the table is changed for it."""
    dimension, write, load = thread.target.dimension, thread.write, thread.load
    if dimension is not None:
        require_merge_keys(df, list(dimension.business_key), "business key")
    elif load is not None and load.mode == "cdc" and load.cdc is not None:
        require_cdc_keys(df, _validate_cdc_write_config(thread), load.cdc, load)
    elif write is not None and write.mode == "merge" and write.match_keys:
        require_merge_keys(df, write.match_keys, "match key")


def _build_thread_variable_context(thread: Thread) -> VariableContext:
    """Build a VariableContext from thread-level variable definitions.

    If the thread declares variables, those are used. Otherwise an empty
    context is returned so that hook steps have a valid context to work with.

    Args:
        thread: Thread configuration with optional variables.

    Returns:
        VariableContext initialized from thread variables.
    """
    if thread.variables:
        return VariableContext(dict(thread.variables))
    return VariableContext(None)


def _build_audit_context(
    thread: Thread,
    weave_name: str,
    loom_name: str,
    run_timestamp: str,
    run_id: str,
) -> AuditContext:
    """Build an AuditContext for context variable resolution.

    ``weave_name`` and ``loom_name`` are empty when the thread runs outside
    a weave or loom; the commit lineage stamp uses the same values.
    """
    primary_alias = next(iter(thread.sources))
    primary_source = thread.sources[primary_alias]
    return AuditContext(
        thread_name=thread.name,
        thread_qualified_key=thread.qualified_key,
        thread_source=primary_source.alias,
        thread_sources_json=build_sources_json(thread.sources),
        weave_name=weave_name,
        loom_name=loom_name,
        run_timestamp=run_timestamp,
        run_id=run_id,
    )


def _validate_cdc_write_config(thread: Thread) -> WriteConfig:
    """Validate and return write config for CDC merge, failing fast if misconfigured."""
    if thread.write is None:
        raise ExecutionError(
            "CDC mode requires a 'write' config with mode='merge' and 'match_keys'",
            thread_name=thread.name,
        )
    if not thread.write.match_keys:
        raise ExecutionError(
            "CDC mode requires 'match_keys' on write config",
            thread_name=thread.name,
        )
    return thread.write


def _read_source_via_registry(
    spark: SparkSession,
    alias_name: str,
    source: Any,
    registry: ConnectionRegistry,
    cache_registry: CacheManager | None,
) -> Any:
    """Serve a source from the weave cache registry, or read it directly.

    Registry consultation is strictly the thread-target read path (the
    lookup lane has its own materialization); a hit hands back the
    producer's post-write snapshot with the source's own dedup applied —
    identical to what a direct read would see absent interleaved writers.
    Plan-time validation rejects unordered same-target writers across
    alias, path, AND connection declaration forms; the one residual is
    FUSE-vs-abfss notation for the same table, which plan time cannot
    unify (no session) — such pairs miss the registry rather than hit it
    wrongly, and their scheduling blindness predates the registry.
    """
    if cache_registry is not None and (source.type == "delta" or source.connection):
        identity = resolve_target_identity(
            spark,
            alias=source.alias,
            path=source.path,
            connection=source.connection,
            table=source.table,
            schema_override=source.schema_override,
            registry=registry,
        )
        hit = cache_registry.get(identity)
        if hit is not None:
            logger.debug("Source '%s' served from cache registry", alias_name)
            return apply_source_dedup(hit, source)
    return read_source(spark, alias_name, source, registry=registry)


def _key_telemetry(thread: Thread) -> tuple[dict[str, str] | None, str | None]:
    """How the thread's key columns are derived, and the encoding its hashes use.

    The dimension block governs a dimension target; otherwise the thread's ``keys``.

    Returns:
        ``(key_strategies, hash_encoding)``: the column → strategy map, ``None``
        when no key column is generated; the encoding, ``None`` when no hash is
        computed.
    """
    block = thread.target.dimension if thread.target.dimension is not None else thread.keys
    if block is None:
        return None, None
    strategies = block.key_strategies() or None
    encoding = block.hash_encoding if block.computes_hashes() else None
    return strategies, encoding


def _build_telemetry(
    span_builder: SpanBuilder | None,
    validation_results: list,
    assertion_results: list,
    rows_read: int,
    rows_written: int | None,
    rows_quarantined: int,
    status: SpanStatus = SpanStatus.OK,
    collector: SpanCollector | None = None,
    load_mode: str | None = None,
    watermark_column: str | None = None,
    watermark_previous_value: str | None = None,
    watermark_new_value: str | None = None,
    watermark_persisted: bool = False,
    watermark_first_run: bool = False,
    cdc_counts: dict[str, int] | None = None,
    rows_unchanged: int | None = None,
    rows_after_transforms: int = 0,
    resolved_params: dict[str, Any] | None = None,
    audit_columns_applied: list[str] | None = None,
    export_results: list[ExportResult] | None = None,
    warp_name: str | None = None,
    warp_source: str | None = None,
    warp_enforcement_mode: str | None = None,
    drift_detected: bool = False,
    drift_columns: list[str] | None = None,
    drift_missing_columns: list[str] | None = None,
    drift: list[DriftOutcome] | None = None,
    variant_columns: list[str] | None = None,
    variant_allowed: bool | None = None,
    key_strategies: dict[str, str] | None = None,
    hash_encoding: str | None = None,
    steps: list[StepRecord] | None = None,
    diagnostics: list[Diagnostic] | None = None,
    hook_results: list[HookResult] | None = None,
    write_mode: str | None = None,
    target_path: str | None = None,
    output_schema: list[tuple[str, str]] | None = None,
) -> ThreadNode:
    """Build the node of a thread that succeeded and finalize the span if a builder is active.

    The node's child spans are the collector's spans recorded under the
    thread span (CTE spans, for example); its measurements are derived from
    it (:func:`~weevr.telemetry.tree.node_measurements`). With the run's
    sink dispatcher on the collector, the node is reported to it.
    """
    child_spans: list[ExecutionSpan] = []
    if span_builder is not None:
        span = span_builder.finish(status=status)
        if collector is not None:
            child_spans = collector.descendants(span.span_id)
            collector.add_span(span)
    else:
        span = ExecutionSpan(
            trace_id=generate_trace_id(),
            span_id=generate_span_id(),
            name="thread",
            status=status,
            start_time=datetime.now(UTC),
            end_time=datetime.now(UTC),
        )

    node = ThreadNode(
        span=span,
        child_spans=child_spans,
        validation_results=validation_results,
        assertion_results=assertion_results,
        hook_results=hook_results or [],
        rows_read=rows_read,
        rows_written=rows_written,
        rows_unchanged=rows_unchanged,
        rows_quarantined=rows_quarantined,
        rows_after_transforms=rows_after_transforms,
        load_mode=load_mode,
        watermark_column=watermark_column,
        watermark_previous_value=watermark_previous_value,
        watermark_new_value=watermark_new_value,
        watermark_persisted=watermark_persisted,
        watermark_first_run=watermark_first_run,
        cdc_inserts=cdc_counts["inserts"] if cdc_counts else None,
        cdc_updates=cdc_counts["updates"] if cdc_counts else None,
        cdc_deletes=cdc_counts["deletes"] if cdc_counts else None,
        resolved_params=resolved_params,
        audit_columns_applied=audit_columns_applied or [],
        export_results=export_results or [],
        warp_name=warp_name,
        warp_source=warp_source,
        warp_enforcement=warp_enforcement_mode,
        drift_detected=drift_detected,
        drift_columns=drift_columns or [],
        drift_missing_columns=drift_missing_columns or [],
        drift=drift or [],
        variant_columns=variant_columns or [],
        variant_allowed=variant_allowed,
        key_strategies=key_strategies,
        hash_encoding=hash_encoding,
        steps=steps or [],
        diagnostics=diagnostics or [],
        status="success",
        write_mode=write_mode,
        target_path=target_path,
        output_schema=output_schema,
    )
    node = node.model_copy(update={"measurements": node_measurements(node)})
    if collector is not None and collector.dispatch is not None:
        collector.dispatch.node_completed(node)
    return node


def _reject_unused_merge_settings(thread: Thread) -> None:
    """Raise for write settings that the thread's write would ignore.

    The load rejects them; this covers a thread built in code, whose write
    would otherwise ignore them and could replace the target.

    Raises:
        ExecutionError: Naming the thread and every such setting.
    """
    from weevr.config.validation import (
        merge_setting_thread_diagnostics,
        write_scope_thread_diagnostics,
    )

    errors = [*merge_setting_thread_diagnostics(thread), *write_scope_thread_diagnostics(thread)]
    if errors:
        raise ExecutionError(
            "; ".join(d.message for d in errors), thread_name=thread.name, diagnostics=errors
        )


def _reject_invalid_incremental(thread: Thread) -> None:
    """Raise for incremental settings that can never run safely.

    Errors only: warnings are reported by the load.

    Raises:
        ExecutionError: Naming the thread and every failed rule.
    """
    from weevr.config.validation import incremental_thread_diagnostics, partition_diagnostics

    errors, _ = partition_diagnostics(incremental_thread_diagnostics(thread))
    if errors:
        raise ExecutionError(
            "; ".join(d.message for d in errors), thread_name=thread.name, diagnostics=errors
        )
