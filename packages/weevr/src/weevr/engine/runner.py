"""Weave and loom execution runners."""

from __future__ import annotations

import logging
import time
from collections.abc import Collection, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import replace
from typing import Any, Literal

from pyspark.sql import SparkSession

from weevr.config.connection_registry import ConnectionRegistry
from weevr.config.document import ResolvedDocument, ScopeRegistries, registry_as_dict
from weevr.diagnostics import Diagnostic
from weevr.engine.cache_manager import CacheManager
from weevr.engine.column_sets import materialize_column_sets
from weevr.engine.conditions import evaluate_condition
from weevr.engine.executor import RunObservation, execute_thread
from weevr.engine.hooks import run_hook_steps, snapshot_row_counts
from weevr.engine.lookups import (
    UniqueKeyMemo,
    build_lookup_meta,
    cleanup_lookups,
    materialize_lookups,
)
from weevr.engine.planner import ExecutionPlan, build_plan, resolve_lookup_names
from weevr.engine.project_usage import used_project_registries, without_unused_project_column_sets
from weevr.engine.result import LoomResult, ThreadResult, WeaveResult
from weevr.engine.target_identity import resolve_target_identity
from weevr.engine.variables import VariableContext
from weevr.errors import failure_diagnostics, failure_reason
from weevr.errors.exceptions import HookError
from weevr.model.column_set import ColumnSet
from weevr.model.execution import ExecutionConfig, resolve_effective_execution
from weevr.model.hooks import HookStep
from weevr.model.lookup import Lookup
from weevr.model.loom import Loom
from weevr.model.telemetry import resolve_effective_telemetry
from weevr.model.thread import Thread
from weevr.model.variable import VariableSpec
from weevr.model.weave import ConditionSpec, Weave
from weevr.operations.pipeline._lookup_meta import LookupMeta
from weevr.operations.pipeline._observations import ObservationReader
from weevr.operations.quarantine import QuarantineStore
from weevr.telemetry.collector import SpanCollector
from weevr.telemetry.context import (
    Attribution,
    current_attribution,
    restores_attribution,
    set_attribution,
)
from weevr.telemetry.dispatch import SinkDispatcher
from weevr.telemetry.payloads import HookResult, LookupResult
from weevr.telemetry.results import ColumnSetResult
from weevr.telemetry.span import SpanLink, SpanStatus, generate_trace_id
from weevr.telemetry.tree import LoomNode, ThreadNode, WeaveNode, node_measurements

logger = logging.getLogger(__name__)

_ThreadState = Literal["pending", "running", "succeeded", "failed", "skipped"]


def _get_transitive_dependents(thread_name: str, dependents: dict[str, list[str]]) -> set[str]:
    """Return all transitive downstream threads of ``thread_name``."""
    visited: set[str] = set()
    queue = list(dependents.get(thread_name, []))
    while queue:
        current = queue.pop()
        if current not in visited:
            visited.add(current)
            queue.extend(dependents.get(current, []))
    return visited


def _compute_weave_status(
    thread_states: dict[str, _ThreadState],
) -> Literal["success", "failure", "partial"]:
    """Compute aggregate weave status from individual thread states."""
    states = set(thread_states.values())
    if states <= {"succeeded", "skipped"}:
        return "success"
    if states <= {"failed", "skipped"}:
        return "failure"
    return "partial"


def _skip_pending(thread_states: dict[str, _ThreadState]) -> None:
    """Mark every still-pending thread skipped (weave abort)."""
    for name, state in thread_states.items():
        if state == "pending":
            thread_states[name] = "skipped"


_LOOKUP_SPAN_PREFIX = "lookup:materialize:"


def _lookup_span_index(collector: SpanCollector) -> dict[tuple[str, str | None], str]:
    """Index the collector's lookup materialization spans by (lookup name, parent span id).

    Args:
        collector: The collector holding the ``lookup:materialize:<name>`` spans.

    Returns:
        The span id of each lookup's materialization span; the latest wins when
        a name was materialized more than once under the same parent.
    """
    return {
        (span.name.removeprefix(_LOOKUP_SPAN_PREFIX), span.parent_span_id): span.span_id
        for span in collector.get_spans()
        if span.name.startswith(_LOOKUP_SPAN_PREFIX)
    }


def _thread_links(
    thread: Thread,
    dependencies: Sequence[str],
    thread_span_ids: Mapping[str, str],
    lookup_spans: Mapping[tuple[str, str | None], str],
    trace_id: str,
    weave_span_id: str | None,
    parent_span_id: str | None,
    weave_lookup_names: Collection[str],
) -> list[SpanLink]:
    """Links a thread span carries: its finished upstream threads and the lookups it read.

    Args:
        thread: The thread about to run.
        dependencies: Names of the threads it depends on.
        thread_span_ids: Span ids of the threads finished so far, by name.
        lookup_spans: Lookup materialization span ids by (name, parent span id), from
            :func:`_lookup_span_index`.
        trace_id: The trace every link points into.
        weave_span_id: The span id of the weave the thread runs in.
        parent_span_id: The span id of the weave's parent (the loom), whose
            lookups the weave inherits.
        weave_lookup_names: Names of the lookups the weave itself defines;
            they shadow a parent lookup of the same name.

    Returns:
        An ``upstream`` link per finished dependency and a ``lookup`` link per
        looked-up name that has a materialization span in the scope the
        thread resolved it from.
    """
    links = [
        SpanLink(
            trace_id=trace_id,
            span_id=thread_span_ids[dep],
            attributes={"weevr.link.kind": "upstream"},
        )
        for dep in dependencies
        if dep in thread_span_ids
    ]
    # Same rule as the planner: lookup-bound sources, plus resolve-step
    # lookups that aren't one of the thread's own source aliases.
    bound = {alias for alias, src in thread.sources.items() if src.lookup is not None}
    used = {src.lookup for src in thread.sources.values() if src.lookup is not None}
    used |= resolve_lookup_names(thread) - bound
    for lookup_name in sorted(used):
        # A weave lookup shadows a parent one, so the span is looked up under
        # the scope that owns the name — never under a sibling weave's.
        owner = weave_span_id if lookup_name in weave_lookup_names else parent_span_id
        lookup_span_id = lookup_spans.get((lookup_name, owner))
        if lookup_span_id is not None:
            links.append(
                SpanLink(
                    trace_id=trace_id,
                    span_id=lookup_span_id,
                    attributes={"weevr.link.kind": "lookup"},
                )
            )
    return links


@restores_attribution
def execute_weave(
    spark: SparkSession,
    plan: ExecutionPlan,
    threads: dict[str, Thread],
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
    thread_conditions: dict[str, ConditionSpec] | None = None,
    params: dict[str, Any] | None = None,
    weave_span_label: str | None = None,
    pre_steps: Sequence[HookStep] | None = None,
    post_steps: Sequence[HookStep] | None = None,
    lookups: dict[str, Lookup] | None = None,
    variables: dict[str, VariableSpec] | None = None,
    loom_name: str = "",
    weave_name: str = "",
    column_set_defs: dict[str, ColumnSet] | None = None,
    pre_cached_lookups: dict[str, Any] | None = None,
    registry: ConnectionRegistry | None = None,
    execution: ExecutionConfig | None = None,
    pre_lookup_meta: dict[str, LookupMeta] | None = None,
    pre_resolved_column_sets: dict[str, dict[str, str]] | None = None,
    pre_column_set_results: list[ColumnSetResult] | None = None,
    effective_lookups: Mapping[str, Lookup] | None = None,
    thread_scopes: Mapping[str, ScopeRegistries] | None = None,
    observation: RunObservation | None = None,
    quarantine_store: QuarantineStore | None = None,
) -> WeaveResult:
    """Execute threads according to the execution plan.

    Processes each parallel group sequentially, submitting threads within a
    group to a :class:`~concurrent.futures.ThreadPoolExecutor` for concurrent
    execution. Respects ``on_failure`` config on each thread and manages the
    cache lifecycle via :class:`~weevr.engine.cache_manager.CacheManager`.

    The weave's attribution (:mod:`weevr.telemetry.context`) is set when its
    span opens, handed to each thread it submits, and reset when the weave
    returns or raises.

    When hooks are provided, the lifecycle is:
    1. Initialize ``VariableContext`` from ``variables``.
    2. Execute ``pre_steps``.
    3. Materialize lookups (``materialize=True``).
    4. Materialize column sets.
    5. Execute threads (with cached lookup DataFrames).
    6. Execute ``post_steps``.
    7. Cleanup lookups.

    Args:
        spark: Active SparkSession.
        plan: Immutable :class:`~weevr.engine.planner.ExecutionPlan` produced
            by :func:`~weevr.engine.planner.build_plan`.
        threads: Mapping of thread name to :class:`~weevr.model.thread.Thread` config.
        collector: Optional span collector for telemetry. When provided,
            per-thread collectors are created and merged after execution.
        parent_span_id: Optional parent span ID for trace tree linkage.
        thread_conditions: Mapping of thread name to condition spec. Threads
            with a condition that evaluates to False are skipped.
        params: Parameters for condition evaluation.
        weave_span_label: Label for the weave telemetry span. When set, used
            instead of ``plan.weave_name``. Typically the weave's qualified key.
        pre_steps: Optional pre-execution hook steps.
        post_steps: Optional post-execution hook steps.
        lookups: Optional weave-level lookup definitions.
        variables: Optional weave-level variable specs.
        loom_name: Loom name passed to threads for audit column context.
        weave_name: Weave name passed to threads for audit column context.
        column_set_defs: Merged column set definitions (loom-level merged with
            weave-level, weave wins) to be materialized and forwarded to each
            thread for rename step resolution.
        pre_cached_lookups: Already-materialized lookup DataFrames from a
            parent scope (e.g. loom level). Seeded into the weave's cached
            lookup dict so threads can reference them without re-materializing.
            The parent scope owns their lifecycle — weave cleanup never
            unpersists them.
        registry: The weave's connection registry (its effective connections
            and the run's session seed), for weave-level lookups, column sets
            and hook steps. Each thread resolves with its own connections
            under the same seed. ``None`` means no connections and no seed.
        execution: Effective execution settings for this weave (already
            merged by the caller — see ``resolve_effective_execution``).
            ``max_parallel_threads`` caps each group's pool; unset means
            the pool is sized to the group.
        pre_lookup_meta: Materialization-time lookup facts from the parent
            scope (loom), merged under weave-level facts at dispatch. Facts
            for a lookup name the weave defines itself are not inherited.
        pre_resolved_column_sets: Loom-level column sets already resolved
            once at loom start (the ``pre_cached_lookups`` analogue —
            overridden keys excluded by the caller so weave precedence
            re-resolves them). Merged under weave-level resolutions.
        pre_column_set_results: Resolution results for the pre-resolved
            sets, carried into weave telemetry for value parity.
        effective_lookups: The weave's effective lookups from the resolved
            config tree: its own over the loom's. Threads look definitions up
            here; only ``lookups`` (the weave's own) materialize, since the
            parent materialized its lookups into ``pre_cached_lookups``.
            Defaults to ``lookups``.
        thread_scopes: Each thread's effective lookups and column sets from
            the resolved config tree, by thread name. A thread without one
            gets its registries cascaded from this weave's.
        observation: How the weave's threads are observed
            (:class:`~weevr.engine.executor.RunObservation`): per-step
            counting, passed to each thread, and the run's observation
            reader, shared by every thread so a timed-out read parks at most
            one worker per run. Without a reader, one is created for this
            weave and closed when the weave ends. Links are set per thread.
        quarantine_store: Where every thread keeps the rows it rejects; without
            one, a thread that rejects rows fails.

    Returns:
        :class:`~weevr.engine.result.WeaveResult` with aggregate status and
        per-thread results.
    """
    start_ns = time.monotonic_ns()
    observation = observation if observation is not None else RunObservation()
    reader = observation.reader
    run_reader = reader if reader is not None else ObservationReader()
    thread_observation = replace(observation, reader=run_reader)
    thread_states: dict[str, _ThreadState] = {name: "pending" for name in plan.threads}
    thread_results: list[ThreadResult] = []
    threads_skipped: list[str] = []
    cache = CacheManager(plan.cache_targets, plan.dependents)
    uk_memo = UniqueKeyMemo()
    aborted = False
    # Mutual-exclusion backstop state for condition-exempted shared
    # targets: writer → target path, and target path → first survivor.
    conditional_writer_target: dict[str, str] = {}
    if plan.conditional_target_writers:
        for path, writer_names in plan.conditional_target_writers.items():
            for writer in writer_names:
                conditional_writer_target[writer] = path
    conditional_survivors: dict[str, str] = {}
    # Collects weave-level diagnostics raised during execution; they land on the weave's node.
    weave_diagnostics: list[Diagnostic] = []
    _weave_raised = False
    _weave_error: str | None = None
    max_parallel_threads = execution.max_parallel_threads if execution is not None else None
    group_thread_counts: list[int] = []

    # Create weave span if collector is active
    weave_span_builder = None
    weave_span_id = None
    span_name = weave_span_label or plan.weave_name
    if collector is not None:
        weave_span_builder = collector.start_span(
            f"weave:{span_name}", parent_span_id=parent_span_id
        )
        weave_span_id = weave_span_builder.span_id
    # The weave's attribution, reset when the weave returns or raises; each
    # thread gets it explicitly, since pool workers don't inherit it.
    weave_attribution = (current_attribution() or Attribution()).for_node(
        "weave",
        weave_name or plan.weave_name,
        span_id=weave_span_id,
        trace_id=collector.trace_id if collector is not None else None,
    )
    set_attribution(weave_attribution)
    if collector is not None and collector.dispatch is not None and weave_span_id is not None:
        collector.dispatch.node_started(
            "weave", weave_name or plan.weave_name, weave_span_id, parent_span_id
        )

    logger.debug("Starting weave '%s' — %d threads", plan.weave_name, len(plan.threads))

    # Initialize hook lifecycle components
    variable_ctx = VariableContext(variables)
    # Pre-cached lookups are owned by the parent scope (e.g. the loom): the
    # weave may consume them but must not unpersist them. Ownership is tracked
    # by object identity so a weave lookup that shadows a parent lookup by
    # name is still released.
    parent_seeded: dict[str, Any] = dict(pre_cached_lookups) if pre_cached_lookups else {}
    cached_lookup_dfs: dict[str, Any] = dict(parent_seeded)
    # What threads see: the weave's effective lookups (its own over the loom's).
    thread_lookup_defs = dict(effective_lookups) if effective_lookups is not None else lookups

    # Parent facts describe the parent's frame; a weave lookup of the same
    # name gets none of them (its own materialization results, if any, are
    # added per submit from all_lookup_results).
    inherited_meta = (
        {name: meta for name, meta in pre_lookup_meta.items() if name not in (lookups or {})}
        if pre_lookup_meta
        else None
    )

    def _thread_frames() -> dict[str, Any] | None:
        """Cached frames for threads, minus parent frames a weave lookup shadows.

        A weave lookup that isn't materialized (or isn't yet) must not be
        served the parent's frame of the same name.
        """
        frames = {
            name: df
            for name, df in cached_lookup_dfs.items()
            if not (name in (lookups or {}) and df is parent_seeded.get(name))
        }
        return frames or None

    all_hook_results: list[HookResult] = []
    all_lookup_results: list[LookupResult] = []
    # Span ids of finished threads, for the links of the threads that depend on them.
    thread_span_ids: dict[str, str] = {}

    def _materialize_scheduled(sched_key: int) -> None:
        """Materialize lookups assigned to ``sched_key`` in the lookup schedule."""
        if not lookups or plan.lookup_schedule is None or sched_key not in plan.lookup_schedule:
            return
        subset = {k: v for k, v in lookups.items() if k in plan.lookup_schedule[sched_key]}
        if not subset:
            return
        new_cached, new_results = materialize_lookups(
            spark,
            subset,
            collector=collector,
            parent_span_id=weave_span_id,
            registry=registry,
        )
        cached_lookup_dfs.update(new_cached)
        all_lookup_results.extend(new_results)

    try:
        # Execute pre-steps before any materialization
        if pre_steps:
            try:
                pre_results = run_hook_steps(
                    spark,
                    pre_steps,
                    "pre",
                    variable_ctx,
                    params=params,
                    collector=collector,
                    parent_span_id=weave_span_id,
                    registry=registry,
                    diagnostics=weave_diagnostics,
                )
                all_hook_results.extend(pre_results)
            except HookError:
                raise

        # Baseline for row_count_delta post-steps: counted after the pre-steps,
        # before any thread runs (so parallel threads share one snapshot).
        post_row_counts = snapshot_row_counts(
            spark, post_steps, collector=collector, parent_span_id=weave_span_id
        )

        # Materialize lookups: when a lookup schedule is available, defer
        # internal lookups to the correct group boundary. Otherwise (backward
        # compat) materialize everything upfront.
        if lookups and plan.lookup_schedule is not None:
            # Materialize only lookups scheduled at group 0 (external / pre-thread)
            _materialize_scheduled(0)
        elif lookups:
            new_cached, all_lookup_results = materialize_lookups(
                spark,
                lookups,
                collector=collector,
                parent_span_id=weave_span_id,
                registry=registry,
            )
            cached_lookup_dfs.update(new_cached)

        # Materialize column sets — resolve all defs into name→mapping dicts
        # Loom-resolved mappings arrive pre-resolved; only defs the parent
        # did not settle (weave-declared sets and weave overrides of loom
        # sets) materialize here — one resolution per def per scope lifetime
        resolved_column_sets: dict[str, dict[str, str]] | None = (
            dict(pre_resolved_column_sets) if pre_resolved_column_sets else None
        )
        all_column_set_results: list[ColumnSetResult] = list(pre_column_set_results or [])
        if column_set_defs:
            to_materialize = {
                k: v
                for k, v in column_set_defs.items()
                if k not in (pre_resolved_column_sets or {})
            }
            if to_materialize:
                weave_resolved, weave_cs_results = materialize_column_sets(
                    spark,
                    to_materialize,
                    params or {},
                    collector=collector,
                    parent_span_id=weave_span_id,
                    registry=registry,
                )
                resolved_column_sets = {**(resolved_column_sets or {}), **weave_resolved}
                all_column_set_results.extend(weave_cs_results)

        for group_idx, group in enumerate(plan.execution_order):
            # Materialize lookups whose producers completed in prior groups.
            # Schedule key N (N>=1) means "after group N-1 finishes" — at the
            # top of group N's iteration all prior groups have already executed.
            # Key 0 is handled before the loop (pre-thread external lookups).
            if group_idx > 0:
                _materialize_scheduled(group_idx)

            if aborted:
                # Every abort site already swept pending threads to
                # skipped via _skip_pending; the final bookkeeping loop
                # backfills threads_skipped from the states.
                continue

            # Evaluate conditions for pending threads before execution.
            # The builtin memo lives strictly within this group's batch —
            # all evaluations here are semantically simultaneous, while a
            # later group must observe writes made by this one.
            conditions = thread_conditions or {}
            condition_memo: dict[tuple[str, str], Any] = {}
            for name in group:
                if (
                    thread_states[name] == "pending"
                    and name in conditions
                    and not evaluate_condition(
                        conditions[name],
                        spark=spark,
                        params=params,
                        memo=condition_memo,
                        diagnostics=weave_diagnostics,
                    )
                ):
                    thread_states[name] = "skipped"
                    threads_skipped.append(name)
                    thread_results.append(
                        ThreadResult(
                            status="skipped",
                            thread_name=name,
                            rows_written=0,
                            write_mode="",
                            target_path="",
                            skip_reason=conditions[name].when,
                        )
                    )
                    logger.debug(
                        "Thread '%s' skipped — condition '%s' is False",
                        name,
                        conditions[name].when,
                    )

            # Mutual-exclusion backstop: conditions on a shared target's
            # writers assert that at most one survives per run. A second
            # survivor means the conditions overlap — abort before its
            # write executes (same-group overlaps abort before ANY write;
            # for cross-group overlaps the completed first write stands).
            for name in group:
                if thread_states[name] != "pending" or name not in conditional_writer_target:
                    continue
                path = conditional_writer_target[name]
                first = conditional_survivors.setdefault(path, name)
                if first == name:
                    continue
                # The first survivor's terminal state decides the framing:
                # a SUCCEEDED writer's complete write stands; a FAILED one
                # may have failed before or after its write, so no claim
                # about the target's state is safe. Either way the second
                # write is blocked — the exclusivity contract is broken,
                # and proceeding could double-write a post-write failure.
                if thread_states[first] == "succeeded":
                    completed_note = (
                        f" Thread '{first}' has already written the target; "
                        f"aborting before the second write — its complete "
                        f"write stands."
                    )
                elif thread_states[first] == "failed":
                    completed_note = (
                        f" Thread '{first}' survived its condition but "
                        f"failed during execution, so whether it wrote the "
                        f"target is unverified; aborting before the second "
                        f"write."
                    )
                else:
                    completed_note = ""
                error_msg = (
                    f"Conditional writers of target '{path}' overlap in weave "
                    f"'{plan.weave_name}': threads '{first}' and '{name}' both "
                    f"survived their conditions, but the conditions must be "
                    f"mutually exclusive.{completed_note}"
                )
                thread_states[name] = "failed"
                thread_results.append(
                    ThreadResult(
                        status="failure",
                        thread_name=name,
                        rows_written=0,
                        write_mode="",
                        target_path=path,
                        error=error_msg,
                    )
                )
                _skip_pending(thread_states)
                aborted = True
                logger.error("%s", error_msg)
                break

            # Separate threads that should run vs those already skipped
            to_run = [n for n in group if thread_states[n] == "pending"]
            for name in group:
                if thread_states[name] == "skipped" and name not in threads_skipped:
                    threads_skipped.append(name)

            if not to_run:
                continue

            logger.debug(
                "Weave '%s' — executing group: %s",
                plan.weave_name,
                to_run,
            )

            future_to_name: dict[Future[ThreadResult], str] = {}
            # Per-thread collectors for isolation during concurrent execution
            thread_collectors: dict[str, SpanCollector] = {}

            # Cap the group's pool when an effective max_parallel_threads is
            # set; groups still execute sequentially either way.
            group_size = len(to_run)
            if max_parallel_threads is not None:
                pool_size = min(max_parallel_threads, group_size)
            else:
                pool_size = group_size
            group_thread_counts.append(group_size)

            # Spans merged from earlier groups are in the collector by now; none
            # are added while this group's threads run (they use their own).
            lookup_spans = _lookup_span_index(collector) if collector is not None else {}

            with ThreadPoolExecutor(max_workers=pool_size) as executor:
                for name in to_run:
                    thread_states[name] = "running"
                    if collector is not None:
                        tc = SpanCollector(collector.trace_id, dispatch=collector.dispatch)
                        thread_collectors[name] = tc
                        thread_links = _thread_links(
                            threads[name],
                            plan.dependencies.get(name, []),
                            thread_span_ids,
                            lookup_spans,
                            tc.trace_id,
                            weave_span_id,
                            parent_span_id,
                            lookups or (),
                        )
                        future_to_name[
                            executor.submit(
                                execute_thread,
                                spark,
                                threads[name],
                                collector=tc,
                                parent_span_id=weave_span_id,
                                cached_lookups=_thread_frames(),
                                lookup_meta=build_lookup_meta(
                                    all_lookup_results, base=inherited_meta
                                )
                                or None,
                                capture_samples=(
                                    execution.capture_samples if execution is not None else False
                                ),
                                cache_registry=cache,
                                uk_memo=uk_memo,
                                weave_lookups=thread_lookup_defs,
                                resolved_params=params,
                                loom_name=loom_name,
                                weave_name=weave_name,
                                column_sets=resolved_column_sets,
                                column_set_defs=column_set_defs,
                                registry=(registry or ConnectionRegistry()).scoped(
                                    threads[name].connections
                                ),
                                scope=(thread_scopes or {}).get(name),
                                observation=replace(thread_observation, links=tuple(thread_links)),
                                attribution=weave_attribution,
                                quarantine_store=quarantine_store,
                            )
                        ] = name
                    else:
                        future_to_name[
                            executor.submit(
                                execute_thread,
                                spark,
                                threads[name],
                                cached_lookups=_thread_frames(),
                                lookup_meta=build_lookup_meta(
                                    all_lookup_results, base=inherited_meta
                                )
                                or None,
                                capture_samples=(
                                    execution.capture_samples if execution is not None else False
                                ),
                                cache_registry=cache,
                                uk_memo=uk_memo,
                                weave_lookups=thread_lookup_defs,
                                resolved_params=params,
                                loom_name=loom_name,
                                weave_name=weave_name,
                                column_sets=resolved_column_sets,
                                column_set_defs=column_set_defs,
                                registry=(registry or ConnectionRegistry()).scoped(
                                    threads[name].connections
                                ),
                                scope=(thread_scopes or {}).get(name),
                                observation=thread_observation,
                                attribution=weave_attribution,
                                quarantine_store=quarantine_store,
                            )
                        ] = name

                for future in as_completed(future_to_name):
                    name = future_to_name[future]
                    try:
                        result = future.result()
                        thread_states[name] = "succeeded"
                        thread_results.append(result)
                        if result.telemetry is not None:
                            thread_span_ids[name] = result.telemetry.span.span_id
                        logger.debug("Thread '%s' succeeded", name)

                        # Merge thread collector into weave collector
                        if name in thread_collectors and collector is not None:
                            collector.merge(thread_collectors[name])

                        # Persist cache if this thread is a cache target.
                        # Identity covers alias, path, AND connection forms —
                        # connection-declared cache targets previously never
                        # persisted (identity was `alias or path` only)
                        if cache.is_cache_target(name):
                            tgt = threads[name].target
                            identity = resolve_target_identity(
                                spark,
                                alias=tgt.alias,
                                path=tgt.path,
                                connection=tgt.connection,
                                table=tgt.table,
                                schema_override=tgt.schema_override,
                                registry=(registry or ConnectionRegistry()).scoped(
                                    threads[name].connections
                                ),
                            )
                            target_path = tgt.alias or tgt.path or identity
                            if target_path:
                                cache.persist(name, spark, target_path, identity=identity)

                        # Notify cache manager so it can unpersist when all consumers done
                        cache.notify_complete(name)

                    except Exception as exc:
                        thread_states[name] = "failed"
                        # Merge thread collector even on failure
                        if name in thread_collectors and collector is not None:
                            collector.merge(thread_collectors[name])

                        # Record a failure result with the error message; its
                        # node holds the error diagnostics that failed it.
                        error_msg = f"{type(exc).__name__}: {exc}"
                        thread_results.append(
                            ThreadResult(
                                status="failure",
                                thread_name=name,
                                rows_written=0,
                                write_mode="",
                                target_path="",
                                telemetry=failed_thread_node(
                                    thread_collectors.get(name),
                                    weave_span_id,
                                    failure_diagnostics(exc),
                                    error=error_msg,
                                ),
                                error=error_msg,
                            )
                        )
                        logger.error("Thread '%s' failed: %s", name, exc, exc_info=exc)

                        on_failure = threads[name].on_failure
                        downstream = _get_transitive_dependents(name, plan.dependents)

                        if on_failure == "abort_weave":
                            _skip_pending(thread_states)
                            aborted = True
                            logger.debug(
                                "Thread '%s' abort_weave — remaining threads skipped", name
                            )
                        else:
                            # skip_downstream: skip transitive dependents only
                            for dep in downstream:
                                if thread_states[dep] == "pending":
                                    thread_states[dep] = "skipped"
                            logger.debug(
                                "Thread '%s' %s — dependents skipped: %s",
                                name,
                                on_failure,
                                sorted(downstream),
                            )

        # Execute post-steps after all threads complete.
        if post_steps:
            post_results = run_hook_steps(
                spark,
                post_steps,
                "post",
                variable_ctx,
                params=params,
                row_counts=post_row_counts,
                collector=collector,
                parent_span_id=weave_span_id,
                registry=registry,
                diagnostics=weave_diagnostics,
            )
            all_hook_results.extend(post_results)

    except BaseException as exc:
        _weave_raised = True
        _weave_error = failure_reason(exc)
        raise
    finally:
        if reader is None:
            run_reader.close()
        cache.cleanup()
        weave_owned = {k: v for k, v in cached_lookup_dfs.items() if parent_seeded.get(k) is not v}
        if len(weave_owned) != len(cached_lookup_dfs):
            logger.debug(
                "Weave '%s' — %d parent-owned lookup(s) excluded from cleanup",
                plan.weave_name,
                len(cached_lookup_dfs) - len(weave_owned),
            )
        cleanup_lookups(weave_owned)
        if weave_span_builder is not None and collector is not None:
            if max_parallel_threads is not None:
                weave_span_builder.set_attribute(
                    "weevr.execution.max_parallel_threads", max_parallel_threads
                )
            if group_thread_counts:
                # Comma-joined string ("3,2") — span attributes only take
                # scalars, so consumers must split before parsing.
                weave_span_builder.set_attribute(
                    "weevr.execution.group_thread_counts",
                    ",".join(str(c) for c in group_thread_counts),
                )
            if _weave_raised:
                _span_status = SpanStatus.ERROR
            else:
                _weave_status = _compute_weave_status(thread_states)
                _span_status = SpanStatus.OK if _weave_status == "success" else SpanStatus.ERROR
                if _span_status == SpanStatus.ERROR:
                    _weave_error = (
                        "; ".join(f"{r.thread_name}: {r.error}" for r in thread_results if r.error)
                        or f"weave {_weave_status}"
                    )
            weave_span = weave_span_builder.finish(
                status=_span_status,
                status_message=_weave_error if _span_status == SpanStatus.ERROR else None,
            )
            collector.add_span(weave_span)
            if _weave_raised and collector.dispatch is not None:
                collector.dispatch.node_ended(weave_span)

    # Collect any pending threads that weren't processed (shouldn't happen, but be safe)
    for name, state in thread_states.items():
        if state == "skipped" and name not in threads_skipped:
            threads_skipped.append(name)

    status = _compute_weave_status(thread_states)
    duration_ms = (time.monotonic_ns() - start_ns) // 1_000_000

    # Build weave telemetry from thread results
    weave_node = _build_weave_telemetry(
        span_name,
        thread_results,
        collector,
        hook_results=all_hook_results,
        lookup_results=all_lookup_results,
        column_set_results=all_column_set_results,
        variables=variable_ctx.snapshot(),
        resolved_params=params,
        diagnostics=weave_diagnostics,
        status=status,
        threads_skipped=threads_skipped,
    )

    logger.debug(
        "Weave '%s' complete — status=%s, duration=%dms",
        plan.weave_name,
        status,
        duration_ms,
    )

    return WeaveResult(
        status=status,
        weave_name=plan.weave_name,
        thread_results=thread_results,
        threads_skipped=threads_skipped,
        duration_ms=duration_ms,
        telemetry=weave_node,
    )


def failed_thread_node(
    collector: SpanCollector | None,
    parent_span_id: str | None,
    diagnostics: list[Diagnostic],
    error: str | None = None,
) -> ThreadNode | None:
    """The node of a thread that raised: its ERROR span, the spans under it, its errors.

    Args:
        collector: The thread's own collector; ``None`` in a collector-free run.
        parent_span_id: The span the thread span was opened under (its
            weave's, or ``None`` for a thread run on its own).
        diagnostics: The error diagnostics that failed the thread.
        error: The error text recorded on the node.

    Returns:
        The node, with its measurements, the hook results its collector kept
        and, after *diagnostics*, the diagnostics it kept; ``None`` when the run is
        collector-free or the thread raised before opening its span. With the
        run's sink dispatcher on the collector, the node is reported to it.
    """
    if collector is None:
        return None
    span = next(
        (
            s
            for s in collector.get_spans()
            if s.parent_span_id == parent_span_id and s.name.startswith("thread:")
        ),
        None,
    )
    if span is None:
        return None
    node = ThreadNode(
        span=span,
        child_spans=collector.descendants(span.span_id),
        # What failed the thread comes first, then what it had reported before.
        diagnostics=[*diagnostics, *collector.diagnostics(span.span_id)],
        hook_results=collector.hook_results(span.span_id),
        status="failure",
        error=error,
    )
    return _completed(node.model_copy(update={"measurements": node_measurements(node)}), collector)


def _completed[N: LoomNode | WeaveNode | ThreadNode](node: N, collector: SpanCollector) -> N:
    """Report a built node to the run's sink dispatcher, if the collector carries one."""
    if collector.dispatch is not None:
        collector.dispatch.node_completed(node)
    return node


def _build_weave_telemetry(
    weave_name: str,
    thread_results: list[ThreadResult],
    collector: SpanCollector | None,
    hook_results: list[HookResult] | None = None,
    lookup_results: list[LookupResult] | None = None,
    column_set_results: list[ColumnSetResult] | None = None,
    variables: dict[str, Any] | None = None,
    resolved_params: dict[str, Any] | None = None,
    diagnostics: list[Diagnostic] | None = None,
    status: Literal["success", "failure", "partial"] | None = None,
    threads_skipped: list[str] | None = None,
) -> WeaveNode | None:
    """Build the weave's telemetry node from its thread results.

    The node's child spans are the collector's spans recorded under the
    weave span outside its threads (hook, lookup and column-set spans);
    *diagnostics* are the ones raised at weave level. *status* and
    *threads_skipped* are the weave's outcome; the skip reasons are read
    from the skipped threads' results.
    """
    if collector is None:
        return None

    from weevr.telemetry.span import ExecutionSpan, generate_span_id

    # Find the weave span from the collector
    spans = collector.get_spans()
    weave_span = None
    for s in spans:
        if s.name == f"weave:{weave_name}":
            weave_span = s
            break

    if weave_span is None:
        weave_span = ExecutionSpan(
            trace_id=collector.trace_id,
            span_id=generate_span_id(),
            name=f"weave:{weave_name}",
            status=SpanStatus.OK,
        )

    threads: dict[str, ThreadNode] = {}
    for tr in thread_results:
        if tr.telemetry is not None:
            threads[tr.thread_name] = tr.telemetry

    node = WeaveNode(
        span=weave_span,
        child_spans=collector.descendants(
            weave_span.span_id, exclude={t.span.span_id for t in threads.values()}
        ),
        threads=threads,
        hook_results=hook_results or [],
        lookup_results=lookup_results or [],
        column_set_results=column_set_results or [],
        variables=variables or {},
        resolved_params=resolved_params,
        diagnostics=diagnostics or [],
        status=status,
        threads_skipped=threads_skipped or [],
        skip_reasons={
            tr.thread_name: tr.skip_reason
            for tr in thread_results
            if tr.status == "skipped" and tr.skip_reason is not None
        },
    )
    return _completed(node.model_copy(update={"measurements": node_measurements(node)}), collector)


@restores_attribution
def execute_loom(
    spark: SparkSession,
    loom: Loom,
    weaves: dict[str, Weave],
    threads: dict[str, dict[str, Thread]],
    params: dict[str, Any] | None = None,
    document: ResolvedDocument | None = None,
    run_attributes: Mapping[str, str | int | float | bool] | None = None,
    registry: ConnectionRegistry | None = None,
    observation: RunObservation | None = None,
    dispatch: SinkDispatcher | None = None,
    quarantine_store: QuarantineStore | None = None,
) -> LoomResult:
    """Execute weaves sequentially in declared order.

    Iterates the weaves listed in ``loom.weaves``, builds an
    :class:`~weevr.engine.planner.ExecutionPlan` for each, and executes them
    via :func:`execute_weave`. Creates a root span collector for telemetry
    and passes it through the execution tree.

    The loom's attribution (:mod:`weevr.telemetry.context`) is set when its
    span opens and reset when the loom returns or raises.

    Args:
        spark: Active SparkSession.
        loom: Loom configuration declaring the ordered list of weave names.
        weaves: Mapping of weave name to :class:`~weevr.model.weave.Weave` config.
        threads: Nested mapping of ``weave_name → thread_name → Thread`` config.
        params: Parameters for condition evaluation at weave and thread levels.
        document: The loom's resolved config tree, the source of each weave's
            and thread's effective lookups, column sets, variables and
            telemetry settings. Built from ``loom``, ``weaves`` and
            ``threads`` when omitted.
        run_attributes: Attributes describing the whole run, set on the
            loom span (for example ``weevr.source_kind``).
        registry: The loom's connection registry; only its session seed is
            read: every scope's connections come from ``document`` (the loom's
            effective ones for its lookups, column sets and hooks, each
            weave's and thread's below). ``None`` runs without a seed.
        observation: How every weave's threads are observed
            (:class:`~weevr.engine.executor.RunObservation`): per-step
            counting and the run's observation reader, shared by every
            weave's threads so a timed-out read parks at most one worker per
            run. Without a reader, one is created for this loom and closed
            when the loom ends.
        dispatch: The run's sink dispatcher. The loom's collector carries it
            (and its trace id) to every weave and thread of the run, also
            when spans are off: node and action records still stream, and
            only the span tree is dropped (:func:`_scope_collector`).
            ``None`` streams no records.
        quarantine_store: Where every thread keeps the rows it rejects; without
            one, a thread that rejects rows fails.

    Returns:
        :class:`~weevr.engine.result.LoomResult` with aggregate status and
        per-weave results; its ``telemetry`` is ``None`` when the loom's
        effective ``telemetry.spans`` is off.
    """
    start_ns = time.monotonic_ns()
    observation = observation if observation is not None else RunObservation()
    reader = observation.reader
    run_reader = reader if reader is not None else ObservationReader()
    weave_results: list[WeaveResult] = []
    tree = (
        document
        if document is not None
        else ResolvedDocument.from_models(loom, "loom", loom.name, threads=threads, weaves=weaves)
    )

    # Create root collector and loom span. With the loom's effective spans
    # off, the collector exists only to stream records (with a dispatcher;
    # else the run is collector-free) and LoomResult.telemetry is None. A
    # weave cannot turn spans on under a loom whose spans are off.
    loom_spans = tree.telemetry.spans
    loom_span_label = loom.qualified_key or loom.name
    collector = _scope_collector(loom_spans, None, dispatch, run_attributes)
    loom_span_builder = None
    loom_span_id = None
    if collector is not None:
        loom_span_builder = collector.start_span(f"loom:{loom_span_label}")
        loom_span_id = loom_span_builder.span_id
    # Reset when the loom returns or raises.
    set_attribution(
        (current_attribution() or Attribution()).for_node(
            "loom",
            loom.name,
            span_id=loom_span_id,
            trace_id=collector.trace_id if collector is not None else None,
        )
    )
    if dispatch is not None and loom_span_id is not None:
        dispatch.node_started("loom", loom.name, loom_span_id, None)

    logger.debug("Starting loom '%s' — %d weaves", loom.name, len(loom.weaves))

    # Project lookups and column sets a thread of this run uses join the
    # loom's own: read once at loom start, cleaned up at loom end. One no
    # thread uses is never read.
    project_used = used_project_registries(tree, threads)
    loom_registry = ConnectionRegistry(
        tree.effective.connections, registry.seed if registry is not None else None
    )

    # Loom-level resource lifecycle
    loom_variable_ctx = VariableContext(dict(loom.variables) if loom.variables else None)
    loom_cached_lookup_dfs: dict[str, Any] = {}
    # Collects loom-level diagnostics raised during execution; they land on the loom's node.
    loom_diagnostics: list[Diagnostic] = []
    loom_hook_results: list[HookResult] = []
    _loom_raised = False
    _loom_error: str | None = None

    try:
        # Loom pre_steps
        if loom.pre_steps:
            loom_hook_results.extend(
                run_hook_steps(
                    spark,
                    list(loom.pre_steps),
                    "pre",
                    loom_variable_ctx,
                    params=params,
                    collector=collector,
                    parent_span_id=loom_span_id,
                    registry=loom_registry,
                    diagnostics=loom_diagnostics,
                )
            )

        # Baseline for row_count_delta post-steps, before any weave runs.
        loom_post_row_counts = snapshot_row_counts(
            spark, loom.post_steps, collector=collector, parent_span_id=loom_span_id
        )

        # Resolve loom-level column sets ONCE (shared across all weaves);
        # per-weave passes hand down the resolved mappings, excluding keys
        # a weave overrides so precedence still re-resolves those. The loom
        # reads with its effective connections (its own over the project's).
        loom_resolved_cs: dict[str, dict[str, str]] = {}
        loom_cs_results: list[ColumnSetResult] = []
        loom_column_sets = {**(project_used.column_sets or {}), **(loom.column_sets or {})}
        if loom_column_sets:
            loom_resolved_cs, loom_cs_results = materialize_column_sets(
                spark,
                loom_column_sets,
                params or {},
                collector=collector,
                parent_span_id=loom_span_id,
                registry=loom_registry,
            )

        # Materialize loom-level lookups (shared across all weaves)
        loom_lookup_results: list[LookupResult] = []
        loom_lookups = {**(project_used.lookups or {}), **(loom.lookups or {})}
        if loom_lookups:
            loom_cached_lookup_dfs, loom_lookup_results = materialize_lookups(
                spark,
                loom_lookups,
                collector=collector,
                parent_span_id=loom_span_id,
                registry=loom_registry,
            )

        for weave_entry in loom.weaves:
            weave_name = weave_entry.effective_name

            # Evaluate weave-level condition. Deliberately memo-less:
            # each weave's condition runs once, with weave executions in
            # between, so any carried cache would be stale by construction.
            # Probe failures (E110) land on the loom node: the weave's own
            # node does not exist until the weave runs.
            if weave_entry.condition is not None and not evaluate_condition(
                weave_entry.condition, spark=spark, params=params, diagnostics=loom_diagnostics
            ):
                logger.debug(
                    "Loom '%s' — weave '%s' skipped (condition: '%s')",
                    loom.name,
                    weave_name,
                    weave_entry.condition.when,
                )
                weave_results.append(
                    WeaveResult(
                        status="skipped",
                        weave_name=weave_name,
                        thread_results=[],
                        threads_skipped=[],
                        duration_ms=0,
                        skip_reason=weave_entry.condition.when,
                    )
                )
                continue

            weave = weaves[weave_name]
            weave_threads = threads[weave_name]

            weave_lookups = dict(weave.lookups) if weave.lookups else None
            plan = build_plan(
                weave_name=weave_name,
                threads=weave_threads,
                thread_entries=list(weave.threads),
                lookups=weave_lookups,
            )

            # Build thread condition map from ThreadEntry conditions,
            # keyed by EFFECTIVE name — an aliased entry's condition
            # keyed by its raw name would silently never evaluate
            thread_conditions: dict[str, ConditionSpec] = {}
            for te in weave.threads:
                if te.condition is not None:
                    thread_conditions[te.effective_name] = te.condition

            # The weave's effective registries (its own over the loom's) come
            # from the resolved config tree; its declared ones materialize.
            weave_doc = tree.children.get(weave_name)
            weave_scope = (
                weave_doc.effective
                if weave_doc is not None
                else ScopeRegistries.declared_by(weave).under(
                    ScopeRegistries.declared_by(loom), "loom", "weave"
                )
            )
            thread_scopes = (
                {name: child.effective for name, child in weave_doc.children.items()}
                if weave_doc is not None
                else None
            )
            weave_cs = dict(weave.column_sets) if weave.column_sets else None
            merged_column_set_defs = without_unused_project_column_sets(
                weave_scope.column_sets, tree.project_scope, project_used
            )

            # The weave's effective connections, from the tree, under the
            # run's seed; each thread resolves with its own under the same seed.
            weave_registry = loom_registry.scoped(weave_scope.connections)

            merged_variables = registry_as_dict(weave_scope.variables)

            # Effective execution settings for this weave: field-level merge
            # of the loom and weave top-level execution blocks.
            effective_execution = resolve_effective_execution(loom.execution, weave.execution)
            weave_telemetry = (
                weave_doc.telemetry
                if weave_doc is not None
                else resolve_effective_telemetry(tree.telemetry, weave.telemetry)
            )
            # Spans are decided for the whole loom: a weave can turn them off,
            # never on. A weave whose spans are off streams on a collector of
            # its own, kept out of the loom's span tree.
            weave_spans = loom_spans and weave_telemetry.spans
            weave_collector = _scope_collector(weave_spans, collector, dispatch)

            result = execute_weave(
                spark,
                plan,
                weave_threads,
                collector=weave_collector,
                parent_span_id=loom_span_id,
                thread_conditions=thread_conditions if thread_conditions else None,
                params=params,
                weave_span_label=weave.qualified_key or weave_name,
                pre_steps=list(weave.pre_steps) if weave.pre_steps else None,
                post_steps=list(weave.post_steps) if weave.post_steps else None,
                lookups=weave_lookups,
                variables=merged_variables,
                loom_name=loom.name,
                weave_name=weave_name,
                column_set_defs=merged_column_set_defs,
                pre_lookup_meta=build_lookup_meta(loom_lookup_results) or None,
                pre_resolved_column_sets={
                    k: v for k, v in loom_resolved_cs.items() if k not in (weave_cs or {})
                }
                or None,
                pre_column_set_results=[
                    r for r in loom_cs_results if r.name not in (weave_cs or {})
                ]
                or None,
                pre_cached_lookups=loom_cached_lookup_dfs or None,
                effective_lookups=weave_scope.lookups,
                thread_scopes=thread_scopes,
                registry=weave_registry,
                execution=effective_execution,
                observation=replace(observation, reader=run_reader),
                quarantine_store=quarantine_store,
            )
            if not weave_spans:
                # Spans off: the weave's node is absent from the telemetry tree.
                result = result.model_copy(update={"telemetry": None})
            weave_results.append(result)

            if result.status == "failure":
                logger.debug(
                    "Loom '%s' — weave '%s' failed, stopping loom execution",
                    loom.name,
                    weave_name,
                )
                break

        # Loom post_steps
        if loom.post_steps:
            loom_hook_results.extend(
                run_hook_steps(
                    spark,
                    list(loom.post_steps),
                    "post",
                    loom_variable_ctx,
                    params=params,
                    row_counts=loom_post_row_counts,
                    collector=collector,
                    parent_span_id=loom_span_id,
                    registry=loom_registry,
                    diagnostics=loom_diagnostics,
                )
            )

    except BaseException as exc:
        _loom_raised = True
        _loom_error = failure_reason(exc)
        raise
    finally:
        if reader is None:
            run_reader.close()
        cleanup_lookups(loom_cached_lookup_dfs)
        if loom_span_builder is not None and collector is not None:
            if _loom_raised:
                _loom_span_status = SpanStatus.ERROR
            else:
                _loom_statuses = {r.status for r in weave_results}
                if _loom_statuses <= {"success", "skipped"}:
                    _loom_span_status = SpanStatus.OK
                else:
                    _loom_span_status = SpanStatus.ERROR
                    _loom_error = "weaves not successful: " + ", ".join(
                        r.weave_name
                        for r in weave_results
                        if r.status not in ("success", "skipped")
                    )
            loom_span = loom_span_builder.finish(
                status=_loom_span_status,
                status_message=_loom_error if _loom_span_status == SpanStatus.ERROR else None,
            )
            collector.add_span(loom_span)
            if _loom_raised and dispatch is not None:
                dispatch.node_ended(loom_span)

    duration_ms = (time.monotonic_ns() - start_ns) // 1_000_000

    # Compute aggregate loom status (skipped weaves don't count as failures)
    statuses = {r.status for r in weave_results}
    if statuses <= {"success", "skipped"}:
        loom_status: Literal["success", "failure", "partial"] = "success"
    elif "success" in statuses or "partial" in statuses:
        loom_status = "partial"
    else:
        loom_status = "failure"

    # Build loom telemetry (None when spans are off; the node is still built
    # so a streaming run reports it to its sinks)
    loom_telemetry = None
    if collector is not None:
        loom_telemetry = _build_loom_telemetry(
            loom_span_label,
            weave_results,
            collector,
            resolved_params=params,
            diagnostics=loom_diagnostics,
            hook_results=loom_hook_results,
            status=loom_status,
        )
        if not loom_spans:
            loom_telemetry = None

    logger.debug(
        "Loom '%s' complete — status=%s, duration=%dms",
        loom.name,
        loom_status,
        duration_ms,
    )

    return LoomResult(
        status=loom_status,
        loom_name=loom.name,
        weave_results=weave_results,
        duration_ms=duration_ms,
        telemetry=loom_telemetry,
    )


def _scope_collector(
    spans: bool,
    parent: SpanCollector | None,
    dispatch: SinkDispatcher | None,
    run_attributes: Mapping[str, str | int | float | bool] | None = None,
) -> SpanCollector | None:
    """The collector a loom or weave runs with, from its effective ``telemetry.spans``.

    With spans on, the scope collects on ``parent``, or on a new collector
    when it is the run's root. With spans off and a sink dispatcher, it gets
    a collector of its own: span collection still runs to report node and
    action boundaries to the sinks, but the spans are not kept in the
    result — they are never merged into an enclosing span tree, and the
    caller drops the scope's node. With spans off and no dispatcher there is
    nothing to report to, so the scope runs collector-free.

    Args:
        spans: The scope's effective ``telemetry.spans``.
        parent: The enclosing scope's collector; ``None`` for the run's root.
        dispatch: The run's sink dispatcher, if it streams records; a new
            collector carries it and its trace id.
        run_attributes: Attributes a new collector sets on its root spans.

    Returns:
        The collector, or ``None`` to run collector-free.
    """
    if spans and parent is not None:
        return parent
    if not spans and dispatch is None:
        return None
    trace_id = dispatch.trace_id if dispatch is not None else generate_trace_id()
    return SpanCollector(trace_id, run_attributes, dispatch=dispatch)


def _build_loom_telemetry(
    loom_name: str,
    weave_results: list[WeaveResult],
    collector: SpanCollector,
    resolved_params: dict[str, Any] | None = None,
    diagnostics: list[Diagnostic] | None = None,
    hook_results: list[HookResult] | None = None,
    status: Literal["success", "failure", "partial"] | None = None,
) -> LoomNode:
    """Build the loom's telemetry node from its weave results.

    The node's child spans are the collector's spans recorded under the
    loom span outside its weaves (loom hook, lookup and column-set spans);
    *diagnostics* are the ones raised at loom level. *status* is the loom's
    outcome; skipped weaves and their reasons are read from the weave
    results.
    """
    from weevr.telemetry.span import ExecutionSpan, generate_span_id

    # Find the loom span from the collector
    spans = collector.get_spans()
    loom_span = None
    for s in spans:
        if s.name == f"loom:{loom_name}":
            loom_span = s
            break

    if loom_span is None:
        loom_span = ExecutionSpan(
            trace_id=collector.trace_id,
            span_id=generate_span_id(),
            name=f"loom:{loom_name}",
            status=SpanStatus.OK,
        )

    weaves: dict[str, WeaveNode] = {}
    for wr in weave_results:
        if wr.telemetry is not None:
            weaves[wr.weave_name] = wr.telemetry

    node = LoomNode(
        span=loom_span,
        child_spans=collector.descendants(
            loom_span.span_id, exclude={w.span.span_id for w in weaves.values()}
        ),
        weaves=weaves,
        hook_results=hook_results or [],
        resolved_params=resolved_params,
        diagnostics=diagnostics or [],
        status=status,
        weaves_skipped=[wr.weave_name for wr in weave_results if wr.status == "skipped"],
        skip_reasons={
            wr.weave_name: wr.skip_reason
            for wr in weave_results
            if wr.status == "skipped" and wr.skip_reason is not None
        },
    )
    return _completed(node.model_copy(update={"measurements": node_measurements(node)}), collector)
