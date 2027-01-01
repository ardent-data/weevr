"""Unified result types for the weevr Python API."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, TypedDict

from weevr.engine.formatting import format_duration as _format_duration
from weevr.engine.formatting import format_project as _format_project
from weevr.model.storage import declared_storage, setting_text

if TYPE_CHECKING:
    from weevr.config.connection_binding_types import ConnectionBinding
    from weevr.config.document import ResolvedDocument
    from weevr.config.manifest_types import ParamManifest
    from weevr.config.param_provenance import RegistryDeclaration
    from weevr.config.warp import WarpUse
    from weevr.diagnostics import Diagnostic
    from weevr.engine.planner import ExecutionPlan
    from weevr.engine.result import LoomResult, ThreadResult, WeaveResult
    from weevr.model.project import Project
    from weevr.model.thread import Thread
    from weevr.model.weave import Weave
    from weevr.telemetry.summary import RunSummary
    from weevr.telemetry.tree import RunTelemetry, StepRecord


class FormattedText(str):
    r"""String subclass that displays without quotes in REPLs and notebooks.

    Overrides ``__repr__`` so that interactive environments (Python REPL,
    Jupyter, Fabric notebooks) render the text with real newlines instead
    of showing escaped ``\n`` sequences inside quotes.

    Behaves identically to ``str`` in all other contexts — comparisons,
    slicing, formatting, ``print()``, and serialization are unaffected.
    """

    def __repr__(self) -> str:
        """Return the string value without quoting or escaping."""
        return str(self)


class ExecutionMode(StrEnum):
    """Execution modes for ``Context.run()``.

    Attributes:
        EXECUTE: Full execution — read, transform, write (default).
        VALIDATE: Config + DAG + source existence checks, no execution.
        PLAN: Build and return execution plans without executing.
        PREVIEW: Execute with sampled data, no writes.
    """

    EXECUTE = "execute"
    VALIDATE = "validate"
    PLAN = "plan"
    PREVIEW = "preview"


class PreviewThreadMetadata(TypedDict, total=False):
    """Per-thread metadata captured once at preview build time.

    The single definition of the contract between the preview builder
    (``Context._run_preview``, which writes it) and the renderers
    (``weevr.engine.display`` and :meth:`RunResult.summary`, which read
    it). Every key is optional: each capture degrades independently, and
    readers must treat a missing key as "(unavailable)".
    """

    output_schema: list[tuple[str, str]]
    row_count: int
    samples: dict[str, list[dict[str, Any]]]
    steps: list[StepRecord]


class RunResult:
    """Unified result returned by ``Context.run()`` for all execution modes.

    Provides a consistent interface regardless of config type (thread, weave,
    loom) or execution mode (execute, validate, plan, preview). Mode-specific
    fields are ``None`` when not applicable.

    Attributes:
        status: Aggregate outcome — ``"success"``, ``"failure"``, or ``"partial"``.
        mode: The execution mode that produced this result.
        config_type: Config kind that was executed (``"thread"``, ``"weave"``, ``"loom"``).
        config_name: Name derived from the config file path.
        duration_ms: Wall-clock duration in milliseconds.
        detail: Underlying engine result (execute mode only). Its nodes are
            the engine's own build: without the load's provenance and not
            redacted. ``telemetry`` is the run's tree of record.
        telemetry: The run's telemetry tree, rooted at the node of the config
            that ran (execute mode only).
        execution_plan: Resolved execution plans (plan mode only).
        preview_data: Output DataFrames keyed by thread name (preview mode only).
        diagnostics: Read-only view, computed on access: the load's
            diagnostics (and, in validate mode, every config, plan and
            source-existence problem), then the run-level ones, then every
            error-severity diagnostic in the tree, depth-first. Each appears
            once (equal diagnostics are listed once). A failure that failed
            a thread is an error on that thread's node in ``telemetry`` and
            is listed here too. A run that aborts before its tree exists (a
            weave or loom abort, or a plan or preview failure) has its error
            here only. Warnings raised on a node stay on the node;
            :attr:`warnings` lists them.
        validation_errors: Deprecated; use ``diagnostics``. Error messages
            from validation checks (validate mode only).
        thread_models: The run's threads by effective name, from the resolved
            config tree; reports and diagrams read sources, targets and
            steps from them. ``None`` when not populated.
        setting_sources: By thread, then by setting (``drift.columns``), where
            the ``target`` settings that cascade one by one were declared. Set
            for plan results; a setting left at its default is absent.
        preview_metadata: Per-thread output schema, row count, samples and
            pipeline steps (preview mode only).
        project: The project the run loaded under (its ``weevr.yaml``);
            ``None`` without one.
        project_root: The project root the run resolved against; ``None``
            when not populated.
        param_manifest: The params the run's config takes, read from its
            documents without binding values (validate mode only). Set
            even when the load fails, as on a missing required param;
            ``None`` outside validate mode or when a document cannot be
            read.
        source_kind: The kind of source the project was loaded from —
            ``"local"``, ``"remote"`` or ``"in_memory"``; ``None`` when not
            populated.
        correlation_id: The id the caller passed to ``Context.run`` to join
            this run to the one that started it; ``None`` when none was given.
        connection_bindings: Every connection the run's config references:
            where it is declared and how each field gets its value (validate
            and plan modes; empty otherwise).
        run_summary: The compact, versioned summary of an execute run,
            derived from its telemetry tree: identity, status, per-weave and
            per-thread rollups, totals and every diagnostic with its node
            path. Set for every execute run started through ``Context.run``,
            including one that failed before its tree existed; ``None`` in
            the other modes. Not :meth:`summary`, which returns text.
    """

    __slots__ = (
        "status",
        "mode",
        "config_type",
        "config_name",
        "duration_ms",
        "detail",
        "telemetry",
        "execution_plan",
        "preview_data",
        "_diagnostics",
        "_run_diagnostics",
        "_validation_errors",
        "thread_models",
        "setting_sources",
        "preview_metadata",
        "project",
        "project_root",
        "param_manifest",
        "source_kind",
        "correlation_id",
        "connection_bindings",
        "run_summary",
    )

    def __init__(
        self,
        *,
        status: Literal["success", "failure", "partial"],
        mode: ExecutionMode,
        config_type: str,
        config_name: str,
        duration_ms: int = 0,
        detail: ThreadResult | WeaveResult | LoomResult | None = None,
        telemetry: RunTelemetry | None = None,
        execution_plan: list[ExecutionPlan] | None = None,
        preview_data: dict[str, Any] | None = None,
        validation_errors: list[str] | None = None,
        thread_models: Mapping[str, Thread] | None = None,
        setting_sources: Mapping[str, Mapping[str, RegistryDeclaration]] | None = None,
        preview_metadata: dict[str, PreviewThreadMetadata] | None = None,
        diagnostics: Sequence[Diagnostic] | None = None,
        run_diagnostics: Sequence[Diagnostic] = (),
        project: Project | None = None,
        project_root: str | None = None,
        param_manifest: ParamManifest | None = None,
        source_kind: str | None = None,
        correlation_id: str | None = None,
        connection_bindings: Sequence[ConnectionBinding] = (),
    ) -> None:
        """Initialize a RunResult with execution outcome and telemetry.

        ``diagnostics`` takes the load's diagnostics (and validate mode's
        problems); ``run_diagnostics`` takes run-level ones that belong to no
        tree node — a thread filter that matched nothing (``E115``), a
        preview skip or failure, or the error of a run that ended before its
        tree existed. Diagnostics on tree nodes are read from ``telemetry``.
        """
        self.status = status
        self.mode = mode
        self.config_type = config_type
        self.config_name = config_name
        self.duration_ms = duration_ms
        self.detail = detail
        self.telemetry = telemetry
        self.execution_plan = execution_plan
        self.preview_data = preview_data
        self._validation_errors = validation_errors
        self._diagnostics: tuple[Diagnostic, ...] = tuple(diagnostics or ())
        self._run_diagnostics: tuple[Diagnostic, ...] = tuple(run_diagnostics)
        self.thread_models: Mapping[str, Thread] | None = (
            MappingProxyType(dict(thread_models)) if thread_models is not None else None
        )
        self.setting_sources: Mapping[str, Mapping[str, RegistryDeclaration]] = MappingProxyType(
            dict(setting_sources or {})
        )
        self.preview_metadata = preview_metadata
        self.project = project
        self.project_root = project_root
        self.param_manifest = param_manifest
        self.source_kind = source_kind
        self.correlation_id = correlation_id
        self.connection_bindings: tuple[ConnectionBinding, ...] = tuple(connection_bindings)
        self.run_summary: RunSummary | None = None

    @property
    def validation_errors(self) -> list[str] | None:
        """Deprecated: use ``diagnostics``. Removed in 3.0.

        Validate mode's error messages; ``None`` when there are none.
        """
        _warn_deprecated_result("validation_errors", "diagnostics")
        return self._validation_errors

    @property
    def run_level_diagnostics(self) -> tuple[Diagnostic, ...]:
        """The run-level diagnostics that belong to no tree node. Read-only.

        A thread filter that matched nothing (``E115``), a preview skip or
        failure, or the error of a run that ended before its tree existed.
        Empty when the run's tree holds them (on its root).
        """
        return self._run_diagnostics

    def add_run_diagnostics(self, *diagnostics: Diagnostic) -> None:
        """Append run-level diagnostics: ones raised after the result was built.

        Args:
            *diagnostics: The diagnostics, listed after the existing ones.
        """
        self._run_diagnostics = (*self._run_diagnostics, *diagnostics)

    @property
    def diagnostics(self) -> list[Diagnostic]:
        """Every diagnostic of the result and every error in its tree, each once.

        A new list on each access: the load's diagnostics, the run-level
        ones, then the tree's error-severity diagnostics depth-first.
        Changing the list changes nothing on the result.
        """
        tree_errors = (d for d in self._tree_diagnostics() if d.is_error)
        return _unique((*self._diagnostics, *self._run_diagnostics, *tree_errors))

    @property
    def warnings(self) -> list[str]:
        """Messages of the run's warning-severity run-time diagnostics.

        Kept for compatibility; read :attr:`diagnostics` and the tree for the
        codes. A new list on each access: the run-level warnings, then the
        tree's (its root, then each node depth-first). Load warnings stay
        out; errors are never listed here.
        """
        return [d.message for d in self._run_time_diagnostics() if d.severity == "warning"]

    def _run_time_diagnostics(self) -> list[Diagnostic]:
        """The run-level diagnostics, then the tree's, each once."""
        return _unique((*self._run_diagnostics, *self._tree_diagnostics()))

    def _tree_diagnostics(self) -> list[Diagnostic]:
        """Every diagnostic in the run's telemetry tree, depth-first.

        A weave or loom run whose spans are off has no tree, but each executed thread
        still has its node on its ``ThreadResult``; those are read instead.
        """
        if self.telemetry is not None:
            return self.telemetry.all_diagnostics()
        return [
            d
            for tr in _thread_results(self.detail)
            if tr.telemetry is not None
            for d in tr.telemetry.diagnostics
        ]

    def dag(self, *, dark: bool | None = None) -> Any:
        """Return a DAG diagram for plan mode results.

        Returns a :class:`~weevr.engine.display.DAGDiagram` for plan mode,
        or ``None`` for other modes. For multi-weave loom results, returns
        a loom-level swimlane DAG.

        Args:
            dark: Force dark (``True``) or light (``False``) palette. ``None``
                uses ``prefers-color-scheme`` media query (default).
        """
        if self.mode is not ExecutionMode.PLAN or not self.execution_plan:
            return None
        from weevr.engine.display import DAGDiagram, render_dag_svg, render_loom_dag_svg

        plans = self.execution_plan
        if len(plans) == 1:
            return DAGDiagram(render_dag_svg(plans[0], self.thread_models, dark=dark))
        return DAGDiagram(render_loom_dag_svg(plans, self.thread_models, dark=dark))

    def _explain_thread(self, thread_name: str) -> list[str]:
        """One thread's lines: its source, target, steps, drift settings and exports."""
        lines: list[str] = []
        thread = (self.thread_models or {}).get(thread_name)
        if thread is None:
            return [f"  {thread_name}: (unavailable)"]
        sources = getattr(thread, "sources", {})
        if sources:
            first_src = next(iter(sources.values()))
            src_type = getattr(first_src, "type", "unknown")
            src_path = getattr(first_src, "alias", None) or getattr(first_src, "path", "")
            src_str = f"{src_type}:{src_path}"
        else:
            src_str = "(no source)"
        target = getattr(thread, "target", None)
        tgt_str = (
            getattr(target, "alias", None) or getattr(target, "path", "")
            if target
            else "(no target)"
        )
        steps = getattr(thread, "steps", [])
        step_count = len(steps)
        join_count = sum(1 for s in steps if hasattr(s, "join"))
        step_label = "step" if step_count == 1 else "steps"
        detail = f"{src_str} → {tgt_str}  {step_count} {step_label}"
        if join_count > 0:
            join_label = "join" if join_count == 1 else "joins"
            detail += f", {join_count} {join_label}"
        label = thread_name
        tpl_ref = getattr(thread, "template_ref", None)
        if tpl_ref:
            label = f"{thread_name} ({tpl_ref})"
        lines.append(f"  {label}: {detail}")
        if (write := self._explain_write(thread)) is not None:
            lines.append(f"    {write}")
        if (drift := self._explain_drift(thread_name, thread)) is not None:
            lines.append(f"    {drift}")
        if (storage := self._explain_storage(thread_name, thread)) is not None:
            lines.append(f"    {storage}")
        # Show exports if configured
        exports = getattr(thread, "exports", None)
        if exports:
            export_parts = []
            for exp in exports:
                exp_name = getattr(exp, "name", "?")
                exp_type = getattr(exp, "type", "?")
                exp_target = getattr(exp, "alias", None) or getattr(exp, "path", "") or ""
                export_parts.append(f"{exp_name} ({exp_type} → {exp_target})")
            lines.append(f"    exports: {', '.join(export_parts)}")
        # Show sub-pipelines if with: block is present
        with_block = getattr(thread, "with_", None)
        if with_block:
            lines.append("    sub-pipelines:")
            for cte_name, cte in with_block.items():
                cte_steps = getattr(cte, "steps", [])
                step_types = [_step_type(s) for s in cte_steps]
                cte_count = len(cte_steps)
                cte_label = "step" if cte_count == 1 else "steps"
                cte_from = getattr(cte, "from_", "?")
                type_str = f" ({', '.join(step_types)})" if step_types else ""
                lines.append(
                    f"      {cte_name} \u2190 {cte_from}  {cte_count} {cte_label}{type_str}"
                )
        return lines

    def _explain_write(self, thread: Thread) -> str | None:
        """The thread's scope, and when its merge updates a matched row."""
        write = getattr(thread, "write", None)
        scope = getattr(write, "scope", None)
        parts = []
        if scope is not None:
            named = f"where {scope.where}" if scope.columns is None else setting_text(scope.columns)
            parts.append(f"scope={named}")
        if (updates := self._explain_updates(thread)) is not None:
            parts.append(updates)
        return f"write: {', '.join(parts)}" if parts else None

    def _explain_updates(self, thread: Thread) -> str | None:
        """When a merge updates a matched row, and whether the config says so."""
        write = getattr(thread, "write", None)
        dimension = getattr(getattr(thread, "target", None), "dimension", None)
        if write is None or write.mode != "merge" or write.on_match != "update" or dimension:
            return None
        source = "declared" if "update_when" in write.model_fields_set else "default"
        return f"update_when={write.update_when} ({source})"

    def _explain_drift(self, name: str, thread: Thread) -> str | None:
        """The thread's drift settings in force, each with where it was declared."""
        drift = getattr(getattr(thread, "target", None), "drift", None)
        if drift is None:
            return None
        return self._explain_settings(name, "drift", drift.model_dump())

    def _explain_storage(self, name: str, thread: Thread) -> str | None:
        """The table settings the thread declares or inherits, each with where from."""
        storage = getattr(getattr(thread, "target", None), "storage", None)
        settings = {} if storage is None else declared_storage(storage)
        return self._explain_settings(name, "storage", settings) if settings else None

    def _explain_settings(self, name: str, block: str, settings: Mapping[str, Any]) -> str:
        """One line for a ``target`` block: each setting, its value and its source."""
        sources = self.setting_sources.get(name, {})
        parts = [
            f"{setting}={setting_text(value)} ({source.label if source else 'default'})"
            for setting, value in settings.items()
            for source in [sources.get(f"{block}.{setting}")]
        ]
        return f"{block}: {', '.join(parts)}"

    def explain(self) -> str:
        """Return a detailed text breakdown of the execution plan.

        Includes dependency provenance, cache targets, lookup schedule,
        and per-thread source/target/step summary with its drift settings.
        Sections with no data are omitted. A thread planned on its own gives
        its summary alone. Returns empty string for non-plan modes.
        """
        if self.mode is not ExecutionMode.PLAN:
            return FormattedText("")
        if not self.execution_plan:
            # A thread planned on its own has no order to show, only itself.
            names = self.thread_models if self.config_type == "thread" else None
            return FormattedText(
                "\n".join(line for name in names or () for line in self._explain_thread(name))
            )

        lines: list[str] = []
        plans = self.execution_plan

        if self.config_type == "loom":
            lines.append(f"Loom: {self.config_name} — {len(plans)} weaves")
            lines.append("")

        for plan_idx, plan in enumerate(plans):
            if plan_idx > 0:
                lines.append("")
            lines.append(f"Plan: {plan.weave_name}")
            lines.append("═" * (len(f"Plan: {plan.weave_name}") + 2))

            # Section 1: Execution order
            lines.append("")
            lines.append("Execution order:")
            for i, group in enumerate(plan.execution_order, 1):
                lines.append(f"  {i}. [{', '.join(group)}]")

            # Section 2: Dependencies with provenance
            lines.append("")
            lines.append("Dependencies:")
            for thread_name in plan.threads:
                deps = plan.dependencies.get(thread_name, [])
                if not deps:
                    lines.append(f"  {thread_name}  (none)")
                else:
                    inferred = set(plan.inferred_dependencies.get(thread_name, []))
                    explicit = set(plan.explicit_dependencies.get(thread_name, []))
                    dep_parts: list[str] = []
                    for d in deps:
                        if d in explicit:
                            dep_parts.append(f"{d} (explicit)")
                        elif d in inferred:
                            dep_parts.append(f"{d} (inferred)")
                        else:
                            dep_parts.append(d)
                    lines.append(f"  {thread_name} \u2190 {', '.join(dep_parts)}")

            # Section 3: Cache targets
            if plan.cache_targets:
                lines.append("")
                lines.append("Cache targets:")
                for ct in plan.cache_targets:
                    consumers = plan.dependents.get(ct, [])
                    n = len(consumers)
                    if consumers:
                        consumer_str = ", ".join(consumers)
                        lines.append(f"  {ct}  {n} consumer{'s' if n != 1 else ''}: {consumer_str}")
                    else:
                        lines.append(f"  {ct}  (no consumers)")

            # Section 4: Lookup schedule
            if plan.lookup_schedule:
                lines.append("")
                lines.append("Lookup schedule:")
                for group_idx, names in sorted(plan.lookup_schedule.items()):
                    label = f"before group {group_idx}"
                    lines.append(f"  {label}: {', '.join(names)}")

            # Section 5: Thread detail
            if self.thread_models:
                lines.append("")
                lines.append("Thread detail:")
                for thread_name in plan.threads:
                    lines += self._explain_thread(thread_name)

        return FormattedText("\n".join(lines))

    @property
    def warp_uses(self) -> dict[str, WarpUse | None] | None:
        """Each thread's warp and how it was found, by thread name.

        Set for plan and validate results (from :attr:`thread_models`);
        ``None`` when the result holds no thread models. A thread that uses
        no warp maps to ``None``.
        """
        if self.thread_models is None:
            return None
        from weevr.config.warp import warp_use

        return {
            name: warp_use(thread, self.project_root) for name, thread in self.thread_models.items()
        }

    def _summary_warps(self) -> list[str]:
        """The ``Warps:`` lines of plan and validate summaries."""
        uses = self.warp_uses
        if not uses:
            return []
        lines = ["", "Warps:"]
        for name, use in uses.items():
            lines.append(f"  {name}: {use.how} {use.file}" if use else f"  {name}: none")
        return lines

    def summary(self) -> str:
        """Return a formatted, human-readable execution summary."""
        lines: list[str] = [f"Status: {self.status}"]

        if self.mode is ExecutionMode.EXECUTE:
            lines.extend(self._summary_execute())
        elif self.mode is ExecutionMode.VALIDATE:
            lines.extend(self._summary_validate())
        elif self.mode is ExecutionMode.PLAN:
            lines.extend(self._summary_plan())
        elif self.mode is ExecutionMode.PREVIEW:
            lines.extend(self._summary_preview())

        if self.mode in (ExecutionMode.VALIDATE, ExecutionMode.PLAN):
            lines.extend(self._summary_connections())

        if self.mode in (ExecutionMode.PLAN, ExecutionMode.PREVIEW):
            # Validate and execute list their errors in their own sections.
            errors = [d for d in self.diagnostics if d.is_error]
            if errors:
                lines.extend(["", "Errors:", *(f"  - {d}" for d in errors)])
        warnings = [
            d
            for d in _unique((*self._diagnostics, *self._run_time_diagnostics()))
            if d.severity == "warning"
        ]
        if warnings:
            lines.append("")
            lines.append("Warnings:")
            lines.extend(f"  - {d}" for d in warnings)
        notes = [d for d in self.diagnostics if d.severity == "info"]
        if notes:
            lines.append("")
            lines.append("Notes:")
            lines.extend(f"  - {d}" for d in notes)

        return FormattedText("\n".join(lines))

    def _repr_html_(self) -> str | None:
        """Notebook rich display protocol.

        Renders a styled HTML report appropriate for the execution mode:
        plan mode gets a summary table with embedded DAG SVG, execute mode
        gets a thread results table, validate mode gets a check/error report,
        and preview mode gets an output shape table.
        """
        from weevr.engine.display import render_result_html

        return render_result_html(self)

    def _summary_execute(self) -> list[str]:
        lines: list[str] = [f"Scope:  {self.config_type}:{self.config_name}"]

        # Sum the known counts; None means a write whose count could not
        # be attributed (unknown, never 0) — the accompanying warning
        # qualifies the total.
        rows_written: int | None = 0
        if self.detail is not None:
            if self.config_type == "thread":
                rows_written = getattr(self.detail, "rows_written", 0)
            else:
                thread_results: list[Any] = []
                if self.config_type == "weave":
                    thread_results = getattr(self.detail, "thread_results", [])
                elif self.config_type == "loom":
                    for wr in getattr(self.detail, "weave_results", []):
                        thread_results.extend(getattr(wr, "thread_results", []))
                rows_written = sum(
                    rows
                    for tr in thread_results
                    if (rows := getattr(tr, "rows_written", 0)) is not None
                )

        rows_text = "unknown" if rows_written is None else f"{rows_written:,}"
        lines.append(f"Rows:   {rows_text} written")
        lines.append(f"Time:   {_format_duration(self.duration_ms)}")

        if self.config_type == "loom" and self.detail is not None:
            weave_results = getattr(self.detail, "weave_results", [])
            if weave_results:
                lines.append("")
                lines.append("Weaves:")
                for wr in weave_results:
                    thread_count = len(getattr(wr, "thread_results", []))
                    wr_dur = _format_duration(getattr(wr, "duration_ms", 0))
                    lines.append(
                        f"  {wr.weave_name}  {wr.status}  {thread_count} threads  {wr_dur}"
                    )

        # Every error of the run: its error diagnostics (node errors
        # included), then failed threads whose node holds none.
        errors = [str(d) for d in self.diagnostics if d.is_error]
        errors.extend(self._collect_thread_errors())
        if errors:
            lines.append("")
            lines.append("Errors:")
            for err in errors:
                lines.append(f"  - {err}")

        # Collect export results from telemetry
        export_results = self._collect_export_results()
        if export_results:
            lines.append("")
            lines.append("Exports:")
            for name, fmt, rows, status, error in export_results:
                entry = f"  {name} ({fmt})  {rows:,} rows  {status}"
                if error:
                    entry += f"  — {error}"
                lines.append(entry)

        lines.extend(_summary_steps(self._thread_nodes()))
        return lines

    def _thread_nodes(self) -> list[tuple[str, Any]]:
        """Each thread node of the telemetry tree with its name, in tree order."""
        root = getattr(self.telemetry, "root", None)
        if root is None:
            return []
        if self.config_type == "thread":
            name = getattr(self.detail, "thread_name", None) or self.config_name
            return [(name, root)]
        weaves = getattr(root, "weaves", None)
        weave_nodes = list(weaves.values()) if weaves is not None else [root]
        return [
            (name, node)
            for weave in weave_nodes
            for name, node in (getattr(weave, "threads", None) or {}).items()
        ]

    def _collect_thread_errors(self) -> list[str]:
        """Error text of failed threads whose node holds no error diagnostic.

        A thread whose node holds one is reported through :attr:`diagnostics`.
        """
        return [
            f"[{tr.thread_name}] {tr.error}"
            for tr in _thread_results(self.detail)
            if tr.error and not _node_has_error(tr)
        ]

    def _collect_export_results(self) -> list[tuple[str, str, int, str, str | None]]:
        """Extract export results from telemetry."""
        results: list[tuple[str, str, int, str, str | None]] = []
        if self.telemetry is None:
            return results

        def _extract_from_thread_telem(tt: Any) -> None:
            for er in getattr(tt, "export_results", []):
                results.append(
                    (
                        getattr(er, "name", "?"),
                        getattr(er, "type", "?"),
                        getattr(er, "rows_written", 0),
                        getattr(er, "status", "?"),
                        getattr(er, "error", None),
                    )
                )

        root = getattr(self.telemetry, "root", None)
        if self.config_type == "thread":
            _extract_from_thread_telem(root)
        elif self.config_type == "weave":
            for tt in getattr(root, "threads", {}).values():
                _extract_from_thread_telem(tt)
        elif self.config_type == "loom":
            for wt in getattr(root, "weaves", {}).values():
                for tt in getattr(wt, "threads", {}).values():
                    _extract_from_thread_telem(tt)

        return results

    def _summary_connections(self) -> list[str]:
        """Each connection's declaring tier and per-field binding; empty without any."""
        if not self.connection_bindings:
            return []
        from weevr.config.connection_bindings import describe

        return ["", "Connections:", *(f"  {describe(b)}" for b in self.connection_bindings)]

    def _summary_validate(self) -> list[str]:
        lines: list[str] = [
            "Mode:   validate",
            f"Scope:  {self.config_type}:{self.config_name}",
            *self._summary_project(),
        ]

        errors = [d for d in self.diagnostics if d.is_error]
        if errors:
            lines.append("Errors:")
            for d in errors:
                lines.append(f"  - {d}")
        else:
            lines.append("Checks: config schema \u2713 | DAG \u2713 | sources \u2713")

        lines.extend(self._summary_warps())
        return lines

    def _summary_project(self) -> list[str]:
        """The project root and identity lines, when the run recorded a root."""
        if self.project_root is None:
            return []
        return [
            f"Root:   {self.project_root}",
            f"Project: {_format_project(self.project)}",
        ]

    def _summary_plan(self) -> list[str]:
        lines: list[str] = [
            "Mode:   plan",
            f"Scope:  {self.config_type}:{self.config_name}",
            *self._summary_project(),
        ]

        if self.execution_plan:
            total_threads = 0
            total_cached = 0
            total_lookups = 0

            lines.append("")
            lines.append("Execution order:")
            for plan in self.execution_plan:
                cache_set = set(plan.cache_targets)
                total_threads += len(plan.threads)
                total_cached += len(plan.cache_targets)
                if plan.lookup_schedule:
                    for names in plan.lookup_schedule.values():
                        total_lookups += len(names)

                for i, group in enumerate(plan.execution_order, 1):
                    labeled = [f"{t}*" if t in cache_set else t for t in group]
                    lines.append(f"  {i}. [{', '.join(labeled)}]")

            footer = f"{total_threads} threads | {total_cached} cached"
            if total_lookups > 0:
                footer += f" | {total_lookups} lookups"
            lines.append("")
            lines.append(footer)

        lines.extend(self._summary_warps())
        return lines

    def _summary_preview(self) -> list[str]:
        lines: list[str] = [
            "Mode:   preview",
            f"Scope:  {self.config_type}:{self.config_name}",
        ]

        if self.preview_data:
            lines.append("")
            lines.append("Preview:")
            preview_meta = self.preview_metadata or {}
            for name in self.preview_data:
                meta = preview_meta.get(name) or {}
                output_schema = meta.get("output_schema")
                rows = meta.get("row_count")
                if output_schema is not None and rows is not None:
                    lines.append(f"  {name}  {len(output_schema)} cols \u00d7 {rows} rows")
                else:
                    lines.append(f"  {name}  (unavailable)")
            lines.extend(
                _summary_steps([(name, preview_meta.get(name) or {}) for name in self.preview_data])
            )

        return lines


def _thread_results(detail: Any) -> list[ThreadResult]:
    """The thread results of an engine result, flattened; empty without one."""
    if detail is None:
        return []
    if hasattr(detail, "weave_results"):
        return [tr for wr in detail.weave_results for tr in wr.thread_results]
    if hasattr(detail, "thread_results"):
        return list(detail.thread_results)
    return [detail]


def _unique(diagnostics: Iterable[Diagnostic]) -> list[Diagnostic]:
    """The diagnostics in order, each equal one listed once."""
    return list(dict.fromkeys(diagnostics))


def _node_has_error(thread_result: ThreadResult) -> bool:
    """Whether a thread result's node holds an error diagnostic."""
    node = thread_result.telemetry
    return node is not None and any(d.is_error for d in node.diagnostics)


def _step_rows(value: int | None) -> str:
    """A step row count for the summary; an em dash when it was not collected."""
    return "\u2014" if value is None else f"{value:,}"


def _summary_steps(threads: Sequence[tuple[str, Any]]) -> list[str]:
    """Summary lines listing each thread's pipeline steps; empty when none has steps.

    Args:
        threads: ``(thread name, holder)`` pairs, where the holder is a thread
            node or a preview metadata dict carrying ``steps``.
    """
    lines: list[str] = []
    for name, holder in threads:
        steps = (
            holder.get("steps") if isinstance(holder, Mapping) else getattr(holder, "steps", None)
        )
        if not steps:
            continue
        if not lines:
            lines.extend(["", "Steps:"])
        lines.append(f"  {name}")
        for step in steps:
            where = f"{step.index}" if step.scope == "main" else f"{step.scope}.{step.index}"
            line = f"    {where}  {step.type}  {step.label}"
            # Counts are collected only with per-step counting on.
            if step.rows_in is not None or step.rows_out is not None:
                line += f"  {_step_rows(step.rows_in)} \u2192 {_step_rows(step.rows_out)} rows"
            lines.append(line)
    return lines


def _loaded_entries(weave: Any, threads: Mapping[str, Any]) -> list[Any]:
    """A weave's thread entries for planning, without threads a collecting load skipped.

    A thread that failed to load has an entry but no model. It is left out,
    and so are dependencies on it: it is defined, just broken, and its load
    error already reports it.
    """
    entries = list(weave.threads)
    skipped = {entry.effective_name for entry in entries} - set(threads)
    if not skipped:
        return entries
    kept = []
    for entry in entries:
        if entry.effective_name in skipped:
            continue
        if entry.dependencies:
            deps = [dep for dep in entry.dependencies if dep not in skipped]
            entry = entry.model_copy(update={"dependencies": deps})
        kept.append(entry)
    return kept


def _lookups(weave: Any) -> dict[str, Any] | None:
    """A weave's Lookups as a plain dict, or ``None`` when it declares none."""
    return dict(weave.lookups) if weave.lookups else None


@dataclass(frozen=True)
class PlanIssue:
    """One weave's plan-time failure, from :meth:`LoadedConfig.validate_plans`.

    Attributes:
        weave_name: The weave whose plan could not be built.
        message: What went wrong, without the weave prefix.
        error: The exception the planner raised; ``None`` when the weave itself
            is missing from the loaded config.
        diagnostic: The coded diagnostic behind the failure: the planner's own
            code, ``D104`` for a missing weave, or the generic ``D100``.
    """

    weave_name: str
    message: str
    error: Exception | None
    diagnostic: Diagnostic | None = None


def _step_type(step: Any) -> str:
    """A pipeline step's type key as written in config: its one field's name."""
    fields = getattr(type(step), "model_fields", None)
    return next(iter(fields)) if fields else type(step).__name__.replace("Step", "").lower()


def with_derived_load_warnings(
    document: ResolvedDocument, warnings: Sequence[Diagnostic]
) -> list[Diagnostic]:
    """Add the warnings only the whole loaded tree can show to a load's warnings.

    Today that is ``R150``, for a thread repeating the audit columns of the
    thread it reads. Call this once, on the loader's warnings, before logging
    them and wrapping them in :meth:`LoadedConfig.from_document`, which adds
    nothing itself, so the warnings are logged and reported alike.

    Args:
        document: The tree the config loader returned.
        warnings: The load's warning diagnostics.

    Returns:
        ``warnings`` followed by the derived ones.
    """
    from weevr.engine.audit_chain import audit_chain_diagnostics

    return [*warnings, *audit_chain_diagnostics(document)]


class LoadedConfig:
    """A hydrated config with its resolved children, returned without executing.

    Returned by ``Context.load()`` and :func:`weevr.config.load_resolved`.
    Provides the underlying model (Thread, Weave, or Loom), the resolved
    config tree, the load warnings, and a lazily-built execution plan for
    weave/loom configs. Proxies attribute access to the model for
    convenience.

    Attributes:
        model: The hydrated domain model.
        config_type: Config kind (``"thread"``, ``"weave"``, ``"loom"``).
        config_name: Name derived from the config file path.
        document: The resolved config tree.
        project: The project document the load ran under, or ``None``.
        project_root: The project root the load resolved against; ``None``
            when unknown.
        resolved_threads: Deprecated; use ``document``.
        resolved_weaves: Deprecated; use ``document``.
        diagnostics: The load's warning diagnostics.
        warnings: Deprecated; use ``diagnostics``.
    """

    __slots__ = (
        "_document",
        "_children_given",
        "_warnings",
        "_diagnostics",
        "_execution_plan",
        "_plan_built",
    )

    def __init__(
        self,
        model: Any,
        config_type: str,
        config_name: str,
        threads: dict[str, dict[str, Any]] | None = None,
        weaves: dict[str, Any] | None = None,
        warnings: list[str] | tuple[str, ...] | None = None,
    ) -> None:
        """Build from a hydrated model and its children.

        The loader uses :meth:`from_document`; this form assembles the tree
        from parts. Thread and weave values may be models or their dicts.
        Children the model's entries don't list are left out of the tree.
        """
        from weevr.config.document import ResolvedDocument

        self._document = ResolvedDocument.from_models(
            model, config_type, config_name, threads=threads, weaves=weaves
        )
        # A weave or loom built without its children has no plan to build.
        self._children_given = threads is not None and (config_type != "loom" or weaves is not None)
        self._warnings: tuple[str, ...] = tuple(warnings or ())
        self._diagnostics: tuple[Diagnostic, ...] = ()
        self._execution_plan: list[Any] | None = None
        self._plan_built = False

    @classmethod
    def from_document(
        cls, document: ResolvedDocument, diagnostics: Sequence[Diagnostic] = ()
    ) -> LoadedConfig:
        """Wrap a resolved config tree and its load diagnostics.

        Args:
            document: The tree the config loader returned.
            diagnostics: The load's warning diagnostics, in emission order.

        Returns:
            The loaded config.
        """
        loaded = cls.__new__(cls)
        loaded._document = document
        loaded._children_given = True
        loaded._diagnostics = tuple(diagnostics)
        loaded._warnings = tuple(f"WARN: {d.message}" for d in loaded._diagnostics)
        loaded._execution_plan = None
        loaded._plan_built = False
        return loaded

    @property
    def document(self) -> ResolvedDocument:
        """The resolved config tree: the model, then each weave and thread it pulls in."""
        return self._document

    @property
    def model(self) -> Any:
        """The underlying Thread, Weave, or Loom model."""
        return self._document.model

    @property
    def project(self) -> Project | None:
        """The project the config loaded under (its ``weevr.yaml``); ``None`` without one."""
        return self._document.project

    @property
    def project_root(self) -> str | None:
        """The project root references and Source paths resolved against; ``None`` if unknown."""
        return self._document.project_root

    @property
    def config_type(self) -> str:
        """Config kind: ``"thread"``, ``"weave"``, or ``"loom"``."""
        return self._document.kind

    @property
    def config_name(self) -> str:
        """Name derived from the config file path."""
        return self._document.name

    @property
    def resolved_threads(self) -> Mapping[str, Mapping[str, Thread]]:
        """Deprecated: use ``document.weave_threads()``. Removed in 3.0.

        Each weave's hydrated threads, by weave name then effective thread
        name. A weave config has one entry (the weave itself); a loom has one
        per weave; a thread config has none. Read-only.
        """
        _warn_deprecated("resolved_threads", "document.weave_threads()")
        return MappingProxyType(
            {
                name: MappingProxyType(threads)
                for name, threads in self._document.weave_threads().items()
            }
        )

    @property
    def resolved_weaves(self) -> Mapping[str, Weave]:
        """Deprecated: use ``document.weaves()``. Removed in 3.0.

        A loom's hydrated weaves by name; empty for thread and weave configs.
        Read-only.
        """
        _warn_deprecated("resolved_weaves", "document.weaves()")
        return MappingProxyType(self._document.weaves())

    @property
    def diagnostics(self) -> tuple[Diagnostic, ...]:
        """The load's warning diagnostics, in order. Errors raise instead of loading."""
        return self._diagnostics

    @property
    def warnings(self) -> tuple[str, ...]:
        """Deprecated: use ``diagnostics``. Removed in 3.0.

        Load warnings as ``"WARN: …"`` strings, one per warning diagnostic.
        """
        _warn_deprecated("warnings", "diagnostics")
        return self._warnings

    @property
    def execution_plan(self) -> list[Any] | None:
        """Lazily-built execution plans for weave/loom configs.

        Returns ``None`` for thread configs. For weave configs, returns a
        single-element list. For loom configs, returns one plan per weave.
        """
        if self._plan_built:
            return self._execution_plan
        self._plan_built = True

        if self.config_type == "thread":
            self._execution_plan = None
            return self._execution_plan

        from weevr.engine.planner import build_plan

        plans = [
            build_plan(weave_name=name, threads=threads, thread_entries=entries, lookups=lookups)
            for name, weave, threads, entries, lookups in self._plan_inputs()
            if weave is not None
        ]
        self._execution_plan = plans if plans else None
        return self._execution_plan

    def validate_plans(self) -> tuple[PlanIssue, ...]:
        """Build every weave's plan and report the ones that fail.

        Unlike :attr:`execution_plan`, which raises on the first failure, this
        collects one :class:`PlanIssue` per failing weave — dependency cycles,
        conflicting writers of one target, Lookup problems — in loom order. A
        loom weave missing from the loaded config is an issue too. Plan-time
        checks only: nothing reads data or needs Spark.

        Returns:
            The issues found; empty when every plan builds and for thread configs.
        """
        from weevr.diagnostics import diagnostic
        from weevr.engine.planner import build_plan
        from weevr.errors import WeevError

        issues: list[PlanIssue] = []
        for name, weave, threads, entries, lookups in self._plan_inputs():
            file = self._weave_file(name)
            if weave is None:
                message = f"Weave '{name}' not found"
                missing = diagnostic(
                    "D104", message, node=name, file=self._document.source_ref or None
                )
                issues.append(PlanIssue(name, message, None, missing))
                continue
            try:
                build_plan(
                    weave_name=name, threads=threads, thread_entries=entries, lookups=lookups
                )
            except Exception as exc:
                text = exc.plain_text() if isinstance(exc, WeevError) else str(exc)
                coded = getattr(exc, "diagnostics", None)
                issue = coded[0] if coded else diagnostic("D100", text, node=name)
                if file is not None:
                    issue = issue.located(file)
                issues.append(PlanIssue(name, text, exc, issue))
        return tuple(issues)

    def _weave_file(self, name: str) -> str | None:
        """The file a weave is written in, from the tree; ``None`` when the tree doesn't know."""
        document = self._document
        node = document if document.kind == "weave" else document.children.get(name)
        if node is None:
            return None
        return node.source_ref or None

    def _plan_inputs(
        self,
    ) -> Iterator[tuple[str, Any, dict[str, Any], list[Any], dict[str, Any] | None]]:
        """Yield each weave's planner inputs: name, model, threads, entries, lookups.

        The model is ``None`` for a loom weave missing from the loaded config.
        """
        document = self._document
        if not self._children_given:
            return
        if document.kind == "weave":
            threads = document.weave_threads()[document.name]
            weave = document.model
            yield document.name, weave, threads, _loaded_entries(weave, threads), _lookups(weave)
        elif document.kind == "loom":
            threads_by_weave = document.weave_threads()
            for weave_entry in document.model.weaves:
                name = weave_entry.effective_name
                child = document.children.get(name)
                if child is None:
                    yield name, None, {}, [], None
                    continue
                weave = child.model
                threads = threads_by_weave[name]
                yield name, weave, threads, _loaded_entries(weave, threads), _lookups(weave)

    def flow(self, *, dark: bool | None = None) -> Any:
        """Return a thread flow diagram for thread configs.

        Generates an inline SVG showing the thread's processing pipeline:
        sources, joins, transforms, and target. Returns ``None`` for
        weave/loom configs (use per-thread flow in result reports instead).

        Args:
            dark: Force dark (``True``) or light (``False``) palette. ``None``
                uses ``prefers-color-scheme`` media query (default).

        Returns:
            A :class:`~weevr.engine.display.FlowDiagram`, or ``None``
            for non-thread configs.
        """
        if self.config_type != "thread":
            return None
        from weevr.engine.display import FlowDiagram, render_flow_svg

        return FlowDiagram(render_flow_svg(self.model, dark=dark))

    def __getattr__(self, name: str) -> Any:
        """Proxy attribute access to the underlying model."""
        model = self._document.model
        try:
            return getattr(model, name)
        except AttributeError:
            model_type = type(model).__name__
            raise AttributeError(
                f"'{type(self).__name__}' object has no attribute '{name}' "
                f"(underlying {model_type} model does not have this attribute either)"
            ) from None


def _warn_deprecated_result(name: str, replacement: str) -> None:
    import warnings

    warnings.warn(
        f"RunResult.{name} is deprecated and will be removed in weevr 3.0; "
        f"use RunResult.{replacement} instead.",
        DeprecationWarning,
        stacklevel=3,
    )


def _warn_deprecated(name: str, replacement: str) -> None:
    import warnings

    warnings.warn(
        f"LoadedConfig.{name} is deprecated and will be removed in weevr 3.0; "
        f"use LoadedConfig.{replacement} instead.",
        DeprecationWarning,
        stacklevel=3,
    )
