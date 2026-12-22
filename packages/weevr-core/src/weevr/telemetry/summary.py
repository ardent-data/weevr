"""The run summary — a compact, versioned description of one execute run.

A :class:`RunSummary` is what an orchestrator reads to branch on a run: who
ran what, how it ended, per-weave and per-thread rollups, totals, and every
diagnostic with the node it belongs to. It is derived from the run's
:class:`~weevr.telemetry.tree.RunTelemetry` by :meth:`RunSummary.from_telemetry`,
which is pure and Spark-free, and its JSON Schema is published as an output
artifact (``docs/schema/output/run-summary.json``).

Fields marked ``x-weevr-stability: experimental`` in the schema may change in
a minor release; every other field changes only at a major one.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import ConfigDict, Field

from weevr.diagnostics.record import Diagnostic
from weevr.model.base import FrozenBase
from weevr.telemetry.environment import RunEnvironment
from weevr.telemetry.results import AssertionStatus
from weevr.telemetry.span import SpanStatus
from weevr.telemetry.tree import LoomNode, RunTelemetry, ThreadNode, WeaveNode

SUMMARY_VERSION = "1"
"""The artifact version of :class:`RunSummary`; bumped only by a breaking shape change."""

STABILITY_KEY = "x-weevr-stability"
"""JSON Schema keyword marking a field's stability; ``experimental`` may change in a minor."""

_EXPERIMENTAL: dict[str, Any] = {STABILITY_KEY: "experimental"}

_GATE_CODES = frozenset({"Q101", "Q102"})
"""The codes of a quality gate that failed or could not be evaluated."""

type RunStatus = Literal["success", "failure", "partial"]
type ConfigKind = Literal["thread", "weave", "loom"]
type SummaryMode = Literal["execute", "validate", "plan", "preview"]


class ModeReason(StrEnum):
    """Why a thread read its sources the way it did. Experimental.

    Derived from the thread's load mode and whether it found prior watermark
    state; the write mode is reported separately (``write_mode``).

    Attributes:
        FULL: ``load.mode: full`` — every run reads the whole source.
        WATERMARK_FIRST_RUN: ``incremental_watermark`` with no prior
            watermark state — the whole source was read.
        WATERMARK: ``incremental_watermark`` past the stored high-water mark.
        PARAMETER: ``incremental_parameter`` — the slice the params select.
        CDC_FIRST_RUN: ``cdc`` with no prior state — the whole source was read.
        CDC: ``cdc`` past the stored change position.
    """

    FULL = "full"
    WATERMARK_FIRST_RUN = "watermark_first_run"
    WATERMARK = "watermark"
    PARAMETER = "parameter"
    CDC_FIRST_RUN = "cdc_first_run"
    CDC = "cdc"


class _SummaryModel(FrozenBase):
    """Base of the summary models: frozen, and strict about unknown keys."""

    model_config = ConfigDict(frozen=True, extra="forbid")


class SummaryError(_SummaryModel):
    """The error that failed a node or the run.

    Attributes:
        path: Node path of the node that failed (``loom/weave/thread``);
            ``None`` for a run-level error.
        code: Stable diagnostic code (``E103``); ``None`` when the failure
            carried no diagnostic.
        message: Human-readable error text.
    """

    path: str | None = None
    code: str | None = None
    message: str


class ThreadRollup(_SummaryModel):
    """One thread of the run.

    Attributes:
        name: The thread's name in its weave.
        path: Node path (``loom/weave/thread``, ``weave/thread`` or
            ``thread``).
        weave: The weave the thread ran in; ``None`` for a thread run.
        status: ``success``, ``failure`` or ``skipped``.
        duration_ms: Duration of the thread span; ``None`` for a skipped
            thread.
        rows_read: Rows read from sources.
        rows_written: Rows written; ``None`` when unknown.
        rows_quarantined: Source rows sent to quarantine.
        load_mode: Configured load mode; ``None`` when not recorded.
        write_mode: Write mode used; ``None`` when the thread did not write.
        mode_reason: Why the thread read what it read. Experimental.
        target: Physical path of the table written — the thread's lineage
            output; ``None`` when the thread did not write.
        validations_failed: Validation rules with at least one failed row.
        assertions_failed: Assertions evaluated that did not hold.
        assertions_errored: Assertions that could not be evaluated.
        skip_reason: The condition that skipped the thread; ``None`` when it
            ran or was skipped after an upstream failure.
        error: The error that failed the thread; ``None`` otherwise.
    """

    name: str
    path: str
    weave: str | None = None
    status: Literal["success", "failure", "skipped"]
    duration_ms: float | None = None
    rows_read: int = 0
    rows_written: int | None = 0
    rows_quarantined: int = 0
    load_mode: str | None = None
    write_mode: str | None = None
    mode_reason: ModeReason | None = Field(default=None, json_schema_extra=_EXPERIMENTAL)
    target: str | None = None
    validations_failed: int = 0
    assertions_failed: int = 0
    assertions_errored: int = 0
    skip_reason: str | None = None
    error: SummaryError | None = None


class WeaveRollup(_SummaryModel):
    """One weave of the run.

    Attributes:
        name: The weave's name in its loom (or the weave run's name).
        path: Node path (``loom/weave`` or ``weave``).
        status: ``success``, ``failure``, ``partial`` or ``skipped``.
        duration_ms: Duration of the weave span; ``None`` when skipped.
        threads: Threads of the weave that ran or were skipped.
        threads_failed: Threads that failed.
        threads_skipped: Threads that did not run.
        skip_reason: The condition that skipped the weave; ``None`` when it
            ran.
        error: The first error raised in the weave; ``None`` when none. A
            quality gate that let the run go on is not counted.
    """

    name: str
    path: str
    status: Literal["success", "failure", "partial", "skipped"]
    duration_ms: float | None = None
    threads: int = 0
    threads_failed: int = 0
    threads_skipped: int = 0
    skip_reason: str | None = None
    error: SummaryError | None = None


class RunTotals(_SummaryModel):
    """Totals across every thread of the run.

    Attributes:
        weaves: Weaves that ran or were skipped.
        threads: Threads that ran or were skipped.
        threads_succeeded: Threads that succeeded.
        threads_failed: Threads that failed.
        threads_skipped: Threads that did not run.
        rows_read: Rows read, summed.
        rows_written: Known written rows, summed.
        rows_written_unknown: Threads whose written count is unknown; when
            non-zero, ``rows_written`` is a lower bound.
        rows_quarantined: Rows quarantined, summed.
        validations_failed: Validation rules with failed rows, summed.
        assertions_failed: Assertions that did not hold, summed.
        assertions_errored: Assertions that could not be evaluated, summed.
    """

    weaves: int = 0
    threads: int = 0
    threads_succeeded: int = 0
    threads_failed: int = 0
    threads_skipped: int = 0
    rows_read: int = 0
    rows_written: int = 0
    rows_written_unknown: int = 0
    rows_quarantined: int = 0
    validations_failed: int = 0
    assertions_failed: int = 0
    assertions_errored: int = 0


class SummaryDiagnostic(_SummaryModel):
    """One diagnostic of the run, with the node it was raised on.

    Attributes:
        path: Node path of the node holding it (``loom/weave/thread``);
            for a run-level diagnostic, the diagnostic's own ``node`` (or
            ``None``).
        code: Stable code (``E103``).
        name: Kebab-case label of the code.
        severity: ``error``, ``warning`` or ``info``.
        category: ``config``, ``data`` or ``platform``.
        message: Human-readable text; may be reworded in any release.
    """

    path: str | None = None
    code: str
    name: str
    severity: Literal["error", "warning", "info"]
    category: Literal["config", "data", "platform"]
    message: str


class DiagnosticCounts(_SummaryModel):
    """Diagnostics of the run, counted by severity.

    Attributes:
        error: Error-severity diagnostics.
        warning: Warning-severity diagnostics.
        info: Info-severity diagnostics.
    """

    error: int = 0
    warning: int = 0
    info: int = 0


class RunArtifact(_SummaryModel):
    """One artifact a run wrote: a run file, or a Run Store table it added rows to.

    Attributes:
        kind: ``file`` for a run file, ``table`` for a Delta table the run
            appended rows to.
        name: The file's name (``run-summary.json``, ``telemetry.json``) or
            the table's (``execution_history``, ``validation_results``).
        uri: Where it is: the file's path or URI, or the table's path.
    """

    kind: Literal["file", "table"]
    name: str
    uri: str


class RunSummary(_SummaryModel):
    """A compact, versioned description of one execute run.

    Attributes:
        version: The artifact version, ``"1"``.
        run_id: The run's trace id; ``None`` when the run recorded no tree.
        correlation_id: The id the caller passed to ``Context.run``.
        project_id: The project's id (its ``weevr.yaml``); ``None`` without
            one.
        project_name: The project's name; ``None`` without one.
        config_name: The executed config's name (the ref that ran).
        config_kind: The executed config's kind.
        source_kind: Where the project was loaded from (``local``,
            ``remote``, ``in_memory``).
        engine_version: The engine version that ran; ``None`` when unknown.
        config_version: The executed document's ``config_version``.
        mode: The run mode. ``RunResult.run_summary`` is set for execute
            runs only; a telemetry sink's ``close`` receives the summary of
            a run in any mode (``validate``, ``plan``, ``preview``), with no
            tree behind it.
        status: ``success``, ``failure`` or ``partial``.
        started_at: When the root span started; ``None`` without a tree.
        ended_at: When the root span ended; ``None`` without a tree.
        duration_ms: Duration of the run in milliseconds.
        error: The error that failed the run — the first error raised, at
            the node that raised it; ``None`` when nothing failed. A quality
            gate that let the run go on is not counted.
        weaves: Every weave of the run, in run order; empty for a thread run.
        threads: Every thread of the run, in run order.
        totals: Totals across the threads.
        diagnostics: Every diagnostic of the run with its node path:
            run-level ones first, then the tree's depth-first.
        diagnostic_counts: The diagnostics counted by severity.
        sink_errors: Telemetry sinks that raised during the run, each
            counted once however often it raised; each is reported as
            ``E120`` on the run's root.
        artifacts: The run files and Run Store tables the run's sinks
            write (:class:`RunArtifact`), in sink order; empty when no sink
            writes any. Listed before the sinks write them: a sink that
            fails is reported as ``E120``.
        environment: Where the run ran, on what and as whom; ``None`` when
            not recorded. Experimental.
    """

    version: Literal["1"] = SUMMARY_VERSION
    run_id: str | None = None
    correlation_id: str | None = None
    project_id: str | None = None
    project_name: str | None = None
    config_name: str
    config_kind: ConfigKind
    source_kind: str | None = None
    engine_version: str | None = None
    config_version: str | None = None
    mode: SummaryMode = "execute"
    status: RunStatus
    started_at: datetime | None = None
    ended_at: datetime | None = None
    duration_ms: float | None = None
    error: SummaryError | None = None
    weaves: list[WeaveRollup] = []
    threads: list[ThreadRollup] = []
    totals: RunTotals = RunTotals()
    diagnostics: list[SummaryDiagnostic] = []
    diagnostic_counts: DiagnosticCounts = DiagnosticCounts()
    sink_errors: int = 0
    artifacts: list[RunArtifact] = []
    environment: RunEnvironment | None = Field(default=None, json_schema_extra=_EXPERIMENTAL)

    @classmethod
    def from_telemetry(
        cls,
        tree: RunTelemetry | None,
        *,
        config_name: str,
        config_kind: ConfigKind,
        status: RunStatus = "failure",
        project_id: str | None = None,
        project_name: str | None = None,
        config_version: str | None = None,
        engine_version: str | None = None,
        source_kind: str | None = None,
        correlation_id: str | None = None,
        duration_ms: float | None = None,
        diagnostics: Sequence[Diagnostic] = (),
        mode: SummaryMode = "execute",
        environment: RunEnvironment | None = None,
    ) -> RunSummary:
        """Derive the summary of a run from its telemetry tree. Pure; no Spark.

        The tree decides what it records: the run's status (its root node's),
        timing (its root span's), trace id, source kind, correlation id and
        engine version. The keyword values stand in only for what the tree
        lacks, so a run that failed before its tree existed, or recorded
        none, still gets a summary from ``status``, ``duration_ms`` and its
        run-level ``diagnostics``.

        Args:
            tree: The run's telemetry; ``None`` when it recorded none.
            config_name: The executed config's name.
            config_kind: The executed config's kind.
            status: The run's status, used when the tree does not record one.
            project_id: The project's id.
            project_name: The project's name.
            config_version: The executed document's ``config_version``.
            engine_version: The engine version, used when the tree has no
                instrumentation scope.
            source_kind: Used when the tree does not record one.
            correlation_id: Used when the tree does not record one.
            duration_ms: Used when the tree has no finished root span.
            diagnostics: Run-level diagnostics not held on the tree (the
                error of a run that ended before its tree existed); listed
                before the tree's.
            mode: The run mode.
            environment: Used when the tree does not record one.

        Returns:
            The summary.
        """
        weaves: list[WeaveRollup] = []
        threads: list[ThreadRollup] = []
        located: list[tuple[str | None, Diagnostic]] = [(d.node, d) for d in diagnostics]
        failures = [(path, d) for path, d in located if d.is_error]
        run_status, run_duration = status, duration_ms
        run_source_kind, run_correlation_id = source_kind, correlation_id
        run_engine_version = engine_version
        run_environment = environment
        started_at = ended_at = None
        if tree is not None:
            root = tree.root
            located.extend((d.node, d) for d in tree.diagnostics)
            located.extend(_located(root, config_name))
            failures.extend((d.node, d) for d in tree.diagnostics if d.is_error)
            failures.extend(_located_failures(root, config_name))
            _rollups(root, config_name, weaves, threads)
            run_status = _root_status(root) or status
            started_at, ended_at = root.span.start_time, root.span.end_time
            if root.duration_ms is not None:
                run_duration = root.duration_ms
            run_source_kind = tree.source_kind or source_kind
            run_correlation_id = tree.correlation_id or correlation_id
            if tree.scope is not None and tree.scope.version is not None:
                run_engine_version = tree.scope.version
            run_environment = tree.environment or environment
        summary_diagnostics = [_summary_diagnostic(path, d) for path, d in _unique(located)]
        return cls(
            run_id=tree.trace_id if tree is not None else None,
            correlation_id=run_correlation_id,
            project_id=project_id,
            project_name=project_name,
            config_name=config_name,
            config_kind=config_kind,
            source_kind=run_source_kind,
            engine_version=run_engine_version,
            config_version=config_version,
            mode=mode,
            status=run_status,
            started_at=started_at,
            ended_at=ended_at,
            duration_ms=run_duration,
            error=_run_error(run_status, failures, weaves, threads),
            weaves=weaves,
            threads=threads,
            totals=_totals(weaves, threads),
            diagnostics=summary_diagnostics,
            diagnostic_counts=DiagnosticCounts(
                **{
                    severity: sum(1 for d in summary_diagnostics if d.severity == severity)
                    for severity in ("error", "warning", "info")
                }
            ),
            environment=run_environment,
        )

    def with_sink_failures(self, failures: Sequence[Diagnostic], sink_errors: int) -> RunSummary:
        """This summary with sink failures added: their diagnostics and the count.

        Args:
            failures: ``E120`` diagnostics not yet in the summary, each
                listed at its own ``node``.
            sink_errors: How many sinks failed during the run in all.

        Returns:
            A copy with ``failures`` appended to ``diagnostics``, counted in
            ``diagnostic_counts``, and ``sink_errors`` set.
        """
        added = [_summary_diagnostic(d.node, d) for d in failures]
        counts = self.diagnostic_counts.model_dump()
        for entry in added:
            counts[entry.severity] += 1
        return self.model_copy(
            update={
                "diagnostics": [*self.diagnostics, *added],
                "diagnostic_counts": DiagnosticCounts(**counts),
                "sink_errors": sink_errors,
            }
        )


def _join(parent: str | None, name: str) -> str:
    """A node path: ``name`` under ``parent``, slash-separated."""
    return f"{parent}/{name}" if parent else name


def _located(
    node: LoomNode | WeaveNode | ThreadNode, path: str
) -> list[tuple[str | None, Diagnostic]]:
    """Every diagnostic of a subtree with the path of the node holding it, depth-first."""
    found: list[tuple[str | None, Diagnostic]] = [(path, d) for d in node.diagnostics]
    for name, child in _children(node).items():
        found.extend(_located(child, _join(path, name)))
    return found


def _children(
    node: LoomNode | WeaveNode | ThreadNode,
) -> Mapping[str, WeaveNode] | Mapping[str, ThreadNode]:
    """A node's child nodes by name; empty for a thread."""
    if isinstance(node, LoomNode):
        return node.weaves
    return node.threads if isinstance(node, WeaveNode) else {}


def _unique(
    located: list[tuple[str | None, Diagnostic]],
) -> list[tuple[str | None, Diagnostic]]:
    """The located diagnostics in order, each equal diagnostic listed once (first wins)."""
    seen: set[Diagnostic] = set()
    kept: list[tuple[str | None, Diagnostic]] = []
    for path, diag in located:
        if diag in seen:
            continue
        seen.add(diag)
        kept.append((path, diag))
    return kept


def _summary_diagnostic(path: str | None, diag: Diagnostic) -> SummaryDiagnostic:
    """The summary entry of one diagnostic at ``path``."""
    return SummaryDiagnostic(
        path=path,
        code=diag.code,
        name=diag.name,
        severity=diag.severity.value,  # type: ignore[arg-type]
        category=diag.category.value,  # type: ignore[arg-type]
        message=diag.message,
    )


def _root_status(node: LoomNode | WeaveNode | ThreadNode) -> RunStatus | None:
    """The run status a root node records: its own, else its span's; ``None`` when neither."""
    if node.status is not None:
        return node.status
    if node.span.status is SpanStatus.OK:
        return "success"
    if node.span.status is SpanStatus.ERROR:
        return "failure"
    return None


def _failures(node: LoomNode | WeaveNode | ThreadNode) -> list[Diagnostic]:
    """A node's error diagnostics, without the gates that didn't stop it.

    A gate that lets its node go on can still be an error (its ``severity``).
    A loom or weave stopped by its own gate builds no node, so a gate held on
    one never stopped it; a failed thread's first error is what failed it.
    """
    errors = [d for d in node.diagnostics if d.is_error]
    failed = isinstance(node, ThreadNode) and _thread_status(node) == "failure"
    return [d for i, d in enumerate(errors) if d.code not in _GATE_CODES or (failed and i == 0)]


def _located_failures(
    node: LoomNode | WeaveNode | ThreadNode, path: str
) -> list[tuple[str | None, Diagnostic]]:
    """:func:`_failures` of a subtree with the path of the node holding each, depth-first."""
    found: list[tuple[str | None, Diagnostic]] = [(path, d) for d in _failures(node)]
    for name, child in _children(node).items():
        found.extend(_located_failures(child, _join(path, name)))
    return found


def _node_error(node: LoomNode | WeaveNode | ThreadNode, path: str) -> SummaryError | None:
    """A node's own error: what failed it (:func:`_failures`), else its error text or ``None``."""
    first = next(iter(_failures(node)), None)
    if first is not None:
        return SummaryError(path=path, code=first.code, message=first.message)
    error = node.error if isinstance(node, ThreadNode) else None
    if error:
        return SummaryError(path=path, message=error)
    return None


def _mode_reason(node: ThreadNode) -> ModeReason | None:
    """Why a thread read what it read, from its load mode and watermark state."""
    if node.load_mode == "full":
        return ModeReason.FULL
    if node.load_mode == "incremental_parameter":
        return ModeReason.PARAMETER
    if node.load_mode == "incremental_watermark":
        return ModeReason.WATERMARK_FIRST_RUN if node.watermark_first_run else ModeReason.WATERMARK
    if node.load_mode == "cdc":
        return ModeReason.CDC_FIRST_RUN if node.watermark_first_run else ModeReason.CDC
    return None


def _thread_status(node: ThreadNode) -> Literal["success", "failure"]:
    """A thread's status: its own, else its span's (ERROR is a failure)."""
    if node.status is not None:
        return node.status
    return "failure" if node.span.status is SpanStatus.ERROR else "success"


def _thread_rollup(node: ThreadNode, name: str, path: str, weave: str | None) -> ThreadRollup:
    """The rollup of a thread that ran."""
    return ThreadRollup(
        name=name,
        path=path,
        weave=weave,
        status=_thread_status(node),
        duration_ms=node.duration_ms,
        rows_read=node.rows_read,
        rows_written=node.rows_written,
        rows_quarantined=node.rows_quarantined,
        load_mode=node.load_mode,
        write_mode=node.write_mode,
        mode_reason=_mode_reason(node),
        target=node.target_path,
        validations_failed=sum(1 for v in node.validation_results if v.rows_failed > 0),
        assertions_failed=sum(
            1 for a in node.assertion_results if a.status is AssertionStatus.FAILED
        ),
        assertions_errored=sum(
            1 for a in node.assertion_results if a.status is AssertionStatus.ERRORED
        ),
        error=_node_error(node, path),
    )


def _weave_rollup(
    node: WeaveNode, name: str, path: str, threads: list[ThreadRollup]
) -> WeaveRollup:
    """Add a weave's thread rollups to ``threads`` and return the weave's rollup."""
    own: list[ThreadRollup] = [
        _thread_rollup(child, child_name, _join(path, child_name), name)
        for child_name, child in node.threads.items()
    ]
    own.extend(
        ThreadRollup(
            name=skipped,
            path=_join(path, skipped),
            weave=name,
            status="skipped",
            duration_ms=None,
            skip_reason=node.skip_reasons.get(skipped),
        )
        for skipped in node.threads_skipped
        if skipped not in node.threads
    )
    threads.extend(own)
    failed = [t for t in own if t.status == "failure"]
    error = _node_error(node, path) or next((t.error for t in failed if t.error), None)
    status = node.status or ("failure" if node.span.status is SpanStatus.ERROR else "success")
    return WeaveRollup(
        name=name,
        path=path,
        status=status,
        duration_ms=node.duration_ms,
        threads=len(own),
        threads_failed=len(failed),
        threads_skipped=sum(1 for t in own if t.status == "skipped"),
        error=error,
    )


def _rollups(
    root: LoomNode | WeaveNode | ThreadNode,
    name: str,
    weaves: list[WeaveRollup],
    threads: list[ThreadRollup],
) -> None:
    """Fill ``weaves`` and ``threads`` with the rollups of the tree under ``root``."""
    if isinstance(root, ThreadNode):
        threads.append(_thread_rollup(root, name, name, None))
        return
    if isinstance(root, WeaveNode):
        weaves.append(_weave_rollup(root, name, name, threads))
        return
    for weave_name, weave in root.weaves.items():
        weaves.append(_weave_rollup(weave, weave_name, _join(name, weave_name), threads))
    weaves.extend(
        WeaveRollup(
            name=skipped,
            path=_join(name, skipped),
            status="skipped",
            skip_reason=root.skip_reasons.get(skipped),
        )
        for skipped in root.weaves_skipped
        if skipped not in root.weaves
    )


def _run_error(
    status: RunStatus,
    failures: list[tuple[str | None, Diagnostic]],
    weaves: list[WeaveRollup],
    threads: list[ThreadRollup],
) -> SummaryError | None:
    """The error that failed the run: the first failure, else the first failed rollup's.

    ``None`` for a successful run.
    """
    if status == "success":
        return None
    if failures:
        path, first = failures[0]
        return SummaryError(path=path, code=first.code, message=first.message)
    rollups: list[ThreadRollup | WeaveRollup] = [*threads, *weaves]
    return next((r.error for r in rollups if r.error is not None), None)


def _totals(weaves: list[WeaveRollup], threads: list[ThreadRollup]) -> RunTotals:
    """Sum the thread rollups into the run's totals."""
    return RunTotals(
        weaves=len(weaves),
        threads=len(threads),
        threads_succeeded=sum(1 for t in threads if t.status == "success"),
        threads_failed=sum(1 for t in threads if t.status == "failure"),
        threads_skipped=sum(1 for t in threads if t.status == "skipped"),
        rows_read=sum(t.rows_read for t in threads),
        rows_written=sum(t.rows_written or 0 for t in threads),
        rows_written_unknown=sum(1 for t in threads if t.rows_written is None),
        rows_quarantined=sum(t.rows_quarantined for t in threads),
        validations_failed=sum(t.validations_failed for t in threads),
        assertions_failed=sum(t.assertions_failed for t in threads),
        assertions_errored=sum(t.assertions_errored for t in threads),
    )
