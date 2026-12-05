"""Execution result models for threads, weaves, and looms."""

from __future__ import annotations

from typing import Any, Literal

from weevr.model.base import FrozenBase
from weevr.telemetry.tree import LoomNode, ThreadNode, WeaveNode


class ThreadResult(FrozenBase):
    """Immutable record of a completed thread execution.

    Attributes:
        status: Outcome of the execution — ``"success"``, ``"failure"``, or
            ``"skipped"`` (when a condition evaluated to False).
        thread_name: Name of the thread that was executed.
        rows_written: Number of rows written to the target, or ``None``
            when a successful write's count could not be attributed to
            the engine's own commit (unknown, never a false 0).
        write_mode: The write mode used (``"overwrite"``, ``"append"``, or ``"merge"``).
        target_path: Physical path of the Delta table that was written.
        telemetry: The thread's telemetry node: span, validation/assertion results,
            row counts and the diagnostics raised while the thread ran. A
            failed thread's node holds the error that failed it; ``None``
            for a skipped thread, and for a failed one in a run with no
            collector (spans off and no sinks). With spans off and sinks,
            the run keeps a collector, so a failed thread has its node.
        skip_reason: The condition expression that caused the thread to be skipped.
        error: Error message when the thread failed, ``None`` on success or skip.
        output_schema: Column names and Spark data types captured from the output
            DataFrame before write. Each tuple is ``(column_name, type_string)``.
        samples: Data samples captured before write, keyed by category. Contains
            ``"output"`` (up to 10 rows) and optionally ``"quarantine"`` (up to 10
            rows from the quarantine DataFrame).
        drift_report: Schema drift report captured before write when schema drift
            detection is active. ``None`` when no drift handling is configured.
        warp_findings: Warp enforcement findings from this run — each entry names
            a column and the mismatch reason. ``None`` when warp enforcement is
            not configured for the target.
    """

    status: Literal["success", "failure", "skipped"]
    thread_name: str
    rows_written: int | None
    write_mode: str
    target_path: str
    telemetry: ThreadNode | None = None
    skip_reason: str | None = None
    error: str | None = None
    output_schema: list[tuple[str, str]] | None = None
    samples: dict[str, list[dict[str, Any]]] | None = None
    drift_report: dict[str, Any] | None = None
    warp_findings: list[dict[str, str]] | None = None


class WeaveResult(FrozenBase):
    """Immutable record of a completed weave execution.

    Attributes:
        status: Aggregate outcome — ``"success"`` if all threads succeeded
            or were conditionally skipped (no failures), ``"failure"`` if
            all threads failed or were skipped due to upstream failure,
            ``"partial"`` if some threads succeeded and some failed,
            ``"skipped"`` if the weave was conditionally skipped at loom
            level.
        weave_name: Name of the weave that was executed.
        thread_results: Results for each thread that was executed (not skipped).
        threads_skipped: Names of threads that were skipped due to upstream failure.
        duration_ms: Wall-clock duration of the weave execution in milliseconds.
        telemetry: The weave's telemetry node, with its thread nodes.
        skip_reason: The condition expression that caused the weave to be skipped.
    """

    status: Literal["success", "failure", "partial", "skipped"]
    weave_name: str
    thread_results: list[ThreadResult]
    threads_skipped: list[str]
    duration_ms: int
    telemetry: WeaveNode | None = None
    skip_reason: str | None = None


class LoomResult(FrozenBase):
    """Immutable record of a completed loom execution.

    Attributes:
        status: Aggregate outcome — ``"success"`` if all weaves succeeded,
            ``"failure"`` if loom stopped after a weave failure, ``"partial"``
            if some weaves succeeded before a failure.
        loom_name: Name of the loom that was executed.
        weave_results: Results for each weave that was executed.
        duration_ms: Wall-clock duration of the loom execution in milliseconds.
        telemetry: The loom's telemetry node, with its weave nodes.
    """

    status: Literal["success", "failure", "partial"]
    loom_name: str
    weave_results: list[WeaveResult]
    duration_ms: int
    telemetry: LoomNode | None = None
