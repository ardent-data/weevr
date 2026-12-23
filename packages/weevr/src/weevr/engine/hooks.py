"""Hook step executor — dispatches and orchestrates pre/post hook steps."""

from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Literal

from weevr.config.connection_registry import ConnectionRegistry
from weevr.config.param_types import param_text
from weevr.diagnostics import Diagnostic, Severity, diagnostic
from weevr.engine.variables import VariableContext
from weevr.errors import failure_reason
from weevr.errors.exceptions import ExecutionError, HookError
from weevr.model.hooks import (
    ExpressionGate,
    LogMessageStep,
    QualityGateBase,
    RowCountDeltaGate,
    RowCountGate,
    SourceFreshnessGate,
    SqlStatementStep,
    TableExistsGate,
)
from weevr.operations.gates import (
    check_expression,
    check_row_count,
    check_row_count_delta,
    check_source_freshness,
    check_table_exists,
    snapshot_row_count,
)
from weevr.telemetry.checks import CheckResult
from weevr.telemetry.collector import SpanCollector, action_span
from weevr.telemetry.context import current_attribution
from weevr.telemetry.payloads import GateResult, HookResult, HookStatus
from weevr.telemetry.span import SpanStatus

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from weevr.model.hooks import HookStep, QualityGateStep

logger = logging.getLogger("weevr.engine.hooks")

GateSeverity = Literal["info", "warn", "error"]

_PARAM_PATTERN = re.compile(r"\$\{param\.([a-zA-Z_][a-zA-Z0-9_]*)\}")

# Phase-specific defaults for on_failure when not explicitly set (R1)
_DEFAULT_ON_FAILURE: dict[str, str] = {
    "pre": "abort",
    "post": "warn",
}


_DIAGNOSTIC_SEVERITY: dict[GateSeverity, Severity] = {
    "info": Severity.INFO,
    "warn": Severity.WARNING,
    "error": Severity.ERROR,
}


def _gate_severity(step: QualityGateBase, on_failure: str) -> GateSeverity:
    """A gate's declared severity, else the one its effective ``on_failure`` implies."""
    return step.severity or ("error" if on_failure == "abort" else "warn")


def _resolve_params(text: str, params: dict[str, Any]) -> str:
    """Replace ``${param.name}`` placeholders in a string.

    Args:
        text: Input string potentially containing ``${param.name}`` refs.
        params: Parameter mapping to resolve against.

    Returns:
        String with resolved parameter references, each rendered by
        :func:`~weevr.config.param_types.param_text`. Unmatched refs left as-is.
    """

    def _replacer(match: re.Match[str]) -> str:
        name = match.group(1)
        if name in params:
            return param_text(params[name])
        return match.group(0)

    return _PARAM_PATTERN.sub(_replacer, text)


def _resolve_text(text: str, variable_ctx: VariableContext, params: dict[str, Any]) -> str:
    """Resolve both ``${var.name}`` and ``${param.name}`` placeholders.

    Variable refs are resolved first, then param refs.

    Args:
        text: Input string with placeholders.
        variable_ctx: Variable context for ``${var.name}`` resolution.
        params: Parameter mapping for ``${param.name}`` resolution.

    Returns:
        Fully resolved string.
    """
    text = variable_ctx.resolve_refs(text)
    return _resolve_params(text, params)


def _execute_quality_gate(
    spark: SparkSession,
    step: QualityGateStep,
    row_counts: dict[str, int | None],
) -> GateResult:
    """Dispatch a quality gate check to the appropriate gate function.

    Args:
        spark: Active SparkSession.
        step: Quality gate step configuration.
        row_counts: Pre-snapshot row counts keyed by table alias. ``None``
            marks a target whose snapshot failed.

    Returns:
        GateResult from the appropriate check function.

    Raises:
        ExecutionError: If a ``row_count_delta`` gate's baseline count failed.
    """
    if isinstance(step, SourceFreshnessGate):
        return check_source_freshness(spark, step.source, step.max_age)

    if isinstance(step, RowCountDeltaGate):
        if step.target in row_counts and row_counts[step.target] is None:
            raise ExecutionError(
                f"row_count_delta has no baseline for '{step.target}': the row count "
                "snapshot taken before the threads ran failed"
            )
        before_count = row_counts.get(step.target) or 0
        return check_row_count_delta(
            spark,
            step.target,
            before_count,
            max_decrease_pct=step.max_decrease_pct,
            max_increase_pct=step.max_increase_pct,
            min_delta=step.min_delta,
            max_delta=step.max_delta,
        )

    if isinstance(step, RowCountGate):
        return check_row_count(
            spark,
            step.target,
            min_count=step.min_count,
            max_count=step.max_count,
        )

    if isinstance(step, TableExistsGate):
        return check_table_exists(spark, step.source)

    return check_expression(spark, step.expr, step.message)


def _execute_sql_statement(
    spark: SparkSession,
    step: SqlStatementStep,
    variable_ctx: VariableContext,
    params: dict[str, Any],
) -> None:
    """Execute a SQL statement step, optionally capturing the result.

    Args:
        spark: Active SparkSession.
        step: SQL statement step configuration.
        variable_ctx: Variable context for interpolation and set_var.
        params: Parameter mapping for interpolation.
    """
    resolved_sql = _resolve_text(step.sql, variable_ctx, params)
    result = spark.sql(resolved_sql)  # noqa: S608

    if step.set_var:
        row = result.first()
        value = row[0] if row is not None else None
        variable_ctx.set(step.set_var, value)


def _execute_log_message(
    step: LogMessageStep,
    variable_ctx: VariableContext,
    params: dict[str, Any],
    span_id: str | None = None,
) -> str:
    """Execute a log message step.

    Args:
        step: Log message step configuration.
        variable_ctx: Variable context for interpolation.
        params: Parameter mapping for interpolation.
        span_id: Optional span ID for correlation.

    Returns:
        The resolved message string (for telemetry span event emission).
    """
    resolved_msg = _resolve_text(step.message, variable_ctx, params)

    extra: dict[str, Any] = {}
    if span_id:
        extra["span_id"] = span_id

    level_map = {"info": logging.INFO, "warn": logging.WARNING, "error": logging.ERROR}
    logger.log(level_map.get(step.level, logging.INFO), resolved_msg, extra=extra)
    return resolved_msg


def snapshot_row_counts(
    spark: SparkSession,
    steps: Sequence[Any] | None,
    *,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
) -> dict[str, int | None]:
    """Count each target a ``row_count_delta`` step will check.

    Call it just before a scope's threads run and pass the result to that
    scope's post-step :func:`run_hook_steps`. Each target is counted once,
    under its own ``snapshot:row_count_delta`` action span. A count that
    fails finishes its span as ERROR, is recorded as ``None`` and logged;
    the gate then fails under its own ``on_failure`` instead of the scope
    aborting here.

    Args:
        spark: Active SparkSession.
        steps: The scope's post-steps.
        collector: Optional span collector for telemetry.
        parent_span_id: The span of the scope the snapshot is taken for.

    Returns:
        Row counts keyed by target. Empty when no step needs a baseline.
    """
    counts: dict[str, int | None] = {}
    for step in steps or []:
        if not isinstance(step, RowCountDeltaGate) or step.target in counts:
            continue
        try:
            with action_span(collector, "snapshot:row_count_delta", parent_span_id):
                counts[step.target] = snapshot_row_count(spark, step.target)
        except Exception as exc:
            logger.warning("Row count snapshot failed for '%s': %s", step.target, exc)
            counts[step.target] = None
    return counts


def run_hook_steps(
    spark: SparkSession,
    steps: Sequence[HookStep],
    phase: str,
    variable_ctx: VariableContext,
    params: dict[str, Any] | None = None,
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
    row_counts: dict[str, int | None] | None = None,
    registry: ConnectionRegistry | None = None,
    diagnostics: list[Diagnostic] | None = None,
) -> list[HookResult]:
    """Execute hook steps sequentially in declared order.

    Iterates through each step, dispatches to the appropriate handler,
    records telemetry spans, and handles failure semantics.

    Args:
        spark: Active SparkSession.
        steps: List of hook step configurations.
        phase: Execution phase (``"pre"`` or ``"post"``).
        variable_ctx: Variable context for interpolation and set_var.
        params: Optional parameter mapping for ``${param.name}`` resolution.
        collector: Optional span collector for telemetry. Each result is
            also kept on it, where the node of a thread that fails finds it,
            and each gate's outcome goes to the run's sinks through it.
        parent_span_id: Optional parent span ID for hierarchy.
        row_counts: Pre-snapshot row counts for row_count_delta checks, from
            :func:`snapshot_row_counts`. A target missing from it compares
            against 0; a ``None`` value fails that gate.
        registry: The connection registry of the scope the steps run in (loom,
            weave or thread). No step kind reads a connection yet; it is
            passed so one can without changing every call site.
        diagnostics: The scope's list; each gate that fails without stopping
            the scope adds one (``Q101``, or ``Q102`` when its check
            raised). They are also kept on ``collector``, where the node of
            a thread that fails later finds them.

    Returns:
        List of HookResult objects, one per step.

    Raises:
        HookError: If a step fails with ``on_failure: abort``. A gate's
            carries its ``Q101`` or ``Q102``.
    """
    import time

    params = params or {}
    row_counts = row_counts or {}
    results: list[HookResult] = []

    for i, step in enumerate(steps):
        step_type = step.type
        step_name = step.name
        on_failure = step.on_failure or _DEFAULT_ON_FAILURE.get(phase, "abort")

        span_label = f"hook:{phase}:{step_type}"
        if step_name:
            span_label += f":{step_name}"

        span = None
        if collector:
            span = collector.start_span(span_label, parent_span_id=parent_span_id)
            span.set_attribute("weevr.hook.phase", phase)
            span.set_attribute("weevr.hook.step_type", step_type)
            span.set_attribute("weevr.hook.step_index", i)
            if step_name:
                span.set_attribute("weevr.hook.step_name", step_name)

        start = time.monotonic()
        gate_result: GateResult | None = None
        error_msg: str | None = None
        failure: Exception | None = None
        status = HookStatus.PASSED
        severity = _gate_severity(step, on_failure) if isinstance(step, QualityGateBase) else None

        try:
            if isinstance(step, QualityGateBase):
                # A non-optional local keeps pyright narrowing `gate.passed` below; it can't
                # resolve the cross-wheel GateResult import well enough to narrow `gate_result`.
                gate = _execute_quality_gate(spark, step, row_counts)
                gate_result = gate
                if not gate.passed:
                    error_msg = gate.message
                    status = HookStatus.ABORTED if on_failure == "abort" else HookStatus.WARNED

            elif isinstance(step, SqlStatementStep):
                _execute_sql_statement(spark, step, variable_ctx, params)

            elif isinstance(step, LogMessageStep):
                resolved_msg = _execute_log_message(
                    step,
                    variable_ctx,
                    params,
                    span_id=span.span_id if span else None,
                )
                if span:
                    span.add_event(
                        "log",
                        {"weevr.event.message": resolved_msg, "weevr.event.level": step.level},
                    )

        except HookError:
            raise
        except Exception as exc:
            error_msg = str(exc)
            failure = exc
            if on_failure == "abort":
                status = HookStatus.ABORTED
            else:
                status = HookStatus.WARNED
                logger.warning("Hook step %s failed (warn): %s", span_label, exc, exc_info=exc)

        elapsed_ms = (time.monotonic() - start) * 1000

        if span:
            if status == HookStatus.PASSED:
                span_status = SpanStatus.OK
            elif status == HookStatus.WARNED:
                span_status = SpanStatus.OK
                span.add_event("warning", {"weevr.event.message": error_msg or ""})
            else:
                span_status = SpanStatus.ERROR
                span.add_event("error", {"weevr.event.message": error_msg or ""})
            message = None
            if span_status == SpanStatus.ERROR:
                message = failure_reason(failure) if failure is not None else (error_msg or "")
            collector.add_span(span.finish(span_status, message))  # type: ignore[union-attr]

        result = HookResult(
            step_type=step_type,
            step_name=step_name,
            phase=phase,
            status=status,
            duration_ms=elapsed_ms,
            gate_result=gate_result,
            error=error_msg,
            severity=severity,
            check=step.check if isinstance(step, QualityGateBase) else None,
        )
        results.append(result)
        if collector is not None:
            collector.add_hook_result(parent_span_id, result)
            if isinstance(step, QualityGateBase):
                check = CheckResult.from_gate(
                    result,
                    blocking=on_failure == "abort",
                    expression=str(step.expr) if isinstance(step, ExpressionGate) else None,
                    reason=failure_reason(failure) if failure is not None else None,
                )
                collector.record_check(parent_span_id, check)

        problem = None
        if isinstance(step, QualityGateBase) and severity and status != HookStatus.PASSED:
            aborted = status == HookStatus.ABORTED
            where = current_attribution()
            gate_name = step_name or step.check
            if failure is None:
                code, expected = "Q101", None
                text = f"Quality gate '{gate_name}' failed: {error_msg}"
            else:
                code, expected = "Q102", [type(failure).__name__]
                reason = failure_reason(failure)
                text = f"Quality gate '{gate_name}' could not be evaluated: {reason}"
            problem = diagnostic(
                code,
                text,
                # What stops a run is its error, whatever severity the gate declares.
                severity=Severity.ERROR if aborted else _DIAGNOSTIC_SEVERITY[severity],
                node=where.node_path if where is not None else None,
                expected=expected,
            )
            if not aborted:
                if diagnostics is not None:
                    diagnostics.append(problem)
                if collector is not None:
                    collector.add_diagnostic(parent_span_id, problem)

        if status == HookStatus.ABORTED:
            raise HookError(
                error_msg or f"Hook step '{step_name or step_type}' failed",
                hook_name=step_name,
                hook_type=step_type,
                phase=phase,
                cause=failure,
                diagnostics=[problem] if problem is not None else None,
            ) from failure

    return results
