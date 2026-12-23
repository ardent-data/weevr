"""One evaluated check of a run: a validation rule, an assertion or a quality gate.

The engine describes every check it evaluates as a :class:`CheckResult` and
hands it to the run's sinks that take them
(:class:`~weevr.telemetry.sink.CheckResultSink`) as soon as it is known. A
check that stops its thread, weave or loom is therefore delivered too, though
a weave or loom that raises has no node in the telemetry tree.

A :class:`ValidationResultRow` is a check as a row of the Run Store's
``validation_results`` Delta table. Every column is nullable and new columns
are only ever added, so a table written by an older engine stays appendable.
Its JSON Schema is published as an output artifact
(``docs/schema/output/validation-results.json``).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import ConfigDict, Field

from weevr.model.base import FrozenBase
from weevr.telemetry.payloads import GateValue, HookResult
from weevr.telemetry.results import AssertionResult, Severity, ValidationResult
from weevr.telemetry.summary import RunSummary

type CheckKind = Literal["validation", "assertion", "gate"]
type CheckStatus = Literal["passed", "failed", "errored"]


class CheckResult(FrozenBase):
    """The outcome of one evaluated check, whatever its kind.

    Attributes:
        check_kind: ``validation`` (a rule checked before the write),
            ``assertion`` (checked after it) or ``gate`` (a quality gate
            step).
        check_type: What was checked: the gate's ``check``, the assertion's
            ``type``, and ``expression`` for a validation rule.
        check_name: The rule's or gate's name; ``None`` for an assertion,
            which has none, and for an unnamed gate.
        phase: ``pre`` or ``post`` for a gate, else ``None``.
        severity: The check's severity.
        status: ``passed``, ``failed`` (evaluated and did not hold) or
            ``errored`` (could not be evaluated).
        blocking: Whether failing the check stops its node: true for a gate
            or rule that aborts, and for a rule that quarantines when it
            could not be evaluated.
        rows_passed: Rows that passed a validation rule; ``None`` for the
            other kinds and for a rule that could not be evaluated.
        rows_failed: Rows that failed it, likewise.
        expression: The SQL expression checked, when the check has one.
        measured_value: What a gate measured.
        threshold: What a gate compared it against.
        check_columns: The columns an assertion checked.
        message: The outcome in words; ``None`` for a rule that was
            evaluated.
        evaluated_at: When the result was recorded (UTC).
        node_kind: ``loom``, ``weave`` or ``thread``: the node that ran the
            check.
        node_path: That node's tree path (``nightly/sales/orders``).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    check_kind: CheckKind
    check_type: str
    check_name: str | None = None
    phase: str | None = None
    severity: Severity
    status: CheckStatus
    blocking: bool
    rows_passed: int | None = None
    rows_failed: int | None = None
    expression: str | None = None
    measured_value: GateValue = None
    threshold: GateValue = None
    check_columns: list[str] | None = None
    message: str | None = None
    evaluated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    node_kind: Literal["loom", "weave", "thread"] | None = None
    node_path: str | None = None

    @classmethod
    def from_validation(cls, result: ValidationResult, message: str | None = None) -> CheckResult:
        """The check of one validation rule.

        Args:
            result: The rule's result.
            message: Why the rule could not be evaluated, when it couldn't.
        """
        status: CheckStatus = "failed" if result.rows_failed > 0 else "passed"
        if not result.applied:
            status = "errored"
        return cls(
            check_kind="validation",
            check_type="expression",
            check_name=result.rule_name,
            severity=result.severity,
            status=status,
            blocking=result.on_failure == "abort"
            or (result.on_failure == "quarantine" and not result.applied),
            rows_passed=result.rows_passed if result.applied else None,
            rows_failed=result.rows_failed if result.applied else None,
            expression=result.expression,
            message=message,
        )

    @classmethod
    def from_assertion(cls, result: AssertionResult, expression: str | None = None) -> CheckResult:
        """The check of one assertion; an assertion never stops its thread.

        Args:
            result: The assertion's result.
            expression: The SQL of an ``expression`` assertion.
        """
        return cls(
            check_kind="assertion",
            check_type=result.assertion_type,
            severity=result.severity,
            status=result.status.value,
            blocking=False,
            expression=expression,
            check_columns=result.columns,
            message=result.details,
        )

    @classmethod
    def from_gate(
        cls,
        result: HookResult,
        *,
        blocking: bool,
        expression: str | None = None,
        reason: str | None = None,
    ) -> CheckResult:
        """The check of one quality gate step.

        Args:
            result: The gate's hook result.
            blocking: Whether the gate's effective ``on_failure`` is abort.
            expression: The SQL of an ``expression`` gate.
            reason: Why the check raised, when it did.
        """
        gate = result.gate_result
        status: CheckStatus = "errored"
        if gate is not None:
            status = "passed" if gate.passed else "failed"
        return cls(
            check_kind="gate",
            check_type=result.check or result.step_type,
            check_name=result.step_name,
            phase=result.phase or None,
            severity=result.severity or "error",
            status=status,
            blocking=blocking,
            expression=expression,
            measured_value=gate.measured_value if gate is not None else None,
            threshold=gate.threshold if gate is not None else None,
            message=gate.message if gate is not None else reason,
        )


def _json_text(value: Any) -> str | None:
    """A structured value as JSON text; ``None`` stays ``None``."""
    return None if value is None else json.dumps(value, ensure_ascii=False)


class ValidationResultRow(FrozenBase):
    """One evaluated check of an execute run, as a row of ``validation_results``.

    Attributes:
        run_id: The run's id, as in its ``execution_history`` row.
        correlation_id: The id the caller passed to ``Context.run``.
        project_id: The project's id; set on every row.
        project_name: The project's name.
        config_kind: ``thread``, ``weave`` or ``loom``: the config that ran.
        config_name: The config that ran.
        node_kind: ``thread``, ``weave`` or ``loom``: the node that ran the
            check.
        node_path: That node's tree path.
        check_kind: ``validation``, ``assertion`` or ``gate``.
        check_type: The gate's ``check``, the assertion's ``type``, or
            ``expression`` for a validation rule.
        check_name: The rule's or gate's name.
        phase: ``pre`` or ``post`` for a gate.
        severity: The check's severity.
        status: ``passed``, ``failed`` or ``errored``.
        blocking: Whether failing the check stops its node.
        rows_passed: Rows that passed a validation rule.
        rows_failed: Rows that failed it.
        expression: The SQL expression checked.
        measured_value: What a gate measured, as JSON text.
        threshold: What a gate compared it against, as JSON text.
        check_columns: The columns an assertion checked, as JSON text.
        message: The outcome in words.
        evaluated_at: When the check was evaluated (UTC).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str | None = None
    correlation_id: str | None = None
    project_id: str | None = None
    project_name: str | None = None
    config_kind: str | None = None
    config_name: str | None = None
    node_kind: str | None = None
    node_path: str | None = None
    check_kind: str | None = None
    check_type: str | None = None
    check_name: str | None = None
    phase: str | None = None
    severity: str | None = None
    status: str | None = None
    blocking: bool | None = None
    rows_passed: int | None = None
    rows_failed: int | None = None
    expression: str | None = None
    measured_value: str | None = None
    threshold: str | None = None
    check_columns: str | None = None
    message: str | None = None
    evaluated_at: datetime | None = None

    @classmethod
    def from_check(
        cls,
        check: CheckResult,
        summary: RunSummary,
        *,
        project_id: str,
        run_id: str | None = None,
    ) -> ValidationResultRow:
        """The row of one check.

        Args:
            check: The check, redacted.
            summary: The summary of the run that evaluated it.
            project_id: The project's id.
            run_id: The run's id, used when the summary has none.

        Returns:
            The row.
        """
        fields = check.model_dump()
        for name in ("measured_value", "threshold", "check_columns"):
            fields[name] = _json_text(fields[name])
        return cls(
            run_id=summary.run_id or run_id,
            correlation_id=summary.correlation_id,
            project_id=project_id,
            project_name=summary.project_name,
            config_kind=summary.config_kind,
            config_name=summary.config_name,
            **fields,
        )
