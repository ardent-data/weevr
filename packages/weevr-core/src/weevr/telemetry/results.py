"""Telemetry result models — validation, assertion, export and column-set results."""

from enum import StrEnum
from typing import Literal

from weevr.model.base import FrozenBase

# The same literals as model/validation.py, repeated to avoid a circular import.
Severity = Literal["info", "warn", "error"]
RuleAction = Literal["warn", "quarantine", "abort"]


class ValidationResult(FrozenBase):
    """Outcome of a single validation rule evaluation.

    Attributes:
        rule_name: Name of the validation rule.
        expression: The Spark SQL expression that was evaluated.
        on_failure: What the rule does with rows that fail.
        severity: How a failure is reported.
        rows_passed: Number of rows that passed the rule.
        rows_failed: Number of rows that failed the rule.
        applied: False if the rule expression itself errored during evaluation.
    """

    rule_name: str
    expression: str
    on_failure: RuleAction
    severity: Severity
    rows_passed: int
    rows_failed: int
    applied: bool = True


class AssertionStatus(StrEnum):
    """Outcome of a single post-execution assertion.

    ``errored`` means the assertion could not be evaluated (the target could
    not be read, or evaluating it raised); it is distinct from ``failed``,
    where the assertion was evaluated and did not hold.
    """

    PASSED = "passed"
    FAILED = "failed"
    ERRORED = "errored"


class AssertionResult(FrozenBase):
    """Outcome of a single post-execution assertion.

    Attributes:
        assertion_type: Type of assertion (row_count, column_not_null, unique, expression).
        severity: Configured severity level.
        status: Passed, failed (evaluated and did not hold), or errored
            (could not be evaluated).
        details: Human-readable outcome description.
        columns: Columns involved, if applicable.
    """

    assertion_type: str
    severity: Severity
    status: AssertionStatus
    details: str
    columns: list[str] | None = None


class ExportResult(FrozenBase):
    """Result of a single export write.

    Attributes:
        name: Export name from the configuration.
        type: Format type (delta, parquet, csv, json, orc).
        target: Resolved path or alias that was written to.
        rows_written: Number of rows written to the export target.
        duration_ms: Wall-clock write time in milliseconds.
        status: Outcome — success, warned (error + on_failure=warn),
            or aborted (error + on_failure=abort).
        error: Error message if the write failed.
    """

    name: str
    type: str
    target: str
    rows_written: int
    duration_ms: float
    status: Literal["success", "warned", "aborted"]
    error: str | None = None


class ColumnSetResult(FrozenBase):
    """Result of a single column set resolution.

    Attributes:
        name: Column set name.
        source_type: Resolution source — ``"delta"``, ``"yaml"``, or ``"param"``.
        mappings_loaded: Number of from→to entries resolved from the source.
        skipped: True when on_failure=ignore and the source was empty or unreadable.
    """

    name: str
    source_type: str
    mappings_loaded: int = 0
    skipped: bool = False


class DriftOutcome(FrozenBase):
    """One kind of drift a thread met, and what it did about it.

    Attributes:
        kind: The kind of drift, named like its setting: ``tables``,
            ``columns`` or ``data_type``.
        setting: The option in force for it.
        action: What was done. The option itself, except for table columns
            the output lacked, which are ``set_null``.
        columns: The columns concerned; a nested field by its path.
        rows: Rows with values that didn't fit, each counted once; ``None``
            where no rows were judged.
    """

    kind: Literal["tables", "columns", "data_type"]
    setting: str
    action: str
    columns: list[str] = []
    rows: int | None = None
