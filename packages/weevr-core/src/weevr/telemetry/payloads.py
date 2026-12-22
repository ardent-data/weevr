"""Typed result payloads for hooks, lookups and quality gates.

These models are the contract shape of the results the engine records for
hook steps, lookup materialization and quality gate checks. They are
Spark-free so a consumer with only ``weevr-core`` installed can
deserialize them.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Literal

from weevr.model.base import FrozenBase

# JSON-representable scalar a gate measures or compares against.
GateScalar = str | int | float | bool | None
# A gate value is a scalar or a flat mapping of named scalars.
GateValue = GateScalar | dict[str, GateScalar]


class HookStatus(StrEnum):
    """Outcome of a single hook step."""

    PASSED = "passed"
    WARNED = "warned"
    ABORTED = "aborted"
    ERROR = "error"


class GateResult(FrozenBase):
    """Result of a quality gate check.

    Attributes:
        check: Gate check type name.
        passed: Whether the check passed.
        measured_value: Measured value for diagnostics (e.g. actual age, count).
        threshold: Threshold that was checked against.
        message: Human-readable result message.
    """

    check: str
    passed: bool
    measured_value: GateValue = None
    threshold: GateValue = None
    message: str = ""


class HookResult(FrozenBase):
    """Result of a single hook step execution.

    Attributes:
        step_type: Hook step type (quality_gate, sql_statement, log_message).
        step_name: Optional human-readable name for the step.
        phase: Execution phase (pre or post).
        status: Outcome status.
        duration_ms: Execution time in milliseconds.
        gate_result: Quality gate result, if applicable.
        error: Error message, if the step failed.
        severity: How bad the gate's failure is (or would be, for one that
            passed): its declared severity, else ``error`` when a failure
            aborts and ``warn`` when it doesn't. ``None`` for other steps.
        check: The gate's check type, also when the check raised and there
            is no ``gate_result``. ``None`` for other steps.
    """

    step_type: str
    step_name: str | None = None
    phase: str = ""
    status: HookStatus = HookStatus.PASSED
    duration_ms: float = 0.0
    gate_result: GateResult | None = None
    error: str | None = None
    severity: Literal["info", "warn", "error"] | None = None
    check: str | None = None


class LookupResult(FrozenBase):
    """Result of a single lookup materialization.

    Attributes:
        name: Lookup name.
        materialized: Whether the lookup was pre-materialized.
        strategy: Materialization strategy used (broadcast or cache).
        row_count: Number of rows in the materialized DataFrame.
        duration_ms: Materialization time in milliseconds.
        key_columns: Key columns declared on the lookup, if any.
        value_columns: Value columns declared on the lookup, if any.
        filter_applied: Whether a filter expression was applied.
        unique_key_checked: Whether a unique-key check was performed.
        unique_key_passed: Result of the unique-key check, if performed.
        source_size_bytes: Delta snapshot size of the source table, when
            resolvable — evidence for the broadcast hint policy.
    """

    name: str
    materialized: bool = False
    strategy: str = "cache"
    row_count: int = 0
    duration_ms: float = 0.0
    key_columns: list[str] | None = None
    value_columns: list[str] | None = None
    filter_applied: bool = False
    unique_key_checked: bool = False
    unique_key_passed: bool | None = None
    source_size_bytes: int | None = None
