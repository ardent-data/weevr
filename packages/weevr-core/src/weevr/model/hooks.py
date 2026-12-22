"""Hook step models for weave execution lifecycle."""

from typing import Annotated, Any, Literal

from pydantic import Discriminator, Field, Tag, model_validator

from weevr.diagnostics.rules import rule_error
from weevr.model.base import FrozenBase


class QualityGateBase(FrozenBase):
    """What every quality gate shares, whichever check it runs.

    Each check is a subclass holding only its own fields. Use this class to
    test whether a hook step is a gate; :data:`QualityGateStep` is the union
    of the subclasses.

    Attributes:
        type: Step type discriminator, always ``"quality_gate"``.
        name: Optional name for telemetry span naming.
        on_failure: Failure behaviour. ``None`` means the executor applies the
            phase-specific default (pre=abort, post=warn).
    """

    type: Literal["quality_gate"] = Field(
        description="Step type discriminator, always ``quality_gate``.",
    )
    name: str | None = Field(
        default=None,
        description="Optional name for telemetry span naming.",
    )
    on_failure: Literal["abort", "warn"] | None = Field(
        default=None,
        description=(
            "Failure behaviour. ``None`` means the executor applies the "
            "phase-specific default (pre=abort, post=warn)."
        ),
    )


class SourceFreshnessGate(QualityGateBase):
    """Checks that a Delta table was updated recently enough.

    Attributes:
        check: Always ``"source_freshness"``.
        source: The table to check.
        max_age: The longest allowed time since the last commit (``"24h"``).
    """

    check: Literal["source_freshness"] = Field(description="Which check the gate runs.")
    source: str = Field(min_length=1, description="Table to check.")
    max_age: str = Field(
        min_length=1,
        description='Longest allowed time since the table\'s last commit (e.g. ``"24h"``).',
    )


class TableExistsGate(QualityGateBase):
    """Checks that a table exists.

    Attributes:
        check: Always ``"table_exists"``.
        source: The table to look for.
    """

    check: Literal["table_exists"] = Field(description="Which check the gate runs.")
    source: str = Field(min_length=1, description="Table to look for.")


class RowCountDeltaGate(QualityGateBase):
    """Checks how much a table's row count changed while its scope ran.

    At least one bound is required. Only valid in ``post_steps``.

    Attributes:
        check: Always ``"row_count_delta"``.
        target: The table to count.
        max_decrease_pct: Largest allowed decrease, as a percentage.
        max_increase_pct: Largest allowed increase, as a percentage.
        min_delta: Smallest allowed change in rows; negative allows deletes.
        max_delta: Largest allowed change in rows.
    """

    check: Literal["row_count_delta"] = Field(description="Which check the gate runs.")
    target: str = Field(min_length=1, description="Table to count.")
    max_decrease_pct: float | None = Field(
        default=None,
        description="Maximum allowed row count decrease, as a percentage.",
    )
    max_increase_pct: float | None = Field(
        default=None,
        description="Maximum allowed row count increase, as a percentage.",
    )
    min_delta: int | None = Field(
        default=None,
        description="Minimum absolute row change allowed; negative allows deletes.",
    )
    max_delta: int | None = Field(
        default=None,
        description="Maximum absolute row change allowed.",
    )

    @model_validator(mode="after")
    def _needs_a_bound(self) -> "RowCountDeltaGate":
        """Require a bound: without one the gate could never fail."""
        _require_bound(self, ("max_decrease_pct", "max_increase_pct", "min_delta", "max_delta"))
        return self


class RowCountGate(QualityGateBase):
    """Checks that a table's row count is within bounds.

    At least one bound is required.

    Attributes:
        check: Always ``"row_count"``.
        target: The table to count.
        min_count: Fewest allowed rows.
        max_count: Most allowed rows.
    """

    check: Literal["row_count"] = Field(description="Which check the gate runs.")
    target: str = Field(min_length=1, description="Table to count.")
    min_count: int | None = Field(default=None, description="Minimum row count allowed.")
    max_count: int | None = Field(default=None, description="Maximum row count allowed.")

    @model_validator(mode="after")
    def _needs_a_bound(self) -> "RowCountGate":
        """Require a bound: without one the gate could never fail."""
        _require_bound(self, ("min_count", "max_count"))
        return self


class ExpressionGate(QualityGateBase):
    """Checks that a Spark SQL boolean expression is true.

    Attributes:
        check: Always ``"expression"``.
        sql: The expression.
        message: Text for the result when the expression is not true.
    """

    check: Literal["expression"] = Field(description="Which check the gate runs.")
    sql: str = Field(min_length=1, description="Spark SQL boolean expression.")
    message: str | None = Field(
        default=None,
        description="Failure message for diagnostics.",
    )


def _require_bound(
    gate: RowCountDeltaGate | RowCountGate,
    bounds: tuple[str, ...],
) -> None:
    """Raise ``C403`` when none of a counting gate's bounds is set."""
    if all(getattr(gate, bound) is None for bound in bounds):
        raise rule_error(
            "C403",
            f"{gate.check} requires at least one of {', '.join(repr(b) for b in bounds)}",
            expected=bounds,
        )


QualityGateStep = Annotated[
    SourceFreshnessGate | TableExistsGate | RowCountDeltaGate | RowCountGate | ExpressionGate,
    Field(discriminator="check"),
]
"""A quality gate check executed as a hook step: one model per ``check``.

A type alias, so it can annotate but not construct or ``isinstance``-test;
build the check's own class, and test with :class:`QualityGateBase`.
"""


class SqlStatementStep(FrozenBase):
    """An arbitrary SQL statement executed as a hook step.

    Optionally captures the scalar result into a weave-scoped variable
    via ``set_var``.

    Attributes:
        type: Step type discriminator, always ``"sql_statement"``.
        name: Optional name for telemetry span naming.
        on_failure: Failure behaviour. ``None`` means the executor applies the
            phase-specific default.
        sql: Spark SQL statement to execute.
        set_var: Optional variable name to capture the scalar result into.
    """

    type: Literal["sql_statement"] = Field(
        description="Step type discriminator, always ``sql_statement``.",
    )
    name: str | None = Field(
        default=None,
        description="Optional name for telemetry span naming.",
    )
    on_failure: Literal["abort", "warn"] | None = Field(
        default=None,
        description=(
            "Failure behaviour. ``None`` means the executor applies the phase-specific default."
        ),
    )
    sql: str = Field(description="Spark SQL statement to execute.")
    set_var: str | None = Field(
        default=None,
        description="Optional variable name to capture the scalar result into.",
    )


class LogMessageStep(FrozenBase):
    """A log message emitted as a hook step.

    Attributes:
        type: Step type discriminator, always ``"log_message"``.
        name: Optional name for telemetry span naming.
        on_failure: Failure behaviour. ``None`` means the executor applies the
            phase-specific default.
        message: Message template to log. Supports ``${var.name}`` placeholders.
        level: Log level for the message.
    """

    type: Literal["log_message"] = Field(
        description="Step type discriminator, always ``log_message``.",
    )
    name: str | None = Field(
        default=None,
        description="Optional name for telemetry span naming.",
    )
    on_failure: Literal["abort", "warn"] | None = Field(
        default=None,
        description=(
            "Failure behaviour. ``None`` means the executor applies the phase-specific default."
        ),
    )
    message: str = Field(
        description="Message template to log. Supports ``${var.name}`` placeholders.",
    )
    level: Literal["info", "warn", "error"] = Field(
        default="info",
        description="Log level for the message.",
    )


def _hook_step_discriminator(v: Any) -> str:
    """Return the hook step type key for discriminated union dispatch.

    Handles both raw dicts (from YAML) and model instances.
    """
    if isinstance(v, dict):
        return str(v.get("type", "<missing>"))
    if hasattr(v, "type"):
        return str(v.type)
    return f"<unknown:{type(v).__name__}>"


def reject_pre_step_baseline_checks(steps: list[Any] | None) -> list[Any] | None:
    """Reject ``row_count_delta`` gates in a ``pre_steps`` list.

    A ``row_count_delta`` gate compares a target's row count with a baseline
    taken just before its scope's threads run. A pre-step runs before that
    baseline exists, so the check can't mean anything there.

    Args:
        steps: The validated ``pre_steps`` list of a loom, weave, or thread.

    Returns:
        ``steps`` unchanged.

    Raises:
        PydanticCustomError: If any step is a ``row_count_delta`` quality gate.
    """
    for i, step in enumerate(steps or []):
        if isinstance(step, RowCountDeltaGate):
            label = f"pre_steps[{i}]" + (f" ({step.name!r})" if step.name else "")
            raise rule_error(
                "C404",
                f"{label}: row_count_delta compares against the row count taken before "
                "the threads run, so it only works in post_steps. Move it to "
                "post_steps, or use check: row_count for absolute bounds in a pre-step.",
            )
    return steps


HookStep = Annotated[
    Annotated[QualityGateStep, Tag("quality_gate")]
    | Annotated[SqlStatementStep, Tag("sql_statement")]
    | Annotated[LogMessageStep, Tag("log_message")],
    Discriminator(_hook_step_discriminator),
]
"""Discriminated union of all hook step types.

Dispatches on the ``type`` field: ``quality_gate``, ``sql_statement``, or
``log_message``.
"""
