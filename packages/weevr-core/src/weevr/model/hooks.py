"""Hook step models for weave execution lifecycle."""

from typing import Annotated, Any, ClassVar, Literal, Self, get_args

from pydantic import (
    ConfigDict,
    Discriminator,
    Field,
    ModelWrapValidatorHandler,
    Tag,
    ValidationError,
    field_validator,
    model_validator,
)

from weevr.diagnostics.rules import rule_error, with_rule_error
from weevr.duration import parse_duration
from weevr.model.base import FrozenBase
from weevr.model.types import SparkExpr


class QualityGateBase(FrozenBase):
    """What every quality gate shares, whichever check it runs.

    Each check is a subclass holding only its own fields; a field another
    check owns, or a key no gate has, fails validation. Use this class to
    test whether a hook step is a gate; :data:`QualityGateStep` is the union
    of the subclasses.

    Attributes:
        type: Step type discriminator, always ``"quality_gate"``.
        name: Optional name for telemetry span naming.
        on_failure: Failure behaviour. ``None`` means the executor applies the
            phase-specific default (pre=abort, post=warn). The one setting
            that decides whether a failed gate stops anything.
        severity: How bad a failure is, for reporting only. ``None`` follows
            ``on_failure``: ``error`` when a failure aborts, else ``warn``.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    _bounds: ClassVar[tuple[str, ...]] = ()
    """The optional limits a counting check needs at least one of."""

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

    severity: Literal["info", "warn", "error"] | None = Field(
        default=None,
        description=(
            "How bad a failure is, for reporting only; ``on_failure`` decides whether it stops "
            "the run. Unset follows ``on_failure``: ``error`` for abort, ``warn`` for warn."
        ),
    )

    @field_validator("severity", mode="before")
    @classmethod
    def _fatal_is_on_failure(cls, value: Any) -> Any:
        """Reject ``fatal``: a severity never stops anything."""
        if value == "fatal":
            raise rule_error(
                "C103",
                "A quality gate has no 'fatal' severity",
                expected=["info", "warn", "error"],
                hint="Use on_failure: abort to stop the run when the gate fails.",
            )
        return value

    # Defined before the wrap validator so that one runs around it and sees its error.
    @model_validator(mode="after")
    def _needs_a_bound(self) -> Self:
        """Require one of the check's bounds: without any, the gate could never fail."""
        bounds = self._bounds
        if bounds and all(getattr(self, bound) is None for bound in bounds):
            raise rule_error(
                "C403",
                f"The gate requires at least one of {', '.join(repr(b) for b in bounds)}",
                expected=bounds,
            )
        return self

    @model_validator(mode="wrap")
    @classmethod
    def _reject_other_checks_fields(
        cls, data: Any, handler: ModelWrapValidatorHandler[Self]
    ) -> Self:
        """Reject fields only other checks use, along with the gate's other problems."""
        foreign = _foreign_fields(cls, data)
        if not foreign:
            return handler(data)
        others: ValidationError | None = None
        try:
            handler({key: value for key, value in data.items() if key not in foreign})
        except ValidationError as exc:
            others = exc
        names = ", ".join(repr(name) for name in foreign)
        verb = "is" if len(foreign) == 1 else "are"
        rule = rule_error(
            "C404",
            f"{names} {verb} not used by check: {data.get('check')}",
            expected=list(cls.model_fields),
            hint=f"Remove {names}, or use the check it belongs to."
            if len(foreign) == 1
            else f"Remove {names}, or use the checks they belong to.",
        )
        raise with_rule_error(cls.__name__, rule, data, others)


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
        description=(
            "Longest allowed time since the table's last commit: days, hours and minutes, "
            'in that order (``"24h"``, ``"30m"``, ``"1d12h"``).'
        ),
        examples=["24h", "1d12h"],
    )

    @field_validator("max_age")
    @classmethod
    def _is_a_duration(cls, value: str) -> str:
        """Require a duration :func:`~weevr.duration.parse_duration` reads."""
        try:
            parse_duration(value)
        except ValueError as exc:
            raise rule_error(
                "C103",
                str(exc),
                hint="Write days, hours and minutes in that order, such as '24h' or '1d12h'.",
            ) from exc
        return value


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

    _bounds: ClassVar[tuple[str, ...]] = (
        "max_decrease_pct",
        "max_increase_pct",
        "min_delta",
        "max_delta",
    )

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


class RowCountGate(QualityGateBase):
    """Checks that a table's row count is within bounds.

    At least one bound is required.

    Attributes:
        check: Always ``"row_count"``.
        target: The table to count.
        min_count: Fewest allowed rows.
        max_count: Most allowed rows.
    """

    _bounds: ClassVar[tuple[str, ...]] = ("min_count", "max_count")

    check: Literal["row_count"] = Field(description="Which check the gate runs.")
    target: str = Field(min_length=1, description="Table to count.")
    min_count: int | None = Field(default=None, description="Minimum row count allowed.")
    max_count: int | None = Field(default=None, description="Maximum row count allowed.")


class ExpressionGate(QualityGateBase):
    """Checks that a Spark SQL boolean expression is true.

    Attributes:
        check: Always ``"expression"``.
        expr: The expression.
        message: Text for the result when the expression is not true.
    """

    check: Literal["expression"] = Field(description="Which check the gate runs.")
    expr: SparkExpr = Field(min_length=1, description="Spark SQL boolean expression.")
    message: str | None = Field(
        default=None,
        description="Failure message for diagnostics.",
    )


QualityGateStep = Annotated[
    SourceFreshnessGate | TableExistsGate | RowCountDeltaGate | RowCountGate | ExpressionGate,
    Field(discriminator="check"),
]
"""A quality gate check executed as a hook step: one model per ``check``.

A type alias, so it can annotate but not construct or ``isinstance``-test;
build the check's own class, and test with :class:`QualityGateBase`.
"""


def _foreign_fields(gate: type[QualityGateBase], data: Any) -> list[str]:
    """The keys of a gate's input that other checks use and ``gate``'s doesn't, as written."""
    if not isinstance(data, dict):
        return []
    checks, _ = get_args(QualityGateStep)
    known = {name for check in get_args(checks) for name in check.model_fields}
    return [key for key in data if key in known and key not in gate.model_fields]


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
