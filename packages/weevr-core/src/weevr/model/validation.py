"""Data quality validation and assertion models."""

from typing import Any, Literal

from pydantic import Field, field_validator, model_validator

from weevr.diagnostics.rules import rule_error
from weevr.model.base import FrozenBase
from weevr.model.types import SparkExpr


class ValidationRule(FrozenBase):
    """A pre-write data quality rule evaluated as a Spark SQL expression.

    ``on_failure`` decides what happens to the rows that fail; ``severity``
    only says how the failure is reported.
    """

    name: str = Field(description="Unique identifier for the validation rule.")
    expr: SparkExpr = Field(description="Spark SQL boolean expression that must evaluate to true.")
    on_failure: Literal["warn", "quarantine", "abort"] = Field(
        default="quarantine",
        description=(
            "What happens when rows fail. ``warn`` reports them and loads every row; "
            "``quarantine`` sets the failing rows aside and loads the rest; ``abort`` stops "
            "the thread before it writes."
        ),
    )
    severity: Literal["info", "warn", "error"] | None = Field(
        default=None,
        description=(
            "How bad a failure is, for reporting only. Unset follows ``on_failure``: ``warn`` "
            "for warn, else ``error``."
        ),
    )

    def effective_severity(self) -> Literal["info", "warn", "error"]:
        """The declared severity, else the one ``on_failure`` implies."""
        return self.severity or ("warn" if self.on_failure == "warn" else "error")


class SentinelGroup(FrozenBase):
    """A named sentinel with value and optional per-group rate threshold.

    ``value`` is either a raw integer sentinel (e.g. ``-4``) or a system
    member code string (e.g. ``"invalid"``) resolved at evaluation time.
    """

    value: int | str = Field(
        description=(
            "Raw integer sentinel (e.g. ``-4``) or system member code string "
            '(e.g. ``"invalid"``) resolved at evaluation time.'
        ),
    )
    max_rate: float | None = Field(
        default=None,
        description="Maximum allowed rate (0.0–1.0) for this sentinel within the group.",
    )


class Assertion(FrozenBase):
    """A post-execution assertion on the target dataset.

    Supports built-in types (``row_count``, ``column_not_null``,
    ``unique``, ``expression``) and the FK-specific
    ``fk_sentinel_rate`` type for checking sentinel value rates
    across resolved FK columns.
    """

    type: Literal["row_count", "column_not_null", "unique", "expression", "fk_sentinel_rate"] = (
        Field(description="Assertion type that determines which fields are required.")
    )
    severity: Literal["info", "warn", "error"] = Field(
        default="warn",
        description=(
            "How bad a failure is, for reporting only: an assertion runs after the write and "
            "never stops its thread."
        ),
    )
    columns: list[str] | None = Field(
        default=None,
        description=(
            "Columns to assert against, used by ``column_not_null``, ``unique``, "
            "and (as the multi-column alternative to ``column``) ``fk_sentinel_rate``."
        ),
    )
    min: int | None = Field(
        default=None,
        description="Minimum row count threshold for the ``row_count`` assertion type.",
    )
    max: int | None = Field(
        default=None,
        description="Maximum row count threshold for the ``row_count`` assertion type.",
    )
    expr: SparkExpr | None = Field(
        default=None,
        description="Spark SQL boolean expression for the ``expression`` assertion type.",
    )
    # fk_sentinel_rate fields
    column: str | None = Field(
        default=None,
        description="Single FK column to check; mutually exclusive with ``columns``.",
    )
    sentinel: int | str | None = Field(
        default=None,
        description=(
            "Single sentinel value to check rate for; mutually exclusive with ``sentinels``."
        ),
    )
    sentinels: dict[str, SentinelGroup] | None = Field(
        default=None,
        description=(
            "Named map of sentinel groups to check rates for; mutually exclusive with ``sentinel``."
        ),
    )
    max_rate: float | None = Field(
        default=None,
        description="Maximum allowed sentinel rate (0.0–1.0) across all sentinels.",
    )
    message: str | None = Field(
        default=None,
        description="Optional failure message appended to the assertion error output.",
    )

    @field_validator("severity", mode="before")
    @classmethod
    def _reports_only(cls, value: Any) -> Any:
        """Reject ``fatal``: an assertion only reports."""
        if value == "fatal":
            raise rule_error(
                "C103",
                "An assertion has no 'fatal' severity",
                expected=["info", "warn", "error"],
                hint=(
                    "Assertions run after the write and only report. To stop on a failed check, "
                    "use a validation rule or a quality gate with on_failure: abort."
                ),
            )
        return value

    @field_validator("sentinels", mode="before")
    @classmethod
    def _normalize_sentinel_groups(cls, v: Any) -> Any:
        """Normalize sentinel group sugar.

        Dict-of-int values are wrapped in SentinelGroup(value=v).
        Dict-of-dict values are passed through for Pydantic parsing.
        """
        if v is None or not isinstance(v, dict):
            return v
        normalized: dict[str, Any] = {}
        for name, spec in v.items():
            if isinstance(spec, (int, str)):
                normalized[name] = SentinelGroup(value=spec)
            else:
                normalized[name] = spec
        return normalized

    @model_validator(mode="after")
    def _validate_fk_sentinel_rate(self) -> "Assertion":
        if self.type != "fk_sentinel_rate":
            return self

        if self.column is None and self.columns is None:
            raise rule_error("C403", "fk_sentinel_rate requires 'column' or 'columns'")
        if self.sentinel is None and self.sentinels is None:
            raise rule_error("C403", "fk_sentinel_rate requires 'sentinel' or 'sentinels'")

        if self.column is not None and self.columns is not None:
            raise rule_error("C402", "column and columns are mutually exclusive")
        if self.sentinel is not None and self.sentinels is not None:
            raise rule_error("C402", "sentinel and sentinels are mutually exclusive")

        return self
