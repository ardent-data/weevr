"""Condition evaluation engine for conditional execution."""

from __future__ import annotations

import logging
import re
from typing import Any

from pyspark.sql import SparkSession

from weevr.config.conditions import (
    Call,
    calls,
    evaluate_parsed,
    parse_condition,
    render_references,
)
from weevr.config.param_types import param_text
from weevr.delta import delta_table_exists, read_delta
from weevr.errors.exceptions import ConfigError, ExecutionError
from weevr.model.weave import ConditionSpec

logger = logging.getLogger(__name__)

# Pattern for ${param.name} references
_PARAM_REF = re.compile(r"\$\{param\.([^}]+)\}")
_WHOLE_PARAM_REF = re.compile(r"^\s*\$\{param\.([^}]+)\}\s*$")


def _table_empty(spark: SparkSession, path: str) -> bool:
    """Check if a table is empty or doesn't exist."""
    if not delta_table_exists(spark, path):
        return True
    try:
        return read_delta(spark, path).limit(1).count() == 0
    except Exception:
        return True


def _row_count(spark: SparkSession, path: str) -> int:
    """Count rows in a Delta table. Returns 0 if table doesn't exist."""
    if not delta_table_exists(spark, path):
        return 0
    try:
        return read_delta(spark, path).count()
    except Exception:
        return 0


_BUILTIN_FUNCS: dict[str, Any] = {
    "table_exists": delta_table_exists,
    "table_empty": _table_empty,
    "row_count": _row_count,
}


def _param(params: dict[str, Any], name: str) -> Any:
    """A param's value; ConfigError when the condition names an unknown param."""
    if name not in params:
        raise ConfigError(
            f"Unresolved parameter reference '${{param.{name}}}' in condition",
            config_key="condition",
        )
    return params[name]


def _resolve_params(expr: str, params: dict[str, Any]) -> str:
    """Write each ``${param.name}`` reference in a condition as one value.

    A condition that is a single reference is the param's whole expression,
    as it is at load. Any other reference is a value, never syntax
    (:func:`~weevr.config.conditions.render_references`); inside quotes it
    renders by :func:`~weevr.config.param_types.param_text`.
    """
    whole = _WHOLE_PARAM_REF.match(expr)
    if whole:
        return param_text(_param(params, whole.group(1)))

    def _lookup(match: re.Match[str]) -> tuple[Any, str]:
        """A reference's value and the text it renders inside quotes."""
        value = _param(params, match.group(1))
        return value, param_text(value)

    return render_references(expr, _PARAM_REF, _lookup)


def _builtin_results(
    checks: list[Call],
    spark: SparkSession | None,
    memo: dict[tuple[str, str], Any] | None = None,
) -> dict[Call, Any]:
    """Run each built-in check once, in order of appearance.

    Every check in the expression runs, whichever branch decides the result.
    When *memo* is provided, each (builtin, argument) pair is computed
    once and reused for the rest of the batch sharing the container.
    """
    results: dict[Call, Any] = {}
    for check in checks:
        if check in results:
            continue
        if spark is None:
            raise ExecutionError(f"Built-in check '{check.name}' requires a SparkSession")
        key = (check.name, check.arg)
        if memo is not None and key in memo:
            result = memo[key]
        else:
            result = _BUILTIN_FUNCS[check.name](spark, check.arg)
            if memo is not None:
                memo[key] = result
        results[check] = result
    return results


def evaluate_condition(
    condition: ConditionSpec,
    spark: SparkSession | None = None,
    params: dict[str, Any] | None = None,
    memo: dict[tuple[str, str], Any] | None = None,
) -> bool:
    """Evaluate a condition specification.

    Resolves parameter references as values, runs the built-in checks the
    expression calls, and evaluates the expression
    (:mod:`weevr.config.conditions` describes the language).

    Args:
        condition: The condition to evaluate.
        spark: SparkSession for built-in table checks. Required only if the
            condition uses ``table_exists()``, ``table_empty()``, or
            ``row_count()``.
        params: Parameter dictionary for ``${param.x}`` references.
        memo: Optional builtin-result cache shared by one evaluation
            batch. Only pass a container whose evaluations are
            semantically simultaneous — results are keyed by
            (builtin, argument) with no invalidation, so a memo that
            outlives its batch replays stale table state.

    Returns:
        True if the condition is met, False otherwise.

    Raises:
        ConfigError: If the condition expression is malformed, compares
            values that cannot be ordered, or references an unresolved
            parameter.
        ExecutionError: If a built-in check fails (e.g., Spark catalog error).
    """
    expr = _resolve_params(condition.when, params or {})
    parsed = parse_condition(expr)
    results = _builtin_results(calls(parsed), spark, memo)
    return evaluate_parsed(parsed, expr, results)
