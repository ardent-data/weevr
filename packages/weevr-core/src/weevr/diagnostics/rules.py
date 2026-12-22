"""Raise coded errors from a pydantic model validator."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, LiteralString, cast

from pydantic import ValidationError
from pydantic_core import InitErrorDetails, PydanticCustomError

from weevr.diagnostics.registry import REGISTRY


def rule_error(
    code: str,
    message: str,
    *,
    expected: Sequence[Any] | None = None,
    hint: str | None = None,
) -> PydanticCustomError:
    """Build the error a model validator raises for a broken config rule.

    The code becomes the pydantic error type, so it reaches the diagnostic
    unchanged; ``expected`` and ``hint`` travel in the error context.
    Raise it from a ``field_validator`` or ``model_validator``::

        raise rule_error("C401", f"Step '{name}' sets both 'a' and 'b'")

    Args:
        code: A registered code.
        message: Human-readable description. Braces need no escaping.
        expected: Allowed keys or values, when the rule has a fixed set.
        hint: What to change.

    Returns:
        The error to raise.

    Raises:
        ValueError: If ``code`` is not registered.
    """
    if code not in REGISTRY:
        raise ValueError(f"Diagnostic code '{code}' is not registered")
    context: dict[str, Any] = {"message": message}
    if expected is not None:
        context["expected"] = [str(value) for value in expected]
    if hint is not None:
        context["hint"] = hint
    # Checked against the registry above, so it is one of the registry's literals.
    return PydanticCustomError(cast(LiteralString, code), "{message}", context)


def with_rule_error(
    title: str, rule: PydanticCustomError, data: Any, others: ValidationError | None
) -> ValidationError:
    """One ``ValidationError`` holding a broken rule and the model's other errors.

    A wrap validator that finds a broken rule and still wants the model's
    own checks reported runs its handler, then raises this::

        raise with_rule_error(cls.__name__, rule_error("C404", ...), data, others)

    Args:
        title: The model's name.
        rule: The broken rule, reported on the model as a whole.
        data: The model's input.
        others: What the handler raised; ``None`` when it passed.

    Returns:
        The error to raise: ``others``' errors first, each with its own
        type, location and context.
    """
    lines: list[InitErrorDetails] = []
    for error in others.errors() if others is not None else ():
        context = error.get("ctx") or {}
        kind: str | PydanticCustomError = error["type"]
        if kind in REGISTRY:
            # A coded error is no pydantic type, so it can only be rebuilt whole.
            kind = PydanticCustomError(cast(LiteralString, kind), "{message}", context)
        line = InitErrorDetails(type=kind, loc=error["loc"], input=error["input"])
        if context and isinstance(kind, str):
            line["ctx"] = context
        lines.append(line)
    lines.append(InitErrorDetails(type=rule, loc=(), input=data))
    return ValidationError.from_exception_data(title, lines)
