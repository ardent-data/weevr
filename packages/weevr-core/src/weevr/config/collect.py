"""Collect every config problem in one load instead of stopping at the first.

A load runs inside :func:`collecting`. Where it processes children one by
one, each child runs inside :func:`skip_on_error`: a ``ConfigError`` from
that child is recorded and the child is left out, so its later stages are
skipped while its siblings carry on. When the load ends, the recorded
errors are raised together as one error (see :func:`combine`).

Outside :func:`collecting`, :func:`skip_on_error` does nothing and errors
propagate as they always have.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors.exceptions import ConfigError

logger = logging.getLogger(__name__)

_collected: ContextVar[list[ConfigError] | None] = ContextVar("weevr_collected", default=None)


@contextmanager
def collecting(into: list[ConfigError] | None = None) -> Iterator[None]:
    """Run a load that reports every problem it finds in one error.

    Nested uses join the outermost one; ``into`` is only allowed outermost.

    Args:
        into: Collect instead of raising: the errors found, including one
            that ends the block, are appended here and nothing is raised.
            For a caller that reports problems rather than stopping on them.

    Raises:
        ConfigError: Without ``into``, the errors recorded inside the block,
            combined, plus any error that ends the block.
        RuntimeError: If ``into`` is passed inside another :func:`collecting`.
    """
    if _collected.get() is not None:
        if into is not None:
            raise RuntimeError("collecting(into=...) can't run inside another collecting()")
        yield
        return
    errors: list[ConfigError] = []
    token = _collected.set(errors)
    try:
        yield
    except ConfigError as exc:
        errors.append(exc)
    except Exception as exc:
        if not errors:
            raise
        if into is None:
            # A child was skipped, and a later stage tripped over its
            # absence: the recorded problems are the cause worth reporting.
            raise combine(errors) from exc
        # Reporting instead of raising: keep the recorded problems, but don't
        # let a failure they may not explain disappear without a trace.
        logger.warning(
            "Load stopped after %d config problem(s) by an unexpected error",
            len(errors),
            exc_info=exc,
        )
    finally:
        _collected.reset(token)
    if into is not None:
        into.extend(errors)
    elif errors:
        raise combine(errors)


@contextmanager
def skip_on_error() -> Iterator[None]:
    """Record a ``ConfigError`` raised in the block and carry on, inside :func:`collecting`."""
    errors = _collected.get()
    if errors is None:
        yield
        return
    try:
        yield
    except ConfigError as exc:
        errors.append(exc)


def recorded() -> list[ConfigError] | None:
    """The errors recorded so far in the active :func:`collecting`, or ``None`` outside one."""
    return _collected.get()


def errors_recorded() -> int:
    """How many errors the active :func:`collecting` has recorded; 0 outside one."""
    errors = recorded()
    return len(errors) if errors is not None else 0


def raise_or_record(
    found: Iterable[Diagnostic],
    *,
    file: str | None = None,
    error_type: type[ConfigError] = ConfigError,
) -> list[Diagnostic]:
    """Split diagnostics a load found: return the warnings, fail on the errors.

    For checks whose severity a setting escalates (``strict_params``). The
    errors are raised together as one ``error_type`` under
    :func:`skip_on_error`, so a collecting load records them and carries on,
    and any other load stops.

    Args:
        found: The diagnostics, warnings and errors mixed.
        file: The file the raised error names.
        error_type: The error class to raise.

    Returns:
        The diagnostics that are not errors, in order.

    Raises:
        ConfigError: ``error_type``, outside :func:`collecting`, when any of
            ``found`` is an error.
    """
    found = list(found)
    errors = [d for d in found if d.is_error]
    if errors:
        with skip_on_error():
            raise error_type(
                "; ".join(d.message for d in errors), file_path=file, diagnostics=errors
            )
    return [d for d in found if not d.is_error]


def _position(diagnostic: Diagnostic) -> tuple[str, int, int]:
    """Sort key: file, then line, then column (unknown sorts first)."""
    return (diagnostic.file or "", diagnostic.line or 0, diagnostic.column or 0)


def combine(errors: Sequence[ConfigError]) -> ConfigError:
    """Merge config errors into one carrying every diagnostic.

    A single error is returned unchanged. Otherwise the result has the class
    of the error behind the first diagnostic (by file, then position), so an
    ``except`` for that class still catches it, and its diagnostics are
    every error's, in that order. A problem several errors report alike (one
    bad value in a ``defaults:`` block that several threads inherit) is kept
    once: see :func:`_once`.

    Args:
        errors: The errors, in the order they were found.

    Returns:
        The combined error.
    """
    if len(errors) == 1:
        return errors[0]
    owned = _once([(d, error) for error in errors for d in diagnostics_of([error])])
    owned.sort(key=lambda pair: _position(pair[0]))
    first = owned[0][1] if owned else errors[0]
    message = f"{len(errors)} config problems: " + "; ".join(e.message for e in errors)
    return type(first)(
        message,
        first,
        file_path=first.file_path,
        diagnostics=[d for d, _ in owned],
    )


def _once(
    owned: list[tuple[Diagnostic, ConfigError]],
) -> list[tuple[Diagnostic, ConfigError]]:
    """Drop diagnostics that repeat an earlier one, keeping the first.

    Two diagnostics are the same problem when their code, file, pointer, line,
    column and message all match. ``node`` and ``resolved_path`` are left out
    on purpose: threads inheriting one bad default differ only there.
    """
    seen: set[tuple[object, ...]] = set()
    kept: list[tuple[Diagnostic, ConfigError]] = []
    for d, error in owned:
        key = (d.code, d.file, d.pointer, d.line, d.column, d.message)
        if key in seen:
            continue
        seen.add(key)
        kept.append((d, error))
    return kept


def diagnostics_of(errors: Sequence[ConfigError]) -> list[Diagnostic]:
    """Every diagnostic the errors carry, ordered by file, then position.

    An error that carries none is reported under the generic ``C400`` with
    its message and file, so no problem is dropped from a report.

    Args:
        errors: Config errors.

    Returns:
        The diagnostics.
    """
    found: list[Diagnostic] = []
    for error in errors:
        found.extend(
            error.diagnostics
            or [diagnostic("C400", error.message, file=error.file_path, origin=__name__)]
        )
    return sorted(found, key=_position)
