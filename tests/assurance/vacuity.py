"""Anti-vacuity check for property tests.

A property that never reaches the inputs it exists for passes vacuously. Declare the
cases it must reach and how often, and count them from the test body::

    @requires_cases(null_key=5, duplicate_key=5)
    @given(batches())
    def test_merge_property(batch):
        if has_null_key(batch):
            hit("null_key")
        ...

``requires_cases`` goes outside ``@given``: it counts across every example Hypothesis
tries and fails the test when a case falls short of its threshold. Lowering a
threshold or removing a case weakens the test.
"""

from __future__ import annotations

import functools
from collections import Counter
from collections.abc import Callable
from contextvars import ContextVar
from typing import ParamSpec, TypeVar

P = ParamSpec("P")
R = TypeVar("R")

_counts: ContextVar[Counter[str] | None] = ContextVar("vacuity_counts", default=None)


def hit(label: str) -> None:
    """Count one example reaching the case ``label``."""
    counts = _counts.get()
    if counts is None:
        raise RuntimeError("hit() called outside a test decorated with @requires_cases")
    counts[label] += 1


def requires_cases(**thresholds: int) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Fail the decorated property unless each case is hit at least its threshold.

    Raises:
        ValueError: if a threshold is below 1.
    """
    low = sorted(label for label, n in thresholds.items() if n < 1)
    if low:
        raise ValueError(f"case thresholds must be at least 1: {', '.join(low)}")

    def decorate(test: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(test)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            counts: Counter[str] = Counter()
            token = _counts.set(counts)
            try:
                result = test(*args, **kwargs)
            finally:
                _counts.reset(token)
            missed = {
                label: (counts[label], n) for label, n in thresholds.items() if counts[label] < n
            }
            if missed:
                detail = ", ".join(f"{label}: {got} of {n}" for label, (got, n) in missed.items())
                raise AssertionError(f"property reached too few cases ({detail})")
            return result

        return wrapper

    return decorate
