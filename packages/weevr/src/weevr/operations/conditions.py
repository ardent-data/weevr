"""Conditions joined into one that stays shallow however many there are.

``a | b | c | …`` nests one level per condition. From about 50 levels, Fabric's native
engine leaves the whole filter, and the scans and shuffles around it, to Spark. A tree of
pairs is only as deep as the logarithm of their number, and means the same.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from operator import and_, or_

from pyspark.sql import Column


def any_of(conditions: Iterable[Column]) -> Column:
    """True when one of ``conditions``, of which there is at least one, is."""
    return _paired(or_, list(conditions))


def all_of(conditions: Iterable[Column]) -> Column:
    """True when all ``conditions``, of which there is at least one, are."""
    return _paired(and_, list(conditions))


def _paired(join: Callable[[Column, Column], Column], conditions: list[Column]) -> Column:
    """Join neighbours until one condition is left, in the order given."""
    while len(conditions) > 1:
        pairs = zip(conditions[::2], conditions[1::2], strict=False)
        last = conditions[-1:] if len(conditions) % 2 else []
        conditions = [*(join(left, right) for left, right in pairs), *last]
    return conditions[0]
