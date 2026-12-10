"""Named DataFrame comparison modes for test oracles.

Every oracle names how strictly it compares, so a looser comparison is a visible choice:

- ``exact``: same rows in the same order; same schema, nullability included.
- ``multiset``: same rows, any order, duplicates counted; same schema, nullability included.
- ``multiset-values``: as ``multiset``, but only column names and types must match
  (nullability is ignored).
- ``set``: same distinct rows, any order (duplicates collapse); names and types must match.
  Use it only where what is checked is presence, not count.

There is no default mode. Choosing a looser mode for an existing oracle weakens it.
"""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Hashable
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

Mode = Literal["exact", "multiset", "multiset-values", "set"]
MODES: tuple[Mode, ...] = ("exact", "multiset", "multiset-values", "set")
SHOWN_ROWS = 10


def assert_frames_equal(actual: DataFrame, expected: DataFrame, *, mode: Mode) -> None:
    """Assert ``actual`` equals ``expected`` under the named comparison ``mode``.

    Raises:
        ValueError: for an unknown mode.
        AssertionError: when the frames differ under ``mode``; the message names the
            mode and shows at most ``SHOWN_ROWS`` missing and unexpected rows.
    """
    if mode not in MODES:
        raise ValueError(f"unknown comparison mode {mode!r}; use one of {', '.join(MODES)}")
    _assert_schema(actual, expected, mode)
    actual_rows = [_hashable(r) for r in actual.collect()]
    expected_rows = [_hashable(r) for r in expected.collect()]
    if mode == "exact":
        if actual_rows != expected_rows:
            raise AssertionError(_rows_message(mode, actual_rows, expected_rows))
        return
    actual_keys, expected_keys = Counter(actual_rows), Counter(expected_rows)
    if mode == "set":
        actual_keys, expected_keys = Counter(set(actual_keys)), Counter(set(expected_keys))
    if actual_keys != expected_keys:
        missing = list((expected_keys - actual_keys).elements())
        unexpected = list((actual_keys - expected_keys).elements())
        raise AssertionError(_diff_message(mode, missing, unexpected))


def _assert_schema(actual: DataFrame, expected: DataFrame, mode: Mode) -> None:
    if mode in ("exact", "multiset"):
        got, want = actual.schema, expected.schema
    else:
        got, want = _names_and_types(actual), _names_and_types(expected)
    if got != want:
        raise AssertionError(f"mode={mode}: schemas differ\n  actual:   {got}\n  expected: {want}")


def _names_and_types(df: DataFrame) -> list[tuple[str, str]]:
    # simpleString omits nullability, nested fields' included.
    return [(f.name, f.dataType.simpleString()) for f in df.schema.fields]


class _NaN:
    """Stands in for float NaN so that NaN equals NaN, as in Spark."""

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _NaN)

    def __hash__(self) -> int:
        return hash("NaN")

    def __repr__(self) -> str:
        return "nan"


_NAN = _NaN()


def _hashable(value: Any) -> Hashable:
    if isinstance(value, float) and math.isnan(value):
        return _NAN
    fields = getattr(value, "__fields__", None)
    if fields is not None and isinstance(value, tuple):
        return ("Row", tuple(fields), tuple(_hashable(v) for v in value))
    if isinstance(value, dict):
        return ("map", tuple(sorted((_hashable(k), _hashable(v)) for k, v in value.items())))
    if isinstance(value, list | tuple):
        return tuple(_hashable(v) for v in value)
    return value


def _show(rows: list[Any]) -> str:
    lines = [f"    {_render(r)}" for r in rows[:SHOWN_ROWS]]
    if len(rows) > SHOWN_ROWS:
        lines.append(f"    … {len(rows) - SHOWN_ROWS} more")
    return "\n".join(lines) or "    (none)"


def _diff_message(mode: Mode, missing: list[Any], unexpected: list[Any]) -> str:
    return (
        f"mode={mode}: rows differ ({len(missing)} missing, {len(unexpected)} unexpected)\n"
        f"  missing (expected, not in actual):\n{_show(missing)}\n"
        f"  unexpected (in actual, not expected):\n{_show(unexpected)}"
    )


def _rows_message(mode: Mode, actual: list[Any], expected: list[Any]) -> str:
    first = next(
        (i for i, (a, e) in enumerate(zip(actual, expected, strict=False)) if a != e),
        min(len(actual), len(expected)),
    )
    return (
        f"mode={mode}: rows differ in order "
        f"({len(actual)} actual, {len(expected)} expected; first difference at row {first})\n"
        f"  actual from row {first}:\n{_show(actual[first:])}\n"
        f"  expected from row {first}:\n{_show(expected[first:])}"
    )


def _render(key: Any) -> str:
    if isinstance(key, tuple) and len(key) == 3 and key[0] == "Row":
        fields = ", ".join(f"{n}={_render(v)}" for n, v in zip(key[1], key[2], strict=True))
        return f"Row({fields})"
    if isinstance(key, tuple) and len(key) == 2 and key[0] == "map":
        return "{" + ", ".join(f"{_render(k)}: {_render(v)}" for k, v in key[1]) + "}"
    if isinstance(key, tuple):
        return "[" + ", ".join(_render(v) for v in key) + "]"
    return repr(key)
