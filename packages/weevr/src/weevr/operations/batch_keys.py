"""Key checks on a batch before it is merged into a target."""

from __future__ import annotations

import operator
from functools import reduce
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError

_SAMPLE_SIZE = 3
_ROWS = "__rows"


def _all_present(keys: list[str]) -> Column:
    """Condition that every key column is non-null."""
    return reduce(operator.and_, (F.col(k).isNotNull() for k in keys))


def require_merge_keys(df: DataFrame, keys: list[str], label: str) -> None:
    """Fail when a merge batch has a null in a key column, or a key on more than one row.

    A key says which target row a batch row is. A null key says nothing, and a
    repeated one names two rows for the same target row, so neither can be merged.

    A good batch costs one aggregation (a group-by on the keys). When ``df``
    isn't cached, its plan runs once for the check and again for the write.

    Args:
        df: The batch about to be written.
        keys: The key columns that must identify one row.
        label: What the keys are, for the message (e.g. ``"business key"``).

    Raises:
        ExecutionError: ``E102`` for null keys, naming the key columns and the
            number of rows, else ``E101`` for repeated keys.
    """
    grouped = _count_per_key(df, keys)
    rows = F.col(_ROWS)
    totals = grouped.agg(
        F.coalesce(F.sum(F.when(~_all_present(keys), rows)), F.lit(0)).alias("nulls"),
        F.count(F.when(rows > 1, F.lit(1))).alias("repeated"),
    ).collect()[0]
    if totals["nulls"]:
        raise _null_keys_error(totals["nulls"], keys, label)
    if totals["repeated"]:
        raise _repeated_keys_error(_repeated_keys(grouped, keys), keys, label)


def require_unique_keys(df: DataFrame, keys: list[str], label: str) -> None:
    """Fail when any key appears on more than one row of the batch.

    The check is one aggregation (a group-by on the keys) and a small
    collect; when ``df`` isn't cached, its plan runs once for the check and
    again for the write.

    Args:
        df: The batch about to be written.
        keys: The key columns that must identify one row.
        label: What the keys are, for the message (e.g. ``"match key"``).

    Raises:
        ExecutionError: Naming the key columns and a few duplicated keys.
    """
    repeated = _repeated_keys(_count_per_key(df, keys), keys)
    if repeated:
        raise _repeated_keys_error(repeated, keys, label)


def require_non_null_keys(df: DataFrame, keys: list[str], label: str) -> None:
    """Fail when any row of the batch has a null in a key column.

    For a change window that may repeat a key. The check is one aggregation
    over the batch.

    Args:
        df: The batch about to be written.
        keys: The key columns that must be present.
        label: What the keys are, for the message (e.g. ``"match key"``).

    Raises:
        ExecutionError: Naming the key columns and the number of rows.
    """
    missing = df.filter(~_all_present(keys)).agg(F.count(F.lit(1)).alias("n")).collect()[0]["n"]
    if missing:
        raise _null_keys_error(missing, keys, label)


def _count_per_key(df: DataFrame, keys: list[str]) -> DataFrame:
    """One row per key with its number of batch rows in ``_ROWS``."""
    return df.groupBy(*keys).agg(F.count(F.lit(1)).alias(_ROWS))


def _repeated_keys(grouped: DataFrame, keys: list[str]) -> list[tuple[Any, ...]]:
    """A few of the keys that are on more than one row."""
    sample = grouped.filter(F.col(_ROWS) > 1).limit(_SAMPLE_SIZE).collect()
    return [tuple(row[key] for key in keys) for row in sample]


def _repeated_keys_error(
    repeated: list[tuple[Any, ...]], keys: list[str], label: str
) -> ExecutionError:
    """The ``E101`` error, with a sample of the repeated keys."""
    sample = f", e.g. {', '.join(str(key) for key in repeated)}" if repeated else ""
    message = (
        f"batch has duplicate {label}s on ({', '.join(keys)}){sample}; each {label} "
        f"must appear once per batch, so de-duplicate the batch on it before the write"
    )
    return ExecutionError(message, diagnostics=[diagnostic("E101", message, expected=[label])])


def _null_keys_error(missing: int, keys: list[str], label: str) -> ExecutionError:
    """The ``E102`` error, with the number of rows that have a null key."""
    rows = "row" if missing == 1 else "rows"
    message = (
        f"batch has {missing} {rows} with a null {label} on ({', '.join(keys)}); a null "
        f"{label} can't identify a target row, so fill it, filter those rows out, or set "
        f"them aside with a validation rule (on_failure: quarantine) before the write"
    )
    return ExecutionError(message, diagnostics=[diagnostic("E102", message, expected=[label])])
