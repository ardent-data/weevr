"""Key checks on a batch before it is merged into a target."""

from __future__ import annotations

import operator
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError

_SAMPLE_SIZE = 3


def _all_present(keys: list[str]) -> Column:
    """Condition that every key column is non-null."""
    return reduce(operator.and_, (F.col(k).isNotNull() for k in keys))


def require_unique_keys(
    df: DataFrame, keys: list[str], label: str, *, ignore_null_keys: bool = False
) -> None:
    """Fail when any key appears on more than one row of the batch.

    Keys are compared null-safely: rows whose key columns are all null, or
    null in the same positions with equal values elsewhere, are duplicates
    of each other, as they are in a null-safe merge. With
    ``ignore_null_keys``, rows with a null in any key column are left out,
    for merges that match with plain ``=``, where such a row never matches.

    The check is one aggregation (a group-by on the keys) and a small
    collect; when ``df`` isn't cached, its plan runs once for the check and
    again for the write.

    Args:
        df: The batch about to be written.
        keys: The key columns that must identify one row.
        label: What the keys are, for the message (e.g. ``"business key"``).
        ignore_null_keys: Skip rows with a null in any key column.

    Raises:
        ExecutionError: Naming the key columns and a few duplicated keys.
    """
    if ignore_null_keys:
        df = df.filter(_all_present(keys))
    duplicated = (
        df.groupBy(*keys)
        .agg(F.count(F.lit(1)).alias("__rows"))
        .filter(F.col("__rows") > 1)
        .limit(_SAMPLE_SIZE)
        .collect()
    )
    if not duplicated:
        return
    sample = ", ".join(str(tuple(row[c] for c in keys)) for row in duplicated)
    message = (
        f"batch has duplicate {label}s on ({', '.join(keys)}), e.g. {sample}; each {label} "
        f"must appear once per batch, so de-duplicate the batch on it before the write"
    )
    raise ExecutionError(
        message,
        diagnostics=[diagnostic("E101", message, expected=[label])],
    )


def require_non_null_keys(df: DataFrame, keys: list[str], label: str) -> None:
    """Fail when any row of the batch has a null in a key column.

    For merges that match with plain ``=``: a row with a null key never
    matches, so an update inserts a new row and a delete removes nothing.
    The check is one aggregation over the batch.

    Args:
        df: The batch about to be written.
        keys: The key columns that must be present.
        label: What the keys are, for the message (e.g. ``"match key"``).

    Raises:
        ExecutionError: Naming the key columns and the number of rows.
    """
    missing = df.filter(~_all_present(keys)).agg(F.count(F.lit(1)).alias("n")).collect()[0]["n"]
    if not missing:
        return
    rows = "row" if missing == 1 else "rows"
    message = (
        f"batch has {missing} {rows} with a null {label} on ({', '.join(keys)}); a row with a "
        f"null {label} never matches a target row, so fill or filter it before the write"
    )
    raise ExecutionError(
        message,
        diagnostics=[diagnostic("E102", message, expected=[label])],
    )
