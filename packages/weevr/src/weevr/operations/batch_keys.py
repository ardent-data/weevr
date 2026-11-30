"""Key checks on a batch before it is merged into a target."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from weevr.errors.exceptions import ExecutionError

_SAMPLE_SIZE = 3


def require_unique_keys(df: DataFrame, keys: list[str], label: str) -> None:
    """Fail when any key appears on more than one row of the batch.

    Keys are compared null-safely: rows whose key columns are all null, or
    null in the same positions with equal values elsewhere, are duplicates
    of each other, as they are in a null-safe merge.

    The check is one aggregation (a group-by on the keys) and a small
    collect; when ``df`` isn't cached, its plan runs once for the check and
    again for the write.

    Args:
        df: The batch about to be written.
        keys: The key columns that must identify one row.
        label: What the keys are, for the message (e.g. ``"business key"``).

    Raises:
        ExecutionError: Naming the key columns and a few duplicated keys.
    """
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
    raise ExecutionError(
        f"batch has duplicate {label}s on ({', '.join(keys)}), e.g. {sample}; each {label} "
        f"must appear once per batch, so de-duplicate the batch on it before the write"
    )
