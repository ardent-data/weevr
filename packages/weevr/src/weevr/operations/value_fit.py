"""Values that don't fit their target column: null them, or set their rows aside.

A value fits when casting it to the column's type and back gives the same value. A
timestamp with a time of day doesn't fit a date; midnight does.
"""

from __future__ import annotations

import operator
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import reduce

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors import SchemaDriftError
from weevr.operations.writers import quote_identifier

_NESTED = (T.StructType, T.ArrayType, T.MapType)
_FITS = "__fits_{}__"

QUARANTINE_COLUMNS = (
    "__rejected_column",
    "__rejected_value",
    "__rejected_type",
    "__target_type",
    "__quarantine_ts",
)
"""The columns a rejected row gets in the quarantine table."""


@dataclass(frozen=True)
class Retype:
    """A column to bring to the target's type value by value."""

    name: str
    incoming: T.DataType
    stored: T.DataType

    def cast(self) -> Column:
        """The value as the target's type, null when it doesn't cast."""
        source = quote_identifier(self.name)
        return F.expr(f"try_cast({source} AS {self.stored.simpleString()})")

    def fits(self) -> Column:
        """True when casting there and back gives the same value; a null fits."""
        source = quote_identifier(self.name)
        there = f"try_cast({source} AS {self.stored.simpleString()})"
        return F.expr(f"try_cast({there} AS {self.incoming.simpleString()}) <=> {source}")


@dataclass
class FittedRows:
    """A frame whose columns have the target's types.

    Attributes:
        df: The rows to load.
        cached: A frame the caller must unpersist after the write.
        rejected: The rows set aside, one per value that doesn't fit; None
            when there are none, or the option doesn't set rows aside.
        rows_rejected: Rows left out of ``df``, each counted once.
        rows_unfit: Rows with a value that didn't fit, whatever was done.
        diagnostics: ``E130``, ``E131`` or ``E132`` with the count, when any
            value didn't fit.
    """

    df: DataFrame
    cached: DataFrame
    rejected: DataFrame | None = None
    rows_rejected: int = 0
    rows_unfit: int = 0
    diagnostics: list[Diagnostic] = field(default_factory=list)


def castable(df: DataFrame, columns: Sequence[Retype]) -> list[Retype]:
    """The columns whose values can be tested one by one.

    Nested columns can't, nor can types Spark never casts between.
    """

    def plannable(column: Retype) -> bool:
        if isinstance(column.incoming, _NESTED) or isinstance(column.stored, _NESTED):
            return False
        try:
            df.select(column.fits())
        except AnalysisException:
            return False
        return True

    return [column for column in columns if plannable(column)]


def null_unfit_values(df: DataFrame, columns: Sequence[Retype]) -> FittedRows:
    """Cast ``columns``, nulling the values that don't fit.

    Args:
        df: The output.
        columns: Castable columns whose type doesn't fit.

    Returns:
        Every row of ``df``, with an ``E130`` naming each column's count.
    """
    tagged, counts, rows = _tagged(df, columns, _flags(columns))
    fitted = tagged.withColumns(
        {c.name: F.when(F.col(_FITS.format(i)), c.cast()) for i, c in enumerate(columns)}
    ).select(*map(quote_identifier, df.columns))
    result = FittedRows(fitted, tagged, rows_unfit=rows)
    if any(counts.values()):
        listed = _counts(counts)
        result.diagnostics.append(
            diagnostic(
                "E130",
                f"values that don't fit the target's type were written as null: {listed}",
                expected=[name for name, n in counts.items() if n],
            )
        )
    return result


def reject_unfit_rows(
    df: DataFrame,
    columns: Sequence[Retype],
    *,
    keep: bool,
    always_load: Column | None = None,
    keys: Collection[str] = (),
) -> FittedRows:
    """Cast ``columns``, leaving out the rows with a value that doesn't fit.

    Args:
        df: The output.
        columns: Castable columns whose type doesn't fit.
        keep: Whether to return the rejected rows for quarantine
            (``quarantine``) or only count them (``discard_row``).
        always_load: Rows to load whatever their values, a value that doesn't
            fit becoming null (a CDC delete needs only its key).
        keys: The key columns, which even ``always_load`` rows must fit: a
            delete whose key became null would match nothing.

    Returns:
        The rows that fit, and the others when ``keep``. A rejected row
        appears once per value that doesn't fit, with that column null and
        the value kept as text in ``__rejected_value``.

    Raises:
        SchemaDriftError: With ``E127``, when rows are kept and ``df`` has a
            column named like the quarantine's own.
    """
    if keep:
        _refuse_reserved(df)
    flagged = _flags(columns, always_load, keys)
    tagged, counts, rows = _tagged(df, columns, flagged)
    names = [quote_identifier(name) for name in df.columns]
    flags = [F.col(_FITS.format(i)) for i in range(len(columns))]
    casts = {c.name: F.when(c.fits(), c.cast()) for c in columns}
    loaded = tagged.filter(reduce(operator.and_, flags)).withColumns(casts).select(*names)
    result = FittedRows(loaded, tagged, rows_rejected=rows, rows_unfit=rows)
    if not rows:
        return result
    if keep:
        now = datetime.now(UTC).isoformat()
        parts = [
            tagged.filter(~flag)
            .withColumns(
                {
                    "__rejected_column": F.lit(column.name),
                    "__rejected_value": F.col(quote_identifier(column.name)).cast("string"),
                    "__rejected_type": F.lit(column.incoming.simpleString()),
                    "__target_type": F.lit(column.stored.simpleString()),
                    "__quarantine_ts": F.lit(now),
                }
            )
            .withColumns(casts)
            .drop(*(_FITS.format(i) for i in range(len(columns))))
            for flag, column in zip(flags, columns, strict=True)
        ]
        result.rejected = reduce(DataFrame.unionAll, parts)
    code, done = ("E131", "were quarantined") if keep else ("E132", "were left out of the load")
    noun = "row" if rows == 1 else "rows"
    result.diagnostics.append(
        diagnostic(
            code,
            f"{rows} {noun} with values that don't fit the target's type {done}: {_counts(counts)}",
            expected=[name for name, n in counts.items() if n],
        )
    )
    return result


def loadable_rows(
    df: DataFrame, columns: Sequence[Retype], always_load: Column | None, keys: Collection[str]
) -> DataFrame:
    """The rows :func:`reject_unfit_rows` would load, without counting or caching."""
    flags = _flags(columns, always_load, keys)
    casts = {c.name: F.when(c.fits(), c.cast()) for c in columns}
    return df.filter(reduce(operator.and_, flags)).withColumns(casts)


def _refuse_reserved(df: DataFrame) -> None:
    """Fail when the output has a column named like the quarantine table's own."""
    taken = [name for name in df.columns if name.lower() in QUARANTINE_COLUMNS]
    if not taken:
        return
    message = (
        f"rows can't be quarantined for their type: the output has {', '.join(taken)}, which "
        f"the quarantine table uses itself; rename the column"
    )
    raise SchemaDriftError(message, diagnostics=[diagnostic("E127", message, expected=taken)])


def _flags(
    columns: Sequence[Retype], always_load: Column | None = None, keys: Collection[str] = ()
) -> list[Column]:
    """Per column, whether a row's value may load."""
    key_names = {key.lower() for key in keys}
    free = F.lit(False) if always_load is None else F.coalesce(always_load, F.lit(False))
    return [c.fits() if c.name.lower() in key_names else c.fits() | free for c in columns]


def _tagged(
    df: DataFrame, columns: Sequence[Retype], flagged: Sequence[Column]
) -> tuple[DataFrame, Mapping[str, int], int]:
    """Cache ``df`` with a flag per column, and count what doesn't fit.

    The counts and the write must see the same rows, so the frame is cached.
    """
    tagged = df.withColumns({_FITS.format(i): flag for i, flag in enumerate(flagged)}).cache()
    flags = [F.col(_FITS.format(i)) for i in range(len(columns))]
    row = tagged.agg(
        *(F.count(F.when(~flag, F.lit(1))).alias(f"n{i}") for i, flag in enumerate(flags)),
        F.count(F.when(~reduce(operator.and_, flags), F.lit(1))).alias("rows"),
    ).collect()[0]
    return tagged, {c.name: row[f"n{i}"] for i, c in enumerate(columns)}, row["rows"]


def _counts(counts: Mapping[str, int]) -> str:
    """``name (n values)`` for each column with values that don't fit."""
    found = [(name, n) for name, n in counts.items() if n]
    return ", ".join(f"{name} ({n} value{'' if n == 1 else 's'})" for name, n in found)
