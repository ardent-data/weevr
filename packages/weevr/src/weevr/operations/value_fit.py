"""Values that don't fit their target column: null them, or set their rows aside.

A value fits when casting it to the column's type and back gives the same value. A
timestamp with a time of day doesn't fit a date; midnight does.
"""

from __future__ import annotations

import operator
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from functools import reduce

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.delta import quote_identifier
from weevr.diagnostics import Diagnostic, diagnostic
from weevr.operations.quarantine import reasons_column

_UNTESTABLE = (T.StructType, T.ArrayType, T.MapType, T.VariantType)
_FITS = "__fits_{}__"


def fits_type(value: Column, incoming: T.DataType, stored: T.DataType) -> Column:
    """True when casting a value to ``stored`` and back gives the same value; a null fits."""
    return value.try_cast(stored).try_cast(incoming).eqNullSafe(value)


@dataclass(frozen=True)
class Retype:
    """A column to bring to the target's type value by value."""

    name: str
    incoming: T.DataType
    stored: T.DataType

    def mismatch(self) -> str:
        """Why a value was rejected, in words."""
        return f"{self.incoming.simpleString()} doesn't fit {self.stored.simpleString()}"

    def cast(self) -> Column:
        """The value as the target's type, null when it doesn't cast."""
        return F.col(quote_identifier(self.name)).try_cast(self.stored)

    def fits(self) -> Column:
        """True when casting there and back gives the same value; a null fits."""
        return fits_type(F.col(quote_identifier(self.name)), self.incoming, self.stored)


@dataclass
class FittedRows:
    """A frame whose columns have the target's types.

    Attributes:
        df: The rows to load.
        cached: A frame the caller must unpersist after the write.
        rejected: The rows set aside, once each, with the values they
            arrived with and why each doesn't fit; None when there are none,
            or the option doesn't set rows aside.
        rows_rejected: Rows left out of ``df``, each counted once.
        rows_unfit: Rows with a value that didn't fit, whatever was done.
        unfit: Per column with values that don't fit, how many.
        diagnostics: ``E130`` or ``E132`` with the count, when any value
            didn't fit. Rows set aside are reported once they are saved
            (:func:`quarantined`).
    """

    df: DataFrame
    cached: DataFrame
    rejected: DataFrame | None = None
    rows_rejected: int = 0
    rows_unfit: int = 0
    unfit: Mapping[str, int] = field(default_factory=dict)
    diagnostics: list[Diagnostic] = field(default_factory=list)


def castable(df: DataFrame, columns: Sequence[Retype]) -> list[Retype]:
    """The columns whose values can be tested one by one.

    Nested columns can't, nor can types Spark never casts between, nor a variant:
    Spark turns text into a variant that holds text, not the document it spells.
    """

    def plannable(column: Retype) -> bool:
        if isinstance(column.incoming, _UNTESTABLE) or isinstance(column.stored, _UNTESTABLE):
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
        The rows that fit, and the others when ``keep``: once each, every
        value in the type it arrived in, with a reason per value that doesn't
        fit.
    """
    flagged = _flags(columns, always_load, keys)
    tagged, counts, rows = _tagged(df, columns, flagged)
    names = [quote_identifier(name) for name in df.columns]
    flags = [F.col(_FITS.format(i)) for i in range(len(columns))]
    casts = {c.name: F.when(c.fits(), c.cast()) for c in columns}
    loaded = tagged.filter(reduce(operator.and_, flags)).withColumns(casts).select(*names)
    unfit = {name: n for name, n in counts.items() if n}
    result = FittedRows(loaded, tagged, rows_rejected=rows, rows_unfit=rows, unfit=unfit)
    if not rows:
        return result
    if keep:
        reasons = [
            (~flag, c.name, F.lit(c.mismatch())) for flag, c in zip(flags, columns, strict=True)
        ]
        kept = tagged.filter(~reduce(operator.and_, flags))
        result.rejected = kept.select(*names, reasons_column(reasons))
        return result
    result.diagnostics.append(_left_out("E132", "were left out of the load", rows, unfit))
    return result


def quarantined(fitted: FittedRows, folder: str) -> Diagnostic:
    """The ``E131`` for rows set aside, once ``folder`` holds them."""
    return _left_out("E131", f"were quarantined in '{folder}'", fitted.rows_rejected, fitted.unfit)


def _left_out(code: str, done: str, rows: int, unfit: Mapping[str, int]) -> Diagnostic:
    """A warning that ``rows`` rows weren't loaded, naming the columns that caused it."""
    noun = "row" if rows == 1 else "rows"
    return diagnostic(
        code,
        f"{rows} {noun} with values that don't fit the target's type {done}: {_counts(unfit)}",
        expected=list(unfit),
    )


def loadable_rows(
    df: DataFrame, columns: Sequence[Retype], always_load: Column | None, keys: Collection[str]
) -> DataFrame:
    """The rows :func:`reject_unfit_rows` would load, without counting or caching."""
    flags = _flags(columns, always_load, keys)
    casts = {c.name: F.when(c.fits(), c.cast()) for c in columns}
    return df.filter(reduce(operator.and_, flags)).withColumns(casts)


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
