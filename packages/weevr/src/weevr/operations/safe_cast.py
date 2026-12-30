"""Casts that don't depend on the session's ANSI mode, and the error for one that fails.

Spark's own ``cast`` nulls a value it can't cast with ANSI mode off and raises with it on.
Here the config decides: ``on_error: set_null`` nulls it, ``abort`` stops the thread.
An aborting cast raises from inside the query, so none of the batch is written and a clean
run costs no extra Spark action; the rows are counted only once it has failed.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from decimal import Decimal, localcontext
from typing import Any, Literal

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.model.target import ColumnMapping
from weevr.operations.mixed_types import one_type, types_of
from weevr.operations.type_fit import type_mismatches

logger = logging.getLogger(__name__)

OnError = Literal["abort", "set_null"]

_INTEGER_BITS: dict[type[T.DataType], int] = {
    T.ByteType: 8,
    T.ShortType: 16,
    T.IntegerType: 32,
    T.LongType: 64,
}


@dataclass(frozen=True)
class _Site:
    """One place a bad value aborts at, and what counting such values needs.

    Attributes:
        code: The error's code.
        column: The column to report.
        mark: What names the place inside the raised error, beside its step.
        problem: What is wrong with the values, after their number.
        hint: What to do about it.
        step: The step's index; None for a target mapping.
        step_type: The step's key in the config; None for a target mapping.
        scope: The ``with`` block the step is in, if any.
        frame: The frame the values are read from.
        failed: Whether a row of it holds such a value.
    """

    code: str
    column: str
    mark: str
    problem: str
    hint: str
    step: int | None
    step_type: str | None
    scope: str | None
    frame: DataFrame
    failed: Column

    @property
    def where(self) -> str:
        """The place in the config, for a message."""
        if self.step is None:
            return "target.columns"
        inside = f" of with block '{self.scope}'" if self.scope else ""
        return f"step {self.step}{inside}"

    @property
    def marker(self) -> str:
        """What the raised error says: enough to find the place, never a value."""
        kind = "cast" if self.code == "E137" else "extraction"
        return f"[weevr {kind}: {self.where}, {self.mark}]"


class CastChecks:
    """The aborting casts and extractions of one thread, to trace a Spark error to its place."""

    def __init__(self) -> None:
        """Start with no casts."""
        self._sites: list[_Site] = []

    def checked(
        self,
        df: DataFrame,
        value: Column,
        to: str,
        column: str,
        *,
        on_error: OnError,
        step: int | None = None,
        scope: str | None = None,
    ) -> Column:
        """Cast ``value`` with the same outcome whatever the session's ANSI mode.

        Args:
            df: The frame ``value`` is read from.
            value: The value to cast.
            to: The Spark SQL type to cast it to.
            column: The column's name, for the error.
            on_error: What a value that can't be cast does: ``abort`` fails the
                query, ``set_null`` leaves a null.
            step: The pipeline step's index; None for a target mapping.
            scope: The ``with`` block the step is in, if any.

        Returns:
            The cast value.
        """
        tried = value.try_cast(to)
        if on_error == "set_null":
            return tried
        arriving, wanted = types_of(df, value, tried)
        if isinstance(wanted, T.StringType) or not type_mismatches(arriving, wanted, column):
            return tried
        return self._raising(
            tried,
            _Site(
                code="E137",
                column=column,
                mark=f"column '{column}' to {to}",
                problem=f"of column '{column}' can't be cast to {to}",
                hint="Correct the values before the cast, or set `on_error: set_null` to load "
                "them as null.",
                step=step,
                step_type=None if step is None else "cast",
                scope=scope,
                frame=df,
                failed=_lost(value, tried, arriving, wanted),
            ),
        )

    def extracted(
        self,
        df: DataFrame,
        value: Column,
        failed: Column,
        column: str,
        *,
        mark: str,
        problem: str,
        step: int,
        scope: str | None = None,
    ) -> Column:
        """``value``, or the end of the thread for a row where ``failed`` holds.

        Args:
            df: The frame both are read from.
            value: What a ``variant_extract`` step read.
            failed: Whether the step couldn't read it. Never null.
            column: The column to report.
            mark: What tells this place from the step's others.
            problem: What is wrong with the values, after their number.
            step: The step's index.
            scope: The ``with`` block the step is in, if any.
        """
        site = _Site(
            code="E139",
            column=column,
            mark=mark,
            problem=problem,
            hint="Correct the data, or set `on_error: set_null` to load null instead.",
            step=step,
            step_type="variant_extract",
            scope=scope,
            frame=df,
            failed=failed,
        )
        return self._raising(value, site)

    def _raising(self, value: Column, site: _Site) -> Column:
        """``value``, with an error the site is known by where it failed."""
        self._sites.append(site)
        return F.when(site.failed, F.raise_error(F.lit(site.marker))).otherwise(value)

    def mapped(self, df: DataFrame, value: Column, mapping: ColumnMapping, column: str) -> Column:
        """``value`` as its target mapping stores it: cast to its ``type:``, nulls as its default.

        Args:
            df: The frame ``value`` is read from.
            value: The mapping's ``expr:``, or the column itself.
            mapping: The column's entry in ``target.columns``.
            column: The target column's name.

        Returns:
            The value for the target column.
        """
        if mapping.type is not None:
            value = self.checked(df, value, mapping.type, column, on_error=mapping.on_error)
        return with_default(df, value, mapping.default)

    def failure_behind(self, exc: BaseException, thread: str) -> ExecutionError | None:
        """The coded error when a failed cast or extraction is what ``exc`` is about, else None.

        The rows are counted here, over the rows that reached it. An error can
        quote the whole query, casts that didn't fail included, so one whose
        count is zero isn't the cause.

        Args:
            exc: What Spark raised, or an error raised from it.
            thread: The thread's name.

        Returns:
            An ``ExecutionError`` carrying ``E137`` or ``E139``, or None.
        """
        if _is_analysis_error(exc):
            # Raised before any row was read, though its text quotes the query.
            return None
        text = "\n".join(_texts(exc))
        named = sorted(
            (at, i) for i, s in enumerate(self._sites) if (at := text.find(s.marker)) >= 0
        )
        for _, i in named:
            site = self._sites[i]
            rows = _count(site)
            if rows != 0:
                return _failure(site, rows, thread)
        return None


def check_setting(df: DataFrame, value: Any, kind: T.DataType, column: str, what: str) -> None:
    """Stop when a value from the config can't be cast to its column's type.

    Args:
        df: Any frame of the session.
        value: The value.
        kind: The column's type.
        column: The column's name.
        what: What the value is, for the message.

    Raises:
        ExecutionError: With ``E138`` when it can't.
    """
    if setting_fits(df, value, kind):
        return
    message = f"{what} {value!r} can't be cast to {kind.simpleString()}, the type of '{column}'"
    raise ExecutionError(
        message,
        diagnostics=[
            diagnostic("E138", message, expected=[column], hint="Set a value of the column's type.")
        ],
    )


def setting_fits(df: DataFrame, value: Any, kind: T.DataType) -> bool:
    """Whether a value from the config can be cast to a type.

    Numbers are judged here; Spark is asked, in a job over no data, about the rest
    unless the type holds every value of the setting's own.
    """
    if value is None:
        return True
    if isinstance(value, int | float | Decimal) and not isinstance(value, bool):
        known = _number_fits(value, kind)
        if known is not None:
            return known
    literal = F.lit(value)
    row = df.sparkSession.range(1)
    arriving = row.select(literal.alias("v")).schema[0].dataType
    if isinstance(kind, T.StringType) or not type_mismatches(arriving, kind, "v"):
        return True
    try:
        return row.select(literal.try_cast(kind).isNotNull()).collect()[0][0]
    except AnalysisException:
        return False  # Spark has no cast between the two types


def _number_fits(value: int | float | Decimal, kind: T.DataType) -> bool | None:
    """Whether a number fits a numeric type; None for another type."""
    if isinstance(kind, T.FloatType | T.DoubleType):
        return True
    bits = _INTEGER_BITS.get(type(kind))
    if bits is None and not isinstance(kind, T.DecimalType):
        return None
    number = Decimal(str(value))
    if not number.is_finite():
        return False
    if bits is not None:
        return -(2 ** (bits - 1)) <= int(number) < 2 ** (bits - 1)
    assert isinstance(kind, T.DecimalType)
    with localcontext(prec=400):
        rounded = round(abs(number), kind.scale) if kind.scale else abs(number).to_integral_value()
        return rounded < Decimal(10) ** (kind.precision - kind.scale)


def with_default(df: DataFrame, value: Column, default: Any) -> Column:
    """``value`` with its nulls replaced by a mapping's ``default:``.

    A default of a wider type changes the column's type: an integer column with
    the default ``0.0`` is a double. Text beside any other type gives text.
    """
    if default is None:
        return value
    filler = F.lit(default)
    kinds = types_of(df, value, filler)
    return F.coalesce(*one_type(list(zip((value, filler), kinds, strict=True))))


def lost_in_cast(df: DataFrame, value: Column, tried: Column) -> Column:
    """Whether a value became null in its cast, itself or anywhere inside it. Never null.

    Args:
        df: The frame both are read from.
        value: The value.
        tried: ``value`` after ``try_cast``.
    """
    return _lost(value, tried, *types_of(df, value, tried))


def _failure(site: _Site, rows: int | None, thread: str) -> ExecutionError:
    subject = "values" if rows is None else "1 value" if rows == 1 else f"{rows} values"
    message = (
        f"Thread '{thread}', {site.where}: {subject} {site.problem}; none of the thread's rows "
        f"were written"
    )
    return ExecutionError(
        message,
        thread_name=thread,
        step_index=site.step,
        step_type=site.step_type,
        diagnostics=[
            diagnostic(
                site.code,
                message,
                expected=[site.column],
                step_index=site.step,
                step_type=site.step_type,
                hint=site.hint,
            )
        ],
    )


def _count(site: _Site) -> int | None:
    """How many rows hold a bad value; None when that can't be read."""
    try:
        counted = site.frame.agg(F.count(F.when(site.failed, 1))).collect()
        return int(counted[0][0])
    except Exception:
        logger.debug("Could not count the values that failed", exc_info=True)
        return None


def _is_analysis_error(exc: BaseException | None) -> bool:
    """Whether an exception, or one it was explicitly raised from, is Spark's analysis failing."""
    seen: set[int] = set()
    while exc is not None and id(exc) not in seen:
        if isinstance(exc, AnalysisException):
            return True
        seen.add(id(exc))
        exc = getattr(exc, "cause", None) or exc.__cause__
    return False


def _texts(exc: BaseException | None) -> list[str]:
    """The text of an exception and of everything it was raised from."""
    texts: list[str] = []
    seen: set[int] = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        texts.append(str(exc))
        exc = getattr(exc, "cause", None) or exc.__cause__ or exc.__context__
    return texts


def _lost(value: Column, tried: Column, arriving: T.DataType, wanted: T.DataType) -> Column:
    """Whether a value became null in the cast, itself or anywhere inside it. Never null."""
    gone = value.isNotNull() & tried.isNull()
    inside: Column | None = None
    if isinstance(arriving, T.ArrayType) and isinstance(wanted, T.ArrayType):
        inside = _lost_items(value, tried, arriving.elementType, wanted.elementType)
    elif isinstance(arriving, T.MapType) and isinstance(wanted, T.MapType):
        inside = _lost_items(
            F.map_values(value), F.map_values(tried), arriving.valueType, wanted.valueType
        )
    elif isinstance(arriving, T.StructType) and isinstance(wanted, T.StructType):
        # Spark casts a struct field by field, in order, whatever their names.
        for old, new in zip(arriving, wanted, strict=True):
            lost = _lost(
                value.getField(old.name), tried.getField(new.name), old.dataType, new.dataType
            )
            inside = lost if inside is None else inside | lost
    return gone if inside is None else gone | inside


def _lost_items(values: Column, tried: Column, arriving: T.DataType, wanted: T.DataType) -> Column:
    pairs = F.zip_with(values, tried, lambda a, b: _lost(a, b, arriving, wanted))
    return F.coalesce(F.exists(pairs, lambda lost: lost), F.lit(False))
