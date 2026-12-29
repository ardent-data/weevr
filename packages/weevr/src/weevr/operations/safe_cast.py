"""Casts that don't depend on the session's ANSI mode, and the error for one that fails.

Spark's own ``cast`` nulls a value it can't cast with ANSI mode off and raises with it on.
Here the config decides: ``on_error: set_null`` nulls it, ``abort`` stops the thread.
An aborting cast raises from inside the query, so none of the batch is written and a clean
run costs no extra Spark action; the rows are counted only once it has failed.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.operations.type_fit import type_mismatches

if TYPE_CHECKING:
    from weevr.operations.pipeline._observations import ObservationRegistry

logger = logging.getLogger(__name__)

OnError = Literal["abort", "set_null"]


@dataclass(frozen=True)
class _Site:
    """One aborting cast, and what counting its failures needs."""

    column: str
    to: str
    step: int | None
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
        """What the raised error says: enough to find the cast, never a value."""
        return f"[weevr cast: {self.where}, column '{self.column}' to {self.to}]"


class CastChecks:
    """The aborting casts of one thread, so that a Spark error can be traced to its cast."""

    def __init__(self) -> None:
        """Start with no casts."""
        self._sites: list[_Site] = []

    def cast(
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
        arriving, wanted = _types(df, value, tried)
        if isinstance(wanted, T.StringType) or not type_mismatches(arriving, wanted, column):
            return tried
        failed = _lost(value, tried, arriving, wanted)
        site = _Site(column, to, step, scope, df, failed)
        self._sites.append(site)
        return F.when(failed, F.raise_error(F.lit(site.marker))).otherwise(tried)

    def failure_behind(self, exc: BaseException, thread: str) -> ExecutionError | None:
        """The coded error when a failed cast is what ``exc`` is about, else None.

        The rows are counted here, over the rows that reached the cast. An error
        can quote the whole query, casts that didn't fail included, so a cast
        whose count is zero isn't the cause.

        Args:
            exc: What Spark raised, or an error raised from it.
            thread: The thread's name.

        Returns:
            An ``ExecutionError`` carrying ``E137``, or None.
        """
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


def count_nulled(
    df: DataFrame, columns: Mapping[str, str], observations: ObservationRegistry
) -> DataFrame:
    """Count the values a cast step with ``on_error: set_null`` is about to null.

    The counts, one per column, become the step's ``failed`` statistic when the
    thread's write runs, at no extra Spark action. With Fabric's native engine a
    Delta write can leave every observed metric at 0, the row total among them;
    the counts are then None, since 0 would say the data was clean.

    Args:
        df: The frame the step reads.
        columns: The type each column is cast to.
        observations: The thread's step observations; the step has begun.

    Returns:
        ``df`` with the counting attached.
    """
    names = list(columns)
    native = _native_engine(df)

    def counts(seen: dict[str, Any]) -> dict[str, Any]:
        if native and not seen.get("rows"):
            return dict.fromkeys(names)
        return {name: int(seen.get(f"failed_{i}") or 0) for i, name in enumerate(names)}

    failed: list[Column] = []
    for name, to in columns.items():
        value = F.col(name)
        tried = value.try_cast(to)
        lost = _lost(value, tried, *_types(df, value, tried))
        failed.append(F.count(F.when(lost, 1)).alias(f"failed_{len(failed)}"))
    observation = observations.create(step="cast", name="failed", derive=counts)
    return df.observe(observation, F.count(F.lit(1)).alias("rows"), *failed)


def _types(df: DataFrame, value: Column, tried: Column) -> tuple[T.DataType, T.DataType]:
    """The types of a value before and after its cast."""
    before, after = df.select(value.alias("before"), tried.alias("after")).schema
    return before.dataType, after.dataType


def _native_engine(df: DataFrame) -> bool:
    """Whether Fabric's native engine is on in the session."""
    try:
        return (df.sparkSession.conf.get("spark.native.enabled", "false") or "").lower() == "true"
    except Exception:
        logger.debug("Could not read whether the native engine is on", exc_info=True)
        return False


def _failure(site: _Site, rows: int | None, thread: str) -> ExecutionError:
    subject = "values" if rows is None else "1 value" if rows == 1 else f"{rows} values"
    message = (
        f"Thread '{thread}', {site.where}: {subject} of column '{site.column}' can't be cast to "
        f"{site.to}; none of the thread's rows were written"
    )
    is_step = site.step is not None
    return ExecutionError(
        message,
        thread_name=thread,
        step_index=site.step,
        step_type="cast" if is_step else None,
        diagnostics=[
            diagnostic(
                "E137",
                message,
                expected=[site.column],
                step_index=site.step,
                step_type="cast" if is_step else None,
                hint="Correct the values before the cast, or set `on_error: set_null` to load "
                "them as null.",
            )
        ],
    )


def _count(site: _Site) -> int | None:
    """How many rows hold a value the cast can't take; None when that can't be read."""
    try:
        counted = site.frame.agg(F.count(F.when(site.failed, 1))).collect()
        return int(counted[0][0])
    except Exception:
        logger.debug("Could not count the values of a failed cast", exc_info=True)
        return None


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
