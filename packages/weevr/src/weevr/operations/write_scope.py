"""Which rows of the target a run owns: ``write.scope`` as a condition on the table."""

from __future__ import annotations

import re
from collections.abc import Collection, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, NoReturn

from pyspark.errors import AnalysisException, ParseException
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    ByteType,
    DataType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from weevr.delta import quote_identifier, read_delta
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.model.write import WriteScope
from weevr.operations.target_handle import TargetHandle
from weevr.operations.type_fit import conformed, same_type

MAX_VALUES = 1000
"""The most combinations of values a ``columns`` scope may have.

On Fabric, an overwrite of 500,000 rows in a table of 10 million took 3.5 s with a ``where``
scope. With values of one column it took 4.3 s for 1,000 and 6 s for 5,000; with pairs that
share no list, the worst case, 9 to 16 s for 1,000 and 24 to 77 s for 5,000.
"""

_TYPES = (
    StringType,
    ByteType,
    ShortType,
    IntegerType,
    LongType,
    DecimalType,
    BooleanType,
    DateType,
    TimestampType,
    TimestampNTZType,
)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_QUOTED = re.compile(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`", re.S)
_SUBQUERY = re.compile(r"\(\s*(?:select|with)\b", re.I)
_OUTSIDE_CHECK = "spark.databricks.delta.replaceWhere.constraintCheck.enabled"


@dataclass(frozen=True)
class OwnedRows:
    """The target rows a run owns.

    Attributes:
        condition: A SQL condition on the target's columns, never empty: a write
            without one would act on the whole table. Safe to combine with others.
        scope: The scope it was made from.
        values: How many combinations of values a ``columns`` scope has.
        checked: Whether the batch is known to have no row outside.
        table: The target's schema when it exists: a row is judged as it is stored.
    """

    condition: str
    scope: WriteScope
    values: int | None = None
    checked: bool = False
    table: StructType | None = None

    @property
    def none(self) -> bool:
        """Whether the run owns no rows: a ``columns`` scope and an empty batch."""
        return self.values == 0

    def attributes(self, removed: int | None) -> dict[str, str | int]:
        """What telemetry says about the scope: its shape and counts, no value from a row.

        Args:
            removed: How many of the owned rows the write replaced, deleted or
                flagged; ``None`` when unknown.
        """
        columns = self.scope.columns
        found = {
            "form": "where" if columns is None else "columns",
            "columns": None if columns is None else ",".join(columns),
            "values": self.values,
            "rows_removed": removed,
        }
        return {f"weevr.write.scope.{k}": v for k, v in found.items() if v is not None}


def owned_rows_of(
    spark: SparkSession,
    df: DataFrame,
    scope: WriteScope,
    handle: TargetHandle,
    *,
    unsent: Collection[str] = (),
) -> OwnedRows:
    """:func:`owned_rows` for the table of ``handle``, which may not exist yet."""
    table = read_delta(spark, handle.path).schema if handle.exists() else None
    return owned_rows(spark, df, scope, table, unsent=unsent)


def owned_rows(
    spark: SparkSession,
    df: DataFrame,
    scope: WriteScope,
    table: StructType | None,
    *,
    unsent: Collection[str] = (),
) -> OwnedRows:
    """Turn a scope into the condition that names its rows.

    A ``columns`` scope reads the batch for its values, so ``df`` should be
    persisted: the values and the written rows then come from one evaluation.

    Args:
        spark: Active SparkSession.
        df: The batch, as it will be written.
        scope: The thread's ``write.scope``.
        table: The target's schema, or ``None`` when it doesn't exist yet.
        unsent: Columns of ``df`` that the output lacked and weevr filled in.

    Returns:
        The rows the run owns.

    Raises:
        ExecutionError: ``E149``, ``E150`` or ``E151``; nothing is written.
    """
    filled = {name.lower() for name in unsent}
    sent = StructType([field for field in df.schema.fields if field.name.lower() not in filled])
    schemas = [sent] if table is None else [sent, table]
    if scope.where is not None:
        for schema in schemas:
            _require_condition(spark, scope.where, schema)
        # On lines of its own, so a comment at its end can't take the bracket with it.
        return OwnedRows(f"(\n{scope.where}\n)", scope, table=table)
    return _values_of(df, scope, schemas)


def require_rows_inside(df: DataFrame, owned: OwnedRows) -> OwnedRows:
    """Fail when a row of the batch isn't among the rows its run owns (``E148``).

    Only a ``where`` scope can leave a row out. The check is one aggregation over
    the batch, left out when it was made before.

    Args:
        df: The batch about to be written.
        owned: The rows the run owns.

    Returns:
        ``owned``, marked as checked.

    Raises:
        ExecutionError: With the number of rows outside.
    """
    if owned.checked:
        return owned
    inside = F.coalesce(F.expr(owned.condition), F.lit(False))
    outside = (
        _as_stored(df, owned.table)
        .filter(~inside)
        .agg(F.count(F.lit(1)).alias("n"))
        .collect()[0]["n"]
    )
    if outside:
        raise rows_outside(outside)
    return replace(owned, checked=True)


def _as_stored(df: DataFrame, table: StructType | None) -> DataFrame:
    """``df`` with each column in the type the target stores it as.

    Nested fields are matched by name, and those the table lacks are kept.
    """
    stored = {} if table is None else {f.name.lower(): f.dataType for f in table.fields}
    retyped = {
        field.name: conformed(
            F.col(quote_identifier(field.name)), field.dataType, kind, attempt=True
        )
        for field in df.schema.fields
        if (kind := stored.get(field.name.lower())) and not same_type(field.dataType, kind)
    }
    return df.withColumns(retyped) if retyped else df


def rows_outside(count: int | None = None, cause: Exception | None = None) -> ExecutionError:
    """The error for a batch with rows outside ``write.scope.where`` (``E148``)."""
    some = "rows" if count is None else f"{count} row{'s' if count > 1 else ''}"
    message = (
        f"The batch has {some} outside write.scope.where; nothing was written. Make the source "
        f"filter and the scope agree. A row for which the condition is null is outside"
    )
    return ExecutionError(message, cause=cause, diagnostics=[diagnostic("E148", message)])


def delta_checks_rows(spark: SparkSession) -> bool:
    """Whether Delta itself refuses rows outside an overwrite's condition.

    It does by default; a session setting turns the check off.
    """
    return str(spark.conf.get(_OUTSIDE_CHECK, "true")).lower() == "true"


def is_outside_error(exc: Exception) -> bool:
    """Whether ``exc`` is Delta refusing rows outside an overwrite's condition."""
    return "DELTA_REPLACE_WHERE_MISMATCH" in str(exc)


def _stop(code: str, message: str, expected: Sequence[str] = ()) -> NoReturn:
    message = f"{message}; nothing was written"
    raise ExecutionError(message, diagnostics=[diagnostic(code, message, expected=expected)])


def _require_condition(spark: SparkSession, where: str, schema: StructType) -> None:
    """Fail unless ``where`` is a condition on the columns of ``schema`` (``E149``)."""
    if _SUBQUERY.search(_QUOTED.sub("''", where)):
        _stop("E149", "write.scope.where can't have a subquery")
    try:
        _ = spark.createDataFrame([], schema).filter(F.expr(where)).schema
    except (AnalysisException, ParseException) as exc:
        reason = (str(exc).splitlines() or [type(exc).__name__])[0]
        _stop(
            "E149",
            f"write.scope.where isn't a condition on columns that both the output and the target "
            f"have: {reason}",
        )


def _values_of(df: DataFrame, scope: WriteScope, schemas: Sequence[StructType]) -> OwnedRows:
    """The owned rows of a ``columns`` scope: the batch's combinations of values."""
    names = scope.columns or []
    found = [{field.name.lower(): field for field in schema.fields} for schema in schemas]
    lacking = [name for name in names if any(name.lower() not in fields for fields in found)]
    if lacking:
        _stop(
            "E149",
            f"write.scope.columns names columns that the output or the target lacks: "
            f"{', '.join(lacking)}",
            lacking,
        )
    # The table's type decides what a value is stored as.
    fields: list[StructField] = [found[-1][name.lower()] for name in names]
    unfit = [field.name for field in fields if not isinstance(field.dataType, _TYPES)]
    if unfit:
        _stop("E150", f"The type of {', '.join(unfit)} can't be a write.scope", unfit)
    _require_fitting_values(df, fields, found[0])
    columns = [
        _portable(_stored(field), field.dataType).alias(f"c{index}")
        for index, field in enumerate(fields)
    ]
    rows = df.select(*columns).distinct().limit(MAX_VALUES + 1).collect()
    if len(rows) > MAX_VALUES:
        _stop(
            "E151",
            f"The batch has more than {MAX_VALUES} combinations of {', '.join(names)}, the most a "
            f"write.scope may have; use fewer or coarser columns, or 'where'",
            names,
        )
    literals = [
        tuple(_literal(value, field.dataType) for value, field in zip(row, fields, strict=True))
        for row in rows
    ]
    quoted = [quote_identifier(field.name) for field in fields]
    condition = f"({_any_of(quoted, literals)})" if literals else "(false)"
    return OwnedRows(condition, scope, len(rows), checked=True)


def _stored(field: StructField) -> Column:
    """The batch's column ``field`` with the type the table stores it as."""
    return F.col(quote_identifier(field.name)).try_cast(field.dataType)


def _require_fitting_values(
    df: DataFrame, fields: Sequence[StructField], sent: dict[str, StructField]
) -> None:
    """Fail when a value has no form in the table's type (``E150``).

    Read as null, it would bring the table's rows without a value into the scope.
    """
    retyped = [f for f in fields if sent[f.name.lower()].dataType != f.dataType]
    unfit = [
        field.name
        for field in retyped
        if df.filter(F.col(quote_identifier(field.name)).isNotNull() & _stored(field).isNull())
        .limit(1)
        .collect()
    ]
    if unfit:
        _stop(
            "E150",
            f"write.scope.columns can't compare {', '.join(unfit)} with the target: the batch has "
            f"values that don't fit the stored type",
            unfit,
        )


def _portable(value: Column, kind: DataType) -> Column:
    """``value`` in a form that reaches Python unchanged, whatever the time zones."""
    if isinstance(kind, TimestampType):
        return F.unix_micros(value)
    if isinstance(kind, DateType | TimestampNTZType):
        return value.try_cast("string")
    return value


def _literal(value: Any, kind: DataType) -> str | None:
    """``value`` as a SQL literal; ``None`` for null."""
    if value is None:
        return None
    if isinstance(kind, StringType):
        # A session setting decides what a backslash means in a literal, and Spark replaces
        # a ${name} even inside one, so text that holds these is written as its bytes.
        plain = not set("'\\$") & set(value)
        return f"'{value}'" if plain else f"TRY_CAST(X'{value.encode().hex()}' AS STRING)"
    if isinstance(kind, BooleanType):
        return str(value).upper()
    if isinstance(kind, DecimalType):
        return f"{Decimal(value):f}BD"
    if isinstance(kind, DateType):
        return f"DATE'{value}'"
    if isinstance(kind, TimestampNTZType):
        return f"TIMESTAMP_NTZ'{value}'"
    if isinstance(kind, TimestampType):
        instant = _EPOCH + timedelta(microseconds=value)
        return f"TIMESTAMP'{instant.isoformat(sep=' ', timespec='microseconds')}'"
    return str(value)


def _any_of(columns: Sequence[str], rows: Collection[tuple[str | None, ...]]) -> str:
    """A condition that holds for the given combinations of values and no others.

    Values of the first column that go with the same combinations of the rest share
    one list. What is left is a flat ``OR``, which Spark parses as a balanced tree:
    Fabric's native engine falls back to the JVM on deeply nested conditions.
    """
    first, rest = columns[0], columns[1:]
    if not rest:
        return _is_one_of(first, {row[0] for row in rows})
    tails: dict[str | None, set[tuple[str | None, ...]]] = {}
    for row in rows:
        tails.setdefault(row[0], set()).add(row[1:])
    shared: dict[frozenset[tuple[str | None, ...]], set[str | None]] = {}
    for value, tail in tails.items():
        shared.setdefault(frozenset(tail), set()).add(value)
    terms = sorted(
        f"({_is_one_of(first, values)} AND {_any_of(rest, tail)})"
        for tail, values in shared.items()
    )
    return terms[0] if len(terms) == 1 else f"({' OR '.join(terms)})"


def _is_one_of(column: str, values: Collection[str | None]) -> str:
    """``column`` holds one of ``values``, a null only when null is one of them."""
    known = sorted(value for value in values if value is not None)
    parts = [f"{column} IN ({', '.join(known)})"] if known else []
    if None in values:
        parts.append(f"{column} IS NULL")
    return parts[0] if len(parts) == 1 else f"({' OR '.join(parts)})"
