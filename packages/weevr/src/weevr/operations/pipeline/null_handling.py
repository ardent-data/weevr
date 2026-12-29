"""Pipeline null-handling step handlers — fill_null, coalesce."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, StructField, TimestampType

from weevr.model.pipeline import CoalesceParams, FillNullParams
from weevr.operations.mixed_types import one_type, types_of
from weevr.operations.pipeline._batch_safety import references_any_column
from weevr.operations.pipeline._result import StepResult
from weevr.operations.pipeline.type_defaults import resolve_type_defaults
from weevr.operations.safe_cast import check_setting


def _fill_literal(field: StructField, value: Any) -> Column:
    """Build a Column expression for a fill value matching the field's type.

    ``df.fillna()`` rejects ``date``, ``datetime``, and ``Decimal``
    values, so the no-``where`` branch of :func:`apply_fill_null`
    falls back to per-column ``withColumn`` for those types; the
    ``where`` branch uses it for every value. This
    helper constructs the right Spark column expression per type:
    parsed ISO literal for Date/Timestamp, scale-matching cast for
    Decimal, plain ``F.lit`` for everything else.

    Temporal and Decimal values must match the target field type;
    mismatches raise ``TypeError`` rather than silently coercing —
    for example, a ``datetime`` override against a ``DateType``
    column would otherwise truncate the time component invisibly.
    ``datetime`` is checked before ``date`` because ``datetime`` is
    a ``date`` subclass.
    """
    dt = field.dataType
    if isinstance(value, datetime):
        if not isinstance(dt, TimestampType):
            raise TypeError(
                f"datetime fill value for field {field.name!r} of type "
                f"{type(dt).__name__} requires TimestampType"
            )
        return F.to_timestamp(F.lit(value.isoformat()))
    if isinstance(value, date):
        if not isinstance(dt, DateType):
            raise TypeError(
                f"date fill value for field {field.name!r} of type "
                f"{type(dt).__name__} requires DateType"
            )
        return F.to_date(F.lit(value.isoformat()))
    if isinstance(value, Decimal):
        if not isinstance(dt, DecimalType):
            raise TypeError(
                f"Decimal fill value for field {field.name!r} of type "
                f"{type(dt).__name__} requires DecimalType"
            )
        return F.lit(str(value)).try_cast(dt)
    return F.lit(value)


def apply_fill_null(df: DataFrame, params: FillNullParams) -> StepResult:
    """Fill null values with specified defaults per column.

    Supports two composable modes:

    1. **Explicit columns** — ``params.columns`` maps column names to
       fill values, applied via ``df.fillna()``.
    2. **Type defaults** — ``params.mode == "type_defaults"`` resolves
       fill values from the DataFrame schema using a semantic code.
       Optional ``where`` predicate applies fills conditionally.

    When both are present, type defaults apply first, then explicit
    columns override on top.

    Args:
        df: Input DataFrame.
        params: Fill-null parameters.

    Returns:
        StepResult with nulls replaced and metadata listing filled
        columns when using type_defaults mode.

    Raises:
        ExecutionError: With ``E138`` when a fill value from the config can't
            be cast to its column's type.
    """
    result = df
    metadata: dict[str, Any] = {}

    # Phase 1: type_defaults mode
    if params.mode == "type_defaults":
        fill_dict: dict[str, Any] = resolve_type_defaults(
            result,
            params.code,  # type: ignore[arg-type]  # validated non-None by model
            include=params.include,
            exclude=params.exclude,
            overrides=params.overrides,
        )
        # Explicit columns take priority — exclude them from type defaults so
        # they are not pre-filled before phase 2 runs.
        if params.columns:
            for col_name in params.columns:
                fill_dict.pop(col_name, None)
        types = {f.name: f.dataType for f in result.schema.fields}
        for col_name, fill_value in (params.overrides or {}).items():
            if col_name in fill_dict and col_name in types:
                check_setting(result, fill_value, types[col_name], col_name, "The fill value")
        if fill_dict:
            if params.where is not None:
                # Conditional fill. The shared user `where` may itself name a
                # filled column — batching would then read pre-batch values
                # where the sequential loop read already-filled ones, so any
                # possible reference falls back to today's per-column loop.
                condition = F.expr(params.where)
                # Fill values are cast to the column type, as df.fillna() does on
                # the no-where path — a bare literal would widen the column
                where_fields = {f.name: f for f in result.schema.fields}
                fill_exprs = {
                    col_name: F.when(
                        condition & F.col(col_name).isNull(),
                        _fill_literal(where_fields[col_name], fill_value).try_cast(
                            where_fields[col_name].dataType
                        ),
                    ).otherwise(F.col(col_name))
                    for col_name, fill_value in fill_dict.items()
                }
                if references_any_column(params.where, fill_dict.keys()):
                    for col_name, fill_expr in fill_exprs.items():
                        result = result.withColumn(col_name, fill_expr)
                else:
                    result = result.withColumns(fill_exprs)
            else:
                # df.fillna() only accepts str/int/float/bool.
                schema_by_name = {f.name: f for f in result.schema.fields}
                simple: dict[str, Any] = {}
                column_wise: dict[str, Any] = {}
                for col_name, fill_value in fill_dict.items():
                    if isinstance(fill_value, (date, datetime, Decimal)):
                        column_wise[col_name] = fill_value
                    else:
                        simple[col_name] = fill_value
                if simple:
                    result = result.fillna(simple)
                if column_wise:
                    # Each expression references only its own column —
                    # batching is semantics-identical by construction
                    result = result.withColumns(
                        {
                            col_name: F.when(
                                F.col(col_name).isNull(),
                                _fill_literal(schema_by_name[col_name], fill_value),
                            ).otherwise(F.col(col_name))
                            for col_name, fill_value in column_wise.items()
                        }
                    )
            metadata["columns_filled"] = list(fill_dict.keys())

    # Phase 2: explicit columns (applied on top of type_defaults)
    if params.columns is not None and params.columns:
        kinds = {f.name.lower(): f.dataType for f in result.schema.fields}
        for col_name, fill_value in params.columns.items():
            if col_name.lower() in kinds:
                kind = kinds[col_name.lower()]
                check_setting(result, fill_value, kind, col_name, "The fill value")
        result = result.fillna(params.columns)

    return StepResult(result, metadata)


def apply_coalesce(df: DataFrame, params: CoalesceParams) -> StepResult:
    """Coalesce multiple source columns into output columns.

    For each output column, selects the first non-null value from the
    ordered list of source columns.

    Args:
        df: Input DataFrame.
        params: Coalesce parameters — output column to source columns map.

    Returns:
        StepResult with coalesced output columns.
    """
    result = df
    for output_col, source_cols in params.columns.items():
        sources = [F.col(c) for c in source_cols]
        kinds = types_of(result, *sources)
        values = one_type(list(zip(sources, kinds, strict=True)))
        result = result.withColumn(output_col, F.coalesce(*values))
    return StepResult(result)
