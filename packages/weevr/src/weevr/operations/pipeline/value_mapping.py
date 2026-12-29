"""Map step handler — discrete value mapping with null and unmapped control."""

from __future__ import annotations

from collections.abc import Iterable
from functools import reduce
from typing import Any

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql import types as T

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.model.pipeline import MapParams
from weevr.operations.mixed_types import alike, one_type, types_of
from weevr.operations.pipeline._observations import ObservationRegistry
from weevr.operations.pipeline._result import StepResult
from weevr.telemetry.tree import StepRecord


def apply_map(
    df: DataFrame,
    params: MapParams,
    *,
    observations: ObservationRegistry | None = None,
) -> StepResult:
    """Map discrete values in a column using a lookup dict.

    Null handling cascade: null_value (if set) → default (if set) → NULL
    passthrough. Unmapped values are kept, set to NULL, or kept
    and counted for :func:`unmapped_value_warnings`.

    Args:
        df: Input DataFrame.
        params: Map parameters.
        observations: When provided, ``on_unmapped: warn`` counts attach
            as an Observation instead of an eager count.

    Returns:
        StepResult with mapped column (and a flag column under
        ``on_unmapped: warn``).
    """
    source_col = params.column
    target_col = params.output_column or params.column
    col_ref = F.col(source_col)
    metadata: dict[str, Any] = {}

    # For case-insensitive matching, compare lowered values
    (kind,) = types_of(df, col_ref)
    compare_col: Column = col_ref
    if not params.case_sensitive:
        compare_col, kind = F.lower(col_ref.try_cast("string")), T.StringType()

    # CASE WHEN branches — NULL handled first, then each mapped key
    branches: list[tuple[Column, Column]] = []
    matches: list[Column] = []

    # Null handling cascade: null_value → default → passthrough (None)
    null_value = params.null_value if params.null_value is not None else params.default
    if null_value is not None:
        branches.append((col_ref.isNull(), F.lit(null_value)))

    for key, mapped_value in params.values.items():
        compare_key = F.lit(key if params.case_sensitive else key.lower())
        ours, theirs = alike(compare_col, kind, compare_key, T.StringType())
        matches.append(ours == theirs)
        branches.append((matches[-1], F.lit(mapped_value)))

    # Resolve otherwise clause based on default / on_unmapped
    if params.default is not None:
        otherwise: Column = F.lit(params.default)
    elif params.on_unmapped == "set_null":
        otherwise = F.lit(None)
    else:
        # keep or warn — retain original value
        otherwise = col_ref

    values = [value for _, value in branches] + [otherwise]
    values = one_type(list(zip(values, types_of(df, *values), strict=True)))
    otherwise = values.pop()
    expr: Column | None = None
    for (condition, _), value in zip(branches, values, strict=True):
        expr = F.when(condition, value) if expr is None else expr.when(condition, value)
    expr = otherwise if expr is None else expr.otherwise(otherwise)

    # warn: compute the unmapped flag against the original column
    # before the mapping overwrites it (when target_col == source_col).
    # Flag column is named per-target so multiple warning map steps
    # in the same pipeline don't clobber each other's flags.
    flag_col_name = f"__map_unmapped_{target_col}"
    if params.on_unmapped == "warn":
        is_mapped = F.coalesce(reduce(lambda a, b: a | b, matches, F.lit(False)), F.lit(False))

        flag_expr = F.when(col_ref.isNull(), F.lit(False)).otherwise(~is_mapped)
        df = df.withColumn(flag_col_name, flag_expr)

    result = df.withColumn(target_col, expr)

    if params.on_unmapped == "warn":
        if observations is not None:
            # Observed lazily: the terminal action computes the count as a
            # byproduct; nothing rides StepResult.metadata.
            obs = observations.create(
                step="map",
                name=target_col,
                derive=lambda v: {"unmapped_count": int(v.get("unmapped") or 0)},
            )
            result = result.observe(
                obs,
                F.sum(F.when(F.col(flag_col_name), 1).otherwise(0)).alias("unmapped"),
            )
        else:
            unmapped_count = result.filter(F.col(flag_col_name)).count()
            metadata["unmapped_count"] = unmapped_count

    return StepResult(result, metadata)


def unmapped_value_warnings(steps: Iterable[StepRecord], node: str) -> list[Diagnostic]:
    """``E126`` for each ``on_unmapped: warn`` map step that met unmapped values.

    Reads the counts already harvested with the steps, so it starts no Spark
    job. A step whose count could not be read raises nothing here: the
    harvest reports that itself.

    Args:
        steps: A thread's steps with their harvested stats.
        node: The thread's node path.

    Returns:
        One warning per column with at least one unmapped value.
    """
    found: list[Diagnostic] = []
    for step in steps:
        if step.type != "map" or step.settings.get("on_unmapped") != "warn":
            continue
        for column, stats in step.extras.items():
            count = stats.get("unmapped_count") or 0
            if not count:
                continue
            values = "value was" if count == 1 else "values were"
            where = f"map step {step.index}" + (
                "" if step.scope == "main" else f" of '{step.scope}'"
            )
            found.append(
                diagnostic(
                    "E126",
                    f"{where}: {count} {values} not in the mapping for column '{column}'; "
                    f"kept as is",
                    node=node,
                    step_index=step.index,
                    step_type=step.type,
                )
            )
    return found
