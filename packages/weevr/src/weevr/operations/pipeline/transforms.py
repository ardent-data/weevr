"""Pipeline transform step handlers — filter, derive, select, drop, rename, cast."""

import logging
from collections.abc import Mapping

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from weevr.errors.exceptions import ConfigError
from weevr.model.pipeline import (
    CastParams,
    DeriveParams,
    DropParams,
    FilterParams,
    RenameParams,
    SelectParams,
)
from weevr.operations.pipeline._observations import ObservationRegistry, count_failed
from weevr.operations.safe_cast import CastChecks, lost_in_cast

_log = logging.getLogger(__name__)


def apply_filter(df: DataFrame, params: FilterParams) -> DataFrame:
    """Filter rows using a Spark SQL expression.

    Args:
        df: Input DataFrame.
        params: Filter parameters containing a Spark SQL predicate expression.

    Returns:
        DataFrame with only rows satisfying the filter expression.
    """
    return df.filter(F.expr(params.expr))


def apply_derive(df: DataFrame, params: DeriveParams) -> DataFrame:
    """Add or replace columns using Spark SQL expressions.

    Args:
        df: Input DataFrame.
        params: Derive parameters mapping output column names to SQL expressions.

    Returns:
        DataFrame with new or replaced columns appended.
    """
    return df.withColumns({name: F.expr(expr) for name, expr in params.columns.items()})


def apply_select(df: DataFrame, params: SelectParams) -> DataFrame:
    """Select a subset of columns, discarding the rest.

    Args:
        df: Input DataFrame.
        params: Select parameters containing the ordered list of columns to keep.

    Returns:
        DataFrame with only the specified columns in the given order.
    """
    return df.select(params.columns)


def apply_drop(df: DataFrame, params: DropParams) -> DataFrame:
    """Drop one or more columns from the DataFrame.

    Args:
        df: Input DataFrame.
        params: Drop parameters containing the list of column names to remove.

    Returns:
        DataFrame with the specified columns removed.
    """
    return df.drop(*params.columns)


def apply_rename(
    df: DataFrame,
    params: RenameParams,
    *,
    column_set_mapping: dict[str, str] | None = None,
    on_unmapped: str = "keep",
    on_extra: str = "ignore",
) -> DataFrame:
    """Rename columns using a mapping of old name -> new name.

    Accepts an optional resolved column set mapping that is merged with the static
    ``params.columns`` mapping. Static entries win when both define the same key.

    Args:
        df: Input DataFrame.
        params: Rename parameters mapping existing column names to new names.
        column_set_mapping: Optional resolved column set dict of old->new names.
            Merged with ``params.columns``; static entries take precedence.
        on_unmapped: Behaviour when a DataFrame column has no rename entry.
            ``"keep"`` (default) keeps the column unchanged; ``"abort"``
            raises :class:`~weevr.errors.exceptions.ConfigError`.
        on_extra: Behaviour when a mapping key references a column that does not
            exist in the DataFrame. ``"ignore"`` (default) silently skips the
            entry; ``"warn"`` logs a warning; ``"abort"`` raises
            :class:`~weevr.errors.exceptions.ConfigError`.

    Returns:
        DataFrame with columns renamed according to the merged mapping.

    Raises:
        ConfigError: If ``on_unmapped="abort"`` and unmapped columns exist, or if
            ``on_extra="abort"`` and extra mapping keys exist.
    """
    merged: dict[str, str] = {**(column_set_mapping or {}), **params.columns}

    if column_set_mapping is not None:
        df_cols = set(df.columns)
        mapping_keys = set(merged.keys())
        loaded = len(merged)
        applied = len(mapping_keys & df_cols)
        unmapped = len(df_cols - mapping_keys)
        extra = len(mapping_keys - df_cols)
        _log.debug(
            "Column set rename: %d loaded, %d applied, %d unmapped, %d extra",
            loaded,
            applied,
            unmapped,
            extra,
        )
        for old_name, new_name in merged.items():
            _log.debug("  rename: '%s' -> '%s'", old_name, new_name)

    if merged:
        df_cols = set(df.columns)
        mapping_keys = set(merged.keys())

        extra = mapping_keys - df_cols
        if extra:
            extra_list = sorted(extra)
            if on_extra == "abort":
                raise ConfigError(
                    f"rename mapping references columns not in DataFrame: {extra_list}"
                )
            if on_extra == "warn":
                _log.warning("rename mapping references columns not in DataFrame: %s", extra_list)

        unmapped = df_cols - mapping_keys
        if unmapped and on_unmapped == "abort":
            raise ConfigError(f"rename step has unmapped columns: {sorted(unmapped)}")

        # Only apply entries for columns that exist in the DataFrame
        active_mapping = {old: new for old, new in merged.items() if old in df_cols}
        if active_mapping:
            return df.withColumnsRenamed(active_mapping)

    return df


def apply_cast(
    df: DataFrame,
    params: CastParams,
    checks: CastChecks | None = None,
    *,
    step: int = 0,
    scope: str | None = None,
) -> DataFrame:
    """Cast columns to new data types, alike with ANSI mode on or off.

    A value that can't be cast fails the query that reads it, or becomes null
    with ``on_error: set_null``.

    Args:
        df: Input DataFrame.
        params: Cast parameters mapping column names to Spark SQL type strings.
        checks: The thread's casts, to trace a Spark error to the one behind it.
        step: The step's index in its pipeline.
        scope: The ``with`` block the pipeline belongs to, if any.

    Returns:
        DataFrame with the specified columns cast to their new types.
    """
    checks = checks if checks is not None else CastChecks()
    return df.withColumns(
        {
            col: checks.checked(
                df, F.col(col), dtype, col, on_error=params.on_error, step=step, scope=scope
            )
            for col, dtype in params.columns.items()
        }
    )


def count_nulled(
    df: DataFrame, columns: Mapping[str, str], observations: ObservationRegistry
) -> DataFrame:
    """Count the values a cast step with ``on_error: set_null`` is about to null.

    See :func:`~weevr.operations.pipeline._observations.count_failed` for what becomes
    of the counts, one per column.

    Args:
        df: The frame the step reads.
        columns: The type each column is cast to.
        observations: The thread's step observations; the step has begun.

    Returns:
        ``df`` with the counting attached.
    """
    failed = {
        name: lost_in_cast(df, F.col(name), F.col(name).try_cast(to))
        for name, to in columns.items()
    }
    return count_failed(df, failed, observations, "cast")
