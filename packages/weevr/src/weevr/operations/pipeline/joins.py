"""Pipeline join and union step handlers."""

import logging
from fnmatch import fnmatch
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import col, expr

from weevr.delta import quote_identifier
from weevr.errors.exceptions import ExecutionError
from weevr.model.pipeline import JoinParams, UnionParams
from weevr.operations.mixed_types import alike, one_type, types_of

logger = logging.getLogger(__name__)


def apply_join(
    df: DataFrame,
    params: JoinParams,
    sources: dict[str, DataFrame],
) -> DataFrame:
    """Join the working DataFrame with another source.

    Args:
        df: Left-side DataFrame (the current working frame).
        params: Join parameters — source alias, join type, key pairs, null-safe flag.
        sources: All loaded source DataFrames, keyed by alias.

    Returns:
        Joined DataFrame.

    Raises:
        ExecutionError: If the join source alias is not found in ``sources``,
            or if column control validation fails.
    """
    if params.source not in sources:
        raise ExecutionError(
            f"Join source '{params.source}' not found in loaded sources. "
            f"Available: {sorted(sources)}"
        )
    right_df = sources[params.source]

    if params.filter:
        right_df = right_df.where(expr(params.filter))
    if params.alias:
        right_df = right_df.alias(params.alias)

    # Capture left-side columns before join so source columns can be identified afterward.
    left_cols: set[str] = set(df.columns)
    left_col_count = len(df.columns)

    if params.type == "cross":
        result = df.crossJoin(right_df)
    else:
        condition = _build_join_condition(df, right_df, params)
        result = df.join(right_df, on=condition, how=params.type)

        # Column-expression joins keep both sides of matching key columns,
        # causing ambiguous references downstream. Drop the right-side
        # duplicates when the left and right key names are the same.
        same_name_keys = {pair.right for pair in params.on if pair.left == pair.right}
        if same_name_keys:
            if params.alias:
                # When alias is set, Spark's internal column IDs change so
                # right_df[col] no longer targets the right-side column
                # reliably. Rename all columns to unique temp names, drop
                # the duplicates by temp name, then rename back.
                drop_indices: set[int] = set()
                seen: dict[str, int] = {}
                for i, col_name in enumerate(result.columns):
                    if col_name in same_name_keys:
                        if col_name in seen:
                            drop_indices.add(i)
                        else:
                            seen[col_name] = i
                if drop_indices:
                    orig_cols = result.columns
                    temp_names = [f"__dedup_{i}__" for i in range(len(orig_cols))]
                    result = result.toDF(*temp_names)
                    result = result.drop(*[temp_names[idx] for idx in drop_indices])
                    final_names = [c for i, c in enumerate(orig_cols) if i not in drop_indices]
                    result = result.toDF(*final_names)
            else:
                # Without alias, DataFrame-qualified drop works correctly.
                for pair in params.on:
                    if pair.left == pair.right:
                        result = result.drop(right_df[pair.right])

    result = _apply_column_control(result, params, left_cols, left_col_count)
    return result


def _apply_column_control(
    result: DataFrame,
    params: JoinParams,
    left_cols: set[str],
    left_col_count: int = 0,
) -> DataFrame:
    """Apply include/exclude/prefix/rename column control to joined source columns.

    Processing order (per DEC-017): dup-key-drop → include → exclude → prefix → rename.
    """
    no_control = (
        params.include is None
        and params.exclude is None
        and params.prefix is None
        and params.rename is None
    )
    if no_control:
        return result

    # Identify source (right-side) columns. Use the left-side column count
    # as a positional boundary so that same-name columns surviving after
    # dup-key-drop are correctly classified as right-side (source) columns.
    if left_col_count > 0:
        source_cols = list(result.columns[left_col_count:])
    else:
        source_cols = [c for c in result.columns if c not in left_cols]

    # --- include ---
    if params.include is not None:
        if len(params.include) == 0:
            logger.warning(
                "join column control: include is an empty list — all source columns will be dropped"
            )
            surviving = []
        else:
            surviving = [c for c in source_cols if any(fnmatch(c, pat) for pat in params.include)]
        to_drop = [c for c in source_cols if c not in surviving]
        if to_drop:
            result = result.drop(*to_drop)
        source_cols = surviving
    else:
        surviving = list(source_cols)

    # --- exclude ---
    if params.exclude:
        excluded = [c for c in source_cols if any(fnmatch(c, pat) for pat in params.exclude)]
        if excluded:
            result = result.drop(*excluded)
        source_cols = [c for c in source_cols if c not in excluded]

    # --- prefix ---
    if params.prefix:
        rename_map: dict[str, str] = {c: f"{params.prefix}{c}" for c in source_cols}
        result = result.withColumnsRenamed(rename_map)
        source_cols = [rename_map[c] for c in source_cols]

    # --- rename ---
    if params.rename:
        surviving_set = set(source_cols)
        for old_name in params.rename:
            if old_name not in surviving_set:
                raise ExecutionError(
                    f"Join rename: column '{old_name}' not found in surviving source columns. "
                    f"Surviving: {sorted(surviving_set)}"
                )
        for new_name in params.rename.values():
            if new_name in left_cols:
                raise ExecutionError(
                    f"Join rename: target name '{new_name}' collides with a left-side column."
                )
        result = result.withColumnsRenamed(dict(params.rename))

    return result


def apply_union(
    df: DataFrame,
    params: UnionParams,
    sources: dict[str, DataFrame],
) -> DataFrame:
    """Union the working DataFrame with one or more other sources.

    Args:
        df: Initial DataFrame.
        params: Union parameters — list of source aliases, mode, allow_missing flag.
        sources: All loaded source DataFrames, keyed by alias.

    Returns:
        DataFrame with all rows from ``df`` and every listed source unioned together.

    Raises:
        ExecutionError: If any source alias is not found in ``sources``.
    """
    result = df
    for alias in params.sources:
        if alias not in sources:
            raise ExecutionError(
                f"Union source '{alias}' not found in loaded sources. Available: {sorted(sources)}"
            )
        result, other = _with_one_type(result, sources[alias], by_name=params.mode == "by_name")
        if params.mode == "by_name":
            result = result.unionByName(other, allowMissingColumns=params.allow_missing)
        else:
            result = result.union(other)
    return result


def _with_one_type(
    df: DataFrame, other: DataFrame, *, by_name: bool
) -> tuple[DataFrame, DataFrame]:
    """Both sides of a union, with the columns they share converted to one type."""
    if by_name:
        theirs = {name.lower(): name for name in other.columns}
        shared = [(name, theirs[name.lower()]) for name in df.columns if name.lower() in theirs]
    else:
        shared = list(zip(df.columns, other.columns, strict=False))
    if len(set(df.columns)) < len(df.columns) or len(set(other.columns)) < len(other.columns):
        return df, other
    mine_changed: dict[str, Column] = {}
    theirs_changed: dict[str, Column] = {}
    for mine, their in shared:
        kinds = df.schema[mine].dataType, other.schema[their].dataType
        if kinds[0] == kinds[1]:
            continue
        columns = col(quote_identifier(mine)), col(quote_identifier(their))
        converted = one_type(list(zip(columns, kinds, strict=True)))
        if converted[0] is not columns[0]:
            mine_changed[mine] = converted[0]
        if converted[1] is not columns[1]:
            theirs_changed[their] = converted[1]
    if mine_changed:
        df = df.withColumns(mine_changed)
    if theirs_changed:
        other = other.withColumns(theirs_changed)
    return df, other


def _build_join_condition(df: DataFrame, right_df: DataFrame, params: JoinParams):  # type: ignore[return]
    """Build a compound join condition from key pairs.

    Uses ``eqNullSafe`` when ``params.null_safe`` is True (the default), which
    treats NULL == NULL as True. Falls back to standard equality otherwise.
    """
    conditions = []
    for pair in params.on:
        left_col, right_col = df[pair.left], right_df[pair.right]
        (left_type,), (right_type,) = types_of(df, left_col), types_of(right_df, right_col)
        ours, theirs = alike(left_col, left_type, right_col, right_type)
        if params.null_safe:
            conditions.append(ours.eqNullSafe(theirs))
            if ours is not left_col or theirs is not right_col:
                # Text that didn't convert became null; it isn't the other side's null.
                conditions.append(left_col.isNull() == right_col.isNull())
        else:
            conditions.append(ours == theirs)
    return reduce(lambda a, b: a & b, conditions)
