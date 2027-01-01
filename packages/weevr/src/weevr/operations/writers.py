"""Target mapping and Delta write operations."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StructField, StructType
from pyspark.sql.window import Window, WindowSpec

from weevr.config.paths import resolve_fuse_path
from weevr.delta import (
    delta_table_exists,
    is_table_alias,
    quote_identifier,
    read_delta,
    resolve_delta_table,
)
from weevr.errors.exceptions import ExecutionError
from weevr.model.load import CdcConfig, LoadConfig
from weevr.model.seed import SeedConfig
from weevr.model.target import Target
from weevr.model.write import WriteConfig
from weevr.operations.batch_keys import (
    require_merge_keys,
    require_non_null_keys,
    require_unique_keys,
)
from weevr.operations.merge_update import NO_ROLES, ColumnRoles, EngineValue, matched_updates
from weevr.operations.readers import typed_watermark_col
from weevr.operations.safe_cast import CastChecks, check_setting
from weevr.operations.seeding import execute_seeds
from weevr.operations.table_storage import TableLayout, create_table
from weevr.operations.target_handle import CommitStamp, TargetHandle
from weevr.operations.write_scope import (
    OwnedRows,
    delta_checks_rows,
    is_outside_error,
    owned_rows_of,
    require_rows_inside,
    rows_outside,
)

logger = logging.getLogger(__name__)


def apply_target_mapping(
    df: DataFrame,
    target: Target,
    spark: SparkSession,
    handle: TargetHandle | None = None,
    narrow: bool = True,
    location: str | None = None,
    casts: CastChecks | None = None,
) -> DataFrame:
    """Apply target column mapping to shape the DataFrame for writing.

    Column-level transformations (expr, type, default, drop) are applied first.
    Then the column set is narrowed according to the mapping mode:

    - **auto**: if the target table already exists, keep only columns present in
      its schema. If it does not yet exist, all columns pass through.
    - **explicit**: keep only columns explicitly declared in ``target.columns``
      (drop columns excluded).

    Args:
        df: Input DataFrame.
        target: Target configuration including mapping mode and column specs.
        spark: Active SparkSession (used to probe existing target schema).

        handle: Pre-resolved target handle; when absent the function
            self-resolves existence (operations stay independently usable).
        narrow: When False, auto mode skips narrowing to the existing table's
            columns, so a caller can inspect the extra columns first and
            narrow later with :func:`narrow_to_target`.
        location: The target's resolved location (an ``abfss://`` path for a
            connection-form target); when absent, its alias or path.
        casts: The thread's casts, to trace a Spark error to the one behind it.

    Returns:
        DataFrame shaped for writing to the target.
    """
    casts = casts if casts is not None else CastChecks()
    result = df
    cols_to_drop: set[str] = set()

    # Apply column-level transformations and collect drop markers.
    if target.columns:
        for col_name, mapping in target.columns.items():
            if mapping.discard:
                cols_to_drop.add(col_name)
                continue

            # Build a single column expression that chains expr → type → default.
            col_expr = F.expr(mapping.expr) if mapping.expr is not None else F.col(col_name)
            col_expr = casts.mapped(result, col_expr, mapping, col_name)

            result = result.withColumn(col_name, col_expr)

    # Narrow column set according to mapping mode.
    if target.mapping_mode == "auto":
        if location is None:
            location = target.alias or (
                resolve_fuse_path(target.path, spark) if target.path else None
            )
        existing_cols = existing_target_columns(spark, location, handle) if narrow else None
        if existing_cols is not None:
            keep = [c for c in _in_table_order(result, existing_cols) if c not in cols_to_drop]
            return result.select(keep)
        # New target (or narrowing deferred) — pass all columns through,
        # honoring drop markers.
        if cols_to_drop:
            result = result.drop(*cols_to_drop)
        return result

    # explicit mode — keep only declared non-dropped columns.
    if target.columns:
        keep = [c for c in target.columns if c not in cols_to_drop]
        return result.select(keep)

    # explicit with no columns declared — nothing to select, return as-is.
    return result


def narrow_to_target(
    df: DataFrame,
    target: Target,
    existing_columns: list[str] | None,
    keep: list[str] | None = None,
) -> DataFrame:
    """Apply auto mapping's narrowing to the existing table's columns.

    The deferred half of :func:`apply_target_mapping` with ``narrow=False``:
    keeps the existing table's columns in table order, then the ``keep``
    columns in their current order. A no-op for explicit mapping or a target
    that doesn't exist yet.

    Args:
        df: DataFrame to narrow.
        target: Target configuration including mapping mode.
        existing_columns: The existing table's columns (see
            :func:`existing_target_columns`), or None when it doesn't exist.
        keep: Extra columns to keep even though the table lacks them (for
            example engine columns added after mapping).

    Returns:
        The narrowed DataFrame.
    """
    if target.mapping_mode != "auto" or existing_columns is None:
        return df
    keep_set = set(keep or ())
    kept = _in_table_order(df, existing_columns)
    kept += [c for c in df.columns if c in keep_set and c not in kept]
    return df.select(kept)


def _in_table_order(df: DataFrame, table_columns: list[str]) -> list[str]:
    """The frame's columns the table has, in table order, matched whatever their case."""
    own = {name.lower(): name for name in df.columns}
    return [own[name.lower()] for name in table_columns if name.lower() in own]


def existing_target_schema(
    spark: SparkSession,
    target_path: str | None,
    handle: TargetHandle | None = None,
) -> StructType | None:
    """Return an existing target table's schema, or None when it doesn't exist.

    Handles both table aliases and paths, and probes existence first, so a
    missing table is a quiet None rather than a failed read.

    Args:
        spark: Active SparkSession.
        target_path: Table alias or path of the target.
        handle: Pre-resolved target handle for ``target_path``, if any.

    Returns:
        The table's schema, or None.
    """
    if not target_path:
        return None
    target_present = (
        handle.exists()
        if handle is not None and target_path == handle.path
        else delta_table_exists(spark, target_path)
    )
    return read_delta(spark, target_path).schema if target_present else None


def existing_target_columns(
    spark: SparkSession, target_path: str | None, handle: TargetHandle | None = None
) -> list[str] | None:
    """Return the existing target table's columns, or None if it doesn't exist.

    Args:
        spark: Active SparkSession.
        target_path: Table alias or path of the target.
        handle: Pre-resolved target handle for ``target_path``, if any.

    Returns:
        Column names in table order, or None.
    """
    schema = existing_target_schema(spark, target_path, handle)
    return None if schema is None else schema.names


@dataclass
class MergeCounts:
    """What a write did to the rows, filled in by :func:`write_target`.

    An overwrite with a scope fills in ``removed`` alone.

    Attributes:
        written: Rows inserted, updated and deleted; ``None`` when unknown.
        unchanged: Matched rows left as they were; ``None`` when unknown, which
            includes a merge that made no commit.
        removed: Rows the source no longer has that were deleted or flagged, or the
            rows an overwrite's scope held before; ``None`` when unknown.
        skipped: Whether nothing was written, the table's schema included.
    """

    written: int | None = None
    unchanged: int | None = None
    removed: int | None = None
    skipped: bool = False


def _merge_metrics(handle: TargetHandle, pre_version: int | None) -> dict[str, str] | None:
    """The metrics of the merge that followed ``pre_version``.

    Delta may write no commit for a merge that changes nothing. Merge commits
    carry no stamp, so when ours made none and another writer's merge lands before
    this check, that one's metrics are returned.

    Returns:
        The commit's metrics; empty when the merge made no commit, and ``None``
        when its commit can't be told from another writer's.
    """
    # The version comes first: looking for a commit that isn't there logs a warning.
    if pre_version is not None and handle.still_at(pre_version):
        return {}
    return handle.commit_metrics_after(pre_version)


def _count_merge(metrics: dict[str, str] | None, write_config: WriteConfig) -> MergeCounts:
    """Count a plain merge's rows from its commit (:func:`_merge_metrics`)."""
    if metrics == {}:
        return MergeCounts(written=0, removed=0)
    if metrics is None or "numTargetRowsUpdated" not in metrics:
        return MergeCounts()
    counted = {name: int(n) for name, n in metrics.items() if n.isdigit()}
    inserted = counted.get("numTargetRowsInserted", 0)
    updated, deleted = counted["numTargetRowsUpdated"], counted.get("numTargetRowsDeleted", 0)
    unchanged = None
    source, matched = counted.get("numSourceRows"), counted.get("numTargetRowsMatchedUpdated")
    if (
        source is not None
        and matched is not None
        and (write_config.on_match, write_config.on_no_match_target) == ("update", "insert")
    ):
        # Every source row was inserted, updated its row, or left it as it was.
        unchanged = max(source - inserted - matched, 0)
    flagged = counted.get("numTargetRowsNotMatchedBySourceUpdated")
    removed = None if flagged is None else deleted + flagged
    return MergeCounts(inserted + updated + deleted, unchanged, removed)


def write_target(
    spark: SparkSession,
    df: DataFrame,
    target: Target,
    write_config: WriteConfig | None,
    target_path: str,
    handle: TargetHandle | None = None,
    stamp: CommitStamp | None = None,
    keys_checked: bool = False,
    layout: TableLayout | None = None,
    roles: ColumnRoles = NO_ROLES,
    counts: MergeCounts | None = None,
    owned: OwnedRows | None = None,
) -> int | None:
    """Write a DataFrame to a Delta table.

    If *target_path* is a table alias (e.g. ``staging.stg_customers``), the
    write uses ``saveAsTable`` so the metastore manages the table location.
    Otherwise, ``save`` writes directly to the file path.

    Args:
        spark: Active SparkSession.
        df: DataFrame to write.
        target: Target configuration (partition_by).
        write_config: Write mode and merge parameters. Defaults to overwrite when None.
        target_path: Table alias or physical path for the Delta table.

        handle: Pre-resolved target handle; when absent the function
            self-resolves existence (operations stay independently usable).
        stamp: Lineage stamp for single-pass commits; enables exact
            own-commit attribution. True MERGE commits are not stamped
            (per-write userMetadata is not honored there).
        keys_checked: The caller already ran the merge key checks on ``df``.
        layout: What a new table is created with; ``target``'s own by default.
        roles: The columns of ``df`` a merge treats by what they are, such as
            its audit columns.
        counts: Filled in with what a merge or a scoped overwrite did, when given.
        owned: The rows that ``write_config.scope`` names, when the caller already
            worked them out; worked out here otherwise, which for a ``columns`` scope
            reads ``df`` once more, so persist it first.

    Returns:
        Number of rows written (for a merge, the rows it inserted, updated
        and deleted), or ``None`` when a successful write's count could not
        be attributed to the engine's own commit — unknown, never a false 0.

    Raises:
        ExecutionError: If a merge batch has a null or repeated match key, or the
            batch or the table doesn't fit ``write_config.scope`` (nothing is
            written), or the write operation fails.
    """
    mode = write_config.mode if write_config else "overwrite"
    # New columns are added to the table by this write only
    evolve = target.drift.columns == "add"
    partition_cols = target.partition_by or []
    use_table_api = is_table_alias(target_path)
    if handle is None:
        handle = TargetHandle(spark, target_path)
    target_exists = handle.exists()
    scope = write_config.scope if write_config else None
    keeps_rows = mode in ("append", "merge") or scope is not None
    if not target_exists and keeps_rows and handle.exists_uncertain():
        # A failed probe is not a confirmed absence — the first-write
        # branch would overwrite a target that may exist. An overwrite without
        # a scope is exempt: it replaces the whole table by contract.
        raise ExecutionError(
            f"Cannot {mode} to '{target_path}': the existence probe failed, so "
            f"the target may already exist and the first-write path would "
            f"overwrite it; resolve the probe failure and re-run"
        )

    if mode == "merge" and write_config and write_config.match_keys and not keys_checked:
        # Before the batch is written, so a failing batch writes none of its rows.
        require_merge_keys(df, write_config.match_keys, "match key")

    if roles.stored_hash is not None:
        df = roles.stored_hash.on(df)

    if scope is not None:
        if owned is None:
            owned = owned_rows_of(spark, df, scope, handle)
        if not target_exists or mode == "merge" or not delta_checks_rows(spark):
            owned = require_rows_inside(df, owned)
        if owned.none and target_exists and mode == "overwrite":
            if counts is not None:
                counts.removed, counts.skipped = 0, True
            return 0

    try:
        # Every mode counts from its own commit's metrics.
        pre_version = handle.current_version() if target_exists else None
        merged: MergeCounts | None = None

        if (
            not target_exists
            and mode == "merge"
            and write_config
            and write_config.soft_delete_column
        ):
            # Add the soft-delete column so the new table's schema has it from the start.
            df = df.withColumn(
                write_config.soft_delete_column,
                F.lit(write_config.soft_delete_active_value).cast("boolean"),
            )

        first_metrics: dict[str, str] | None = None
        if not target_exists:
            # First write, whatever the mode.
            first_metrics = create_table(
                spark,
                df,
                target_path,
                layout or TableLayout.of(target),
                stamp=stamp,
                replace=True,
                add_columns=evolve,
                metrics_from=handle,
            )

        elif mode == "overwrite":
            writer = df.write.format("delta").mode("overwrite")
            if owned is not None:
                writer = writer.option("replaceWhere", owned.condition)
            elif handle.is_clustered():
                # A plain overwrite drops the clustering; replacing every row keeps it.
                writer = writer.option("replaceWhere", "true")
            if evolve:
                writer = writer.option("mergeSchema", "true")
            if stamp is not None:
                writer = writer.option("userMetadata", stamp.to_json())
            if partition_cols:
                writer = writer.partitionBy(*partition_cols)
            if use_table_api:
                writer.saveAsTable(target_path)
            else:
                writer.save(target_path)

        elif mode == "append":
            writer = df.write.format("delta").mode("append")
            if evolve:
                writer = writer.option("mergeSchema", "true")
            if stamp is not None:
                writer = writer.option("userMetadata", stamp.to_json())
            if partition_cols:
                writer = writer.partitionBy(*partition_cols)
            if use_table_api:
                writer.saveAsTable(target_path)
            else:
                writer.save(target_path)

        elif mode == "merge":
            if write_config is None:
                raise ExecutionError("merge mode requires a write_config with match_keys")
            if write_config.match_keys is None:
                raise ExecutionError("merge mode requires 'match_keys' to be set")
            _execute_merge(
                spark,
                df,
                write_config,
                target_path,
                evolve=evolve,
                roles=roles,
                owned=owned,
            )
            merged = _count_merge(_merge_metrics(handle, pre_version), write_config)

        row_count: int | None = None
        if merged is not None:
            row_count = merged.written
            if counts is not None:
                counts.written, counts.unchanged = merged.written, merged.unchanged
                counts.removed = merged.removed
        else:
            # Single-pass write: the commit's own numOutputRows — found by
            # its stamp when one was written, version-guarded otherwise.
            metrics = (
                handle.commit_metrics_after(pre_version, stamp=stamp)
                if target_exists
                else first_metrics
            )
            if metrics is not None and "numOutputRows" in metrics:
                # Rows outside a scope that were copied to new files weren't written.
                copied = int(metrics.get("numCopiedRows", 0)) if owned is not None else 0
                row_count = int(metrics["numOutputRows"]) - copied
                if counts is not None and owned is not None and "numDeletedRows" in metrics:
                    counts.removed = int(metrics["numDeletedRows"])
            elif metrics is not None and owned is not None:
                # An empty batch only removes rows, and its commit counts no output.
                row_count = 0
        if row_count is None:
            logger.warning(
                "Rows-written count unavailable for '%s'; reporting unknown", target_path
            )
        handle.mark_exists()
        return row_count

    except ExecutionError:
        raise
    except Exception as exc:
        if owned is not None and owned.scope.where is not None and is_outside_error(exc):
            raise rows_outside(cause=exc) from exc
        raise ExecutionError(
            f"Failed to write to '{target_path}' (mode={mode})",
            cause=exc,
        ) from exc


def _execute_merge(
    spark: SparkSession,
    df: DataFrame,
    write_config: WriteConfig,
    target_path: str,
    evolve: bool = False,
    roles: ColumnRoles = NO_ROLES,
    owned: OwnedRows | None = None,
) -> None:
    """Execute a Delta merge operation against an existing table.

    With ``evolve``, new source columns are added to the table. ``update_when``
    decides which matched rows are updated (:func:`matched_updates`). Rows with no
    source match are deleted or flagged only among ``owned``, when given.
    """
    if write_config.match_keys is None:
        raise ExecutionError("merge mode requires 'match_keys' to be set")
    merge_condition = " AND ".join(
        f"target.{quote_identifier(k)} = source.{quote_identifier(k)}"
        for k in write_config.match_keys
    )
    delta_table = resolve_delta_table(spark, target_path)

    # Add soft-delete column to source so the update and insertAll can resolve it.
    # Matched rows and new inserts receive soft_delete_active_value (null when not set).
    # Unmatched target rows are handled by whenNotMatchedBySourceUpdate.
    if write_config.soft_delete_column and write_config.soft_delete_column not in df.columns:
        df = df.withColumn(
            write_config.soft_delete_column,
            F.lit(write_config.soft_delete_active_value).cast("boolean"),
        )

    merger = delta_table.alias("target").merge(df.alias("source"), merge_condition)
    if evolve:
        merger = merger.withSchemaEvolution()

    has_when_clause = False

    if write_config.on_match == "update":
        stored = delta_table.toDF().schema
        updates = matched_updates(df.schema, stored, write_config, roles=roles, evolve=evolve)
        for update in updates:
            merger = merger.whenMatchedUpdate(condition=update.condition, set=update.values)
            has_when_clause = True
    # on_match == "ignore": no whenMatched clause → matched rows unchanged

    if write_config.on_no_match_target == "insert":
        merger = merger.whenNotMatchedInsertAll()
        has_when_clause = True
    # on_no_match_target == "ignore": no insert clause → new source rows discarded

    within = [] if owned is None else [owned.condition]
    if write_config.on_no_match_source == "soft_delete":
        if not write_config.soft_delete_column:
            raise ExecutionError(
                "on_no_match_source='soft_delete' requires 'soft_delete_column' on WriteConfig"
            )
        # A row that is already flagged is left as it is.
        flag = f"target.{quote_identifier(write_config.soft_delete_column)}"
        value = "true" if write_config.soft_delete_value else "false"
        merger = merger.whenNotMatchedBySourceUpdate(
            condition=" AND ".join([f"NOT ({flag} <=> {value})", *within]),
            set={
                quote_identifier(write_config.soft_delete_column): F.lit(
                    write_config.soft_delete_value
                )
            },
        )
        has_when_clause = True
    if write_config.on_no_match_source == "hard_delete":
        merger = merger.whenNotMatchedBySourceDelete(condition=owned and owned.condition)
        has_when_clause = True
    # on_no_match_source == "ignore": no delete clause → unmatched target rows kept

    # Delta requires at least one WHEN clause; if all are "ignore", nothing to do.
    if has_when_clause:
        merger.execute()


def resolve_cdc_columns(cdc_config: CdcConfig) -> dict[str, str | None]:
    """Resolve CDC column mapping, expanding presets if needed.

    Returns a dict with keys: ``operation_column``, ``insert_value``,
    ``update_value``, ``delete_value``.
    """
    if cdc_config.preset == "delta_cdf":
        return {
            "operation_column": "_change_type",
            "insert_value": "insert",
            "update_value": "update_postimage",
            "delete_value": "delete",
        }
    return {
        "operation_column": cdc_config.operation_column,
        "insert_value": cdc_config.insert_value,
        "update_value": cdc_config.update_value,
        "delete_value": cdc_config.delete_value,
    }


def _require_non_null_ordering(df: DataFrame, ordering: Column, column_name: str) -> None:
    """Raise when the CDC ordering column is NULL anywhere in the change window.

    A NULL (or, for formatted watermarks, unparseable) ordering value cannot
    be placed in the change sequence — ranking it silently as oldest or
    newest risks keeping a stale row, so the merge fails fast instead.
    """
    if df.filter(ordering.isNull()).limit(1).count() > 0:
        raise ExecutionError(
            f"CDC ordering column '{column_name}' contains NULL (or unparseable) "
            f"values in the change window; every change row must carry a valid "
            f"ordering value"
        )


CDC_REPLACE_COL = "__cdc_replace__"
"""Marks a reduced CDC row that replaces its key: one inserted after a delete."""

CDC_INSERTED_COL = "__cdc_inserted__"
"""Marks a reduced CDC row whose key was inserted in the window, after any delete."""

CDC_MARKS = (CDC_REPLACE_COL, CDC_INSERTED_COL)
"""The columns the engine adds to a reduced change window; none reaches the target."""


def _reduce_to_latest_per_key(
    df: DataFrame,
    match_keys: list[str],
    op_col: str,
    op_precedence: list[str],
    ordering_cols: list[Column],
    *,
    insert_value: str | None = None,
    delete_value: str | None = None,
) -> DataFrame:
    """Reduce a CDC change window to one row per key: the latest state.

    Rows are ranked per match-key group by the ordering columns (descending),
    with the operation type as the final tiebreaker — later entries in
    ``op_precedence`` outrank earlier ones (e.g. a delete outranks an update
    from the same commit).

    A delete followed by an insert is a replacement: the key ends with the
    insert's values. When a delete and an insert share the key's latest
    position (a Delta overwrite emits both at one commit version), the
    insert wins the tie. A kept insert, or an update that follows it, is a new
    row when a delete comes before the insert: it is marked in
    ``CDC_REPLACE_COL``, so the merge replaces a held row with it.
    ``CDC_INSERTED_COL`` marks it without a delete too, for a key that
    an earlier window deleted.

    Rows whose ordering and operation all tie are indistinguishable; an
    arbitrary representative is kept. Callers must reject NULL ordering
    values first (``_require_non_null_ordering``) — an unordered change row
    cannot be ranked safely.
    """
    precedence: Column = F.lit(0)
    for rank, value in enumerate(op_precedence, start=1):
        precedence = F.when(F.col(op_col) == value, F.lit(rank)).otherwise(precedence)

    by_key = Window.partitionBy(*match_keys)
    replaces: Column = F.lit(False)
    inserted: Column = F.lit(False)
    if insert_value is not None:
        is_insert = F.col(op_col) == insert_value
        is_delete = F.lit(False) if delete_value is None else F.col(op_col) == delete_value
        df = _with_delete_positions(df, by_key, ordering_cols, is_delete, is_insert)
        # An insert that shares the key's latest position with a delete
        # outranks every other operation there.
        precedence = F.when(
            is_insert & F.col("__cdc_top_del__"), F.lit(len(op_precedence) + 1)
        ).otherwise(precedence)
        inserted = ~is_delete & F.col("__cdc_new_row__")
        replaces = inserted & F.col("__cdc_any_del__")

    window = by_key.orderBy(*[c.desc() for c in ordering_cols], precedence.desc())
    return (
        df.withColumn("__cdc_rn__", F.row_number().over(window))
        .filter(F.col("__cdc_rn__") == 1)
        .withColumn(CDC_REPLACE_COL, F.coalesce(replaces, F.lit(False)))
        .withColumn(CDC_INSERTED_COL, F.coalesce(inserted, F.lit(False)))
        .drop("__cdc_rn__", "__cdc_top_del__", "__cdc_any_del__", "__cdc_new_row__")
    )


def _with_delete_positions(
    df: DataFrame,
    by_key: WindowSpec,
    ordering_cols: list[Column],
    is_delete: Column,
    is_insert: Column,
) -> DataFrame:
    """Add per-key flags for where a CDC window's deletes and inserts sit.

    ``__cdc_top_del__`` is true when a delete shares the key's latest
    position (the struct of ``ordering_cols``, compared in order);
    ``__cdc_any_del__`` is true when the key has any delete in the window;
    ``__cdc_new_row__`` when it has an insert that no later delete undoes.
    """
    position = F.struct(*ordering_cols)
    last_delete = F.max(F.when(is_delete, position)).over(by_key)
    last_insert = F.max(F.when(is_insert, position)).over(by_key)
    new_row = last_insert.isNotNull() & (last_delete.isNull() | (last_insert >= last_delete))
    top_delete = is_delete & (position == F.col("__cdc_top__"))
    return (
        df.withColumn("__cdc_top__", F.max(position).over(by_key))
        .withColumn("__cdc_top_del__", F.max(F.coalesce(top_delete, F.lit(False))).over(by_key))
        .withColumn("__cdc_any_del__", F.max(F.coalesce(is_delete, F.lit(False))).over(by_key))
        .withColumn("__cdc_new_row__", new_row)
        .drop("__cdc_top__")
    )


def _cdc_data_columns(df: DataFrame, op_col: str) -> list[str]:
    """The columns of a CDC frame that reach the target."""
    meta_cols = {"_change_type", "_commit_version", "_commit_timestamp", op_col, *CDC_MARKS}
    return [c for c in df.columns if c not in meta_cols]


def _cdc_merge_counts(
    metrics: dict[str, str] | None,
    soft_deleted: int,
    *,
    fallback: dict[str, int],
) -> dict[str, int]:
    """Target rows a CDC merge inserted, updated, and deleted.

    Read from the merge commit's metrics, so an update that inserts an
    absent key counts as an insert, and a matched insert or an unmatched
    delete counts as nothing. Delta folds soft deletes into the matched
    updates; ``soft_deleted`` (the delete rows that matched a target row)
    moves them back to deletes. It is counted before the merge, so a
    concurrent commit can push it above the matched updates; it is capped
    there, keeping every count non-negative. When the commit can't be
    attributed (``metrics`` is None), the change window's operation counts
    in ``fallback`` are returned instead.
    """
    if metrics is None or "numTargetRowsMatchedUpdated" not in metrics:
        return fallback
    matched_updated = int(metrics.get("numTargetRowsMatchedUpdated", 0))
    soft_deleted = min(soft_deleted, matched_updated)
    return {
        "inserts": int(metrics.get("numTargetRowsInserted", 0)),
        "updates": matched_updated - soft_deleted,
        "deletes": int(metrics.get("numTargetRowsDeleted", 0)) + soft_deleted,
    }


def _count_matched_deletes(
    df: DataFrame,
    target: DataFrame,
    match_keys: list[str],
    op_col: str,
    delete_val: str,
) -> int:
    """Count the window's delete rows whose key is in the target.

    A further pass over ``df``; callers run it only for soft deletes, which
    Delta's merge metrics report as matched updates. NULL keys match
    nothing, as in the merge condition.
    """
    return (
        df.filter(F.col(op_col) == delete_val)
        .select(*match_keys)
        .join(target.select(*match_keys), on=match_keys, how="left_semi")
        .count()
    )


def require_cdc_keys(
    df: DataFrame,
    write_config: WriteConfig,
    cdc_config: CdcConfig,
    load_config: LoadConfig | None,
) -> None:
    """Fail when a change window's match keys can't be merged.

    Every window needs non-null match keys. A window with no change ordering
    (an insert-only feed) isn't reduced to one row per key, so it must also
    hold each key once. Rows whose operation the mapping doesn't recognize are
    never applied and aren't checked.

    Args:
        df: Source DataFrame containing CDC rows with operation column.
        write_config: Write configuration, for the match keys.
        cdc_config: CDC configuration (preset or explicit mapping).
        load_config: Thread-level load configuration, for the watermark ordering.

    Raises:
        ExecutionError: ``E102`` for a null match key, ``E101`` for a repeated one.
    """
    keys = write_config.match_keys or []
    window = _recognized_changes(df, resolve_cdc_columns(cdc_config))
    require_non_null_keys(window, keys, "match key")
    if cdc_config.preset != "delta_cdf" and _typed_watermark(df, load_config) is None:
        require_unique_keys(window, keys, "match key")


def _recognized_changes(df: DataFrame, columns: dict[str, str | None]) -> DataFrame:
    """The rows whose operation the mapping names (not, e.g., CDF ``update_preimage``)."""
    op_col = columns["operation_column"]
    operations = [v for k, v in columns.items() if k != "operation_column" and v]
    if op_col is None or not operations:
        return df
    return df.filter(F.col(op_col).isin(operations))


def _typed_watermark(df: DataFrame, load_config: LoadConfig | None) -> tuple[str, Column] | None:
    """The watermark column's name and typed ordering, or None when changes can't be ordered."""
    if (
        load_config is None
        or load_config.watermark_column is None
        or load_config.watermark_type is None
    ):
        return None
    column = load_config.watermark_column
    kind, pattern = load_config.watermark_type, load_config.watermark_format
    ordering = typed_watermark_col(column, kind, pattern, df)
    return column, ordering


def check_cdc_operations(df: DataFrame, cdc_config: CdcConfig) -> None:
    """Stop when an operation value can't be one of the operation column's values.

    Raises:
        ExecutionError: With ``E138``.
    """
    columns = resolve_cdc_columns(cdc_config)
    name = columns.pop("operation_column")
    kind = next((f.dataType for f in df.schema if f.name.lower() == str(name).lower()), None)
    if kind is None:
        return  # reported where the column is read
    for value in columns.values():
        check_setting(df, value, kind, str(name), "The CDC operation value")


def seed_cdc_target(
    spark: SparkSession,
    df: DataFrame,
    seed_config: SeedConfig,
    target_path: str,
    write_config: WriteConfig,
    cdc_config: CdcConfig,
    handle: TargetHandle,
    layout: TableLayout | None = None,
    stamp: CommitStamp | None = None,
) -> bool:
    """Run a CDC target's seeds, shaping them like a first CDC write.

    Args:
        spark: Active SparkSession.
        df: Source DataFrame containing CDC rows with operation column.
        seed_config: The target's seed configuration.
        target_path: Path or alias of the Delta target.
        write_config: Write configuration, for the soft-delete column.
        cdc_config: CDC configuration (preset or explicit mapping).
        handle: Pre-resolved target handle.
        layout: What a new table is created with.
        stamp: Lineage stamp for the commit that creates it.

    Returns:
        Whether the seeds created the target, so this run's merge is its
        first CDC write.
    """
    op_col = resolve_cdc_columns(cdc_config)["operation_column"]
    data_cols = set(_cdc_data_columns(df, op_col or ""))
    fields = [field for field in df.schema.fields if field.name in data_cols]
    rows = seed_config.rows
    soft_delete_col = write_config.soft_delete_column
    if cdc_config.on_delete == "soft_delete" and soft_delete_col:
        fields.append(StructField(soft_delete_col, BooleanType()))
        active = write_config.soft_delete_active_value
        rows = [{soft_delete_col: active, **row} for row in rows]

    was_absent = not handle.exists()
    result = execute_seeds(
        spark,
        seed_config.model_copy(update={"rows": rows}),
        target_path,
        StructType(fields),
        handle=handle,
        layout=layout,
        stamp=stamp,
    )
    handle.refresh()
    return was_absent and result.triggered


def execute_cdc_merge(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
    write_config: WriteConfig,
    cdc_config: CdcConfig,
    *,
    load_config: LoadConfig | None = None,
    handle: TargetHandle | None = None,
    evolve: bool = False,
    seeded_first_write: bool = False,
    keys_checked: bool = False,
    settle: Callable[[DataFrame, Column | None], DataFrame] | None = None,
    layout: TableLayout | None = None,
    stamp: CommitStamp | None = None,
    roles: ColumnRoles = NO_ROLES,
) -> dict[str, int]:
    """Execute a CDC merge operation, routing rows by operation type.

    Rows are classified by the ``operation_column`` and merged against
    the target table using the ``match_keys`` from ``write_config``.

    Before counting and merging, the change window is reduced to the
    latest state per key: the CDF preset orders by ``_commit_version``;
    generic CDC orders by the watermark column carried on ``load_config``.
    A generic mapping without a watermark column (insert-only feeds) needs
    no change ordering and is not reduced: each row is an insert, and the
    window must hold each match key once.

    Every window must have non-null match keys. A window that breaks either
    rule fails before any of its rows are written. A key the target already holds
    is left unchanged by an insert, so replaying a window is a no-op.

    An insert or update whose key is not in the target inserts the row; a
    matched update or delete applies to the existing row. A delete followed
    by an insert for one key — in the same commit, as a Delta overwrite
    emits them, or later in the window — replaces the row with the insert's
    values. Any other matched insert, and an unmatched delete, change
    nothing. By default (``update_when``) a row is updated only when that
    changes it, so replaying a window updates none. ``update_rules`` apply to
    updates; an insert that replaces or restores a row brings a new one, also
    when an update follows it in the window.

    Args:
        spark: Active SparkSession.
        df: Source DataFrame containing CDC rows with operation column.
        target_path: Path to the Delta target table.
        write_config: Write configuration (must be merge mode with match_keys).
        cdc_config: CDC configuration (preset or explicit mapping).
        load_config: Thread-level load configuration; supplies the
            watermark ordering for generic CDC reduction.

        handle: Pre-resolved target handle; when absent the function
            self-resolves existence (operations stay independently usable).
        evolve: Add new source columns to the table
            (``drift.columns: add``).
        seeded_first_write: Seeds created the target this run, so insert
            every non-delete row, as a first write to a missing target does.
        keys_checked: The caller already ran :func:`require_cdc_keys` on ``df``.
        settle: Takes the window reduced to one row per key, and which of its
            rows are deletes, and returns the rows to apply with the target's
            types. It runs after the reduction so a rejected latest change
            leaves the key as it is, instead of an older one winning.
        layout: What a new table is created with.
        stamp: Lineage stamp for the commit that creates it; merges aren't stamped.
        roles: The columns of ``df`` the merge treats by what they are, such as
            its audit columns.

    Returns:
        Dict with counts: ``{"inserts": N, "updates": N, "deletes": N}`` —
        the target rows inserted, updated, and deleted (soft deletes count
        as deletes). When the merge commit can't be attributed, the reduced
        window's operation counts instead.

    Raises:
        ExecutionError: If the window has a null match key, an insert-only
            window repeats a match key, or the merge operation fails.
    """
    if not write_config.match_keys:
        raise ExecutionError("CDC merge requires 'match_keys' on write_config")

    cols = resolve_cdc_columns(cdc_config)
    op_col = cols["operation_column"]
    if op_col is None:
        raise ExecutionError("CDC config must resolve an operation_column")

    insert_val = cols["insert_value"]
    update_val = cols["update_value"]
    delete_val = cols["delete_value"]

    merge_condition = " AND ".join(
        f"target.{quote_identifier(k)} = source.{quote_identifier(k)}"
        for k in write_config.match_keys
    )

    data_cols = _cdc_data_columns(df, op_col)

    # The merge matches with plain ``=``: a null match key would insert a row
    # per update and count deletes that remove nothing. An unordered window isn't
    # reduced below, so a repeated key would be inserted once per row.
    if not keys_checked:
        require_cdc_keys(df, write_config, cdc_config, load_config)
    df = _recognized_changes(df, cols)

    # Reduce the window to the latest state per key — Delta MERGE rejects
    # multiple source rows matching one target row, and a key changing more
    # than once per window is the normal CDF/OLTP case. Operation precedence
    # (insert < update < delete) breaks same-position ties, except that a
    # delete followed by an insert — at the same position or an earlier
    # one — is a replacement: the key ends with the insert's values.
    op_precedence = [v for v in (insert_val, update_val, delete_val) if v]
    if cdc_config.preset == "delta_cdf":
        if "_commit_version" not in df.columns:
            raise ExecutionError(
                "Delta CDF merge requires the '_commit_version' column to order "
                "same-key changes; do not drop CDF metadata columns in pipeline steps"
            )
        _require_non_null_ordering(df, F.col("_commit_version"), "_commit_version")
        df = _reduce_to_latest_per_key(
            df,
            write_config.match_keys,
            op_col,
            op_precedence,
            [F.col("_commit_version")],
            insert_value=insert_val,
            delete_value=delete_val,
        )
    elif (watermark := _typed_watermark(df, load_config)) is not None:
        watermark_column, ordering = watermark
        _require_non_null_ordering(df, ordering, watermark_column)
        df = _reduce_to_latest_per_key(
            df,
            write_config.match_keys,
            op_col,
            op_precedence,
            [ordering],
            insert_value=insert_val,
            delete_value=delete_val,
        )
    else:
        # Unordered (insert-only) feeds are not reduced: no row replaces another.
        inserted = F.col(op_col) == insert_val if insert_val else F.lit(False)
        df = df.withColumns({CDC_REPLACE_COL: F.lit(False), CDC_INSERTED_COL: inserted})
    if settle is not None:
        df = settle(df, F.col(op_col) == delete_val if delete_val else None)
    if roles.stored_hash is not None:
        df = roles.stored_hash.on(df)

    counts: dict[str, int] = {"inserts": 0, "updates": 0, "deletes": 0}
    if handle is None:
        handle = TargetHandle(spark, target_path)
    target_exists = handle.exists()
    if not target_exists and handle.exists_uncertain():
        # Same posture as write_target: a failed probe must never route
        # onto the destructive first-CDC-write (overwrite) branch.
        raise ExecutionError(
            f"Cannot run CDC merge on '{target_path}': the existence probe "
            f"failed, so the target may already exist and the first-write "
            f"path would overwrite it; resolve the probe failure and re-run"
        )

    try:
        # Count operations in a single pass over the (reduced) window. The
        # merge path reports rows changed from its commit metrics; these
        # operation counts are its fallback when the commit can't be read.
        # An insert that replaces is a matched update; the fallback can't tell a
        # held key from an unheld one, so it counts every such insert as one.
        op_counts: dict[str, int] = {}
        replacements = 0
        for row in df.groupBy(F.col(op_col), F.col(CDC_REPLACE_COL)).count().collect():
            op_counts[row[0]] = op_counts.get(row[0], 0) + row[2]
            if row[1] and row[0] == insert_val:
                replacements += row[2]
        if insert_val:
            counts["inserts"] = op_counts.get(insert_val, 0) - replacements
        counts["updates"] = replacements
        if update_val:
            counts["updates"] += op_counts.get(update_val, 0)
        if delete_val:
            counts["deletes"] = op_counts.get(delete_val, 0)

        if not target_exists:
            # First CDC write — insert all non-delete rows
            insert_df = df
            if delete_val:
                insert_df = df.filter(F.col(op_col) != delete_val)
            first_write_df = insert_df.select([quote_identifier(c) for c in data_cols])
            # Add soft-delete column so the schema includes it from the start.
            if cdc_config.on_delete == "soft_delete" and write_config.soft_delete_column:
                first_write_df = first_write_df.withColumn(
                    write_config.soft_delete_column,
                    F.lit(write_config.soft_delete_active_value).cast("boolean"),
                )
            create_table(spark, first_write_df, target_path, layout, stamp=stamp, replace=True)
            handle.mark_exists()
            # Every non-delete row was written; nothing existed to update or delete.
            written = sum(n for op, n in op_counts.items() if op != delete_val)
            return {"inserts": written, "updates": 0, "deletes": 0}

        delta_table = resolve_delta_table(spark, target_path)
        merger = delta_table.alias("target").merge(
            df.select([quote_identifier(c) for c in (*data_cols, op_col, *CDC_MARKS)]).alias(
                "source"
            ),
            merge_condition,
        )
        if evolve:
            merger = merger.withSchemaEvolution()

        # Route by operation type
        quoted_op = quote_identifier(op_col)

        # On a soft-delete target, a deleted row is still there: a change that
        # brings its key back must clear the flag, not only write new values.
        soft_col = (
            write_config.soft_delete_column if cdc_config.on_delete == "soft_delete" else None
        )
        soft_deleted_sql = ""
        flags: dict[str, EngineValue] = {}
        if soft_col:
            soft_value = "true" if write_config.soft_delete_value else "false"
            soft_deleted_sql = f"target.{quote_identifier(soft_col)} <=> {soft_value}"
            # No active value: clear the flag of a deleted row to null and
            # leave a live row's flag as it is.
            cleared = F.when(F.expr(soft_deleted_sql), F.lit(None).cast("boolean"))
            target_flag = F.col(f"target.{quote_identifier(soft_col)}")
            flags[soft_col] = EngineValue(cleared.otherwise(target_flag), soft_deleted_sql)
        if write_config.soft_delete_column and write_config.soft_delete_active_value is not None:
            # An active value is written to every row a change brings or updates.
            active = write_config.soft_delete_active_value
            flag = f"target.{quote_identifier(write_config.soft_delete_column)}"
            flags[write_config.soft_delete_column] = EngineValue(
                F.lit(active), f"NOT ({flag} <=> {str(active).lower()})"
            )

        updates, renewals = (
            matched_updates(
                StructType([df.schema[name] for name in data_cols]),
                delta_table.toDF().schema,
                write_config,
                roles=roles,
                evolve=evolve,
                engine_values=flags,
                new_row=new_row,
            )
            for new_row in (False, True)
        )
        # A replacement (a row inserted after a delete for the key) overwrites a
        # held row; it is evaluated before the other matched clauses.
        replaced = f"source.{quote_identifier(CDC_REPLACE_COL)}"
        for renewal in renewals:
            merger = merger.whenMatchedUpdate(condition=renewal.when(replaced), set=renewal.values)

        # An insert for a soft-deleted key restores the row, also when an update
        # follows it in the window. Any other matched insert (a live key) is left
        # unchanged, so replaying a window is a no-op.
        if soft_col and insert_val:
            restored = f"source.{quote_identifier(CDC_INSERTED_COL)} AND {soft_deleted_sql}"
            for renewal in renewals:
                merger = merger.whenMatchedUpdate(
                    condition=renewal.when(restored), set=renewal.values
                )

        if update_val:
            escaped_val = update_val.replace("'", "''")
            for update in updates:
                merger = merger.whenMatchedUpdate(
                    condition=update.when(
                        f"source.{quoted_op} = '{escaped_val}' AND NOT {replaced}"
                    ),
                    set=update.values,
                )

        if delete_val:
            escaped_del = delete_val.replace("'", "''")
            if cdc_config.on_delete == "hard_delete":
                merger = merger.whenMatchedDelete(condition=f"source.{quoted_op} = '{escaped_del}'")
            elif cdc_config.on_delete == "soft_delete":
                if not write_config.soft_delete_column:
                    raise ExecutionError(
                        "CDC soft_delete requires 'soft_delete_column' on write_config"
                    )
                # A row that is already soft-deleted is left as it is.
                merger = merger.whenMatchedUpdate(
                    condition=(
                        f"source.{quoted_op} = '{escaped_del}' AND NOT ({soft_deleted_sql})"
                    ),
                    set={
                        quote_identifier(write_config.soft_delete_column): F.lit(
                            write_config.soft_delete_value
                        )
                    },
                )

        # A key the target lacks takes its final state from an insert or an
        # update: the per-key reduction folds an insert followed by an update
        # into the update alone, and an update can arrive for a key the target
        # never received. An unmatched delete has nothing to remove.
        upsert_vals = [v for v in (insert_val, update_val) if v]
        if upsert_vals or seeded_first_write:
            insert_set: dict[str, str | Column] = {
                quote_identifier(c): F.col(f"source.{quote_identifier(c)}") for c in data_cols
            }
            # When soft_delete_active_value is set, seed the flag on new rows.
            if (
                write_config.soft_delete_column
                and write_config.soft_delete_active_value is not None
            ):
                insert_set[quote_identifier(write_config.soft_delete_column)] = F.lit(
                    write_config.soft_delete_active_value
                )
            if seeded_first_write:
                escaped_del = (delete_val or "").replace("'", "''")
                insert_condition = f"source.{quoted_op} != '{escaped_del}'" if delete_val else None
            else:
                quoted_vals = ", ".join("'" + v.replace("'", "''") + "'" for v in upsert_vals)
                insert_condition = f"source.{quoted_op} IN ({quoted_vals})"
            merger = merger.whenNotMatchedInsert(condition=insert_condition, values=insert_set)

        if not op_counts:
            # Empty window: some Delta versions write no commit for a merge
            # with an empty source, so there are no metrics to read.
            merger.execute()
            handle.mark_exists()
            return counts

        # Delta reports a soft delete as a matched update, so count the
        # delete rows that match a target row before the merge changes it.
        soft_deleted = 0
        if cdc_config.on_delete == "soft_delete" and delete_val and op_counts.get(delete_val):
            # Rows already soft-deleted aren't changed by the merge.
            live_target = delta_table.toDF().filter(
                ~F.col(write_config.soft_delete_column).eqNullSafe(
                    F.lit(write_config.soft_delete_value)
                )
            )
            soft_deleted = _count_matched_deletes(
                df, live_target, write_config.match_keys, op_col, delete_val
            )

        pre_version = handle.current_version()
        merger.execute()
        handle.mark_exists()
        metrics = _merge_metrics(handle, pre_version)
        if metrics == {}:
            return {"inserts": 0, "updates": 0, "deletes": 0}
        return _cdc_merge_counts(metrics, soft_deleted, fallback=counts)

    except ExecutionError:
        raise
    except Exception as exc:
        raise ExecutionError(
            f"CDC merge failed on target '{target_path}'",
            cause=exc,
        ) from exc
