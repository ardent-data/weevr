"""Dimension merge builder — translates DimensionConfig into merge operations.

Provides the ``DimensionMergeBuilder`` class that generates write config,
key config, and SCD column injection logic from a composable dimension
target configuration.
"""

from __future__ import annotations

import logging
from collections.abc import Collection
from dataclasses import dataclass
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DataType, MapType, StructType

from weevr.delta import quote_identifier, read_delta, resolve_delta_table, table_ref
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.model.dimension import DimensionConfig
from weevr.model.write import WriteConfig
from weevr.operations.batch_keys import require_merge_keys
from weevr.operations.hashing import resolve_unassigned_columns
from weevr.operations.null_safe import same_sql
from weevr.operations.table_storage import TableLayout, create_table
from weevr.operations.target_handle import CommitStamp, TargetHandle
from weevr.operations.write_scope import OwnedRows, owned_rows_of, require_rows_inside

logger = logging.getLogger(__name__)


@dataclass
class DimensionMergeResult:
    """Metrics from a dimension merge operation.

    Attributes:
        rows_versioned: Rows closed and re-inserted as new versions.
        rows_overwritten: Rows updated in place.
        rows_inserted: New rows inserted (unmatched in target), or
            ``None`` when a first-write count could not be attributed
            to the engine's own commit (unknown, never a false 0).
        rows_unchanged: Matched rows with no hash change.
        rows_deleted: Rows deleted or soft-deleted (unmatched by source).
        counted: Whether the counts come from the merge's own commit; without it
            the zeros of a merge mean "not known".
    """

    rows_versioned: int = 0
    rows_overwritten: int = 0
    rows_inserted: int | None = 0
    rows_unchanged: int = 0
    rows_deleted: int = 0
    counted: bool = False


class DimensionMergeBuilder:
    """Translates a DimensionConfig into merge operations for the engine.

    The builder generates:
    - A WriteConfig for the underlying merge (mode=merge, match on BK)
    - SCD column injection logic
    - System member SK values for auto-exclusion

    Args:
        dimension_config: The dimension configuration block.
        write_overrides: Optional user write config for non-dimension fields
            (on_no_match_source, soft_delete_column, etc.).
        audit_columns: Names of the target's audit columns. They are
            engine-managed, so they never count as unassigned overwrite
            columns. Pass the same names used when computing the hashes.
        kept_audit_columns: The audit columns an update leaves as they are
            (``on_update: keep``).
    """

    def __init__(
        self,
        dimension_config: DimensionConfig,
        write_overrides: WriteConfig | None = None,
        audit_columns: set[str] | None = None,
        kept_audit_columns: Collection[str] = (),
    ) -> None:
        """Initialize the builder with dimension config and optional overrides."""
        self._config = dimension_config
        self._overrides = write_overrides
        self._audit_columns = audit_columns
        self.kept_audit_columns = frozenset(kept_audit_columns)

    @property
    def config(self) -> DimensionConfig:
        """The underlying dimension configuration."""
        return self._config

    def build_write_config(self) -> WriteConfig:
        """Generate a WriteConfig for the dimension merge.

        The engine always uses merge mode with business key as match keys.
        User overrides for ``on_no_match_source``, ``on_no_match_target``,
        ``soft_delete_column``, ``soft_delete_value``,
        ``soft_delete_active_value`` and ``scope`` are applied.

        Returns:
            WriteConfig configured for dimension merge semantics.
        """
        on_no_match_target = "insert"
        on_no_match_source = "ignore"
        soft_delete_column = None
        soft_delete_value = True
        soft_delete_active_value = None
        scope = None

        if self._overrides:
            on_no_match_target = self._overrides.on_no_match_target
            on_no_match_source = self._overrides.on_no_match_source
            soft_delete_column = self._overrides.soft_delete_column
            soft_delete_value = self._overrides.soft_delete_value
            soft_delete_active_value = self._overrides.soft_delete_active_value
            scope = self._overrides.scope

        return WriteConfig(
            mode="merge",
            match_keys=list(self._config.business_key),
            on_match="update",
            on_no_match_target=on_no_match_target,
            on_no_match_source=on_no_match_source,
            soft_delete_column=soft_delete_column,
            soft_delete_value=soft_delete_value,
            soft_delete_active_value=soft_delete_active_value,
            scope=scope,
        )

    def inject_scd_columns(
        self,
        df: DataFrame,
        run_timestamp: str,
    ) -> DataFrame:
        """Add SCD tracking columns to the DataFrame.

        Injects ``valid_from``, ``valid_to``, and ``is_current`` columns
        with initial values appropriate for new rows.

        Args:
            df: Input DataFrame.
            run_timestamp: ISO timestamp for ``valid_from``.

        Returns:
            DataFrame with SCD columns appended.
        """
        if not self._config.track_history:
            return df

        scd = self._config.columns
        dates = self._config.dates

        df = df.withColumn(scd.valid_from, F.lit(run_timestamp))
        df = df.withColumn(scd.valid_to, F.lit(dates.max))
        df = df.withColumn(scd.is_current, F.lit(True))

        return df

    def get_system_member_sk_values(self) -> set[int]:
        """Return the set of SK values used by system members.

        Used for auto-exclusion during delete/soft_delete operations
        Only negative integers are returned.

        Returns:
            Set of negative SK values.
        """
        if not self._config.seed_system_members:
            return set()

        if self._config.system_members:
            return {m.sk for m in self._config.system_members}
        # Default system members: unknown (-1), not_applicable (-2)
        return {-1, -2}

    def get_scd_column_names(self) -> set[str]:
        """Return the set of SCD column names managed by the engine.

        Returns:
            Set containing valid_from, valid_to, and is_current names.
        """
        scd = self._config.columns
        return {scd.valid_from, scd.valid_to, scd.is_current}

    def has_version_groups(self) -> bool:
        """Check if any change detection group uses on_change: version.

        Returns:
            True if at least one group versions on change.
        """
        if not self._config.change_detection:
            return False
        return any(g.on_change == "version" for g in self._config.change_detection.values())

    def resolve_overwrite_columns(self, df_columns: list[str]) -> list[str]:
        """Return every column updated in place on a versioned dimension.

        The set covers columns listed in overwrite groups, the columns an
        overwrite group with ``columns: auto`` hashes, and — when no group
        uses ``auto`` — unassigned payload columns, which default to
        overwrite. Version and static columns and engine-managed columns
        (keys, SCD, group outputs, ``previous_columns`` outputs, audit
        columns) are never included.

        Args:
            df_columns: Columns of the frame being merged.

        Returns:
            Explicit overwrite columns in config order, then the remaining
            payload columns sorted.
        """
        groups = self._config.change_detection or {}
        cols = self.get_overwrite_columns()
        auto_group = next((g for g in groups.values() if g.columns == "auto"), None)
        if auto_group is None or auto_group.on_change == "overwrite":
            remainder = resolve_unassigned_columns(df_columns, self._config, self._audit_columns)
            cols.extend(c for c in remainder if c not in cols)
        # The soft-delete flag is engine-managed: overwriting it in place would
        # re-stamp closed history and undo deletes on matched rows.
        flag = self.soft_delete_column()
        return [c for c in cols if c != flag]

    def soft_deleted_sql(self, alias: str) -> str | None:
        """Return a SQL predicate true for a soft-deleted row of ``alias``.

        Args:
            alias: The table alias the predicate refers to (e.g. ``"target"``).

        Returns:
            The predicate, or ``None`` when soft delete is not configured.
        """
        flag = self.soft_delete_column()
        if flag is None:
            return None
        value = "true" if self.build_write_config().soft_delete_value else "false"
        return f"{alias}.{quote_identifier(flag)} <=> {value}"

    def soft_delete_column(self) -> str | None:
        """Return the soft-delete column the engine manages, if any.

        Returns:
            The column name when ``on_no_match_source`` is ``soft_delete``,
            else ``None``.
        """
        write = self.build_write_config()
        if write.on_no_match_source != "soft_delete":
            return None
        return write.soft_delete_column

    def get_overwrite_hash_columns(self) -> list[str]:
        """Return the hash output columns of overwrite groups.

        Returns:
            Output column names (group name, else the group key) in config order.
        """
        groups = self._config.change_detection or {}
        return [g.name or key for key, g in groups.items() if g.on_change == "overwrite"]

    def get_overwrite_columns(self) -> list[str]:
        """Return columns listed explicitly in groups with on_change: overwrite.

        ``columns: auto`` groups and unassigned columns are not included;
        :meth:`resolve_overwrite_columns` returns the full set.

        Returns:
            Flat list of column names in overwrite groups.
        """
        if not self._config.change_detection:
            return []
        cols: list[str] = []
        for group in self._config.change_detection.values():
            if group.on_change == "overwrite" and isinstance(group.columns, list):
                cols.extend(group.columns)
        return cols

    def get_static_columns(self) -> list[str]:
        """Return columns from groups with on_change: static.

        Returns:
            Flat list of column names in static groups.
        """
        if not self._config.change_detection:
            return []
        cols: list[str] = []
        for group in self._config.change_detection.values():
            if group.on_change == "static" and isinstance(group.columns, list):
                cols.extend(group.columns)
        return cols


def execute_dimension_merge(
    spark: SparkSession,
    source_df: DataFrame,
    builder: DimensionMergeBuilder,
    target_path: str,
    run_timestamp: str,
    handle: TargetHandle | None = None,
    stamp: CommitStamp | None = None,
    evolve: bool = False,
    keys_checked: bool = False,
    missing_columns: Collection[str] = (),
    layout: TableLayout | None = None,
    owned: OwnedRows | None = None,
) -> DimensionMergeResult:
    """Execute the staged dimension merge against a Delta target.

    For non-versioned dimensions (track_history=False), delegates to a
    standard Delta MERGE with business key matching and hash-based change
    detection.

    For versioned dimensions (track_history=True), executes a staged
    close-and-insert pattern:

    1. Read current target rows (always filtered by ``is_current``).
    2. Join source to target on business key.
    3. Compare change detection hashes per group.
    4. Build MERGE clauses: close changed rows (set valid_to, is_current),
       update overwrite columns in place on every version of the key,
       insert new versions, insert unmatched source rows.
    5. Handle ``on_no_match_source`` with system member auto-exclusion.

    Args:
        spark: Active SparkSession.
        source_df: Source DataFrame with keys and hashes already computed.
        builder: Configured DimensionMergeBuilder.
        target_path: Path to the Delta target table.
        run_timestamp: ISO timestamp for SCD valid_from values.

        handle: Pre-resolved target handle; when absent the function
            self-resolves existence (operations stay independently usable).
        stamp: Lineage stamp for the first-write commit (a plain save,
            not a MERGE); enables exact own-commit attribution. Merge
            commits are not stamped.
        evolve: Add new source columns to the table
            (``drift.columns: add``).
        keys_checked: The caller already ran the merge key checks on ``source_df``.
        missing_columns: Columns the thread's output lacked, in whole or in
            part: ``source_df`` has null or the warp's default there. A
            versioned merge writes that value to rows that stay current and to
            new versions, never to a closed version or the one this merge closes.
        layout: What a new table is created with.
        owned: The rows that the overrides' ``scope`` names, when the caller
            already worked them out; worked out here otherwise, which for a
            ``columns`` scope reads ``source_df`` once more, so persist it first.

    Returns:
        DimensionMergeResult with row-level metrics.

    Raises:
        ExecutionError: When the batch has a null in a business key column or
            holds a business key more than once, lacks a column
            ``previous_columns`` tracks, or doesn't fit the overrides' ``scope``;
            nothing is written.
    """
    config = builder.config
    result = DimensionMergeResult()

    # A null key identifies no entity, and a key appearing twice would write two
    # current rows (or fail inside Delta for an existing key); refuse the batch
    # before anything is written.
    if not keys_checked:
        require_merge_keys(source_df, list(config.business_key), "business key")
    source_df = _with_soft_delete_column(source_df, builder)

    if handle is None:
        handle = TargetHandle(spark, target_path)
    if (scope := builder.build_write_config().scope) is not None:
        if owned is None:
            owned = owned_rows_of(spark, source_df, scope, handle)
        owned = require_rows_inside(source_df, owned)
    # Before either merge reads the target or notes its version, so the
    # merge's counts stay attributed to its own commit.
    source_df = add_previous_columns(spark, source_df, config, target_path, handle)
    if not handle.exists():
        # First write — insert all rows directly; the count comes from the
        # write's own commit metrics (stamped, else version-guarded), not
        # a pre-count. Deliberately without ``replace``: refusing an existing
        # table is what keeps a failed existence probe from silently
        # overwriting a target that does exist.
        metrics = create_table(
            spark, source_df, target_path, layout, stamp=stamp, metrics_from=handle
        )
        if metrics is not None and "numOutputRows" in metrics:
            result.rows_inserted = int(metrics["numOutputRows"])
        else:
            logger.warning(
                "First-write row count unavailable for '%s'; reporting unknown", target_path
            )
            result.rows_inserted = None
        handle.mark_exists()
        return result

    # Ahead of the merge for the same reason.
    _ensure_soft_delete_column(spark, target_path, builder)

    if config.track_history and builder.has_version_groups():
        return _execute_versioned_merge(
            spark,
            source_df,
            builder,
            target_path,
            run_timestamp,
            handle=handle,
            evolve=evolve,
            missing_columns=missing_columns,
            owned=owned,
        )

    return _execute_standard_merge(
        spark,
        source_df,
        builder,
        target_path,
        run_timestamp,
        handle=handle,
        evolve=evolve,
        owned=owned,
    )


def _with_soft_delete_column(source_df: DataFrame, builder: DimensionMergeBuilder) -> DataFrame:
    """Give the batch the soft-delete column the target needs.

    Rows the merge inserts or re-activates take ``soft_delete_active_value``
    when it is set; otherwise a source value is kept, and a source without
    the column gets nulls (active rows are null when no active value is set).
    """
    flag = builder.soft_delete_column()
    if flag is None:
        return source_df
    active = builder.build_write_config().soft_delete_active_value
    if active is not None:
        return source_df.withColumn(flag, F.lit(active).cast("boolean"))
    if flag not in source_df.columns:
        return source_df.withColumn(flag, F.lit(None).cast("boolean"))
    return source_df


def _ensure_soft_delete_column(
    spark: SparkSession, target_path: str, builder: DimensionMergeBuilder
) -> None:
    """Add the soft-delete column to a target written without it.

    Earlier versions created soft-delete dimension targets without the
    column, so every later merge failed. Existing rows take
    ``soft_delete_active_value`` (null when it is unset). Adding the column
    and filling it are two commits: if a run stops between them, the
    existing rows keep nulls (active, but not equal to the active value)
    until they are next updated.
    """
    flag = builder.soft_delete_column()
    if flag is None or flag in read_delta(spark, target_path).columns:
        return
    _add_table_columns(spark, target_path, {flag: "BOOLEAN"})
    active = builder.build_write_config().soft_delete_active_value
    if active is not None:
        resolve_delta_table(spark, target_path).update(set={flag: F.lit(active)})


def _add_table_columns(spark: SparkSession, target_path: str, columns: dict[str, str]) -> None:
    """Add columns to an existing target; ``columns`` maps names to SQL types."""
    added = ", ".join(f"{quote_identifier(name)} {kind}" for name, kind in columns.items())
    spark.sql(f"ALTER TABLE {table_ref(target_path)} ADD COLUMNS ({added})")


def add_previous_columns(
    spark: SparkSession,
    source_df: DataFrame,
    config: DimensionConfig,
    target_path: str,
    handle: TargetHandle,
) -> DataFrame:
    """Give the batch, and an existing target, the ``previous_columns`` outputs.

    A batch without an output gets it as null, in the tracked column's type:
    an inserted row has no previous value. A value the batch does have is kept.
    Outputs take the spelling ``previous_columns`` gives them.

    Args:
        spark: Active SparkSession.
        source_df: The batch.
        config: The dimension's configuration.
        target_path: The target's path or alias.
        handle: The target's handle.

    Returns:
        The batch with every output.

    Raises:
        ExecutionError: ``E125`` when the batch lacks a tracked column; the
            target is unchanged.
    """
    previous = config.previous_columns
    if not previous:
        return source_df
    sent = {field.name.lower(): field for field in source_df.schema.fields}
    absent = sorted({c for c in previous.values() if c.lower() not in sent})
    if absent:
        message = (
            f"Columns that previous_columns tracks not found: {absent}. The output lacks them, or "
            "they are new to the table and drift.columns: discard left them out"
        )
        raise ExecutionError(message, diagnostics=[diagnostic("E125", message, expected=absent)])

    types: dict[str, DataType] = {}
    for output, tracked in previous.items():
        existing = sent.get(output.lower())
        types[output] = (existing or sent[tracked.lower()]).dataType
        if existing is None:
            source_df = source_df.withColumn(output, F.lit(None).cast(types[output]))
        elif existing.name != output:
            source_df = source_df.withColumnRenamed(existing.name, output)

    if handle.exists():
        stored = {c.lower() for c in read_delta(spark, target_path).columns}
        lacking = {c: _sql_type(kind) for c, kind in types.items() if c.lower() not in stored}
        if lacking:
            _add_table_columns(spark, target_path, lacking)
    return source_df


def _sql_type(kind: DataType) -> str:
    """A type as SQL. ``simpleString`` leaves struct field names unquoted."""
    if isinstance(kind, StructType):
        fields = (f"{quote_identifier(f.name)}: {_sql_type(f.dataType)}" for f in kind.fields)
        return f"struct<{', '.join(fields)}>"
    if isinstance(kind, ArrayType):
        return f"array<{_sql_type(kind.elementType)}>"
    if isinstance(kind, MapType):
        return f"map<{_sql_type(kind.keyType)}, {_sql_type(kind.valueType)}>"
    return kind.simpleString()


def _previous_values(config: DimensionConfig, target_columns: Collection[str]) -> dict[str, Column]:
    """What an update writes to the ``previous_columns`` outputs: the stored values.

    A tracked column this merge is adding to the target has no stored value yet.
    """
    stored = {c.lower() for c in target_columns}
    return {
        output: F.col(f"target.{quote_identifier(tracked)}")
        if tracked.lower() in stored
        else F.lit(None)
        for output, tracked in (config.previous_columns or {}).items()
    }


def _split_new_versions(
    source_df: DataFrame,
    target_all: DataFrame,
    builder: DimensionMergeBuilder,
    version_hash_cols: list[str],
) -> tuple[DataFrame, DataFrame]:
    """Find the batch rows a versioned merge inserts as new versions.

    Args:
        source_df: The batch, keys and hashes computed.
        target_all: Every row of the target, current and closed.
        builder: The dimension's merge builder.
        version_hash_cols: Hash columns of the groups that version on change.

    Returns:
        ``(closing, reappearing)``, both with the batch's columns.
        ``closing`` rows match a current row they close: a versioned group
        changed, or the current row is soft-deleted and the entity is back.
        ``reappearing`` rows have closed history but no current row (it was
        deleted when the entity left the source); they insert without closing
        anything, once per key however many closed rows it has. Without this
        they would match their closed rows in the MERGE, and the new-entity
        insert would never fire.
    """
    config = builder.config
    scd = config.columns
    bk_cols = config.business_key

    # Detection compares against current rows only — closed versions would
    # yield one new-version row per historical version. A constant marker
    # tells a matched current row from no match without reading key values:
    # a target can still hold null keys an earlier version wrote.
    current_marker = "__dim_current__"
    current = target_all.filter(F.col(scd.is_current) == True).withColumn(  # noqa: E712
        current_marker, F.lit(True)
    )
    join_cond = [source_df[c].eqNullSafe(current[c]) for c in bk_cols]
    joined = source_df.alias("src").join(current.alias("tgt"), join_cond, "left")

    version_changed: Column = F.lit(False)
    for hc in version_hash_cols:
        version_changed = version_changed | (F.col(f"src.{hc}") != F.col(f"tgt.{hc}"))
    revived_sql = builder.soft_deleted_sql("tgt")
    revived = F.expr(revived_sql) if revived_sql else F.lit(False)

    is_matched = F.col(f"tgt.{current_marker}").isNotNull()
    src_cols = [F.col(f"src.{c}") for c in source_df.columns]
    closing = joined.filter(is_matched & (version_changed | revived)).select(src_cols)

    history_keys = (
        target_all.filter(F.col(scd.is_current) == False)  # noqa: E712
        .select(*bk_cols)
        .distinct()
    )
    unmatched = joined.filter(~is_matched).select(src_cols)
    reappearing = unmatched.join(
        history_keys,
        [unmatched[c].eqNullSafe(history_keys[c]) for c in bk_cols],
        "left_semi",
    )
    return closing, reappearing


def _execute_versioned_merge(
    spark: SparkSession,
    source_df: DataFrame,
    builder: DimensionMergeBuilder,
    target_path: str,
    run_timestamp: str,
    handle: TargetHandle | None = None,
    evolve: bool = False,
    missing_columns: Collection[str] = (),
    owned: OwnedRows | None = None,
) -> DimensionMergeResult:
    """SCD Type 2 staged merge: pre-join to identify changes, then MERGE.

    The approach:
    1. Read current target rows.
    2. Join source to target on BK to identify changed/new rows.
    3. Build new-version rows for changed entities.
    4. Union new-version rows (with a marker) into the source.
    5. Single MERGE over every version of the incoming keys: close changed
       current rows, update overwrite columns in place on any version whose
       values differ, insert new versions + new entities.
    """
    config = builder.config
    result = DimensionMergeResult()
    scd = config.columns
    bk_cols = config.business_key

    # The MERGE's unioned source embeds this lineage twice (directly and
    # via the new-version derivation); persist so it computes once.
    # Released in the finally at the end.
    source_df = source_df.persist(StorageLevel.MEMORY_AND_DISK)
    # Every frame cached below is released in the finally, on every exit path.
    cached: list[DataFrame] = [source_df]
    try:
        # Identify version-group hash columns
        version_hash_cols: list[str] = []
        if config.change_detection:
            for key, group in config.change_detection.items():
                col_name = group.name or key
                if group.on_change == "version":
                    version_hash_cols.append(col_name)

        target_all = read_delta(spark, target_path)
        closing_df, reappearing_df = _split_new_versions(
            source_df, target_all, builder, version_hash_cols
        )
        new_version_df = closing_df.unionByName(reappearing_df)

        # With overwrite columns the MERGE's matched-update count mixes closes
        # and in-place updates, so the closing rows are counted to split them
        # (reappearing rows insert without closing anything). The frame is
        # persisted so the MERGE reuses the counted rows.
        overwrite_cols = builder.resolve_overwrite_columns(source_df.columns)
        count_versions = bool(overwrite_cols)
        if count_versions:
            closing_df = closing_df.persist(StorageLevel.MEMORY_AND_DISK)
            cached.append(closing_df)
            new_version_df = closing_df.unionByName(reappearing_df)

        # Tag the new-version rows with a unique marker column so the MERGE
        # sees them as "not matched" (different BK value via the marker).
        marker = "__dim_new_version__"
        source_tagged = source_df.withColumn(marker, F.lit(False))
        new_version_tagged = new_version_df.withColumn(marker, F.lit(True))
        merged_source = source_tagged.unionByName(new_version_tagged)

        # Build merge condition: match on BK AND marker=False
        # (so new-version rows never match existing target rows). Every
        # version of an incoming key matches — closed rows too — so overwrite
        # columns can be updated across history. The close clause is scoped
        # to the current row by its own condition.
        merge_parts = [
            f"target.{quote_identifier(c)} <=> source.{quote_identifier(c)}" for c in bk_cols
        ]
        merge_parts.append(f"source.{quote_identifier(marker)} = false")
        merge_cond = " AND ".join(merge_parts)

        # Overwrite columns: values are taken from the source on every matched
        # row that differs. The in-place trigger only compares columns the
        # target already has. With ``drift.columns: add`` a new column is added by
        # this merge; closes and new versions write it in this run, and rows
        # updated in place get it on the next run that compares it.
        current_sql = f"target.{quote_identifier(scd.is_current)} = true"
        overwrite_set: dict[str, Column] = {
            c: F.col(f"source.{quote_identifier(c)}")
            for c in [*overwrite_cols, *builder.get_overwrite_hash_columns()]
            if c in source_df.columns
        }
        # A column that stopped arriving says nothing about closed versions.
        target_cols = {c.lower() for c in target_all.columns}
        sent_as = {c.lower() for c in missing_columns}
        unsent = {c for c in source_df.columns if c.lower() in sent_as}
        sent_set = {c: v for c, v in overwrite_set.items() if c not in unsent}
        overwrite_changed_sql = " OR ".join(
            f"(NOT ({same_sql(c, source_df.schema, target_all.schema)})"
            + (f" AND {current_sql})" if c in unsent else ")")
            for c in overwrite_cols
            if c.lower() in target_cols
        )

        delta_table = resolve_delta_table(spark, target_path)
        merger = delta_table.alias("target").merge(merged_source.alias("source"), merge_cond)
        if evolve:
            merger = merger.withSchemaEvolution()

        # Matched current row + version hash changed → close it. Overwrite
        # columns take the new values in the same update.
        if version_hash_cols:
            version_change_sql = " OR ".join(
                f"source.{quote_identifier(c)} != target.{quote_identifier(c)}"
                for c in version_hash_cols
            )
            target_revived = builder.soft_deleted_sql("target")
            if target_revived:
                version_change_sql = f"{version_change_sql} OR {target_revived}"
            close_cond = (
                f"target.{quote_identifier(scd.is_current)} = true AND ({version_change_sql})"
            )
            close_set: dict[str, Column] = {
                scd.valid_to: F.lit(run_timestamp),
                scd.is_current: F.lit(False),
                # The closing row keeps a column that stopped arriving: it was true then.
                **sent_set,
            }
            # Apply previous_columns
            if config.previous_columns:
                close_set.update(_previous_values(config, target_all.columns))
            merger = merger.whenMatchedUpdate(condition=close_cond, set=close_set)

        # Any other matched row (current or closed) whose overwrite columns
        # differ → update them in place, without touching validity.
        if overwrite_changed_sql:
            changed = overwrite_changed_sql
            if len(sent_set) < len(overwrite_set):
                current_changed = f"{current_sql} AND ({changed})"
                merger = merger.whenMatchedUpdate(condition=current_changed, set=overwrite_set)
            if sent_set:
                merger = merger.whenMatchedUpdate(condition=changed, set=sent_set)

        # Not matched → insert (includes new entities AND new version rows).
        # IMPORTANT: use source_df.columns (not merged_source.columns) to
        # exclude the __dim_new_version__ marker from the insert values.
        # The marker must never be written to the target schema.
        insert_cols = {c: F.col(f"source.{quote_identifier(c)}") for c in source_df.columns}
        merger = merger.whenNotMatchedInsert(values=insert_cols)

        # Handle on_no_match_source. Closed history rows of keys absent from the
        # source land in the not-matched-by-source set — the clauses must be
        # scoped to the current row or delete would erase history and
        # soft_delete would re-stamp closed rows on every merge.
        merger = _apply_not_matched_by_source(
            merger,
            builder,
            scope_condition=f"target.{quote_identifier(scd.is_current)} = true",
            owned=owned,
        )

        pre_version = handle.current_version() if handle is not None else None
        closes = closing_df.count() if count_versions else None
        merger.execute()
    finally:
        for frame in cached:
            try:
                frame.unpersist()
            except Exception:
                # Best-effort: a frame left cached costs memory, never correctness.
                logger.debug("Unpersisting a dimension merge frame failed", exc_info=True)
    if handle is not None:
        handle.mark_exists()
    return _populate_merge_result(result, handle, pre_version, versioned=True, closes=closes)


def _execute_standard_merge(
    spark: SparkSession,
    source_df: DataFrame,
    builder: DimensionMergeBuilder,
    target_path: str,
    run_timestamp: str,
    handle: TargetHandle | None = None,
    evolve: bool = False,
    owned: OwnedRows | None = None,
) -> DimensionMergeResult:
    """Standard merge for non-versioned dimensions (Type 1)."""
    config = builder.config
    result = DimensionMergeResult()
    bk_cols = config.business_key

    merge_cond = " AND ".join(
        f"target.{quote_identifier(c)} <=> source.{quote_identifier(c)}" for c in bk_cols
    )

    delta_table = resolve_delta_table(spark, target_path)

    # Build change condition from all non-static hash cols
    change_hash_cols: list[str] = []
    if config.change_detection:
        for key, group in config.change_detection.items():
            col_name = group.name or key
            if group.on_change != "static":
                change_hash_cols.append(col_name)

    if change_hash_cols:
        change_cond = " OR ".join(
            f"source.{quote_identifier(c)} != target.{quote_identifier(c)}"
            for c in change_hash_cols
        )
    else:
        change_cond = "1 = 0"
    # A soft-deleted row whose entity is back in the source is updated too,
    # which resets its flag to the active value.
    revived_sql = builder.soft_deleted_sql("target")
    if revived_sql:
        change_cond = f"{change_cond} OR {revived_sql}"

    # Build update set (exclude BK, static, SCD, SK, kept audit columns)
    static_cols = set(builder.get_static_columns())
    scd_col_names = builder.get_scd_column_names()
    sk_col = config.surrogate_key.output_column

    update_set: dict[str, Column] = {}
    for col in source_df.columns:
        if col in bk_cols or col in static_cols:
            continue
        if col in scd_col_names or col == sk_col or col in builder.kept_audit_columns:
            continue
        update_set[col] = F.col(f"source.{quote_identifier(col)}")

    # Handle previous_columns
    if config.previous_columns:
        # Keep the previous value unless this update changes its column. One it doesn't
        # write (static) can't change.
        written = {c.lower() for c in update_set}
        stored = read_delta(spark, target_path).schema
        for output, previous in _previous_values(config, stored.names).items():
            tracked = config.previous_columns[output]
            if tracked.lower() not in written:
                update_set.pop(output, None)
                continue
            if tracked.lower() in {c.lower() for c in stored.names}:
                unchanged = F.expr(same_sql(tracked, source_df.schema, stored))
                current = F.col(f"target.{quote_identifier(output)}")
                previous = F.when(unchanged, current).otherwise(previous)
            update_set[output] = previous

    merger = delta_table.alias("target").merge(source_df.alias("source"), merge_cond)
    if evolve:
        merger = merger.withSchemaEvolution()

    if update_set:
        merger = merger.whenMatchedUpdate(condition=change_cond, set=update_set)

    merger = merger.whenNotMatchedInsertAll()
    merger = _apply_not_matched_by_source(merger, builder, owned=owned)
    pre_version = handle.current_version() if handle is not None else None
    merger.execute()
    if handle is not None:
        handle.mark_exists()
    return _populate_merge_result(result, handle, pre_version, versioned=False)


def _populate_merge_result(
    result: DimensionMergeResult,
    handle: TargetHandle | None,
    pre_version: int | None,
    *,
    versioned: bool,
    closes: int | None = None,
) -> DimensionMergeResult:
    """Fill merge metrics from the commit's split update keys.

    Uses the split keys only — the ``numTargetRowsUpdated`` aggregate
    conflates the close/overwrite clauses with the soft-delete clause
    (``whenNotMatchedBySourceUpdate``) and must never feed the split.
    On the versioned path, one close corresponds to exactly one
    new-version insert (single current row per entity), so new-entity
    inserts are total inserts minus closes. ``closes`` is the counted
    number of rows that close a current row (a changed or revived entity)
    when the merge also updates overwrite columns in place; matched updates
    beyond it are in-place updates. Without it, every matched update is a
    close. A reappearing entity (closed history, no current row) inserts a
    version without closing anything, so it counts as a new insert. ``rows_unchanged`` stays
    absent by decision — no Delta metric expresses it. Metrics absent or
    guard-rejected: warn and leave zeros, never a corrupted number.
    """
    if handle is None:
        return result
    metrics = handle.commit_metrics_after(pre_version)
    if metrics is None or "numTargetRowsMatchedUpdated" not in metrics:
        logger.warning(
            "Dimension merge metrics unavailable for '%s'; counts reported as zero",
            handle.path,
        )
        return result
    matched_updated = int(metrics.get("numTargetRowsMatchedUpdated", 0))
    inserted = int(metrics.get("numTargetRowsInserted", 0))
    deleted = int(metrics.get("numTargetRowsDeleted", 0))
    nmbs_updated = int(metrics.get("numTargetRowsNotMatchedBySourceUpdated", 0))
    if versioned:
        versions = matched_updated if closes is None else closes
        result.rows_versioned = versions
        result.rows_overwritten = matched_updated - versions
        result.rows_inserted = inserted - versions
    else:
        result.rows_overwritten = matched_updated
        result.rows_inserted = inserted
    result.rows_deleted = deleted + nmbs_updated
    result.counted = True
    return result


def _apply_not_matched_by_source(
    merger: Any,  # DeltaMergeBuilder — avoid import
    builder: DimensionMergeBuilder,
    scope_condition: str | None = None,
    owned: OwnedRows | None = None,
) -> Any:
    """Apply on_no_match_source clauses with system member exclusion.

    DeltaMergeBuilder is immutable — each ``when*`` call returns a new
    builder, so the result must be returned and reassigned by the caller.

    Args:
        merger: The Delta merge builder under construction.
        builder: Dimension merge builder providing write config and SK values.
        scope_condition: Extra SQL predicate ANDed onto the clause condition.
            The versioned path passes an ``is_current`` scope; the standard
            path (one row per entity, no history to protect) passes none.
        owned: The rows that ``write.scope`` names; the others are left alone.
    """
    write_config = builder.build_write_config()
    sk_col = builder.config.surrogate_key.output_column
    system_member_sks = builder.get_system_member_sk_values()

    conditions: list[str] = []
    if scope_condition:
        conditions.append(scope_condition)
    if owned is not None:
        conditions.append(owned.condition)
    if system_member_sks:
        # Compare as strings: the SK column is a hex string under the default
        # sha256 algorithm (seeds store system-member SKs as "-1"/"-2" there),
        # and a bare `string_col != -1` null-compares in Spark, silently
        # protecting every row. Casting the column covers integer SK columns
        # identically. The comparison is null-safe: copy and concat keys can
        # be NULL, and a plain `!=` would protect a NULL-key row by accident.
        conditions.append(
            " AND ".join(
                f"NOT (CAST(target.{quote_identifier(sk_col)} AS STRING) <=> '{v}')"
                for v in system_member_sks
            )
        )

    if write_config.on_no_match_source == "hard_delete":
        condition = " AND ".join(conditions) if conditions else None
        merger = merger.whenNotMatchedBySourceDelete(condition=condition)
    elif write_config.on_no_match_source == "soft_delete":
        sd_col = write_config.soft_delete_column
        sd_val = write_config.soft_delete_value
        if sd_col:
            condition = " AND ".join(conditions) if conditions else None
            merger = merger.whenNotMatchedBySourceUpdate(
                condition=condition, set={sd_col: F.lit(sd_val)}
            )
    return merger
