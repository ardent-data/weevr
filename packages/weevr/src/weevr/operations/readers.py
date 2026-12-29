"""Source readers — read one or more sources into Spark DataFrames."""

from __future__ import annotations

import logging

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame, Row, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StructField, StructType

from weevr.config.connection_registry import ConnectionRegistry
from weevr.delta import is_table_alias, resolve_delta_table
from weevr.errors.exceptions import ExecutionError, StateError
from weevr.model.load import CdcConfig, LoadConfig
from weevr.model.source import FILE_SOURCE_TYPES, DedupConfig, Source
from weevr.state.hwm import hwm_literal, is_text, max_hwm, max_text_hwm
from weevr.state.watermark import WatermarkState

logger = logging.getLogger(__name__)

_INTERVAL_MAP = {
    "day": "interval 1 day",
    "week": "interval 7 day",
    "month": "interval 1 month",
    "year": "interval 1 year",
}


def read_source(
    spark: SparkSession,
    alias: str,
    source: Source,
    registry: ConnectionRegistry | None = None,
) -> DataFrame:
    """Read a single source into a DataFrame.

    Args:
        spark: Active SparkSession.
        alias: Logical name for this source (used in error messages).
        source: Source configuration.
        registry: The scope's connection registry, for a source that names a
            connection; ``None`` when the scope sees none.

    Returns:
        DataFrame with source data, with dedup applied if configured.

    Raises:
        ExecutionError: If the source cannot be read or the type is unsupported.
    """
    try:
        df = _read_raw(spark, source, registry)
        if source.dedup is not None:
            df = _apply_dedup(df, source.dedup)
        return df
    except ExecutionError:
        raise
    except Exception as exc:
        raise ExecutionError(
            f"Failed to read source '{alias}'",
            cause=exc,
            source_name=alias,
        ) from exc


def apply_source_dedup(df: DataFrame, source: Source) -> DataFrame:
    """Apply a source's dedup configuration to an already-read DataFrame.

    Registry-served snapshots go through the same post-read semantics a
    direct :func:`read_source` would apply.
    """
    if source.dedup is not None:
        return _apply_dedup(df, source.dedup)
    return df


def read_sources(
    spark: SparkSession,
    sources: dict[str, Source],
    registry: ConnectionRegistry | None = None,
) -> dict[str, DataFrame]:
    """Read all sources into a mapping of alias -> DataFrame.

    Args:
        spark: Active SparkSession.
        sources: Mapping of alias -> Source config.
        registry: The scope's connection registry, for a source that names a
            connection; ``None`` when the scope sees none.

    Returns:
        Mapping of alias -> DataFrame, in the same key order as ``sources``.
    """
    return {alias: read_source(spark, alias, source, registry) for alias, source in sources.items()}


def _latest_delta_version(spark: SparkSession, location: str) -> int | None:
    """Return the latest commit version of the Delta table at ``location``.

    ``None`` when the location isn't a Delta table that can be time-travelled
    (a metastore view, for example); the read itself then reports any real
    problem, such as a missing table.
    """
    try:
        latest = resolve_delta_table(spark, location).history(1).first()
    except AnalysisException:
        logger.info(
            "Source '%s' can't be read at a Delta version; reading it unpinned, so commits "
            "made while the run is under way can be read again by the next run",
            location,
        )
        return None
    return None if latest is None else int(latest["version"])


def _read_delta(spark: SparkSession, location: str, *, pinned: bool) -> DataFrame:
    """Read a Delta table by alias or path, optionally at its current version.

    A pinned read captures the latest version once and reads at it, so every
    action on the returned frame sees the same snapshot. An unpinned read is
    resolved again by each action and sees commits made in between.
    """
    reader = spark.read.format("delta")
    if pinned:
        version = _latest_delta_version(spark, location)
        if version is not None:
            reader = reader.option("versionAsOf", version)
    return reader.table(location) if is_table_alias(location) else reader.load(location)


def _read_raw(
    spark: SparkSession,
    source: Source,
    registry: ConnectionRegistry | None = None,
    *,
    pinned: bool = False,
) -> DataFrame:
    """Read source data without applying deduplication.

    With ``pinned``, a Delta source is read at the version current when the
    read is built (see ``_read_delta``). Other source types ignore it: file
    sources are fixed by the file listing taken here, and sequences are
    generated.
    """
    # Connection-based read: resolve to an abfss:// path via the named connection.
    if source.connection:
        try:
            path = (registry or ConnectionRegistry()).location(
                source.connection, source.schema_override, source.table
            )
        except ValueError as exc:
            raise ExecutionError(
                f"Source connection '{source.connection}': {exc}",
                source_name=source.connection,
            ) from exc
        return _read_delta(spark, path, pinned=pinned)

    if source.type == "delta":
        if source.alias is None:
            raise ExecutionError("Delta source requires 'alias' to be set")
        # Table aliases (schema.table) use the metastore; file paths use load().
        if is_table_alias(source.alias):
            return _read_delta(spark, source.alias, pinned=pinned)
        from weevr.config.paths import resolve_fuse_path

        return _read_delta(spark, resolve_fuse_path(source.alias, spark), pinned=pinned)

    if source.type in FILE_SOURCE_TYPES:
        if source.path is None:
            raise ExecutionError(f"'{source.type}' source requires 'path' to be set")
        from weevr.config.paths import resolve_fuse_path

        resolved_path = resolve_fuse_path(source.path, spark)
        return spark.read.format(source.type).options(**source.options).load(resolved_path)

    if source.type == "date_sequence":
        import datetime

        if source.column is None or source.start is None or source.end is None:
            raise ExecutionError("date_sequence requires 'column', 'start', and 'end'")
        step_key = str(source.step) if source.step is not None else "day"
        interval_expr = _INTERVAL_MAP[step_key]
        try:
            start_date = datetime.date.fromisoformat(str(source.start))
            end_date = datetime.date.fromisoformat(str(source.end))
        except ValueError as exc:
            raise ExecutionError(
                f"date_sequence requires ISO-8601 dates (YYYY-MM-DD), "
                f"got start={source.start!r}, end={source.end!r}",
                cause=exc,
            ) from exc
        if start_date > end_date:
            from pyspark.sql.types import DateType

            return spark.createDataFrame([], StructType([StructField(source.column, DateType())]))
        df = spark.createDataFrame([(1,)], ["_dummy"]).select(
            F.explode(
                F.sequence(
                    F.to_date(F.lit(str(source.start))),
                    F.to_date(F.lit(str(source.end))),
                    F.expr(interval_expr),
                )
            ).alias(source.column)
        )
        return df

    if source.type == "int_sequence":
        if source.column is None:
            raise ExecutionError("int_sequence requires 'column' to be set")
        try:
            start_val = int(source.start)  # type: ignore[arg-type]
            end_val = int(source.end)  # type: ignore[arg-type]
            step_val = int(source.step) if source.step is not None else 1
        except (ValueError, TypeError) as exc:
            raise ExecutionError(
                "int_sequence requires integer start/end/step values",
                cause=exc,
            ) from exc
        if start_val > end_val:
            return spark.createDataFrame([], StructType([StructField(source.column, LongType())]))
        return spark.range(start_val, end_val + 1, step_val).withColumnRenamed("id", source.column)

    raise ExecutionError(f"Unsupported source type: '{source.type}'")


def _apply_dedup(df: DataFrame, dedup: DedupConfig, latest: Column | None = None) -> DataFrame:
    """Remove duplicate rows, keeping one row per unique key combination.

    When ``dedup.order_by`` is set, rows are ranked by that expression and only
    rank-1 rows are kept. When omitted, ``dropDuplicates`` is used which retains
    an arbitrary representative row for each key group. ``latest`` replaces
    ``order_by``: the row with its largest value is kept.
    """
    if dedup.order_by is None:
        return df.dropDuplicates(dedup.keys)

    order_col = _parse_order_col(dedup.order_by) if latest is None else latest.desc()
    window = Window.partitionBy(dedup.keys).orderBy(order_col)
    return (
        df.withColumn("__dedup_rn__", F.row_number().over(window))
        .filter(F.col("__dedup_rn__") == 1)
        .drop("__dedup_rn__")
    )


def _parse_order_col(order_by: str):  # type: ignore[return]
    """Parse an order expression like 'ts DESC' into a Spark sort Column.

    Supports an optional trailing ASC or DESC keyword. The leading expression
    is evaluated via ``F.expr`` so arbitrary SQL expressions are accepted.
    """
    stripped = order_by.strip()
    parts = stripped.rsplit(None, 1)
    if len(parts) == 2 and parts[1].upper() in ("ASC", "DESC"):
        expr_str, direction = parts[0], parts[1].upper()
    else:
        expr_str, direction = stripped, "ASC"

    col = F.expr(expr_str)
    return col.desc() if direction == "DESC" else col.asc()


def typed_watermark_col(
    watermark_column: str,
    watermark_type: str | None,
    watermark_format: str | None,
    df: DataFrame | None = None,
) -> Column:
    """Return the watermark column expression, read as its declared type.

    Without a ``watermark_format`` a text column of ``df`` is cast to the type
    (``bigint`` for ``int`` too, so a larger number isn't lost), and text that
    isn't one is null; a column of any other type is a bare reference, which
    keeps predicate pushdown. When it is set, wraps the column
    in ``try_to_timestamp`` so a string-typed source column is parsed
    against the user-supplied Spark DateTimeFormatter pattern before any
    comparison or aggregate. Only meaningful for ``timestamp`` / ``date``;
    callers are responsible for passing ``None`` on numeric watermark types.
    """
    col = F.col(watermark_column)
    if watermark_format is None:
        if df is not None and watermark_type is not None and is_text(df, col):
            return col.try_cast("bigint" if watermark_type in ("int", "long") else watermark_type)
        return col
    if watermark_type == "timestamp":
        return F.try_to_timestamp(col, F.lit(watermark_format))
    if watermark_type == "date":
        return F.try_to_timestamp(col, F.lit(watermark_format)).try_cast("date")
    raise ValueError(
        f"watermark_format is only valid with watermark_type 'timestamp' "
        f"or 'date', got {watermark_type!r}"
    )


def build_watermark_filter(
    watermark_column: str,
    watermark_type: str,
    last_value: str,
    inclusive: bool = False,
    watermark_format: str | None = None,
    df: DataFrame | None = None,
    thread_name: str | None = None,
) -> Column:
    """Build a Spark Column filter expression for watermark-based incremental reads.

    Args:
        watermark_column: Column name to filter on.
        watermark_type: One of ``timestamp``, ``date``, ``int``, ``long``.
        last_value: Serialized high-water mark value.
        inclusive: If ``True``, use ``>=`` (re-read boundary row).
            Defaults to ``False`` (strict ``>``).
        watermark_format: Optional Spark DateTimeFormatter pattern. When set,
            the column is parsed with ``try_to_timestamp(col, fmt)``
            before the comparison. Only valid with ``timestamp``/``date``
            watermark types; ignored for numeric types.
        df: The DataFrame the filter applies to. When given, the stored value
            is read per the column's actual type (canonical UTC instant, NTZ
            wall clock, or legacy driver-zone text; see :mod:`weevr.state.hwm`).
        thread_name: The thread the stored value belongs to, for error context.

    Returns:
        A Spark Column expression suitable for ``df.filter()``.
    """
    typed = typed_watermark_col(watermark_column, watermark_type, watermark_format, df)
    if df is not None:
        from_text = watermark_format is None and is_text(df, F.col(watermark_column))
        lit_val = hwm_literal(
            df, typed, watermark_type, last_value, thread_name, from_text=from_text
        )
        return typed >= lit_val if inclusive else typed > lit_val
    if watermark_type in ("timestamp", "date"):
        lit_val = F.lit(last_value).cast(watermark_type)
    elif watermark_type == "long":
        lit_val = F.lit(int(last_value)).cast("long")
    else:
        lit_val = F.lit(int(last_value))
    return typed >= lit_val if inclusive else typed > lit_val


def _require_watermark_type(load_config: LoadConfig) -> None:
    """Fail when a watermark column has no type, rather than reading everything.

    Without a type the watermark filter can't be built, so the read would
    silently return the full source on every run. Validation rejects such
    configs; this guards paths that bypass it.

    Raises:
        ExecutionError: If ``watermark_column`` is set and ``watermark_type`` isn't.
    """
    if load_config.watermark_column is not None and load_config.watermark_type is None:
        raise ExecutionError(
            f"watermark_column '{load_config.watermark_column}' is set but watermark_type "
            "is missing; the watermark filter can't be applied"
        )


def read_source_incremental(
    spark: SparkSession,
    alias: str,
    source: Source,
    load_config: LoadConfig,
    prior_state: WatermarkState | None,
    registry: ConnectionRegistry | None = None,
) -> tuple[DataFrame, str | None]:
    """Read source with watermark filter and capture new HWM.

    If ``prior_state`` is ``None`` (first run), reads all data.
    Otherwise applies a watermark filter for predicate pushdown.
    HWM is captured as ``MAX(watermark_column)`` from the source read
    (before transforms). A Delta source is read at one version, so the HWM
    and every later action on the returned frame see the same rows.

    Args:
        spark: Active SparkSession.
        alias: Logical source name.
        source: Source configuration.
        load_config: Thread-level load configuration.
        prior_state: Previously persisted watermark state, or ``None``.
        registry: The scope's connection registry, for a source that names a
            connection; ``None`` when the scope sees none.

    Returns:
        Tuple of ``(DataFrame, new_hwm_value)``. ``new_hwm_value`` is
        ``None`` if the source returned zero rows.

    Raises:
        ExecutionError: If ``watermark_column`` is set without ``watermark_type``.
    """
    _require_watermark_type(load_config)
    # Pinned: the HWM below and the later write are separate actions and must
    # see the same snapshot, or a commit in between is written above the HWM.
    df = _read_raw(spark, source, registry, pinned=True)

    # Apply watermark filter if prior state exists
    if (
        prior_state is not None
        and load_config.watermark_column is not None
        and load_config.watermark_type is not None
    ):
        filter_expr = build_watermark_filter(
            watermark_column=load_config.watermark_column,
            watermark_type=load_config.watermark_type,
            last_value=prior_state.last_value,
            inclusive=load_config.watermark_inclusive,
            watermark_format=load_config.watermark_format,
            df=df,
            thread_name=prior_state.thread_name,
        )
        df = df.filter(filter_expr)

    # Capture HWM before dedup (from filtered source)
    new_hwm: str | None = None
    if load_config.watermark_column is not None:
        new_hwm = _window_hwm(df, load_config)

        if load_config.watermark_format is not None:
            logger.debug(
                "Thread watermark_format applied: column=%s format=%s prior=%s new=%s",
                load_config.watermark_column,
                load_config.watermark_format,
                prior_state.last_value if prior_state else None,
                new_hwm,
            )

    # Apply dedup after HWM capture
    if source.dedup is not None:
        latest: Column | None = None
        if load_config.watermark_column is not None:
            # The load requires the watermark as the order; read as its type, as
            # the mark is, so that the row the mark passes is the row kept.
            latest = typed_watermark_col(
                load_config.watermark_column,
                load_config.watermark_type,
                load_config.watermark_format,
                df,
            )
        df = _apply_dedup(df, source.dedup, latest)

    return df, new_hwm


def compute_generic_cdc_hwm(df: DataFrame, load_config: LoadConfig) -> str | None:
    """High-water mark of a generic CDC change window: max of the typed column.

    Window-scale. Run this against the persisted window when one exists, so
    the aggregate reads the cache rather than the source. The value matches
    the applied rows because the window's read is pinned to one Delta
    version, not because of the cache.
    """
    if load_config.watermark_column is None:
        return None
    return _window_hwm(df, load_config)


def _window_hwm(df: DataFrame, load_config: LoadConfig) -> str | None:
    """The new high-water mark of a window that has a watermark column.

    Raises:
        StateError: If a text column without a ``watermark_format`` holds values
            and none of them is one of the watermark type. With no mark to store,
            every run would load the whole source again.
    """
    name, kind = str(load_config.watermark_column), load_config.watermark_type
    pattern = load_config.watermark_format
    typed = typed_watermark_col(name, kind, pattern, df)
    from_text = pattern is None and is_text(df, F.col(name))
    if from_text and kind == "timestamp":
        found = max_text_hwm(df, F.col(name), typed)
    else:
        found = max_hwm(df, typed)
    if found is None and from_text and df.filter(F.col(name).isNotNull()).limit(1).count():
        remedy = ", or set load.watermark_format" if kind in ("timestamp", "date") else ""
        raise StateError(
            f"No value of the watermark column '{name}' can be read as {kind}; "
            f"correct load.watermark_type{remedy}"
        )
    return found


def _read_cdf_snapshot(spark: SparkSession, alias: str, latest: Row) -> DataFrame:
    """Read a table's ``latest`` history row as inserts, for a first Change Data Feed run.

    A change feed read needs a starting version, and version 0 only works if
    the feed was on from creation with nothing vacuumed. The snapshot gives a
    first run the current state for any table, and its version is where the
    next run's feed read starts.
    """
    reader = spark.read.format("delta").option("versionAsOf", latest["version"])
    df = reader.table(alias) if is_table_alias(alias) else reader.load(alias)
    return (
        df.withColumn("_change_type", F.lit("insert"))
        .withColumn("_commit_version", F.lit(latest["version"]).cast("long"))
        .withColumn("_commit_timestamp", F.lit(latest["timestamp"]))
    )


def read_cdc_source(
    spark: SparkSession,
    source: Source,
    cdc_config: CdcConfig,
    last_version: int | None = None,
    *,
    load_config: LoadConfig | None = None,
    prior_state: WatermarkState | None = None,
    registry: ConnectionRegistry | None = None,
    compute_hwm: bool = True,
) -> tuple[DataFrame, str | None]:
    """Read a CDC source, optionally narrowed by a watermark filter.

    For ``preset=delta_cdf``, reads with Delta Change Data Feed options,
    or the current snapshot as inserts when ``last_version`` is ``None``
    (no rows when nothing is newer than ``last_version``);
    the second tuple element is always ``None`` because CDF version
    capture is performed by the executor against ``_commit_version``.

    For generic CDC (explicit ``operation_column``), reads the source
    normally since change flags are already in the data. When
    ``load_config.watermark_column`` is set and ``prior_state`` is
    provided, applies a watermark filter built by
    ``build_watermark_filter`` (matching ``incremental_watermark``
    semantics) and captures ``MAX(watermark_column)`` from the filtered
    DataFrame *before* operation routing — delete rows participate in
    the HWM aggregate so append-only CDC history tables advance their
    window past delete events. An empty filtered window (or empty
    first-run source) yields ``new_hwm = None`` so the executor can
    skip ``save_watermark`` and leave prior state untouched.

    Args:
        spark: Active SparkSession.
        source: Source configuration (must be Delta for CDF preset).
        cdc_config: CDC configuration with preset or explicit mapping.
        last_version: Last processed CDF commit version. If provided,
            reads changes starting from ``last_version + 1``; if ``None``,
            reads the current snapshot. Only meaningful for the CDF
            preset path.
        load_config: Thread-level load configuration. Required for
            generic-CDC watermark composition; ignored for the CDF
            preset.
        prior_state: Previously persisted watermark state, or ``None``
            for the first run. Only consulted when ``load_config`` has
            a ``watermark_column``.
        registry: The scope's connection registry, for a source that names a
            connection; ``None`` when the scope sees none.
        compute_hwm: When False the generic-preset HWM aggregation is
            skipped; the caller recomputes via :func:`compute_generic_cdc_hwm`
            against its persisted window.

    Returns:
        Tuple of ``(DataFrame, new_hwm_value)``. ``new_hwm_value`` is
        ``None`` for the CDF preset, for generic CDC without
        ``watermark_column``, or when the (filtered) source is empty.
    """
    if cdc_config.preset == "delta_cdf":
        if source.type != "delta" or source.alias is None:
            raise ExecutionError("Delta CDF preset requires a Delta source with 'alias' set")

        latest = resolve_delta_table(spark, source.alias).history(1).first()
        if latest is None:
            raise ExecutionError(f"Delta source '{source.alias}' has no commit history")
        if last_version is None:
            return _read_cdf_snapshot(spark, source.alias, latest), None
        if last_version > latest["version"]:
            raise ExecutionError(
                f"Stored version {last_version} for Delta source '{source.alias}' is ahead of "
                f"its latest version {latest['version']}. The source was likely recreated or "
                "restored; seed or reset the thread's watermark before running it again."
            )
        if last_version == latest["version"]:
            # Delta rejects a starting version past the latest commit
            return _read_cdf_snapshot(spark, source.alias, latest).limit(0), None
        # Bounded at the version captured above, so a commit landing while
        # the run is under way is left for the next run.
        reader = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", last_version + 1)
            .option("endingVersion", latest["version"])
        )
        if is_table_alias(source.alias):
            return reader.table(source.alias), None
        return reader.load(source.alias), None

    # Generic CDC: read source normally; change flags are in the data. The
    # read is pinned to one Delta version, so the HWM and the merge see the
    # same rows.
    if load_config is not None:
        _require_watermark_type(load_config)
    df = _read_raw(spark, source, registry, pinned=True)

    # Apply watermark filter on subsequent runs (matches read_source_incremental).
    if (
        load_config is not None
        and load_config.watermark_column is not None
        and load_config.watermark_type is not None
        and prior_state is not None
    ):
        filter_expr = build_watermark_filter(
            watermark_column=load_config.watermark_column,
            watermark_type=load_config.watermark_type,
            last_value=prior_state.last_value,
            inclusive=load_config.watermark_inclusive,
            watermark_format=load_config.watermark_format,
            df=df,
            thread_name=prior_state.thread_name,
        )
        df = df.filter(filter_expr)

    # Capture HWM from the filtered DataFrame *before* operation routing
    # so D rows still advance the window (DEC-003). Callers that persist
    # the window pass compute_hwm=False and compute it from the persisted
    # frame instead, so the aggregate runs against the cache.
    new_hwm: str | None = None
    if compute_hwm and load_config is not None and load_config.watermark_column is not None:
        new_hwm = compute_generic_cdc_hwm(df, load_config)

        if load_config.watermark_format is not None:
            logger.debug(
                "Thread watermark_format applied: column=%s format=%s prior=%s new=%s",
                load_config.watermark_column,
                load_config.watermark_format,
                prior_state.last_value if prior_state else None,
                new_hwm,
            )

    return df, new_hwm
