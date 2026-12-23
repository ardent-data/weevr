"""Column set resolution engine — resolves named column mappings from various sources."""

from __future__ import annotations

import logging
from collections import Counter
from typing import TYPE_CHECKING, Any

import yaml
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from weevr.config.connection_registry import ConnectionRegistry
from weevr.errors import failure_reason
from weevr.errors.exceptions import ConfigError, ExecutionError
from weevr.model.column_set import ColumnSet
from weevr.model.source import Source
from weevr.operations.readers import read_source
from weevr.telemetry.results import ColumnSetResult
from weevr.telemetry.span import SpanStatus

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from weevr.telemetry.collector import SpanCollector

logger = logging.getLogger("weevr.engine.column_sets")


def resolve_column_set(
    spark: SparkSession,
    name: str,
    column_set: ColumnSet,
    resolved_params: dict[str, Any],
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
    registry: ConnectionRegistry | None = None,
) -> dict[str, str] | None:
    """Resolve a single column set to a from→to mapping dict.

    Supports three resolution paths:

    - **param**: read the mapping dict directly from ``resolved_params``.
    - **delta source**: call ``read_source()``, apply an optional filter,
      select the from/to columns, and collect rows into a dict.
    - **yaml source**: read the file's list of rows into a DataFrame of
      string columns, then filter, select, and collect as for Delta.

    Args:
        spark: Active SparkSession (used for source-backed column sets).
        name: Column set name, used in log and error messages.
        column_set: Column set definition with source or param reference.
        resolved_params: Runtime notebook parameters already resolved.
        collector: Optional span collector for telemetry.
        parent_span_id: Optional parent span ID for span hierarchy.
        registry: The scope's connection registry, for a source that names a
            connection; ``None`` when the scope sees none.

    Returns:
        Mapping of from-column name to to-column name, or ``None`` when
        ``on_failure="ignore"`` and the source is empty or unreadable.

    Raises:
        ConfigError: If a param value is not a dict, a param key is missing, or
            duplicate from-column values are found in the source.
        ExecutionError: If the source cannot be read and ``on_failure="abort"``,
            or if the source is empty and ``on_failure="abort"``.
    """
    span = None
    if collector:
        span = collector.start_span(f"column_set:resolve:{name}", parent_span_id=parent_span_id)
        span.set_attribute("weevr.column_set.name", name)

    try:
        result = _resolve(spark, name, column_set, resolved_params, registry)

        if span:
            mappings_loaded = len(result) if result is not None else 0
            source_type = (
                "param"
                if column_set.param is not None
                else (column_set.source.type if column_set.source is not None else "unknown")
            )
            span.set_attribute("weevr.column_set.source_type", source_type)
            span.set_attribute("weevr.column_set.mappings_loaded", mappings_loaded)
            span.set_attribute("weevr.column_set.skipped", result is None)
            collector.add_span(span.finish(SpanStatus.OK))  # type: ignore[union-attr]

        return result

    except Exception as exc:
        if span:
            reason = failure_reason(exc)
            span.add_event("error", {"weevr.event.message": reason})
            collector.add_span(span.finish(SpanStatus.ERROR, reason))  # type: ignore[union-attr]
        raise


def _resolve(
    spark: SparkSession,
    name: str,
    column_set: ColumnSet,
    resolved_params: dict[str, Any],
    registry: ConnectionRegistry | None = None,
) -> dict[str, str] | None:
    """Internal resolution logic, separate from telemetry concerns."""
    if column_set.param is not None:
        return _resolve_from_param(name, column_set, resolved_params)

    # Source-backed resolution
    if column_set.source is None:
        raise ExecutionError(f"Column set '{name}' has no source or param defined")
    return _resolve_from_source(spark, name, column_set, registry)


def _resolve_from_param(
    name: str,
    column_set: ColumnSet,
    resolved_params: dict[str, Any],
) -> dict[str, str]:
    """Resolve a column set from a runtime notebook parameter.

    Args:
        name: Column set name for error messages.
        column_set: Column set with ``param`` set.
        resolved_params: Runtime parameter values keyed by name.

    Returns:
        The mapping dict from the resolved parameter.

    Raises:
        ConfigError: If the param key is missing or the value is not a dict.
    """
    param_name = column_set.param
    if param_name is None:
        raise ExecutionError(f"Column set '{name}' param reference is missing")

    if param_name not in resolved_params:
        raise ConfigError(
            f"Column set '{name}': param '{param_name}' not found in resolved_params",
            config_key=param_name,
        )

    value = resolved_params[param_name]
    if not isinstance(value, dict):
        raise ConfigError(
            f"Column set '{name}': param '{param_name}' must be a dict, got {type(value).__name__}",
            config_key=param_name,
        )

    return dict(value)


def _read_yaml_rows(spark: SparkSession, path: str | None, required: list[str]) -> DataFrame:
    """Read a YAML column-set file into a DataFrame of string columns.

    The file is a YAML list of mappings, one per row. The columns are the
    union of every row's keys (plus ``required``); every value is a string,
    and a key a row lacks is null. An empty file or empty list is no rows.

    Args:
        spark: Active SparkSession; reads the file wherever a file source can.
        path: Location of the YAML file.
        required: Keys every row must carry (the from and to columns).

    Returns:
        A DataFrame with one row per list entry.

    Raises:
        ExecutionError: If the path is unset or names more than one file, or
            the document is not a list of mappings that carry ``required``
            with non-null values and keys that stay distinct as strings.
        yaml.YAMLError: If the file is not valid YAML.
    """
    if path is None:
        raise ExecutionError("YAML column set requires 'path' to be set")
    from weevr.config.paths import resolve_fuse_path

    files = spark.read.text(resolve_fuse_path(path, spark), wholetext=True).collect()
    if len(files) > 1:
        raise ExecutionError(f"YAML column set path '{path}' must name a single file")
    document = yaml.safe_load(files[0][0]) if files else None
    if document is None:
        document = []
    if not isinstance(document, list):
        raise ExecutionError(
            f"YAML column set file '{path}' must be a list of rows, got {type(document).__name__}"
        )

    columns = list(required)
    rows: list[dict[str, Any]] = []
    for index, entry in enumerate(document):
        if not isinstance(entry, dict):
            raise ExecutionError(
                f"YAML column set file '{path}': row {index} must be a mapping, "
                f"got {type(entry).__name__}"
            )
        row = {str(key): value for key, value in entry.items()}
        if len(row) != len(entry):
            counts = Counter(str(key) for key in entry)
            keys = sorted(key for key, count in counts.items() if count > 1)
            raise ExecutionError(
                f"YAML column set file '{path}': row {index} has keys that collide as "
                f"strings: {keys}"
            )
        missing = [key for key in required if key not in row]
        if missing:
            raise ExecutionError(
                f"YAML column set file '{path}': row {index} is missing {missing} "
                f"(YAML reads unquoted keys such as on, yes, and no as true or false; "
                f"put such a key in quotes)"
            )
        nulls = [key for key in required if row[key] is None]
        if nulls:
            raise ExecutionError(
                f"YAML column set file '{path}': row {index} has a null value for {nulls}"
            )
        columns.extend(key for key in row if key not in columns)
        rows.append(row)

    schema = StructType([StructField(column, StringType()) for column in columns])
    values = [
        tuple(None if row.get(column) is None else str(row[column]) for column in columns)
        for row in rows
    ]
    return spark.createDataFrame(values, schema)


def _unresolved(
    name: str, on_failure: str, message: str, cause: Exception | None = None
) -> dict[str, str] | None:
    """Apply ``on_failure`` to a column set whose mapping can't be read.

    Args:
        name: The column set's name.
        on_failure: ``abort``, ``warn`` or ``ignore``.
        message: What went wrong.
        cause: The exception behind it, if any.

    Returns:
        An empty mapping under ``warn``; ``None`` under ``ignore``, which skips
        the rename and leaves only a debug line.

    Raises:
        ExecutionError: Under ``abort``.
    """
    if on_failure == "abort":
        raise ExecutionError(message, cause=cause, source_name=name) from cause
    if on_failure == "warn":
        logger.warning(message)
        return {}
    logger.debug(message)
    return None


def _resolve_from_source(
    spark: SparkSession,
    name: str,
    column_set: ColumnSet,
    registry: ConnectionRegistry | None = None,
) -> dict[str, str] | None:
    """Resolve a column set by reading a Delta or YAML source.

    Delta sources go through ``read_source``; a YAML file is read by
    ``_read_yaml_rows``. Both then share the filter, select, empty-rows,
    duplicate, and ``on_failure`` handling.

    Args:
        spark: Active SparkSession.
        name: Column set name for error messages.
        column_set: Column set with ``source`` set.
        registry: The scope's connection registry, for a source that names a
            connection; ``None`` when the scope sees none.

    Returns:
        Resolved mapping dict, an empty dict (on_failure=warn), or
        ``None`` (on_failure=ignore).

    Raises:
        ConfigError: If duplicate from-column values are detected.
        ExecutionError: If reading fails and on_failure=abort, or if the
            source is empty and on_failure=abort.
    """
    cs = column_set.source
    if cs is None:
        raise ExecutionError(f"Column set '{name}' source is not defined")

    on_failure = column_set.on_failure

    try:
        if cs.connection is not None:
            source = Source(
                type=cs.type,
                connection=cs.connection,
                schema=cs.schema_override,
                table=cs.table,
            )
            df = read_source(spark, name, source, registry=registry)
        elif cs.type == "yaml":
            df = _read_yaml_rows(spark, cs.path, [cs.from_column, cs.to_column])
        else:
            source = Source(type=cs.type, alias=cs.alias, path=cs.path)
            df = read_source(spark, name, source, registry=registry)

        if cs.filter:
            df = df.filter(F.expr(cs.filter))

        df = df.select(cs.from_column, cs.to_column)
        rows = df.collect()

    except ConfigError:
        raise
    except Exception as exc:
        # An ExecutionError from read_source is wrapped too, so the message names
        # the column set in a config that has many.
        return _unresolved(
            name, on_failure, f"Failed to resolve column set '{name}': {exc}", cause=exc
        )

    if not rows:
        return _unresolved(name, on_failure, f"Column set '{name}': source returned 0 rows (empty)")

    # Build the mapping and check for duplicate from-column values
    mapping: dict[str, str] = {}
    for row in rows:
        from_val = row[cs.from_column]
        to_val = row[cs.to_column]
        if from_val in mapping:
            raise ConfigError(
                f"Column set '{name}': duplicate from-column value '{from_val}' — "
                "each source name must appear at most once (one-to-one invariant)"
            )
        mapping[from_val] = to_val

    return mapping


def materialize_column_sets(
    spark: SparkSession,
    column_sets: dict[str, ColumnSet],
    resolved_params: dict[str, Any],
    collector: SpanCollector | None = None,
    parent_span_id: str | None = None,
    registry: ConnectionRegistry | None = None,
) -> tuple[dict[str, dict[str, str]], list[ColumnSetResult]]:
    """Resolve all column sets and return them as a name→mapping dict.

    Column sets where resolution returns ``None`` (``on_failure="ignore"``) are
    excluded from the resolved mappings but still appear in the results list
    with ``skipped=True``.

    Args:
        spark: Active SparkSession.
        column_sets: Mapping of column set name to definition.
        resolved_params: Runtime notebook parameters already resolved.
        collector: Optional span collector for telemetry.
        parent_span_id: Optional parent span ID for span hierarchy.
        registry: The scope's connection registry, for a source that names a
            connection; ``None`` when the scope sees none.

    Returns:
        Tuple of (resolved mappings dict, list of ColumnSetResult).
    """
    resolved_mappings: dict[str, dict[str, str]] = {}
    results: list[ColumnSetResult] = []

    for name, column_set in column_sets.items():
        source_type = (
            "param"
            if column_set.param is not None
            else (column_set.source.type if column_set.source is not None else "unknown")
        )
        resolved = resolve_column_set(
            spark,
            name,
            column_set,
            resolved_params,
            collector=collector,
            parent_span_id=parent_span_id,
            registry=registry,
        )
        skipped = resolved is None
        if resolved is not None:
            resolved_mappings[name] = resolved
        results.append(
            ColumnSetResult(
                name=name,
                source_type=source_type,
                mappings_loaded=len(resolved) if resolved else 0,
                skipped=skipped,
            )
        )

    return resolved_mappings, results
