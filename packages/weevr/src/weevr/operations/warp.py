"""Warp enforcement, warp-only column append, pre-initialization, and auto-generation."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.delta import probe_delta_table_exists
from weevr.errors import ExecutionError, WarpEnforcementError
from weevr.model.warp import WarpColumn, WarpConfig
from weevr.operations.safe_cast import check_setting
from weevr.operations.table_storage import TableLayout, create_table
from weevr.operations.target_handle import CommitStamp

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from weevr.model.warp import DriftReport, EffectiveWarp

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Warp Enforcement (Task 10)
# ---------------------------------------------------------------------------


def enforce_warp(
    df: DataFrame,
    warp: WarpConfig,
    mode: str,
    engine_columns: list[str] | None = None,
    warp_only_columns: list[str] | None = None,
) -> list[dict[str, str]]:
    """Validate a DataFrame against a warp contract.

    Checks for missing columns, type mismatches, and nullable violations
    among warp-declared columns. Engine-managed and warp-only columns
    are excluded from checks.

    Args:
        df: DataFrame to validate.
        warp: Warp config with column declarations.
        mode: What a violation does ('abort', 'warn', 'ignore').
        engine_columns: Engine-managed column names to exclude from checks.
        warp_only_columns: Warp-only column names to exclude from the
            missing-column check (they will be appended after enforcement).

    Returns:
        List of finding dicts. Empty if no issues found.

    Raises:
        WarpEnforcementError: If mode is 'abort' and violations exist.
    """
    if mode == "ignore":
        return []

    # Names that differ only in case are one column, as they are to Spark and Delta.
    engine_set = {name.lower() for name in engine_columns or []}
    warp_only_set = {name.lower() for name in warp_only_columns or []}
    df_fields = {field.name.lower(): field for field in df.schema.fields}

    # Findings are buffered per column so the batched nullable probe can
    # slot its results back in declaration order, interleaved with the
    # schema-side findings exactly as the per-column loop would emit them.
    column_slots: list[list[dict[str, str]]] = []
    null_check_slots: list[tuple[str, list[dict[str, str]]]] = []

    for col in warp.columns:
        # Skip engine-managed columns
        if col.name.lower() in engine_set:
            continue

        # Skip warp-only columns (will be appended after enforcement)
        if col.name.lower() in warp_only_set:
            continue

        slot: list[dict[str, str]] = []
        column_slots.append(slot)

        if col.name.lower() not in df_fields:
            slot.append(
                {
                    "type": "missing_column",
                    "column": col.name,
                    "expected": col.type,
                    "actual": "absent",
                }
            )
            continue

        df_field = df_fields[col.name.lower()]

        # Type comparison: normalize Spark type strings
        expected_type = col.type.lower()
        actual_type = df_field.dataType.simpleString().lower()
        if expected_type != actual_type:
            slot.append(
                {
                    "type": "type_mismatch",
                    "column": col.name,
                    "expected": col.type,
                    "actual": df_field.dataType.simpleString(),
                }
            )

        # Nullable check candidates: probed together below, one action
        if not col.nullable:
            null_check_slots.append((col.name, slot))

    # Single aggregation pass for all non-nullable columns. max(isNull)
    # yields True when any null exists, False when none do, and NULL on
    # an empty DataFrame — only True is a violation.
    if null_check_slots:
        exprs = [
            F.max(F.col(name).isNull()).alias(name)
            for name in dict.fromkeys(name for name, _ in null_check_slots)
        ]
        null_row = df.agg(*exprs).collect()[0]
        for name, slot in null_check_slots:
            if null_row[name]:
                slot.append(
                    {
                        "type": "nullable_violation",
                        "column": name,
                        "expected": "non-nullable",
                        "actual": "contains nulls",
                    }
                )

    findings: list[dict[str, str]] = [f for slot in column_slots for f in slot]

    if findings and mode == "abort":
        summary = ", ".join(f"{f['column']} ({f['type']})" for f in findings[:3])
        suffix = f" and {len(findings) - 3} more" if len(findings) > 3 else ""
        raise WarpEnforcementError(
            f"Warp contract violation: {len(findings)} finding(s): {summary}{suffix}",
            findings=findings,
        )

    if findings and mode == "warn":
        for f in findings:
            logger.warning(
                "Warp finding [%s]: column '%s' expected %s, got %s",
                f["type"],
                f["column"],
                f["expected"],
                f["actual"],
            )

    return findings


# ---------------------------------------------------------------------------
# Warp-only column append (Task 12)
# ---------------------------------------------------------------------------


def check_warp_defaults(spark: SparkSession, warp: WarpConfig) -> None:
    """Stop when a column's default can't be cast to its type, before anything is read.

    Raises:
        ExecutionError: With ``E138``.
    """
    for col in warp.columns:
        if col.default is not None:
            kind = _parse_spark_type(col.type)
            check_setting(spark.range(1), col.default, kind, col.name, "The warp's default")


def append_warp_only_columns(
    df: DataFrame,
    warp_only: list[WarpColumn],
    table: T.StructType | None = None,
) -> DataFrame:
    """Append warp-declared columns absent from the DataFrame.

    For each warp-only column, adds a column with the declared default
    value (or null) cast to the declared type.

    Args:
        df: Input DataFrame.
        warp_only: WarpColumn instances to append.
        table: The existing target table's schema. A null for a column it has
            takes the table's type, which a null always fits.

    Returns:
        DataFrame with warp-only columns appended.
    """
    existing = {field.name.lower() for field in df.schema.fields}
    stored = {field.name.lower(): field.dataType for field in table or []}
    added: dict[str, Column] = {}
    for col in warp_only:
        name = col.name.lower()
        if name in existing:
            continue
        spark_type = _parse_spark_type(col.type)
        if col.default is None:
            spark_type = stored.get(name, spark_type)
        added[col.name] = F.lit(col.default).try_cast(spark_type)
    return df.withColumns(added) if added else df


# ---------------------------------------------------------------------------
# Pre-initialization (Task 13)
# ---------------------------------------------------------------------------


def pre_initialize_table(
    spark: SparkSession,
    target_path: str,
    effective_warp: EffectiveWarp,
    layout: TableLayout | None = None,
    stamp: CommitStamp | None = None,
) -> bool:
    """Create an empty Delta table from the effective warp schema.

    No-op if the table already exists at the target path.

    Args:
        spark: Active SparkSession.
        target_path: Path or alias of the Delta table to create.
        effective_warp: Effective warp with all column declarations.
        layout: What the table is created with.
        stamp: Lineage stamp for the commit that creates it.

    Returns:
        True if a table was created, False if it already existed.
    """
    # A probe that fails (auth, network, permissions) propagates: it is no answer.
    if probe_delta_table_exists(spark, target_path):
        logger.debug("Table already exists at %s, skipping pre-init", target_path)
        return False

    schema = warp_table_schema(effective_warp)
    lacking = layout.missing_columns(schema.names) if layout is not None else []
    if lacking:
        raise ExecutionError(
            f"warp_init creates '{target_path}' from its warp, which doesn't declare the "
            f"partition_by or storage.cluster_by columns {', '.join(lacking)}; add them to the warp"
        )
    empty_df = spark.createDataFrame([], schema)
    create_table(spark, empty_df, target_path, layout, stamp=stamp)
    logger.info("Pre-initialized Delta table at %s from warp", target_path)
    return True


def warp_table_schema(effective_warp: EffectiveWarp) -> T.StructType:
    """Build a Spark StructType from the effective warp.

    Args:
        effective_warp: Effective warp with declared, warp-only, and engine columns.

    Returns:
        Spark StructType for the table schema.
    """
    fields: list[T.StructField] = []

    # Declared + warp-only columns (from warp definitions)
    all_warp_cols = effective_warp.declared + effective_warp.warp_only
    seen: set[str] = set()
    for col in all_warp_cols:
        if col.name in seen:
            continue
        seen.add(col.name)
        spark_type = _parse_spark_type(col.type)
        fields.append(T.StructField(col.name, spark_type, nullable=col.nullable))

    # Engine columns (default to string, nullable)
    for col_name in effective_warp.engine:
        if col_name not in seen:
            seen.add(col_name)
            fields.append(T.StructField(col_name, T.StringType(), nullable=True))

    return T.StructType(fields)


# ---------------------------------------------------------------------------
# Auto-generation (Task 14)
# ---------------------------------------------------------------------------


def auto_generate_warp(
    df: DataFrame,
    warp: WarpConfig | None,
    drift_report: DriftReport | None,
    target_name: str,
    output_dir: str | Path,
    mark_new: bool = False,
) -> bool:
    """Write or update a .warp YAML file from pipeline output.

    Generates a warp with auto_generated: true. When new columns are added
    to the target and a warp already exists, they are marked with
    discovered: true, and a column the run widened with widened: true. The
    markers, defaults and descriptions the warp has are kept.

    Args:
        df: DataFrame whose schema to capture.
        warp: Existing warp (if updating), or None (if generating).
        drift_report: Drift report with extra column info.
        target_name: Target table name for the output file.
        output_dir: Directory to write the .warp file to.
        mark_new: Whether to mark the columns the existing warp lacks.

    Returns:
        True if the file was written, False on failure.
    """
    try:
        columns = _columns_from_schema(df.schema)

        widened = drift_report.widened_columns if drift_report is not None else []
        for path in widened:
            if (grown := _column_of(path, columns)) is not None:
                grown["widened"] = True
        if warp is not None:
            _keep_curation(columns, warp)
            existing_names = {col.name.lower() for col in warp.columns}
            for col_data in columns:
                name = col_data["name"].lower()
                if mark_new and drift_report is not None and name not in existing_names:
                    col_data["discovered"] = True

        output_path = Path(output_dir) / f"{target_name}.warp"
        _write_warp_yaml(output_path, columns)
        logger.info("Auto-generated warp: %s", output_path)
        return True
    except Exception:
        logger.warning("Failed to auto-generate warp for %s", target_name, exc_info=True)
        return False


def _column_of(path: str, columns: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The column a dotted path is in: the longest name it starts with, as names can have dots."""
    within = [c for c in columns if f"{path}.".lower().startswith(f"{c['name']}.".lower())]
    return max(within, key=lambda c: len(c["name"]), default=None)


def _keep_curation(columns: list[dict[str, Any]], warp: WarpConfig) -> None:
    """Carry over what a warp says about its columns besides their name, type and nullability."""
    known = {col.name.lower(): col for col in warp.columns}
    for col_data in columns:
        existing = known.get(col_data["name"].lower())
        if existing is None:
            continue
        for key in ("default", "description"):
            if getattr(existing, key) is not None:
                col_data[key] = getattr(existing, key)
        for marker in ("discovered", "widened"):
            if getattr(existing, marker):
                col_data[marker] = True


def _columns_from_schema(schema: T.StructType) -> list[dict[str, Any]]:
    """Extract column definitions from a Spark schema.

    Args:
        schema: Spark StructType to extract from.

    Returns:
        List of column definition dicts.
    """
    columns: list[dict[str, Any]] = []
    for field in schema.fields:
        col: dict[str, Any] = {
            "name": field.name,
            "type": field.dataType.simpleString(),
            "nullable": field.nullable,
        }
        columns.append(col)
    return columns


def _write_warp_yaml(path: Path, columns: list[dict[str, Any]]) -> None:
    """Write a .warp YAML file.

    Args:
        path: Output file path.
        columns: Column definition dicts.
    """
    import yaml

    data: dict[str, Any] = {
        "kind": "warp",
        "config_version": "2.0",
        "auto_generated": True,
        "columns": columns,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        yaml.safe_dump(data, f, default_flow_style=False, sort_keys=False)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

# Mapping of simple Spark type strings to their DataType classes.
_SIMPLE_TYPES: dict[str, T.DataType] = {
    "string": T.StringType(),
    "bigint": T.LongType(),
    "long": T.LongType(),
    "int": T.IntegerType(),
    "integer": T.IntegerType(),
    "short": T.ShortType(),
    "smallint": T.ShortType(),
    "byte": T.ByteType(),
    "tinyint": T.ByteType(),
    "float": T.FloatType(),
    "double": T.DoubleType(),
    "boolean": T.BooleanType(),
    "date": T.DateType(),
    "timestamp": T.TimestampType(),
    "binary": T.BinaryType(),
}


def _parse_spark_type(type_str: str) -> T.DataType:
    """Parse a Spark SQL type string into a DataType.

    Handles simple types (string, bigint, etc.) and parameterized types
    (decimal(18,2)).

    Args:
        type_str: Spark SQL type string.

    Returns:
        Corresponding PySpark DataType.
    """
    normalized = type_str.strip().lower()

    if normalized in _SIMPLE_TYPES:
        return _SIMPLE_TYPES[normalized]

    # Handle decimal(precision, scale)
    if normalized.startswith("decimal"):
        import re

        match = re.match(r"decimal\((\d+),\s*(\d+)\)", normalized)
        if match:
            return T.DecimalType(int(match.group(1)), int(match.group(2)))
        return T.DecimalType()

    # Fallback for complex types (array, map, struct).
    # _parse_datatype_string is a private PySpark API — guard against
    # removal or signature changes across PySpark versions.
    try:
        from pyspark.sql.types import _parse_datatype_string  # type: ignore[attr-defined]

        return _parse_datatype_string(type_str)
    except Exception as exc:
        raise ValueError(
            f"Unsupported Spark type '{type_str}'. Supported simple types: "
            f"{', '.join(sorted(_SIMPLE_TYPES))} and decimal(p,s)."
        ) from exc
