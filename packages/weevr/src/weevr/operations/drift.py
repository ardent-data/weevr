"""Drift between a thread's output and its target table: detection and handling."""

from __future__ import annotations

import logging
from collections.abc import Collection, Sequence
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors import SchemaDriftError
from weevr.model.drift import DriftConfig
from weevr.model.warp import DriftReport
from weevr.operations.type_fit import TypeMismatch, conformed, same_type, type_mismatches
from weevr.operations.value_fit import Retype, castable
from weevr.operations.writers import quote_identifier
from weevr.telemetry.results import DriftOutcome

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DriftBaseline:
    """What the output is compared with.

    Attributes:
        table: The existing table's schema, or None when there is no table yet.
        warp: The warp's column names, or None when no warp applies.
    """

    table: StructType | None = None
    warp: Sequence[str] | None = None


def new_columns(
    columns: Sequence[str],
    drift: DriftConfig,
    baseline: DriftBaseline,
    engine_columns: Collection[str] = (),
) -> list[str]:
    """The output columns that count as new, in their order.

    A column is new when the table doesn't have it, so an incomplete warp
    never costs a stored column its values. The warp decides when there is no
    table yet. Under ``columns: abort`` a column either one lacks is new.

    Args:
        columns: The output's columns.
        drift: The target's drift settings.
        baseline: The table and warp to compare with.
        engine_columns: Columns weevr generates, which are never drift.

    Returns:
        The new columns; none when there is nothing to compare with.
    """
    known = [set(baseline.table.names)] if baseline.table is not None else []
    if baseline.warp is not None and (not known or drift.columns == "abort"):
        known.append(set(baseline.warp))
    managed = set(engine_columns)
    return [c for c in columns if c not in managed and any(c not in names for names in known)]


def handle_drift(
    df: DataFrame,
    drift: DriftConfig,
    baseline: DriftBaseline,
    engine_columns: Collection[str] = (),
) -> tuple[DataFrame, DriftReport]:
    """Apply a target's ``drift`` settings to the output's columns and types.

    New columns (see :func:`new_columns`) are left out, kept for the write to
    add, or stop the thread. Table columns the output lacks are added as null,
    or stop the thread under ``abort``. A column the warp lists isn't missing:
    it gets the warp's default later. A column whose type the table's can't
    hold stops the thread under ``data_type: abort``, or when its values can't be
    tested one by one (a nested column); otherwise it is listed in the report for
    the caller to settle. :func:`conform_types` casts the ones that fit.

    Args:
        df: The output, mapped to the target's columns.
        drift: The target's drift settings.
        baseline: The table and warp to compare with.
        engine_columns: Columns weevr generates or a writer adds, which are
            never drift.

    Returns:
        The frame to write and the report of what was found and done.

    Raises:
        SchemaDriftError: With ``E127``, when drift is found under ``abort``.
    """
    df, report = _handle_columns(df, drift, baseline, engine_columns)
    if baseline.table is not None:
        mismatches = _type_mismatches(df, baseline.table, drift, engine_columns)
        report.type_mismatches = [m.path for m in mismatches]
        unsettled = mismatches
        if drift.data_type != "abort":
            testable = {c.name for c in castable(df, retyped_columns(df, baseline.table, report))}
            unsettled = [m for m in mismatches if m.path not in testable]
        if unsettled:
            raise _types_aborted(unsettled, report, drift)
    return df, report


def retyped_columns(df: DataFrame, table: StructType, report: DriftReport) -> list[Retype]:
    """The output columns whose type doesn't fit, with both types."""
    stored = {field.name: field.dataType for field in table}
    return [
        Retype(field.name, field.dataType, stored[field.name])
        for field in df.schema
        if field.name in report.type_mismatches
    ]


def _handle_columns(
    df: DataFrame, drift: DriftConfig, baseline: DriftBaseline, engine_columns: Collection[str]
) -> tuple[DataFrame, DriftReport]:
    """Apply ``drift.columns`` to new and missing columns."""
    extra = new_columns(df.columns, drift, baseline, engine_columns)
    settled = {*df.columns, *engine_columns, *(baseline.warp or ())}
    absent = [f for f in baseline.table.fields if f.name not in settled] if baseline.table else []
    missing = [field.name for field in absent]
    if not extra and not missing:
        return df, DriftReport.empty()

    report = DriftReport(
        extra_columns=extra,
        missing_columns=missing,
        baseline_source="table" if baseline.table is not None else "warp",
    )
    if drift.columns == "abort":
        raise _aborted(report)

    if extra:
        report.outcomes.append(_columns_outcome(drift, drift.columns, extra))
        report.diagnostics.append(_new_columns_diagnostic(extra, drift))
        if drift.columns == "discard":
            df = df.drop(*extra)
    if missing:
        report.outcomes.append(_columns_outcome(drift, "set_null", missing))
        report.diagnostics.append(
            diagnostic(
                "E129",
                f"the output lacks {_listed(missing)}, which the target has; written as null",
                expected=missing,
            )
        )
        df = df.withColumns({f.name: F.lit(None).cast(f.dataType) for f in absent})
    for problem in report.diagnostics:
        logger.log(
            logging.WARNING if problem.code != "E133" else logging.INFO, "%s", problem.message
        )
    return df, report


def _type_mismatches(
    df: DataFrame, table: StructType, drift: DriftConfig, engine_columns: Collection[str]
) -> list[TypeMismatch]:
    """Where the output's types don't fit the table's, generated columns aside."""
    stored = {f.name: f.dataType for f in table if f.name not in set(engine_columns)}
    new_fields = drift.columns == "add"
    return [
        mismatch
        for f in df.schema
        if f.name in stored
        for mismatch in type_mismatches(f.dataType, stored[f.name], f.name, new_fields=new_fields)
    ]


def conform_types(df: DataFrame, table: StructType | None, skip: Collection[str] = ()) -> DataFrame:
    """Cast every output column that fits its table column to the table's type.

    An append or overwrite rejects even a narrower type, which a merge casts,
    so the cast is made here for every write path. Only the columns that
    differ are touched, and no Spark job runs.

    Args:
        df: The output, after :func:`handle_drift`.
        table: The existing table's schema; None when there is no table yet.
        skip: Columns to leave as they are: those weevr generates, and those
            whose type doesn't fit.

    Returns:
        The frame with the table's types.
    """
    if table is None:
        return df
    stored = {f.name: f.dataType for f in table if f.name not in set(skip)}
    casts = {
        f.name: conformed(F.col(quote_identifier(f.name)), f.dataType, stored[f.name])
        for f in df.schema
        if f.name in stored and not same_type(f.dataType, stored[f.name])
    }
    return df.withColumns(casts) if casts else df


def missing_table_error(target_path: str) -> SchemaDriftError:
    """The ``E127`` error for a target that doesn't exist under ``tables: abort``."""
    message = (
        f"target '{target_path}' doesn't exist and drift.tables is abort; create it first, "
        f"or set drift.tables: create"
    )
    return SchemaDriftError(message, diagnostics=[diagnostic("E127", message)])


def _listed(columns: Sequence[str]) -> str:
    noun = "column" if len(columns) == 1 else "columns"
    return f"{noun} {', '.join(columns)}"


def _columns_outcome(drift: DriftConfig, action: str, columns: list[str]) -> DriftOutcome:
    return DriftOutcome(kind="columns", setting=drift.columns, action=action, columns=columns)


def _new_columns_diagnostic(extra: list[str], drift: DriftConfig) -> Diagnostic:
    if drift.columns == "add":
        return diagnostic("E133", f"added {_listed(extra)} to the target", expected=extra)
    return diagnostic(
        "E128",
        f"the target doesn't have {_listed(extra)}; left out of the load. Set "
        f"drift.columns: add to add new columns",
        expected=extra,
    )


def _aborted(report: DriftReport) -> SchemaDriftError:
    columns = report.extra_columns + report.missing_columns
    report.outcomes = [
        DriftOutcome(kind="columns", setting="abort", action="abort", columns=columns)
    ]
    parts = []
    if report.extra_columns:
        parts.append(f"new {_listed(report.extra_columns)}")
    if report.missing_columns:
        parts.append(f"missing {_listed(report.missing_columns)}")
    message = f"the output doesn't match the target: {'; '.join(parts)} (drift.columns: abort)"
    problem = diagnostic("E127", message, expected=columns)
    report.diagnostics = [problem]
    return SchemaDriftError(message, drift_report=report, diagnostics=[problem])


def _types_aborted(
    mismatches: list[TypeMismatch], report: DriftReport, drift: DriftConfig
) -> SchemaDriftError:
    report.outcomes.append(
        DriftOutcome(
            kind="data_type",
            setting=drift.data_type,
            action="abort",
            columns=[m.path for m in mismatches],
        )
    )
    parts = [
        f"{m.path} is {m.incoming}, the target has {m.stored}"
        if m.stored is not None
        else f"{m.path} ({m.incoming}) is not in the target's struct"
        for m in mismatches
    ]
    why = "" if drift.data_type == "abort" else ", and their values can't be tested one by one"
    message = (
        f"the output has types the target can't hold without loss: {'; '.join(parts)}{why} "
        f"(drift.data_type: {drift.data_type}). To cast on purpose, set "
        f"target.columns.<name>.type or use a cast step; otherwise change the target's "
        f"column type"
    )
    problem = diagnostic("E127", message, expected=[m.path for m in mismatches])
    report.diagnostics.append(problem)
    return SchemaDriftError(message, drift_report=report, diagnostics=[problem])
