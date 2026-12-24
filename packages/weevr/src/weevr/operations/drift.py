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
from weevr.model.warp import DriftFinding, DriftReport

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
    """Apply a target's ``drift.columns`` setting to the output.

    New columns (see :func:`new_columns`) are left out, kept for the write to
    add, or stop the thread. Table columns the output lacks are added as null,
    or stop the thread under ``abort``. A column the warp lists isn't missing:
    it gets the warp's default later.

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
    extra = new_columns(df.columns, drift, baseline, engine_columns)
    settled = {*df.columns, *engine_columns, *(baseline.warp or ())}
    absent = [f for f in baseline.table.fields if f.name not in settled] if baseline.table else []
    missing = [field.name for field in absent]
    if not extra and not missing:
        return df, DriftReport.empty()

    report = DriftReport(
        extra_columns=extra,
        missing_columns=missing,
        drift_mode=drift.columns,
        baseline_source="table" if baseline.table is not None else "warp",
    )
    if drift.columns == "abort":
        raise _aborted(report)

    if extra:
        report.findings += [DriftFinding(column=c, action=drift.columns) for c in extra]
        report.diagnostics.append(_new_columns_diagnostic(extra, drift))
        if drift.columns == "discard":
            df = df.drop(*extra)
    if missing:
        report.findings += [DriftFinding(column=c, action="set_null") for c in missing]
        report.diagnostics.append(
            diagnostic(
                "E129",
                f"the output lacks {_listed(missing)}, which the target has; written as null",
                expected=missing,
            )
        )
        df = df.withColumns({f.name: F.lit(None).cast(f.dataType) for f in absent})
    report.action_taken = drift.columns if extra else "set_null"
    for problem in report.diagnostics:
        logger.log(
            logging.WARNING if problem.code != "E133" else logging.INFO, "%s", problem.message
        )
    return df, report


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
    report.action_taken = "abort"
    columns = report.extra_columns + report.missing_columns
    report.findings = [DriftFinding(column=c, action="abort") for c in columns]
    parts = []
    if report.extra_columns:
        parts.append(f"new {_listed(report.extra_columns)}")
    if report.missing_columns:
        parts.append(f"missing {_listed(report.missing_columns)}")
    message = f"the output doesn't match the target: {'; '.join(parts)} (drift.columns: abort)"
    problem = diagnostic("E127", message, expected=columns)
    report.diagnostics = [problem]
    return SchemaDriftError(message, drift_report=report, diagnostics=[problem])
