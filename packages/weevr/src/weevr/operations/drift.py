"""Drift between a thread's output and its target table: detection and handling."""

from __future__ import annotations

import logging
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    ByteType,
    DataType,
    IntegerType,
    LongType,
    MapType,
    ShortType,
    StructField,
    StructType,
)

from weevr.delta import quote_identifier
from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors import SchemaDriftError
from weevr.model.drift import DriftConfig, DriftOutcome
from weevr.model.warp import DriftReport
from weevr.operations.type_fit import (
    TypeMismatch,
    conformed,
    missing_fields,
    same_type,
    type_mismatches,
    widenings,
)
from weevr.operations.value_fit import Retype, castable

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
    known = [folded(baseline.table.names)] if baseline.table is not None else []
    if baseline.warp is not None and (not known or drift.columns == "abort"):
        known.append(folded(baseline.warp))
    managed = folded(engine_columns)
    return [
        c
        for c in columns
        if c.lower() not in managed and any(c.lower() not in names for names in known)
    ]


def folded(names: Iterable[str]) -> set[str]:
    """Column names for comparison: Spark and Delta take ``Name`` and ``name`` as one column."""
    return {name.lower() for name in names}


def handle_drift(
    df: DataFrame,
    drift: DriftConfig,
    baseline: DriftBaseline,
    engine_columns: Collection[str] = (),
    kept_columns: Collection[str] = (),
) -> tuple[DataFrame, DriftReport]:
    """Apply a target's ``drift`` settings to the output's columns and types.

    New columns (see :func:`new_columns`) are left out, kept for the write to
    add, or stop the thread. Table columns the output lacks are added as null,
    or stop the thread under ``abort``; so is a struct field, reported by its
    path. A column the warp lists isn't missing: it has the warp's default.

    A column whose type the table's can't hold stops the thread under
    ``data_type: abort``, or when its values can't be tested one by one (a
    nested column); otherwise it is listed in the report for the caller to
    settle. Under ``widen`` it stops when the table's type can't be changed to
    hold it, else the caller widens it (:func:`plan_widening`).
    :func:`conform_types` casts the ones that fit.

    Args:
        df: The output, mapped to the target's columns.
        drift: The target's drift settings.
        baseline: The table and warp to compare with.
        engine_columns: Columns weevr generates or a writer adds, which are
            never drift.
        kept_columns: Table columns whose stored value an update keeps when the
            output lacks them (``write.update_rules``).

    Returns:
        The frame to write and the report of what was found and done.

    Raises:
        SchemaDriftError: With ``E127``, when drift is found under ``abort``.
    """
    df, report = _handle_columns(df, drift, baseline, engine_columns, kept_columns)
    if baseline.table is not None:
        mismatches = _type_mismatches(df, baseline.table, drift, engine_columns)
        report.type_mismatches = [m.path for m in mismatches]
        unsettled = mismatches
        if drift.data_type == "widen":
            fixed = widened_names(df, baseline.table, engine_columns)
            held = [f for f in df.schema if f.name in fixed]
            settled = {
                m.path
                for m in _mismatches_of(held, baseline.table, drift, engine_columns)
                if m.stored is not None
            }
            unsettled = [m for m in mismatches if m.path not in settled]
        elif drift.data_type != "abort":
            testable = {c.name for c in castable(df, retyped_columns(df, baseline.table, report))}
            unsettled = [m for m in mismatches if m.path not in testable]
        if unsettled:
            raise _types_aborted(unsettled, report, drift)
    return df, report


@dataclass(frozen=True)
class Widening:
    """One column's change to a wider type.

    Attributes:
        column: The table column, or the previous-value column, it is in.
        path: The part that changes, as SQL names it.
        old: Its type now.
        new: The type that holds the output's values as well.
    """

    column: str
    path: tuple[str, ...]
    old: DataType
    new: DataType

    @property
    def name(self) -> str:
        """The path with dots, for messages."""
        return ".".join(self.path)

    @property
    def described(self) -> str:
        """The change, for messages: ``v from int to bigint``."""
        return f"{self.name} from {self.old.simpleString()} to {self.new.simpleString()}"

    @property
    def grows_a_whole_number(self) -> bool:
        """Whether an integer becomes a larger integer: the one change no text shows."""
        integers = (ByteType, ShortType, IntegerType, LongType)
        return isinstance(self.old, integers) and isinstance(self.new, integers)


def plan_widening(
    df: DataFrame,
    table: StructType,
    engine_columns: Collection[str] = (),
    followers: Mapping[str, str] | None = None,
) -> list[Widening]:
    """The type changes that let the table hold the output.

    Args:
        df: The output.
        table: The existing table's schema.
        engine_columns: Columns weevr generates, which are never widened for
            the output's sake.
        followers: Columns that hold another column's values, by name, with
            the column they follow (``previous_columns``). They widen with it.

    Returns:
        The changes, in the table's column order. A column that can't be
        widened isn't in them (:func:`stuck_columns`).
    """
    plan: list[Widening] = []
    for field, incoming in _compared(df, table, engine_columns, followers):
        for path, kind in widenings(incoming, field.dataType, (field.name,)) or ():
            plan.append(Widening(field.name, path, _type_at(field.dataType, path[1:]), kind))
    return plan


def stuck_columns(
    df: DataFrame,
    table: StructType,
    engine_columns: Collection[str] = (),
    followers: Mapping[str, str] | None = None,
) -> list[Widening]:
    """The columns that need a type Delta can't change them to, with the type they need.

    The arguments are those of :func:`plan_widening`.
    """
    return [
        Widening(field.name, (field.name,), field.dataType, incoming)
        for field, incoming in _compared(df, table, engine_columns, followers)
        if widenings(incoming, field.dataType, (field.name,)) is None
    ]


def _compared(
    df: DataFrame,
    table: StructType,
    engine_columns: Collection[str],
    followers: Mapping[str, str] | None,
) -> list[tuple[StructField, DataType]]:
    """Each table column that widening looks at, with the type it has to hold."""
    arriving = {f.name.lower(): f.dataType for f in df.schema}
    payload = folded(f.name for f in _payload(table, engine_columns))
    follows = {name.lower(): source.lower() for name, source in (followers or {}).items()}
    found: list[tuple[StructField, DataType]] = []
    for field in table:
        source = follows.get(field.name.lower(), field.name.lower())
        if source in payload and source in arriving:
            found.append((field, arriving[source]))
    return found


def widened_names(
    df: DataFrame, table: StructType, engine_columns: Collection[str] = ()
) -> set[str]:
    """The output's columns that :func:`plan_widening` makes fit, by the output's names."""
    planned = folded(change.column for change in plan_widening(df, table, engine_columns))
    return {name for name in df.columns if name.lower() in planned}


def silently_widened(
    df: DataFrame, table: StructType, engine_columns: Collection[str]
) -> list[Widening]:
    """Generated columns a write that adds columns would widen on its own.

    Delta widens whatever it can during schema evolution once the table allows
    it, and the type check leaves generated columns out.
    """
    generated = folded(engine_columns)
    others = [f.name for f in table if f.name.lower() not in generated]
    return plan_widening(df, table, others)


def generated_type_error(
    changes: Sequence[Widening], report: DriftReport, setting: str
) -> SchemaDriftError:
    """The ``E127`` error for generated columns whose type grew without ``widen``."""
    message = (
        f"a generated column has a type the target can't hold without loss: "
        f"{'; '.join(c.described for c in changes)}. Cast its expression to the target's type, or "
        f"set drift.data_type: widen"
    )
    columns = [c.name for c in changes]
    problem = diagnostic("E127", message, expected=columns)
    report.outcomes.append(
        DriftOutcome(kind="data_type", setting=setting, action="abort", columns=columns)
    )
    report.diagnostics.insert(0, problem)
    return SchemaDriftError(message, drift_report=report, diagnostics=[problem])


def _type_at(kind: DataType, path: tuple[str, ...]) -> DataType:
    """The type at a path inside a column's type."""
    for part in path:
        if isinstance(kind, StructType):
            kind = kind[part].dataType
        elif isinstance(kind, ArrayType):
            kind = kind.elementType
        elif isinstance(kind, MapType):
            kind = kind.keyType if part == "key" else kind.valueType
    return kind


def widening_failed(
    changes: Sequence[Widening],
    report: DriftReport,
    reason: str,
    done: Sequence[Diagnostic] = (),
) -> SchemaDriftError:
    """The ``E127`` error for a table whose columns can't be widened after all.

    The error carries what the widening itself led to: the ``E127``, and
    ``done`` for changes already made. Drift found before it is in the report.
    """
    listed = "; ".join(c.described for c in changes)
    columns = [c.name for c in changes]
    message = (
        f"the output has types the target can't hold without loss, and the target can't be "
        f"widened ({listed}): {reason} (drift.data_type: widen)"
    )
    report.outcomes.append(
        DriftOutcome(kind="data_type", setting="widen", action="abort", columns=columns)
    )
    problem = diagnostic("E127", message, expected=columns)
    report.diagnostics.insert(0, problem)
    return SchemaDriftError(message, drift_report=report, diagnostics=[problem, *done])


def record_widening(changes: Sequence[Widening], report: DriftReport) -> Diagnostic:
    """Note in the report that the table's columns were widened, and return the ``E133``."""
    columns = [c.name for c in changes]
    report.type_mismatches = []
    report.widened_columns = columns
    report.outcomes.append(
        DriftOutcome(kind="data_type", setting="widen", action="widen", columns=columns)
    )
    listed = ", ".join(c.described for c in changes)
    problem = diagnostic("E133", f"widened {listed} in the target", expected=columns)
    report.diagnostics.append(problem)
    logger.info("%s", problem.message)
    return problem


def retyped_columns(df: DataFrame, table: StructType, report: DriftReport) -> list[Retype]:
    """The output columns whose type doesn't fit, with both types."""
    stored = {field.name.lower(): field.dataType for field in table}
    return [
        Retype(field.name, field.dataType, stored[field.name.lower()])
        for field in df.schema
        if field.name in report.type_mismatches
    ]


def _handle_columns(
    df: DataFrame,
    drift: DriftConfig,
    baseline: DriftBaseline,
    engine_columns: Collection[str],
    kept_columns: Collection[str] = (),
) -> tuple[DataFrame, DriftReport]:
    """Apply ``drift.columns`` to new and missing columns."""
    extra = new_columns(df.columns, drift, baseline, engine_columns)
    settled = folded([*df.columns, *engine_columns, *(baseline.warp or ())])
    table = baseline.table or StructType()
    absent = [f for f in table.fields if f.name.lower() not in settled]
    stored = {f.name.lower(): f.dataType for f in _payload(table, engine_columns)}
    nested = [
        path
        for f in df.schema
        if f.name.lower() in stored
        for path in missing_fields(f.dataType, stored[f.name.lower()], f.name)
    ]
    missing = [field.name for field in absent] + nested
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
        # What is meant to happen. A thread that fails before the write adds nothing.
        report.outcomes.append(_columns_outcome(drift, drift.columns, extra))
        if drift.columns == "discard":
            report.diagnostics.append(
                diagnostic(
                    "E128",
                    f"the target doesn't have {_listed(extra)}; left out of the load. Set "
                    f"drift.columns: add to add new columns",
                    expected=extra,
                )
            )
            df = df.drop(*extra)
    if missing:
        report.outcomes.append(_columns_outcome(drift, "set_null", missing))
        report.diagnostics.append(
            diagnostic(
                "E129",
                "; ".join(_missing_effects(missing, folded(kept_columns))),
                expected=missing,
            )
        )
        # A struct field the output lacks is filled when its column is cast.
        if absent:
            df = df.withColumns({f.name: F.lit(None).cast(f.dataType) for f in absent})
    for problem in report.diagnostics:
        logger.warning("%s", problem.message)
    return df, report


def _missing_effects(missing: list[str], kept: set[str]) -> list[str]:
    """What happens to table columns the output lacks, in words."""
    nulled = [name for name in missing if name.lower() not in kept]
    ruled = [name for name in missing if name.lower() in kept]
    effects = []
    if nulled:
        effects.append(f"the output lacks {_listed(nulled)}, which the target has; written as null")
    if ruled:
        effects.append(
            f"the output lacks {_listed(ruled)}, which the target has; an updated row keeps its "
            f"value (write.update_rules), and a new row has none"
        )
    return effects


def _payload(table: StructType, skip: Collection[str]) -> list[StructField]:
    """The table's columns other than ``skip``."""
    left_out = folded(skip)
    return [field for field in table.fields if field.name.lower() not in left_out]


def _type_mismatches(
    df: DataFrame, table: StructType, drift: DriftConfig, engine_columns: Collection[str]
) -> list[TypeMismatch]:
    """Where the output's types don't fit the table's, generated columns aside."""
    return _mismatches_of(df.schema.fields, table, drift, engine_columns)


def _mismatches_of(
    fields: Sequence[StructField],
    table: StructType,
    drift: DriftConfig,
    engine_columns: Collection[str],
) -> list[TypeMismatch]:
    stored = {f.name.lower(): f.dataType for f in _payload(table, engine_columns)}
    new_fields = drift.columns == "add"
    return [
        mismatch
        for f in fields
        if f.name.lower() in stored
        for mismatch in type_mismatches(
            f.dataType, stored[f.name.lower()], f.name, new_fields=new_fields
        )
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
    stored = {f.name.lower(): f.dataType for f in _payload(table, skip)}
    casts = {
        f.name: conformed(F.col(quote_identifier(f.name)), f.dataType, stored[f.name.lower()])
        for f in df.schema
        if f.name.lower() in stored and not same_type(f.dataType, stored[f.name.lower()])
    }
    return df.withColumns(casts) if casts else df


def missing_table_error(target_path: str) -> SchemaDriftError:
    """The ``E127`` error for a target that doesn't exist under ``tables: abort``."""
    message = (
        f"target '{target_path}' doesn't exist and drift.tables is abort; create it first, "
        f"or set drift.tables: create"
    )
    outcome = DriftOutcome(kind="tables", setting="abort", action="abort")
    return SchemaDriftError(
        message,
        drift_report=DriftReport(outcomes=[outcome]),
        diagnostics=[diagnostic("E127", message)],
    )


def _listed(columns: Sequence[str]) -> str:
    noun = "column" if len(columns) == 1 else "columns"
    return f"{noun} {', '.join(columns)}"


def _columns_outcome(drift: DriftConfig, action: str, columns: list[str]) -> DriftOutcome:
    return DriftOutcome(kind="columns", setting=drift.columns, action=action, columns=columns)


def record_added_columns(report: DriftReport) -> Diagnostic | None:
    """Note in the report that the write added columns, and return the ``E133``; None without any.

    Call it once the write is done: until then nothing was added.
    """
    added = [
        name
        for outcome in report.outcomes
        if outcome.kind == "columns" and outcome.action == "add"
        for name in outcome.columns
    ]
    if not added:
        return None
    problem = diagnostic("E133", f"added {_listed(added)} to the target", expected=added)
    report.diagnostics.insert(0, problem)
    logger.info("%s", problem.message)
    return problem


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
        else f"{m.path} ({m.incoming}) is not in the target's struct (drift.columns: add adds it)"
        for m in mismatches
    ]
    why = {
        "abort": "",
        "widen": ", and Delta can't widen the target's to hold them",
    }.get(drift.data_type, ", and their values can't be tested one by one")
    if drift.data_type == "widen" and all(m.stored is None for m in mismatches):
        why = ""
    message = (
        f"the output has types the target can't hold without loss: {'; '.join(parts)}{why} "
        f"(drift.data_type: {drift.data_type}). To cast on purpose, set "
        f"target.columns.<name>.type or use a cast step; otherwise change the target's "
        f"column type"
    )
    problem = diagnostic("E127", message, expected=[m.path for m in mismatches])
    # What stopped the thread comes first, then the drift already found.
    report.diagnostics.insert(0, problem)
    return SchemaDriftError(message, drift_report=report, diagnostics=report.diagnostics)
