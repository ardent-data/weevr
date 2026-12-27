"""Keeping rejected rows: a Parquet folder per set, and a line in the Run Store's table.

Rows a thread rejects are written to a folder of their own, never replacing or
adding to another, and one :class:`~weevr.telemetry.quarantine.QuarantineRow`
says what they are and where. Each row is stored once, with its own columns and
types plus :data:`REASONS_COLUMN`, so the folder loads again as a ``parquet``
source.
"""

from __future__ import annotations

import logging
import random
import re
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from weevr.config.paths import resolve_fuse_path
from weevr.delta import is_table_alias
from weevr.diagnostics import diagnostic
from weevr.errors import ExecutionError, SchemaDriftError, failure_reason
from weevr.telemetry.context import current_attribution
from weevr.telemetry.quarantine import QuarantineKind, QuarantineReason, QuarantineRow
from weevr.telemetry.sinks.file import check_lakehouse_mounted
from weevr.telemetry.sinks.rows import append_rows

if TYPE_CHECKING:
    from weevr.config.run_store import RunStoreLocation

logger = logging.getLogger(__name__)

REASONS_COLUMN = "__reasons"
"""The column a stored row gets: a list of ``{name, detail}``, one per reason."""

_TABLE = "quarantine"
_APPEND_ATTEMPTS = 8


@dataclass(frozen=True)
class QuarantineStore:
    """Where a run keeps rejected rows, or why it can't.

    Attributes:
        location: The project's Run Store; ``None`` when it has none.
        correlation_id: The id the run was given, for the lines it adds.
        missing: Why there is no location, for the error of a thread that
            has rows to keep.
    """

    location: RunStoreLocation | None
    correlation_id: str | None = None
    missing: str | None = None


@dataclass(frozen=True)
class Rejects:
    """One set of rejected rows.

    Attributes:
        frame: The rows, once each, with :data:`REASONS_COLUMN` last.
        kind: ``rule`` or ``type``.
        rows: How many there are.
        reasons: Why, with a count per reason.
    """

    frame: DataFrame
    kind: QuarantineKind
    rows: int
    reasons: Sequence[QuarantineReason]


def reasons_column(failures: Sequence[tuple[Column, str, Column]]) -> Column:
    """The :data:`REASONS_COLUMN` of rejected rows.

    Args:
        failures: Per possible reason, whether the row has it, its name and
            its detail.

    Returns:
        The list of the reasons each row has, in the order given.
    """
    each = [
        F.when(failed, F.struct(F.lit(name).alias("name"), detail.alias("detail")))
        for failed, name, detail in failures
    ]
    return F.filter(F.array(*each), lambda reason: reason.isNotNull()).alias(REASONS_COLUMN)


def save_rejects(
    spark: SparkSession,
    store: QuarantineStore | None,
    rejects: Rejects,
    *,
    thread: str,
    target: str,
    audit_run_id: str,
) -> str:
    """Write one set of rejected rows, then its line in the ``quarantine`` table.

    Call it before the target is written: when it raises, the thread must stop.

    Args:
        spark: The Spark session.
        store: Where the run keeps rejected rows; ``None`` when it was given
            no Run Store.
        rejects: The rows, at least one.
        thread: The thread's name.
        target: The target the rows were meant for.
        audit_run_id: The run id of the thread's audit columns.

    Returns:
        The folder that holds the rows.

    Raises:
        SchemaDriftError: With ``E127``, when the rows have a column named
            :data:`REASONS_COLUMN` of their own.
        ExecutionError: With ``E134`` when there is no Run Store, or ``E135``
            when either write fails.
    """
    count = f"{rejects.rows} row{'' if rejects.rows == 1 else 's'}"
    if store is None or store.location is None:
        reason = (store.missing if store is not None else None) or "the run has no Run Store"
        message = f"{count} can't be quarantined: {reason}; none of the thread's rows were written"
        hint = (
            "Set run_store.connection in weevr.yaml, or pass "
            "Context(run_store=RunStore(connection=...)); or set the rule's on_failure, or "
            "target.drift.data_type, to something other than quarantine."
        )
        raise ExecutionError(message, diagnostics=[diagnostic("E134", message, hint=hint)])
    _refuse_reserved(rejects.frame)

    location, now = store.location, datetime.now(UTC)
    root = resolve_fuse_path(location.quarantine_files, spark)
    folder = f"{root}/{_folder_name(thread, rejects.kind, now)}"
    line = QuarantineRow.from_rejects(
        current_attribution(),
        audit_run_id=audit_run_id,
        correlation_id=store.correlation_id,
        project_id=str(location.project_id),
        project_name=location.project_name,
        thread=thread,
        target=target,
        kind=rejects.kind,
        rows=rejects.rows,
        reasons=rejects.reasons,
        row_schema=rejects.frame.schema.json(),
        path=folder,
        quarantined_at=now,
    )
    try:
        check_lakehouse_mounted(folder)
        rejects.frame.write.mode("error").parquet(folder)
        _append_line(spark, resolve_fuse_path(location.tables[_TABLE].path, spark), line)
    except Exception as exc:
        message = (
            f"{count} couldn't be quarantined in '{folder}', so none of the thread's rows were "
            f"written: {failure_reason(exc)}"
        )
        raise ExecutionError(
            message,
            cause=exc,
            diagnostics=[diagnostic("E135", message, expected=[type(exc).__name__])],
        ) from exc
    return folder


def _refuse_reserved(frame: DataFrame) -> None:
    """Fail when the rows have a column named like the one that holds the reasons."""
    taken = [name for name in frame.columns[:-1] if name.lower() == REASONS_COLUMN]
    if not taken:
        return
    message = (
        f"rows can't be quarantined: they have a column named {taken[0]}, which quarantined rows "
        f"use for why they were rejected; rename the column"
    )
    raise SchemaDriftError(message, diagnostics=[diagnostic("E127", message, expected=taken)])


def _folder_name(thread: str, kind: str, at: datetime | None = None) -> str:
    """A name no other set has: when, which thread, which kind, and a random part."""
    at = at if at is not None else datetime.now(UTC)
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", thread)
    return f"{at:%Y%m%dT%H%M%S}Z_{safe}_{kind}_{uuid.uuid4().hex}"


def _append_line(spark: SparkSession, path: str, line: QuarantineRow) -> None:
    """Append a line, again when another thread's commit got in first.

    Appends don't conflict once the table exists; threads that create it at the
    same moment do, and Delta lets one of them through.
    """
    for attempt in range(1, _APPEND_ATTEMPTS + 1):
        try:
            append_rows(spark, path, [line])
            return
        except Exception as exc:
            if attempt == _APPEND_ATTEMPTS or not _is_commit_conflict(exc):
                raise
            logger.debug("Quarantine line conflicted, attempt %d", attempt, exc_info=True)
            time.sleep(random.uniform(0.1, 0.3) * attempt)


def _is_commit_conflict(exc: Exception) -> bool:
    """Whether Delta refused the commit because of another one, which left nothing behind."""
    from delta.exceptions import DeltaConcurrentModificationException

    # A conflict on a table's first commit reaches Python as a plain Java error.
    return isinstance(exc, DeltaConcurrentModificationException) or bool(
        re.search(r"io\.delta\.exceptions\.\w+Exception", str(exc))
    )


def write_quarantine(
    spark: SparkSession,
    quarantine_df: DataFrame | None,
    target_path: str,
) -> int:
    """Write quarantine rows to a Delta table at {target_path}_quarantine.

    Writes using overwrite mode for idempotent re-execution. Skips the
    write entirely if quarantine_df is None or empty.

    Args:
        spark: Active SparkSession.
        quarantine_df: DataFrame with quarantine metadata columns
            (__rule_name, __rule_expression, __severity, __quarantine_ts).
            May be None if no rows need quarantining.
        target_path: Path of the original target Delta table. The quarantine
            table is written to ``{target_path}_quarantine``.

    Returns:
        Number of rows written, or 0 if no write occurred.
    """
    if quarantine_df is None:
        return 0

    row_count = quarantine_df.count()
    if row_count == 0:
        return 0

    quarantine_path = f"{target_path}_quarantine"
    # Rows set aside by a rule and by a type mismatch have different columns, and the
    # source's may change between runs; the table always takes this run's.
    writer = quarantine_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    # Table aliases (schema.table) use the metastore; file paths use save().
    if is_table_alias(quarantine_path):
        writer.saveAsTable(quarantine_path)
    else:
        writer.save(quarantine_path)

    return row_count
