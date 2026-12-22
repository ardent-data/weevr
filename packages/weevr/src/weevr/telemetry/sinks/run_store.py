"""The ``run_store`` sink: each execute run's files, history row and check results.

At the end of an execute run, :class:`RunStoreSink` writes the run's
``run-summary.json`` and ``telemetry.json`` under the store's run files
(``<run_files>/<utc-ts>_<run_id>/``, by a
:class:`~weevr.telemetry.sinks.file.FileSink`) and appends one
:class:`~weevr.telemetry.history.ExecutionHistoryRow` to the store's
``execution_history`` Delta table, by path. It also keeps the checks the run
evaluates and appends them, in one write, to ``validation_results``: one
:class:`~weevr.telemetry.checks.ValidationResultRow` per validation rule,
assertion and quality gate. A run without checks leaves that table alone. A
failed run is written too. Runs in other modes write nothing.

A write that fails raises from ``close`` once every write was attempted: the
engine reports it as ``E120`` and the run's status stands.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING

from weevr.config.paths import resolve_fuse_path
from weevr.delta import probe_delta_table_exists
from weevr.model.base import FrozenBase
from weevr.model.execution import LogLevel
from weevr.telemetry.checks import CheckResult, ValidationResultRow
from weevr.telemetry.history import ExecutionHistoryRow
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.sink import RunContextInfo, sink_threshold
from weevr.telemetry.sinks.file import FileSink, check_lakehouse_mounted
from weevr.telemetry.sinks.remote_files import run_files_target
from weevr.telemetry.sinks.rows import row_schema
from weevr.telemetry.summary import RunArtifact, RunSummary
from weevr.telemetry.tree import RunTelemetry

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructType

    from weevr.config.run_store import RunStoreLocation

HISTORY_TABLE = "execution_history"
"""The Run Store table each execute run appends its row to."""

RESULTS_TABLE = "validation_results"
"""The Run Store table each execute run appends its check results to."""


def history_schema() -> StructType:
    """The Spark schema of ``execution_history``: one nullable column per row field, in order."""
    return row_schema(ExecutionHistoryRow)


def _table_path(spark: SparkSession, store: RunStoreLocation, table: str) -> str:
    """A Run Store table's path, a ``/lakehouse/…`` one in its ``abfss://`` form."""
    return resolve_fuse_path(store.tables[table].path, spark)


def _append_rows(spark: SparkSession, path: str, rows: Sequence[FrozenBase]) -> None:
    """Append rows of one flat model to the Delta table at ``path``, creating it if absent.

    The rows go in one commit and one file. New columns merge into an
    existing table (``mergeSchema``).

    Args:
        spark: The Spark session.
        path: The table's path.
        rows: The rows, at least one.

    Raises:
        FileNotFoundError: ``path`` is under an unmounted ``/lakehouse/``
            (the session names no lakehouse to rewrite it to).
    """
    check_lakehouse_mounted(path)
    values = [tuple(row.model_dump().values()) for row in rows]
    frame = spark.createDataFrame(values, row_schema(type(rows[0]))).coalesce(1)
    frame.write.format("delta").mode("append").option("mergeSchema", "true").save(path)


def foreign_project_ids(
    spark: SparkSession, store: RunStoreLocation, *, limit: int = 5
) -> list[str]:
    """Other projects' ids in a store's ``execution_history``; empty when it has none or is absent.

    Args:
        spark: The Spark session.
        store: The project's Run Store.
        limit: The most ids returned.

    Returns:
        Up to ``limit`` distinct project ids other than the store's own.
    """
    from pyspark.sql import functions as F

    path = _table_path(spark, store, HISTORY_TABLE)
    if not probe_delta_table_exists(spark, path):
        return []
    rows = (
        spark.read.format("delta")
        .load(path)
        .where(F.col("project_id") != str(store.project_id))
        .select("project_id")
        .distinct()
        .limit(limit)
        .collect()
    )
    return [str(row["project_id"]) for row in rows]


class RunStoreSink:
    """Writes each execute run's files, history row and check results to a Run Store.

    Args:
        spark: The run's Spark session.
        store: The project's Run Store.
        name: Names the sink in logs and in ``E120``.
        level: The sink's level; it uses no records, and checks have no
            level, so it only has to be valid.

    Raises:
        ValueError: If ``level`` is not one of the four levels.
    """

    def __init__(
        self,
        spark: SparkSession,
        store: RunStoreLocation,
        name: str = "run_store",
        level: LogLevel | str = LogLevel.STANDARD,
    ) -> None:
        """Place the store's run files and tables."""
        sink_threshold(level)
        self._spark = spark
        self._store = store
        self._name = name
        self._level = LogLevel(level)
        folder, writer = run_files_target(spark, store.run_files)
        self._files = FileSink(folder, name=name, level=level, writer=writer)
        self._history = _table_path(spark, store, HISTORY_TABLE)
        self._results = _table_path(spark, store, RESULTS_TABLE)
        self._run: RunContextInfo | None = None
        self._checks: list[CheckResult] = []

    @property
    def name(self) -> str:
        """Names the sink in logs and in ``E120``."""
        return self._name

    @property
    def level(self) -> str:
        """The sink's level."""
        return self._level.value

    def open(self, run: RunContextInfo) -> None:
        """Place an execute run's folder; a run in another mode writes nothing."""
        self._run = run if run.mode == "execute" else None
        self._checks = []
        self._files.open(run)

    def emit(self, record: TelemetryRecord) -> None:
        """Nothing to do: the run is written when it closes."""

    def receive_check(self, check: CheckResult) -> None:
        """Keep an execute run's check for ``validation_results``."""
        if self._run is not None:
            self._checks.append(check)

    def artifacts(self) -> Sequence[RunArtifact]:
        """The open execute run's files and tables; empty when none is open.

        ``validation_results`` is listed only when the run evaluated a check.
        """
        if self._run is None:
            return []
        tables = [RunArtifact(kind="table", name=HISTORY_TABLE, uri=self._history)]
        if self._checks:
            tables.append(RunArtifact(kind="table", name=RESULTS_TABLE, uri=self._results))
        return [*self._files.artifacts(), *tables]

    def receive_telemetry(self, telemetry: RunTelemetry | None) -> None:
        """Keep the run's redacted tree for ``telemetry.json``."""
        self._files.receive_telemetry(telemetry)

    def close(self, summary: RunSummary) -> None:
        """Write an execute run's files, then its row, then its checks; each is attempted.

        Raises:
            Exception: The first write's failure, once all were attempted.
        """
        run, folder, checks = self._run, self._files.folder, self._checks
        self._run, self._checks = None, []
        if run is None or summary.mode != "execute":
            self._files.close(summary)  # Writes nothing; ends the run.
            return
        project_id = str(self._store.project_id)

        def write_history() -> None:
            row = ExecutionHistoryRow.from_summary(
                summary, project_id=project_id, run_id=run.run_id, run_files=folder
            )
            _append_rows(self._spark, self._history, [row])

        def write_checks() -> None:
            rows = [
                ValidationResultRow.from_check(
                    check, summary, project_id=project_id, run_id=run.run_id
                )
                for check in checks
            ]
            _append_rows(self._spark, self._results, rows)

        writes: list[Callable[[], None]] = [lambda: self._files.close(summary), write_history]
        if checks:
            writes.append(write_checks)
        failure: Exception | None = None
        for write in writes:
            try:
                write()
            except Exception as exc:
                failure = failure or exc
        if failure is not None:
            raise failure
