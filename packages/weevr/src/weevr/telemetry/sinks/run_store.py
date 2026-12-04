"""The ``run_store`` sink: each execute run's files and history row, in the project's Run Store.

At the end of an execute run, :class:`RunStoreSink` writes the run's
``run-summary.json`` and ``telemetry.json`` under the store's run files
(``<run_files>/<utc-ts>_<run_id>/``, by a
:class:`~weevr.telemetry.sinks.file.FileSink`) and appends one
:class:`~weevr.telemetry.history.ExecutionHistoryRow` to the store's
``execution_history`` Delta table, by path. A failed run is written too. Runs
in other modes write nothing.

A write that fails raises from ``close`` once both writes were attempted: the
engine reports it as ``E120`` and the run's status stands.
"""

from __future__ import annotations

import types
import typing
from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING

from weevr.config.paths import resolve_fuse_path
from weevr.delta import probe_delta_table_exists
from weevr.model.execution import LogLevel
from weevr.telemetry.history import ExecutionHistoryRow
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.sink import RunContextInfo, sink_threshold
from weevr.telemetry.sinks.file import FileSink, check_lakehouse_mounted
from weevr.telemetry.sinks.remote_files import run_files_target
from weevr.telemetry.summary import RunArtifact, RunSummary
from weevr.telemetry.tree import RunTelemetry

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructType

    from weevr.config.run_store import RunStoreLocation

HISTORY_TABLE = "execution_history"
"""The Run Store table each execute run appends its row to."""


def history_schema() -> StructType:
    """The Spark schema of ``execution_history``: one nullable column per row field, in order."""
    from pyspark.sql.types import (
        BooleanType,
        DataType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    spark_types: dict[type, DataType] = {
        str: StringType(),
        int: LongType(),
        float: DoubleType(),
        bool: BooleanType(),
        datetime: TimestampType(),
    }
    fields = []
    for name, info in ExecutionHistoryRow.model_fields.items():
        annotation = info.annotation
        kinds = typing.get_args(annotation) if isinstance(annotation, types.UnionType) else ()
        (kind,) = [k for k in kinds if k is not type(None)] or [annotation]
        fields.append(StructField(name, spark_types[kind], nullable=True))
    return StructType(fields)


def history_table_path(spark: SparkSession, store: RunStoreLocation) -> str:
    """The ``execution_history`` table's path, a ``/lakehouse/…`` one in its ``abfss://`` form."""
    return resolve_fuse_path(store.tables[HISTORY_TABLE].path, spark)


def append_history(spark: SparkSession, path: str, row: ExecutionHistoryRow) -> None:
    """Append one row to the ``execution_history`` Delta table at ``path``, creating it if absent.

    New columns merge into an existing table (``mergeSchema``).

    Raises:
        FileNotFoundError: ``path`` is under an unmounted ``/lakehouse/``
            (the session names no lakehouse to rewrite it to).
    """
    check_lakehouse_mounted(path)
    values = tuple(row.model_dump().values())
    frame = spark.createDataFrame([values], history_schema())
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

    path = history_table_path(spark, store)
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
    """Writes each execute run's files and ``execution_history`` row to a Run Store.

    Args:
        spark: The run's Spark session.
        store: The project's Run Store.
        name: Names the sink in logs and in ``E120``.
        level: The sink's level; it receives no records, so the level only
            has to be valid.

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
        """Place the store's run files and history table."""
        sink_threshold(level)
        self._spark = spark
        self._store = store
        self._name = name
        self._level = LogLevel(level)
        folder, writer = run_files_target(spark, store.run_files)
        self._files = FileSink(folder, name=name, level=level, writer=writer)
        self._table = history_table_path(spark, store)
        self._run: RunContextInfo | None = None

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
        self._files.open(run)

    def emit(self, record: TelemetryRecord) -> None:
        """Nothing to do: the run is written when it closes."""

    def artifacts(self) -> Sequence[RunArtifact]:
        """The open execute run's two files and the history table; empty when none is open."""
        if self._run is None:
            return []
        table = RunArtifact(kind="table", name=HISTORY_TABLE, uri=self._table)
        return [*self._files.artifacts(), table]

    def receive_telemetry(self, telemetry: RunTelemetry | None) -> None:
        """Keep the run's redacted tree for ``telemetry.json``."""
        self._files.receive_telemetry(telemetry)

    def close(self, summary: RunSummary) -> None:
        """Write an execute run's files, then append its row; both are attempted.

        Raises:
            Exception: The first write's failure, once both were attempted.
        """
        run, folder = self._run, self._files.folder
        self._run = None
        if run is None or summary.mode != "execute":
            self._files.close(summary)  # Writes nothing; ends the run.
            return
        failure: Exception | None = None
        try:
            self._files.close(summary)
        except Exception as exc:
            failure = exc
        try:
            row = ExecutionHistoryRow.from_summary(
                summary,
                project_id=str(self._store.project_id),
                run_id=run.run_id,
                run_files=folder,
            )
            append_history(self._spark, self._table, row)
        except Exception as exc:
            failure = failure or exc
        if failure is not None:
            raise failure
