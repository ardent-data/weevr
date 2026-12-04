"""The ``delta`` sink: a run's records and summary, appended to a Delta table.

``telemetry.sinks.<name>: {type: delta, table: …}`` appends one
:class:`~weevr.telemetry.delta_row.DeltaSinkRow` per record the run emits at
the sink's level, and one summary row when the run closes. The table is
append-only: the sink never reads, updates or prunes it, and refuses to open
on a table whose identity matches that of a Target (or export) of the run.

The match is best effort. Paths are compared after FUSE translation and
trailing-slash trimming, a table name by its storage location (or, when the
catalog can't give one, by its case-folded name). Not caught: the same
lakehouse spelled by names in one place and by GUIDs in another, a table name
against a path to its location when the name does not resolve, and
differently spelled paths (``..`` segments, doubled slashes).

``table`` is either a metastore table name (``schema.table``, written with
``saveAsTable``) or a Delta path (``abfss://…``, ``/lakehouse/…`` or local,
written by path). Records buffer in memory and are appended in one job when
:data:`FLUSH_RECORDS` of them have gathered and again when the run closes,
with the summary row. The dispatcher serialises ``emit`` and ``close`` under
its lock, which is why the buffer needs none of its own; a flush is a Spark
write made under that lock, so it holds up every other thread's records while
it runs. A write that fails raises from ``emit`` or ``close``:
the engine reports it as ``E120`` and the run's status stands. A batch that
failed to write is dropped, not retried.
"""

from __future__ import annotations

from collections.abc import Callable, Collection
from typing import TYPE_CHECKING

from weevr.config.paths import resolve_fuse_path
from weevr.delta import is_table_alias
from weevr.model.execution import LogLevel
from weevr.telemetry.delta_row import DeltaSinkRow
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.sink import RunContextInfo, sink_threshold
from weevr.telemetry.sinks.file import check_lakehouse_mounted
from weevr.telemetry.sinks.rows import row_schema
from weevr.telemetry.summary import RunSummary

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

FLUSH_RECORDS = 1000
"""Buffered records that trigger an append before the run closes."""


class TargetTableError(ValueError):
    """The sink's table is a Target of the run; the sink writes nothing."""


def alias_key(alias: str) -> str:
    """The case-folded identity of a table name, for when its location is unknown."""
    return f"alias:{alias.lower()}"


def _default_identity(spark: SparkSession, table: str) -> str | None:
    """A table's identity without the catalog: its normalised path, else its folded name."""
    if is_table_alias(table):
        return alias_key(table)
    return resolve_fuse_path(table, spark).rstrip("/")


class DeltaSink:
    """Appends each run's records and summary row to a Delta table.

    Args:
        spark: The run's Spark session.
        table: A metastore table name or a Delta path.
        name: Names the sink in logs and in ``E120``.
        level: The sink's level.
        identity_of: Maps the table (name or path) to its identity, or
            ``None`` when it can't be resolved; by default its normalised
            path or case-folded name. The engine passes the one it keys
            targets by.
        targets: Returns the identities of the run's targets, keyed the way
            ``identity_of`` keys the table; called once, at ``open``.
        flush_every: Buffered records that trigger an append.

    Raises:
        ValueError: If ``level`` is not one of the four levels.
    """

    def __init__(
        self,
        spark: SparkSession,
        table: str,
        name: str = "delta",
        level: LogLevel | str = LogLevel.STANDARD,
        identity_of: Callable[[str], str | None] | None = None,
        targets: Callable[[], Collection[str]] = tuple,
        flush_every: int = FLUSH_RECORDS,
    ) -> None:
        """Hold the table and an empty buffer."""
        sink_threshold(level)
        self._spark = spark
        self._table = table
        self._name = name
        self._level = LogLevel(level)
        self._identity_of = identity_of or (lambda ref: _default_identity(spark, ref))
        self._targets = targets
        self._flush_every = flush_every
        self._buffer: list[DeltaSinkRow] = []
        self._run: RunContextInfo | None = None
        self._refused = False

    @property
    def name(self) -> str:
        """Names the sink in logs and in ``E120``."""
        return self._name

    @property
    def level(self) -> str:
        """The sink's level."""
        return self._level.value

    def open(self, run: RunContextInfo) -> None:
        """Start a run's buffer, after checking the table against the run's targets.

        The check fails closed: the sink writes only once it has compared
        the table with the run's targets and found no match.

        Raises:
            TargetTableError: The table's identity matches a target's. The
                sink then buffers and writes nothing for the run.
            Exception: Whatever computing the identities raised; the sink
                writes nothing for the run either.
        """
        self._run = run
        self._buffer = []
        self._refused = True
        identities = self._identities()
        targets = set(self._targets())
        if identities & targets:
            raise TargetTableError(f"Table {self._table!r} is a Target of the run")
        self._refused = False

    def emit(self, record: TelemetryRecord) -> None:
        """Buffer a record; append the buffer when it reaches the flush size."""
        if self._refused or self._run is None:
            return
        self._buffer.append(
            DeltaSinkRow.from_record(
                record,
                run_id=self._run.run_id,
                project_id=self._run.project_id,
                correlation_id=self._run.correlation_id,
            )
        )
        if len(self._buffer) >= self._flush_every:
            self._flush()

    def close(self, summary: RunSummary) -> None:
        """Append the buffered records and the run's summary row in one write."""
        run, refused = self._run, self._refused
        self._run = None
        self._refused = False
        if run is None or refused:
            self._buffer = []
            return
        self._buffer.append(
            DeltaSinkRow.from_summary(
                summary,
                run_id=run.run_id,
                project_id=run.project_id,
                correlation_id=run.correlation_id,
            )
        )
        self._flush()

    def _identities(self) -> set[str]:
        """The keys the table is compared by: its identity and, for a name, its folded name."""
        found = {self._identity_of(self._table)} - {None}
        if is_table_alias(self._table):
            found.add(alias_key(self._table))
        return {key for key in found if key is not None}

    def _flush(self) -> None:
        """Append the buffer to the table, creating it if absent; the buffer is emptied first."""
        rows, self._buffer = self._buffer, []
        values = [tuple(row.model_dump().values()) for row in rows]
        writer = (
            self._spark.createDataFrame(values, row_schema(DeltaSinkRow))
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
        )
        if is_table_alias(self._table):
            writer.saveAsTable(self._table)
            return
        path = resolve_fuse_path(self._table, self._spark)
        check_lakehouse_mounted(path)
        writer.save(path)


__all__ = [
    "FLUSH_RECORDS",
    "DeltaSink",
    "TargetTableError",
    "alias_key",
]
