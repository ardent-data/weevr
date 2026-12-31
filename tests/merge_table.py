"""A Delta table to merge into, and what each merge did to it."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from weevr.engine.executor import execute_thread
from weevr.engine.result import ThreadResult
from weevr.model.load import CdcConfig, LoadConfig
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.warp import WarpBinding, WarpConfig
from weevr.model.write import WriteConfig
from weevr.operations.merge_update import ColumnRoles
from weevr.operations.writers import MergeCounts, execute_cdc_merge, write_target

AUDIT = ("loaded_at",)
"""The audit columns of every table here."""


class MergeTable:
    """A Delta table and the merges run on it."""

    def __init__(
        self, spark: SparkSession, path: str, first: DataFrame, *, deletion_vectors: bool = True
    ) -> None:
        self.spark, self.path = spark, path
        properties = {
            "delta.enableDeletionVectors": str(deletion_vectors).lower(),
            "delta.enableChangeDataFeed": "true",
        }
        first.write.format("delta").options(**properties).save(path)

    @classmethod
    def at(cls, spark: SparkSession, path: str) -> MergeTable:
        """The table at ``path``, which a thread creates or has created."""
        found = cls.__new__(cls)
        found.spark, found.path = spark, path
        return found

    def merge(
        self, df: DataFrame, *, drift: str = "discard", change_hash: str | None = None, **write: Any
    ) -> MergeCounts:
        """Merge ``df``, and return what was counted."""
        config = WriteConfig(**{"mode": "merge", "match_keys": ["id"], **write})
        target = Target.model_validate({"path": self.path, "drift": {"columns": drift}})
        counts = MergeCounts()
        counts.written = write_target(
            self.spark,
            df,
            target,
            config,
            self.path,
            roles=ColumnRoles(audit=AUDIT, change_hash=change_hash),
            counts=counts,
        )
        return counts

    def apply(
        self,
        changes: DataFrame,
        *,
        load: Mapping[str, Any] | None = None,
        drift: str = "discard",
        **write: Any,
    ) -> dict[str, int]:
        """Merge a window of ``changes``, whose ``op`` is I, U or D, in ``ts`` order."""
        settings = {
            "mode": "cdc",
            "cdc": {
                "operation_column": "op",
                "insert_value": "I",
                "update_value": "U",
                "delete_value": "D",
                "on_delete": "soft_delete" if "soft_delete_column" in write else "hard_delete",
            },
            "watermark_column": "ts",
            "watermark_type": "int",
            **(load or {}),
        }
        config = LoadConfig.model_validate(settings)
        assert isinstance(config.cdc, CdcConfig)
        return execute_cdc_merge(
            self.spark,
            changes,
            self.path,
            WriteConfig(**{"mode": "merge", "match_keys": ["id"], **write}),
            config.cdc,
            load_config=config,
            evolve=drift == "add",
            roles=ColumnRoles(audit=AUDIT),
        )

    def run_thread(
        self, source: str, *, warp: list[dict[str, Any]] | None = None, **blocks: Any
    ) -> ThreadResult:
        """Run a thread that merges the Delta table at ``source`` into this one.

        ``blocks`` are the thread's own; ``warp`` lists the target's warp columns.
        """
        target = {"path": self.path, **blocks.pop("target", {})}
        write = {"mode": "merge", "match_keys": ["id"], **blocks.pop("write", {})}
        body = {
            "name": "t",
            "config_version": "2.0",
            "sources": {"s": {"type": "delta", "alias": source}},
            "target": target,
            "write": write,
            **blocks,
        }
        thread = Thread.model_validate(body)
        if warp is not None:
            columns = WarpConfig.model_validate({"config_version": "2.0", "columns": warp})
            folder = str(Path(source).parent)
            thread.bind_warp(
                WarpBinding(warp=columns, warp_file=None, thread_dir=folder, writable=True)
            )
        return execute_thread(self.spark, thread)

    @property
    def version(self) -> int:
        return self._history().collect()[0]["version"]

    def updated(self) -> int:
        """The rows the last merge that made a commit updated."""
        merges = self._history().filter("operation = 'MERGE'").orderBy(F.desc("version"))
        return int(merges.collect()[0]["operationMetrics"]["numTargetRowsUpdated"])

    def _history(self) -> DataFrame:
        return DeltaTable.forPath(self.spark, self.path).history()

    def rows(self) -> dict[int, dict[str, Any]]:
        rows = self.spark.read.format("delta").load(self.path).collect()
        return {row["id"]: {k: v for k, v in row.asDict().items() if k != "id"} for row in rows}

    def changes_since(self, version: int) -> int:
        reader = self.spark.read.format("delta").option("readChangeFeed", "true")
        return reader.option("startingVersion", version).load(self.path).count()


def batch_of(spark: SparkSession, *values: str, run: int = 1) -> DataFrame:
    """``(id, v)`` rows with an audit column that differs by run."""
    df = spark.sql(f"SELECT * FROM VALUES {', '.join(values)} AS t(id, v)")
    return df.withColumn("loaded_at", F.lit(run))
