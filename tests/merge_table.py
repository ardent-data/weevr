"""A Delta table to merge into, and what each merge did to it."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from weevr.model.load import CdcConfig, LoadConfig
from weevr.model.target import Target
from weevr.model.write import WriteConfig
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

    def merge(self, df: DataFrame, *, drift: str = "discard", **write: Any) -> MergeCounts:
        """Merge ``df``, and return what was counted."""
        config = WriteConfig(**{"mode": "merge", "match_keys": ["id"], **write})
        target = Target.model_validate({"path": self.path, "drift": {"columns": drift}})
        counts = MergeCounts()
        counts.written = write_target(
            self.spark, df, target, config, self.path, audit_columns=AUDIT, counts=counts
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
            audit_columns=AUDIT,
        )

    @property
    def version(self) -> int:
        return self._last("version")

    def updated(self) -> int:
        """The rows the last commit updated."""
        return int(self._last("operationMetrics")["numTargetRowsUpdated"])

    def _last(self, column: str) -> Any:
        return DeltaTable.forPath(self.spark, self.path).history(1).collect()[0][column]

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
