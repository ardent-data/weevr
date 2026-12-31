"""Which matched rows a merge updates, and what they are given."""

from __future__ import annotations

from typing import Any

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from weevr.engine.executor import execute_thread
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.write import WriteConfig
from weevr.operations.writers import write_target

pytestmark = pytest.mark.spark

AUDIT = ("loaded_at",)


class MergeTable:
    """A Delta table and the merges run on it."""

    def __init__(self, spark: SparkSession, path: str, first: DataFrame) -> None:
        self.spark, self.path = spark, path
        properties = {"delta.enableDeletionVectors": "true", "delta.enableChangeDataFeed": "true"}
        first.write.format("delta").options(**properties).save(path)

    def merge(self, df: DataFrame, *, drift: str = "discard", **write: Any) -> None:
        config = WriteConfig(**{"mode": "merge", "match_keys": ["id"], **write})
        target = Target.model_validate({"path": self.path, "drift": {"columns": drift}})
        write_target(self.spark, df, target, config, self.path, audit_columns=AUDIT)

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


def _rows(spark: SparkSession, *values: str, run: int = 1) -> DataFrame:
    """``(id, v)`` rows with an audit column that differs by run."""
    df = spark.sql(f"SELECT * FROM VALUES {', '.join(values)} AS t(id, v)")
    return df.withColumn("loaded_at", F.lit(run))


@pytest.fixture()
def table(spark: SparkSession, tmp_delta_path) -> MergeTable:
    return MergeTable(spark, tmp_delta_path("t"), _rows(spark, "(1, 'a')", "(2, 'b')", "(3, NULL)"))


class TestUnchangedRows:
    def test_a_rerun_makes_no_commit(self, spark: SparkSession, table: MergeTable) -> None:
        table.merge(_rows(spark, "(1, 'a')", "(2, 'b')", "(3, NULL)", run=2))
        assert table.version == 0
        assert {row["loaded_at"] for row in table.rows().values()} == {1}

    def test_only_the_rows_that_differ_are_updated(
        self, spark: SparkSession, table: MergeTable
    ) -> None:
        table.merge(_rows(spark, "(1, 'a')", "(2, NULL)", "(3, 'c')", "(4, 'd')", run=2))
        assert table.updated() == 2
        assert table.rows() == {
            1: {"v": "a", "loaded_at": 1},
            2: {"v": None, "loaded_at": 2},
            3: {"v": "c", "loaded_at": 2},
            4: {"v": "d", "loaded_at": 2},
        }
        # Before and after for each update, and one insert.
        assert table.changes_since(1) == 5

    def test_always_updates_every_matched_row(self, spark: SparkSession, table: MergeTable) -> None:
        table.merge(_rows(spark, "(1, 'a')", "(2, 'b')", run=2), update_when="always")
        assert table.updated() == 2
        assert [row["loaded_at"] for row in table.rows().values()].count(2) == 2

    @pytest.mark.parametrize("update_when", ["columns_differ", "always"])
    def test_a_table_of_keys_and_audit_columns(
        self, spark: SparkSession, tmp_delta_path, update_when: str
    ) -> None:
        first = _rows(spark, "(1, 'a')").drop("v")
        table = MergeTable(spark, tmp_delta_path("keys"), first)
        table.merge(first.withColumn("loaded_at", F.lit(2)), update_when=update_when)
        assert table.rows()[1]["loaded_at"] == (2 if update_when == "always" else 1)

    def test_nested_columns_are_compared_by_value(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        def nested(number: int) -> DataFrame:
            return spark.sql(
                f"SELECT id, map('k', n) m, named_struct('x', n) s, parse_json(string(n)) j "
                f"FROM VALUES (1, 1), (2, {number}) AS t(id, n)"
            )

        table = MergeTable(spark, tmp_delta_path("nested"), nested(1))
        table.merge(nested(1))
        assert table.version == 0
        table.merge(nested(2))
        assert table.updated() == 1


class TestColumnsTheTableLacks:
    def test_an_added_column_updates_rows_that_have_a_value_for_it(
        self, spark: SparkSession, table: MergeTable
    ) -> None:
        batch = _rows(spark, "(1, 'a')", "(2, 'b')", run=2)
        table.merge(batch.withColumn("new", F.expr("if(id = 1, 'x', NULL)")), drift="add")
        assert table.rows()[1] == {"v": "a", "loaded_at": 2, "new": "x"}
        assert table.rows()[2] == {"v": "b", "loaded_at": 1, "new": None}

    @pytest.mark.parametrize("update_when", ["columns_differ", "always"])
    def test_a_column_that_is_not_added_is_left_out(
        self, spark: SparkSession, table: MergeTable, update_when: str
    ) -> None:
        batch = _rows(spark, "(1, 'z')").withColumn("new", F.lit("x"))
        table.merge(batch, update_when=update_when)
        assert table.rows()[1] == {"v": "z", "loaded_at": 1}

    def test_columns_match_whatever_their_case(
        self, spark: SparkSession, table: MergeTable
    ) -> None:
        batch = _rows(spark, "(1, 'z')", "(2, 'b')").withColumnsRenamed({"id": "ID", "v": "V"})
        table.merge(batch)
        assert table.updated() == 1
        assert table.rows()[1]["v"] == "z"


class TestSoftDelete:
    @pytest.fixture()
    def table(self, spark: SparkSession, tmp_delta_path) -> MergeTable:
        first = _rows(spark, "(1, 'a')", "(2, 'b')", "(3, NULL)")
        flagged = first.withColumn("gone", F.lit(None).cast("boolean"))
        return MergeTable(spark, tmp_delta_path("soft"), flagged)

    @pytest.fixture()
    def merge(self, spark: SparkSession, table: MergeTable) -> Any:
        def run(*values: str, **write: Any) -> None:
            soft = {"on_no_match_source": "soft_delete", "soft_delete_column": "gone"}
            table.merge(_rows(spark, *values, run=9), **soft, **write)

        return run

    @pytest.mark.parametrize("active", [None, False])
    def test_a_returning_row_is_unflagged(
        self, table: MergeTable, merge: Any, active: bool | None
    ) -> None:
        write = {} if active is None else {"soft_delete_active_value": active}
        merge("(1, 'a')", "(2, 'b')", **write)
        assert table.rows()[3]["gone"] is True
        merge("(1, 'a')", "(2, 'b')", "(3, NULL)", **write)
        assert table.updated() == 1
        assert table.rows()[3] == {"v": None, "loaded_at": 9, "gone": active}

    def test_a_flagged_row_is_not_flagged_again(self, table: MergeTable, merge: Any) -> None:
        merge("(1, 'a')", "(2, 'b')")
        version = table.version
        merge("(1, 'a')", "(2, 'b')")
        assert table.version == version

    def test_nor_when_every_matched_row_is_updated(self, table: MergeTable, merge: Any) -> None:
        merge("(1, 'a')", "(2, 'b')")
        merge("(1, 'a')", "(2, 'b')", update_when="always")
        assert table.updated() == 2


def _run_thread(spark: SparkSession, table: MergeTable, source: str, **blocks: Any) -> Any:
    """Run a thread that merges the table at ``source`` into ``table``."""
    target = {"path": table.path, **blocks.pop("target", {})}
    write = {"mode": "merge", "match_keys": ["id"], **blocks.pop("write", {})}
    config = {
        "name": "t",
        "config_version": "2.0",
        "sources": {"s": {"type": "delta", "alias": source}},
        "target": target,
        "write": write,
        **blocks,
    }
    return execute_thread(spark, Thread.model_validate(config))


def test_a_threads_audit_columns_do_not_make_a_row_differ(
    spark: SparkSession, table: MergeTable, tmp_delta_path
) -> None:
    source = tmp_delta_path("source")
    batch = _rows(spark, "(1, 'a')", "(2, 'z')").drop("loaded_at")
    batch.write.format("delta").save(source)
    _run_thread(spark, table, source, target={"audit_columns": {"loaded_at": "7"}})
    assert {key: row["loaded_at"] for key, row in table.rows().items()} == {1: 1, 2: 7, 3: 1}
