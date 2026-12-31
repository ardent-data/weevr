"""Which matched rows a merge updates, and what they are given."""

from __future__ import annotations

import itertools
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from merge_table import MergeTable, batch_of
from spark_helpers import dataframe_class
from weevr.engine.executor import execute_thread
from weevr.errors.exceptions import ExecutionError
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.write import WriteConfig
from weevr.operations import writers
from weevr.operations.writers import MergeCounts, write_target

pytestmark = pytest.mark.spark


@pytest.fixture()
def table(spark: SparkSession, tmp_delta_path) -> MergeTable:
    return MergeTable(
        spark, tmp_delta_path("t"), batch_of(spark, "(1, 'a')", "(2, 'b')", "(3, NULL)")
    )


class TestUnchangedRows:
    def test_a_rerun_makes_no_commit(self, spark: SparkSession, table: MergeTable) -> None:
        table.merge(batch_of(spark, "(1, 'a')", "(2, 'b')", "(3, NULL)", run=2))
        assert table.version == 0
        assert {row["loaded_at"] for row in table.rows().values()} == {1}

    def test_only_the_rows_that_differ_are_updated(
        self, spark: SparkSession, table: MergeTable
    ) -> None:
        table.merge(batch_of(spark, "(1, 'a')", "(2, NULL)", "(3, 'c')", "(4, 'd')", run=2))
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
        table.merge(batch_of(spark, "(1, 'a')", "(2, 'b')", run=2), update_when="always")
        assert table.updated() == 2
        assert [row["loaded_at"] for row in table.rows().values()].count(2) == 2

    @pytest.mark.parametrize("update_when", ["columns_differ", "always"])
    def test_a_table_of_keys_and_audit_columns(
        self, spark: SparkSession, tmp_delta_path, update_when: str
    ) -> None:
        first = batch_of(spark, "(1, 'a')").drop("v")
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
        batch = batch_of(spark, "(1, 'a')", "(2, 'b')", run=2)
        table.merge(batch.withColumn("new", F.expr("if(id = 1, 'x', NULL)")), drift="add")
        assert table.rows()[1] == {"v": "a", "loaded_at": 2, "new": "x"}
        assert table.rows()[2] == {"v": "b", "loaded_at": 1, "new": None}

    @pytest.mark.parametrize("update_when", ["columns_differ", "always"])
    def test_a_column_that_is_not_added_is_left_out(
        self, spark: SparkSession, table: MergeTable, update_when: str
    ) -> None:
        batch = batch_of(spark, "(1, 'z')").withColumn("new", F.lit("x"))
        table.merge(batch, update_when=update_when)
        assert table.rows()[1] == {"v": "z", "loaded_at": 1}

    def test_columns_match_whatever_their_case(
        self, spark: SparkSession, table: MergeTable
    ) -> None:
        batch = batch_of(spark, "(1, 'z')", "(2, 'b')").withColumnsRenamed({"id": "ID", "v": "V"})
        table.merge(batch)
        assert table.updated() == 1
        assert table.rows()[1]["v"] == "z"


class TestCounts:
    @pytest.mark.parametrize("deletion_vectors", [True, False])
    def test_a_rerun_writes_nothing(
        self, spark: SparkSession, tmp_delta_path, deletion_vectors: bool, caplog: Any
    ) -> None:
        first = batch_of(spark, "(1, 'a')", "(2, 'b')")
        path = tmp_delta_path("rerun")
        table = MergeTable(spark, path, first, deletion_vectors=deletion_vectors)
        counts = table.merge(first)
        # Without a commit there are no metrics to say how many rows were looked at.
        assert counts == MergeCounts(written=0, unchanged=None if deletion_vectors else 2)
        assert "Commit metrics" not in caplog.text

    def test_changed_and_unchangedbatch_of(self, spark: SparkSession, table: MergeTable) -> None:
        counts = table.merge(batch_of(spark, "(1, 'a')", "(2, 'z')", "(4, 'd')", "(5, 'e')"))
        assert counts == MergeCounts(written=3, unchanged=1)

    def test_deleted_rows_are_written(self, spark: SparkSession, table: MergeTable) -> None:
        counts = table.merge(batch_of(spark, "(1, 'a')"), on_no_match_source="hard_delete")
        assert counts == MergeCounts(written=2, unchanged=1)

    @pytest.mark.parametrize("ignored", ["on_match", "on_no_match_target"])
    def test_ignored_rows_leave_the_unchanged_ones_unknown(
        self, spark: SparkSession, table: MergeTable, ignored: str
    ) -> None:
        counts = table.merge(batch_of(spark, "(1, 'z')", "(4, 'd')"), **{ignored: "ignore"})
        assert counts == MergeCounts(written=1, unchanged=None)

    def test_a_commit_of_another_writer_leaves_the_counts_unknown(
        self, spark: SparkSession, table: MergeTable, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        original = writers._execute_merge

        def interleaved(*args: Any, **kwargs: Any) -> None:
            original(*args, **kwargs)
            batch_of(spark, "(9, 'x')").write.format("delta").mode("append").save(table.path)

        monkeypatch.setattr(writers, "_execute_merge", interleaved)
        assert table.merge(batch_of(spark, "(1, 'z')")) == MergeCounts(written=None, unchanged=None)

    def test_the_input_is_not_counted(
        self, spark: SparkSession, table: MergeTable, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def fail(_: DataFrame) -> int:
            raise AssertionError("the merge's input was counted")

        batch = batch_of(spark, "(1, 'z')")
        monkeypatch.setattr(dataframe_class(), "count", fail)
        config = WriteConfig(mode="merge", match_keys=["id"])
        target = Target(path=table.path)
        written = write_target(spark, batch, target, config, table.path, keys_checked=True)
        assert written == 1


class TestSoftDelete:
    @pytest.fixture()
    def table(self, spark: SparkSession, tmp_delta_path) -> MergeTable:
        first = batch_of(spark, "(1, 'a')", "(2, 'b')", "(3, NULL)")
        flagged = first.withColumn("gone", F.lit(None).cast("boolean"))
        return MergeTable(spark, tmp_delta_path("soft"), flagged)

    @pytest.fixture()
    def merge(self, spark: SparkSession, table: MergeTable) -> Any:
        def run(*values: str, **write: Any) -> MergeCounts:
            soft = {"on_no_match_source": "soft_delete", "soft_delete_column": "gone"}
            return table.merge(batch_of(spark, *values, run=9), **soft, **write)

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
        assert merge("(1, 'a')", "(2, 'b')").written == 1
        version = table.version
        assert merge("(1, 'a')", "(2, 'b')").written == 0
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
    batch = batch_of(spark, "(1, 'a')", "(2, 'z')").drop("loaded_at")
    batch.write.format("delta").save(source)
    _run_thread(spark, table, source, target={"audit_columns": {"loaded_at": "7"}})
    assert {key: row["loaded_at"] for key, row in table.rows().items()} == {1: 1, 2: 7, 3: 1}


@pytest.mark.parametrize("cdc", [False, True], ids=["merge", "change feed"])
def test_a_thread_reports_what_changed_and_an_export_what_it_holds(
    spark: SparkSession, table: MergeTable, tmp_path: Any, cdc: bool
) -> None:
    source, exported = str(tmp_path / "source"), str(tmp_path / "exported")
    batch = batch_of(spark, "(1, 'a')", "(2, 'b')")
    if cdc:
        batch = batch.withColumn("op", F.lit("I"))
    batch.write.format("delta").save(source)
    load = {"mode": "cdc", "cdc": {"operation_column": "op", "insert_value": "I"}}
    result = _run_thread(
        spark,
        table,
        source,
        exports=[{"name": "copy", "type": "parquet", "path": exported}],
        **({"load": load} if cdc else {}),
    )
    assert result.rows_written == 0
    assert result.telemetry.rows_unchanged is None
    assert [export.rows_written for export in result.telemetry.export_results] == [2]
    assert spark.read.parquet(exported).count() == 2
    assert not [d for d in result.telemetry.diagnostics if d.code == "E119"]


def test_a_thread_reports_its_unchangedbatch_of(
    spark: SparkSession, table: MergeTable, tmp_path: Any
) -> None:
    source = str(tmp_path / "source")
    batch_of(spark, "(1, 'a')", "(2, 'z')").write.format("delta").save(source)
    result = _run_thread(spark, table, source)
    assert (result.rows_written, result.telemetry.rows_unchanged) == (1, 1)


class TestDeclaredHash:
    """``update_when: hash_differs``, on a table loaded by the thread itself."""

    KEYS = {"change_detection": {"name": "h", "columns": ["v"]}}
    WRITE = {"update_when": "hash_differs"}
    LOAD = {
        "mode": "cdc",
        "cdc": {"operation_column": "op", "insert_value": "I", "update_value": "U"},
        "watermark_column": "ts",
        "watermark_type": "int",
    }

    @pytest.fixture(params=[False, True], ids=["merge", "change feed"])
    def run(self, request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Any) -> Any:
        """Run a thread over ``(id, v, unlisted)`` rows, and return its table."""
        cdc, runs = request.param, itertools.count(1)

        def run(*values: str, table: str = "t", **blocks: Any) -> MergeTable:
            number = next(runs)
            df = spark.sql(f"SELECT * FROM VALUES {', '.join(values)} AS t(id, v, unlisted)")
            if cdc:
                df = df.withColumns({"op": F.lit("U"), "ts": F.lit(number)})
            source = str(tmp_path / f"source{number}")
            df.write.format("delta").save(source)
            found = MergeTable.at(spark, str(tmp_path / table))
            load = {"load": self.LOAD} if cdc else {}
            _run_thread(spark, found, source, **load, **blocks)
            return found

        return run

    def test_only_a_change_of_the_hash_updates_a_row(self, run: Any) -> None:
        run("(1, 'a', 'x')", "(2, 'b', 'x')", keys=self.KEYS, write=self.WRITE)
        table = run("(1, 'a', 'y')", "(2, 'z', 'y')", keys=self.KEYS, write=self.WRITE)
        assert table.updated() == 1
        rows = table.rows()
        assert (rows[1]["v"], rows[1]["unlisted"]) == ("a", "x")
        assert (rows[2]["v"], rows[2]["unlisted"]) == ("z", "y")
        assert rows[2]["h"] not in (None, rows[1]["h"])

    @pytest.mark.parametrize("drift", ["discard", "add"])
    def test_a_table_without_the_hash_stops_the_thread(self, run: Any, drift: str) -> None:
        table = run("(1, 'a', 'x')")
        version = table.version
        with pytest.raises(ExecutionError) as caught:
            run(
                "(1, 'b', 'x')",
                "(2, 'c', 'x')",
                keys=self.KEYS,
                write=self.WRITE,
                target={"drift": {"columns": drift}},
            )
        [found] = caught.value.diagnostics
        assert (found.code, found.expected) == ("E146", ("h",))
        assert table.version == version

    def test_a_hash_column_added_by_hand_is_filled_once(
        self, spark: SparkSession, run: Any
    ) -> None:
        table = run("(1, 'a', 'x')", "(2, NULL, 'x')")
        spark.sql(f"ALTER TABLE delta.`{table.path}` ADD COLUMN h STRING")
        rows = ("(1, 'a', 'x')", "(2, NULL, 'x')")
        run(*rows, keys=self.KEYS, write=self.WRITE)
        assert table.updated() == 2
        assert all(row["h"] is not None for row in table.rows().values())
        run(*rows, keys=self.KEYS, write=self.WRITE)
        assert table.updated() == 0


@pytest.mark.parametrize("returning", ["(3, NULL)", "(3, 'c')"])
def test_a_returning_row_is_unflagged_whatever_its_hash(
    spark: SparkSession, tmp_delta_path, returning: str
) -> None:
    def hashed(df: DataFrame) -> DataFrame:
        return df.withColumn("h", F.md5(F.coalesce("v", F.lit(""))))

    first = hashed(batch_of(spark, "(1, 'a')", "(3, NULL)"))
    table = MergeTable(
        spark, tmp_delta_path("soft"), first.withColumn("gone", F.expr("if(id = 3, true, null)"))
    )
    batch = hashed(batch_of(spark, "(1, 'a')", returning, run=2))
    table.merge(
        batch,
        change_hash="h",
        update_when="hash_differs",
        on_no_match_source="soft_delete",
        soft_delete_column="gone",
    )
    assert table.updated() == 1
    assert table.rows()[3]["gone"] is None
