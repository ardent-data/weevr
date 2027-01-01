"""Which matched rows a merge updates, and what they are given."""

from __future__ import annotations

import hashlib
import itertools
from collections.abc import Callable
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from merge_table import MergeTable, batch_of
from spark_helpers import dataframe_class
from weevr.errors.exceptions import ExecutionError
from weevr.model.target import Target
from weevr.model.write import WriteConfig
from weevr.operations import writers
from weevr.operations.target_handle import TargetHandle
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


VALUES = (None, 1, 2)
RESULTS: dict[str, Callable[[int | None, int | None], int | None]] = {
    "plain": lambda old, new: new,
    "never": lambda old, new: old,
    "set_once": lambda old, new: new if old is None else old,
    "max": lambda old, new: max((v for v in (old, new) if v is not None), default=None),
    "min": lambda old, new: min((v for v in (old, new) if v is not None), default=None),
    "ignore_nulls": lambda old, new: old if new is None else new,
}


class TestUpdateRules:
    PAIRS = dict(enumerate(itertools.product(VALUES, VALUES)))
    """Every stored and new value, by row."""

    @pytest.mark.parametrize("rule", list(RESULTS))
    @pytest.mark.parametrize("kind", ["int", "string", "date", "struct<a: int>"])
    def test_each_rule_on_every_pair_of_values(
        self, spark: SparkSession, tmp_delta_path, rule: str, kind: str
    ) -> None:
        make = {
            "string": "string(v)",
            "date": "date_add(DATE '2026-01-01', v)",
            "struct<a: int>": "IF(v IS NULL, NULL, named_struct('a', v))",
        }.get(kind, "v")
        read = {
            "string": "int(v)",
            "date": "date_diff(v, DATE '2026-01-01')",
            "struct<a: int>": "v.a",
        }.get(kind, "v")

        def side(at: int, run: int) -> DataFrame:
            rows = [(row, pair[at], run) for row, pair in self.PAIRS.items()]
            df = spark.createDataFrame(rows, "id long, v int, loaded_at int")
            return df.withColumn("v", F.expr(make))

        table = MergeTable(spark, tmp_delta_path("pairs"), side(0, 1))
        rules: dict[str, Any] = {} if rule == "plain" else {"update_rules": {rule: ["v"]}}
        table.merge(side(1, 2), **rules)

        stored = spark.read.format("delta").load(table.path).selectExpr("id", read, "loaded_at")
        found = {row[0]: (row[1], row[2]) for row in stored.collect()}
        expected = {}
        for row, (old, new) in self.PAIRS.items():
            result = RESULTS[rule](old, new)
            expected[row] = (result, 1 if result == old else 2)
        assert found == expected

    def test_a_new_row_takes_every_value(self, spark: SparkSession, table: MergeTable) -> None:
        table.merge(batch_of(spark, "(8, 'x')", run=2), update_rules={"never": ["v"]})
        assert table.rows()[8] == {"v": "x", "loaded_at": 2}

    def test_the_star_covers_the_columns_without_a_rule(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        def side(**columns: str) -> DataFrame:
            return spark.sql("SELECT 1 AS id").withColumns(
                {name: F.expr(sql) for name, sql in columns.items()}
            )

        first = side(a="'a'", b="'b'", h="'1'", loaded_at="1", gone="true")
        table = MergeTable(spark, tmp_delta_path("star"), first)
        null = "CAST(NULL AS STRING)"
        table.merge(
            side(a=null, b="'z'", h=null, loaded_at="CAST(NULL AS INT)"),
            change_hash="h",
            soft_delete_column="gone",
            update_rules={"never": ["B"], "ignore_nulls": "*"},
        )
        assert table.rows()[1] == {
            "a": "a",
            "b": "b",
            "h": None,
            "loaded_at": None,
            "gone": None,
        }

    def test_rules_decide_values_when_the_row_is_updated_anyway(
        self, spark: SparkSession, table: MergeTable
    ) -> None:
        rules = {"set_once": ["v"]}
        table.merge(batch_of(spark, "(1, 'z')", run=2), update_when="always", update_rules=rules)
        assert table.rows()[1] == {"v": "a", "loaded_at": 2}

    def test_a_column_new_to_the_table(self, spark: SparkSession, table: MergeTable) -> None:
        batch = batch_of(spark, "(1, 'a')", "(2, 'b')", run=2)
        rules = {"max": ["m"], "never": ["n"], "ignore_nulls": "*"}
        columns = {"m": F.expr("if(id = 1, 5, NULL)"), "n": F.lit(7)}
        table.merge(batch.withColumns(columns), drift="add", update_rules=rules)
        rows = table.rows()
        assert (rows[1]["m"], rows[1]["n"], rows[1]["loaded_at"]) == (5, None, 2)
        assert (rows[2]["m"], rows[2]["n"], rows[2]["loaded_at"]) == (None, None, 1)

    def test_maps_and_variants_take_rules_that_need_no_order(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        def side(number: str) -> DataFrame:
            return spark.sql(
                f"SELECT 1 AS id, n, IF(n IS NULL, NULL, map('k', n)) AS m, "
                f"parse_json(string(n)) AS j FROM VALUES (CAST({number} AS INT)) AS t(n)"
            )

        table = MergeTable(spark, tmp_delta_path("nested"), side("1"))
        table.merge(side("NULL"), update_rules={"ignore_nulls": "*"})
        assert table.version == 0
        table.merge(side("2"), update_rules={"set_once": ["m"], "ignore_nulls": ["j"]})
        row = table.rows()[1]
        assert (row["m"], row["j"].toPython()) == ({"k": 1}, 2)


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

    def test_changed_and_unchanged_rows(self, spark: SparkSession, table: MergeTable) -> None:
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

    def test_a_failed_version_read_after_the_merge_leaves_its_counts(
        self, spark: SparkSession, table: MergeTable, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        original, merged = writers._execute_merge, []

        def merge(*args: Any, **kwargs: Any) -> None:
            original(*args, **kwargs)
            merged.append(True)

        read = TargetHandle.current_version

        def version(handle: TargetHandle) -> int | None:
            if merged:
                handle._version_read_failed = True
                return None
            return read(handle)

        monkeypatch.setattr(writers, "_execute_merge", merge)
        monkeypatch.setattr(TargetHandle, "current_version", version)
        assert table.merge(batch_of(spark, "(1, 'z')")) == MergeCounts(written=1, unchanged=0)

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


def test_a_threads_audit_columns_do_not_make_a_row_differ(
    spark: SparkSession, table: MergeTable, tmp_delta_path
) -> None:
    source = tmp_delta_path("source")
    batch = batch_of(spark, "(1, 'a')", "(2, 'z')").drop("loaded_at")
    batch.write.format("delta").save(source)
    table.run_thread(source, target={"audit_columns": {"loaded_at": "7"}})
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
    feed = {"mode": "cdc", "cdc": {"operation_column": "op", "insert_value": "I"}}
    blocks: dict[str, Any] = {"load": feed} if cdc else {}
    result = table.run_thread(
        source,
        exports=[{"name": "copy", "type": "parquet", "path": exported}],
        **blocks,
    )
    assert result.rows_written == 0
    assert result.telemetry.rows_unchanged is None
    assert [export.rows_written for export in result.telemetry.export_results] == [2]
    assert spark.read.parquet(exported).count() == 2
    assert not [d for d in result.telemetry.diagnostics if d.code == "E119"]


def test_a_thread_reports_its_unchanged_rows(
    spark: SparkSession, table: MergeTable, tmp_path: Any
) -> None:
    source = str(tmp_path / "source")
    batch_of(spark, "(1, 'a')", "(2, 'z')").write.format("delta").save(source)
    result = table.run_thread(source)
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
            load: dict[str, Any] = {"load": self.LOAD} if cdc else {}
            found.run_thread(source, **load, **blocks)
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


def test_a_legacy_hash_of_a_decimal_with_more_places_in_the_table(
    spark: SparkSession, tmp_delta_path
) -> None:
    """The hash calculated from the stored row has the text of the table's type."""
    path, source = tmp_delta_path("t"), tmp_delta_path("s")
    spark.sql("SELECT 1 AS id, CAST(7 AS DECIMAL(18, 4)) AS v, 'old' AS h").write.format(
        "delta"
    ).save(path)
    spark.sql("SELECT 1 AS id, CAST('1.50' AS DECIMAL(10, 2)) AS v").write.format("delta").save(
        source
    )
    table = MergeTable.at(spark, path)
    hashed = {"name": "h", "columns": ["v"], "algorithm": "sha256"}
    table.run_thread(
        source,
        keys={"hash_encoding": "legacy", "change_detection": hashed},
        write={"update_rules": {"ignore_nulls": ["v"]}},
    )
    assert table.rows()[1]["h"] == hashlib.sha256(b"1.5000").hexdigest()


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
