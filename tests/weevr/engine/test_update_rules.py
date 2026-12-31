"""``write.update_rules`` in whole threads: columns the output lacks, checks, change feeds."""

from __future__ import annotations

import itertools
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from merge_table import MergeTable
from weevr.errors.exceptions import ExecutionError

pytestmark = pytest.mark.spark

CDC = {
    "mode": "cdc",
    "cdc": {
        "operation_column": "op",
        "insert_value": "I",
        "update_value": "U",
        "delete_value": "D",
    },
    "watermark_column": "seq",
    "watermark_type": "long",
}


class Feed:
    """A thread over its own source; each run's rows replace the source."""

    def __init__(self, spark: SparkSession, root: Path, *, cdc: bool) -> None:
        self.spark, self.root, self.cdc = spark, root, cdc
        self.table = MergeTable.at(spark, str(root / "target"))
        self.runs = itertools.count(1)

    def run(self, columns: str, *rows: tuple[Any, ...], op: str = "U", **blocks: Any) -> Any:
        number = next(self.runs)
        if self.cdc:
            columns += ", op string, seq long"
            rows = tuple((*row, op, number) for row in rows)
        source = str(self.root / f"source{number}")
        self.spark.createDataFrame(list(rows), columns).write.format("delta").save(source)
        load = {"load": CDC} if self.cdc else {}
        return self.table.run_thread(source, **load, **blocks)

    def row(self, key: int = 1) -> dict[str, Any]:
        return {k: v for k, v in self.table.rows()[key].items() if k != "seq"}


@pytest.fixture(params=[False, True], ids=["merge", "change feed"])
def feed(request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path) -> Feed:
    return Feed(spark, tmp_path, cdc=request.param)


@pytest.fixture()
def changes(spark: SparkSession, tmp_path: Path) -> Feed:
    return Feed(spark, tmp_path, cdc=True)


class TestColumnsTheOutputLacks:
    RULES = ("never", "set_once", "max", "min", "ignore_nulls")

    @pytest.mark.parametrize("default", [None, 99], ids=["no warp", "warp default"])
    @pytest.mark.parametrize("rule", RULES)
    def test_a_rule_keeps_the_stored_value(
        self, feed: Feed, rule: str, default: int | None
    ) -> None:
        feed.run("id long, a string, m int", (1, "x", 5))
        warp = None
        if default is not None:
            warp = [
                {"name": "id", "type": "bigint"},
                {"name": "a", "type": "string"},
                {"name": "m", "type": "int", "default": default},
            ]
        write = {"update_rules": {rule: ["m"]}}
        feed.run("id long, a string", (1, "y"), (2, "z"), write=write, warp=warp)
        assert feed.row(1) == {"a": "y", "m": 5}
        assert feed.row(2) == {"a": "z", "m": default}

    def test_a_null_stored_value_does_not_take_the_warps_default(self, feed: Feed) -> None:
        feed.run("id long, a string, m int", (1, "x", None))
        warp = [
            {"name": "id", "type": "bigint"},
            {"name": "a", "type": "string"},
            {"name": "m", "type": "int", "default": 99},
        ]
        write = {"update_rules": {"set_once": ["m"]}}
        feed.run("id long, a string", (1, "y"), write=write, warp=warp)
        assert feed.row() == {"a": "y", "m": None}

    def test_the_report_tells_kept_columns_from_nulled_ones(self, feed: Feed) -> None:
        feed.run("id long, a string, kept int, lost int", (1, "x", 5, 6))
        write = {"update_rules": {"never": ["kept"]}}
        result = feed.run("id long, a string", (1, "y"), write=write)
        assert feed.row() == {"a": "y", "kept": 5, "lost": None}
        [found] = [d for d in result.telemetry.diagnostics if d.code == "E129"]
        nulled, kept = found.message.split("; an updated")[0].rsplit("; the output lacks", 1)
        assert "lost" in nulled
        assert "written as null" in nulled
        assert "kept" in kept
        assert set(found.expected) == {"kept", "lost"}

    def test_a_struct_that_lacks_a_field_was_sent(self, feed: Feed) -> None:
        feed.run("id long, s struct<a: int, b: int>", (1, (1, 2)))
        write = {"update_rules": {"ignore_nulls": ["s"]}}
        feed.run("id long, s struct<a: int>", (1, (9,)), write=write)
        assert tuple(feed.row()["s"]) == (9, None)

    @pytest.mark.parametrize("rule", ["set_once", "ignore_nulls"])
    def test_a_struct_that_gains_a_field(self, feed: Feed, rule: str) -> None:
        feed.run("id long, s struct<a: int>", (1, (1,)), (2, None))
        write = {"update_rules": {rule: ["s"]}}
        rows = ((1, (7, 8) if rule == "ignore_nulls" else None), (2, (3, 4)), (3, None))
        shape = "id long, s struct<a: int, b: int>"
        feed.run(shape, *rows, write=write, target={"drift": {"columns": "add"}})
        first = (7, 8) if rule == "ignore_nulls" else (1, None)
        assert [feed.row(key)["s"] and tuple(feed.row(key)["s"]) for key in (1, 2, 3)] == [
            first,
            (3, 4),
            None,
        ]

    def test_the_gained_field_can_be_deeper(self, feed: Feed) -> None:
        old = "array<struct<`a'b`: int>>, m struct<n: map<string, struct<a: int>>>"
        new = "array<struct<`a'b`: int, c: int>>, m struct<n: map<string, struct<a: int, c: int>>>"
        feed.run(f"id long, v string, l {old}", (1, "x", [(1,)], ({"k": (2,)},)))
        write = {"update_rules": {"ignore_nulls": "*"}}
        target = {"drift": {"columns": "add"}}
        feed.run(f"id long, v string, l {new}", (1, "y", None, None), write=write, target=target)
        row = feed.row()
        assert [tuple(item) for item in row["l"]] == [(1, None)]
        assert {key: tuple(item) for key, item in row["m"]["n"].items()} == {"k": (2, None)}


class TestChecks:
    @pytest.mark.parametrize("exists", [False, True], ids=["first write", "later"])
    @pytest.mark.parametrize(
        ("rules", "code", "columns"),
        [
            ({"never": ["a"], "set_once": ["shiped_at"]}, "E144", ("shiped_at",)),
            ({"max": ["m"]}, "E145", ("m",)),
            ({"min": "*", "never": ["a"]}, "E145", ("m",)),
        ],
        ids=["unknown column", "map", "map under the star"],
    )
    def test_the_thread_stops_before_it_writes(
        self, feed: Feed, exists: bool, rules: dict[str, Any], code: str, columns: tuple[str, ...]
    ) -> None:
        shape, row = "id long, a string, m map<string, int>", (1, "x", {"k": 1})
        if exists:
            feed.run(shape, row)
        seed = {"seed": {"rows": [{"id": 9, "a": "seed"}]}}
        with pytest.raises(ExecutionError) as caught:
            feed.run(shape, (1, "y", {"k": 2}), write={"update_rules": rules}, target=seed)
        assert [(d.code, d.expected) for d in caught.value.diagnostics] == [(code, columns)]
        assert (Path(feed.table.path) / "_delta_log").exists() is exists
        if exists:
            assert feed.row() == {"a": "x", "m": {"k": 1}}

    def test_a_rule_may_name_a_column_only_the_table_or_the_output_has(self, feed: Feed) -> None:
        feed.run("id long, a string, old int", (1, "x", 5))
        write = {"update_rules": {"never": ["old"], "max": ["new"]}}
        feed.run("id long, a string, new int", (1, "y", 7), write=write)
        assert feed.row() == {"a": "y", "old": 5}

    def test_the_operation_column_is_not_a_target_column(self, changes: Feed) -> None:
        with pytest.raises(ExecutionError) as caught:
            changes.run("id long", (1,), write={"update_rules": {"never": ["op"]}})
        assert [d.code for d in caught.value.diagnostics] == ["E144"]


class TestSparseChanges:
    SHAPE = "id long, a string, b string"
    SPARSE = {"update_rules": {"ignore_nulls": "*"}}
    SOFT = {"soft_delete_column": "gone", "soft_delete_active_value": False}

    def test_an_update_keeps_what_it_does_not_send(self, changes: Feed) -> None:
        changes.run(self.SHAPE, (1, "a", "b"), op="I")
        changes.run(self.SHAPE, (1, None, "z"), write=self.SPARSE)
        assert changes.row() == {"a": "a", "b": "z"}

    @pytest.mark.parametrize("windows", [1, 2])
    @pytest.mark.parametrize("soft", [False, True], ids=["hard delete", "soft delete"])
    def test_a_row_inserted_after_its_delete_is_a_new_one(
        self, spark: SparkSession, changes: Feed, soft: bool, windows: int
    ) -> None:
        write = {**self.SPARSE, **(self.SOFT if soft else {})}
        load = {**CDC, "cdc": {**CDC["cdc"], "on_delete": "soft_delete" if soft else "hard_delete"}}
        shape = f"{self.SHAPE}, op string, seq long"
        rows = [[(1, "a", "b", "I", 1)], [(1, "a", "b", "D", 2)], [(1, None, "z", "I", 3)]]
        batches = rows if windows == 2 else [rows[0], rows[1] + rows[2]]
        for number, batch in enumerate(batches):
            source = str(changes.root / f"window{number}")
            spark.createDataFrame(batch, shape).write.format("delta").save(source)
            changes.table.run_thread(source, load=load, write=write)
        expected = {"a": None, "b": "z", **({"gone": False} if soft else {})}
        assert changes.row() == expected

    def test_an_update_of_a_deleted_row_follows_the_rules(
        self, spark: SparkSession, changes: Feed
    ) -> None:
        write = {**self.SPARSE, **self.SOFT}
        load = {**CDC, "cdc": {**CDC["cdc"], "on_delete": "soft_delete"}}
        shape = f"{self.SHAPE}, op string, seq long"
        for number, row in enumerate(
            [(1, "a", "b", "I", 1), (1, None, None, "D", 2), (1, None, "z", "U", 3)]
        ):
            source = str(changes.root / f"window{number}")
            spark.createDataFrame([row], shape).write.format("delta").save(source)
            changes.table.run_thread(source, load=load, write=write)
        assert changes.row() == {"a": "a", "b": "z", "gone": False}
