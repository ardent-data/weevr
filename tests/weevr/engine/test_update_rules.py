"""``write.update_rules`` in whole threads: columns the output lacks, checks, change feeds."""

from __future__ import annotations

import itertools
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from merge_table import MergeTable
from weevr.errors.exceptions import ExecutionError
from weevr.model.keys import KeyConfig
from weevr.operations.hashing import compute_keys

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

    def test_a_column_only_the_warp_adds_needs_an_order_too(self, feed: Feed) -> None:
        warp = [{"name": "id", "type": "bigint"}, {"name": "m", "type": "map<string,int>"}]
        with pytest.raises(ExecutionError) as caught:
            feed.run("id long", (1,), write={"update_rules": {"max": ["m"]}}, warp=warp)
        assert [(d.code, d.expected) for d in caught.value.diagnostics] == [("E145", ("m",))]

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

    @pytest.mark.parametrize("windows", [1, 2, 3])
    @pytest.mark.parametrize("soft", [False, True], ids=["hard delete", "soft delete"])
    def test_an_update_after_the_new_insert_does_not_bring_the_old_row_back(
        self, spark: SparkSession, changes: Feed, soft: bool, windows: int
    ) -> None:
        write = {**self.SPARSE, **(self.SOFT if soft else {})}
        load = {**CDC, "cdc": {**CDC["cdc"], "on_delete": "soft_delete" if soft else "hard_delete"}}
        delete, insert = (1, "a", "b", "D", 2), (1, None, "n", "I", 3)
        update = (1, None, "z", "U", 4)
        later = {
            1: [[delete, insert, update]],
            2: [[delete], [insert, update]],
            3: [[delete], [insert], [update]],
        }[windows]
        for number, batch in enumerate([[(1, "a", "b", "I", 1)], *later]):
            source = str(changes.root / f"window{number}")
            shape = f"{self.SHAPE}, op string, seq long"
            spark.createDataFrame(batch, shape).write.format("delta").save(source)
            changes.table.run_thread(source, load=load, write=write)
        assert changes.row() == {"a": None, "b": "z", **({"gone": False} if soft else {})}

    def test_an_update_after_a_delete_without_an_insert_follows_the_rules(
        self, spark: SparkSession, changes: Feed
    ) -> None:
        shape = f"{self.SHAPE}, op string, seq long"
        windows = [[(1, "a", "b", "I", 1)], [(1, "a", "b", "D", 2), (1, None, "z", "U", 3)]]
        for number, batch in enumerate(windows):
            source = str(changes.root / f"window{number}")
            spark.createDataFrame(batch, shape).write.format("delta").save(source)
            changes.table.run_thread(source, load=CDC, write=self.SPARSE)
        assert changes.row() == {"a": "a", "b": "z"}


class TestChangeHash:
    """The stored hash describes the row as it is stored, whatever the rules kept."""

    SHAPE = "id long, status string, price int"

    def _blocks(self, encoding: str = "canonical", when: str | None = None, **write: Any) -> Any:
        detection = {"name": "h", "columns": ["status", "price"]}
        settings = {"update_rules": {"max": ["price"]}, **write}
        if when is not None:
            settings["update_when"] = when
        return {
            "keys": {"change_detection": detection, "hash_encoding": encoding},
            "write": settings,
        }

    def _audited(self, blocks: Any, run: str) -> Any:
        return {**blocks, "target": {"audit_columns": {"seen": f"'{run}'"}}}

    def _expected(self, feed: Feed, encoding: str) -> dict[int, str]:
        """The hash of each stored row, calculated from the table alone."""
        stored = feed.spark.read.format("delta").load(feed.table.path)
        config = KeyConfig.model_validate(
            {**self._blocks(encoding)["keys"], "hash_encoding": encoding}
        )
        made = compute_keys(stored.drop("h"), config)
        return {row["id"]: row["h"] for row in made.select("id", "h").collect()}

    def _check(self, feed: Feed, encoding: str = "canonical") -> None:
        held = {key: row["h"] for key, row in feed.table.rows().items()}
        assert held == self._expected(feed, encoding)

    @pytest.mark.parametrize("encoding", ["canonical", "legacy"])
    @pytest.mark.parametrize("when", ["columns_differ", "hash_differs"])
    def test_the_hash_follows_the_resulting_row(self, feed: Feed, when: str, encoding: str) -> None:
        blocks = self._blocks(encoding, when)
        sent = [("open", 10), ("open", 8), ("open", 11), ("closed", 8), ("closed", 8)]
        results = [("open", 10, "0"), ("open", 10, "0"), ("open", 11, "2"), ("closed", 11, "3")]
        results.append(("closed", 11, "3"))
        for number, (row, result) in enumerate(zip(sent, results, strict=True)):
            feed.run(self.SHAPE, (1, *row), **self._audited(blocks, str(number)))
            held = feed.row()
            if feed.cdc and when == "columns_differ":
                result = (*result[:2], str(number))  # a change's ordering value is data too
            assert (held["status"], held["price"], held["seen"]) == result
            self._check(feed, encoding)

    def test_a_sparse_feed_keeps_a_true_hash(self, feed: Feed) -> None:
        blocks = self._blocks(update_rules={"ignore_nulls": "*"})
        feed.run(self.SHAPE, (1, "open", 10), (2, "open", 5), **blocks)
        feed.run(self.SHAPE, (1, None, 12), (2, None, None), (3, None, 1), **blocks)
        assert (feed.row(1)["status"], feed.row(1)["price"]) == ("open", 12)
        self._check(feed)

    @pytest.mark.parametrize("rules", [None, {"max": ["price"]}], ids=["no rules", "rules"])
    @pytest.mark.parametrize("when", ["columns_differ", "hash_differs"])
    def test_a_missing_hash_is_filled_in_without_touching_audit_columns(
        self, spark: SparkSession, tmp_path: Path, when: str, rules: Any
    ) -> None:
        feed = Feed(spark, tmp_path, cdc=False)
        blocks = self._blocks(when=when, update_rules=rules)
        if rules is None:
            del blocks["write"]["update_rules"]
        feed.run(self.SHAPE, (1, "open", 10), (2, "open", 20), **self._audited(blocks, "first"))
        spark.sql(f"UPDATE delta.`{feed.table.path}` SET h = NULL")
        result = feed.run(
            self.SHAPE, (1, "open", 10), (2, "closed", 20), **self._audited(blocks, "second")
        )
        assert result.rows_written == 2
        assert (feed.row(1)["seen"], feed.row(2)["seen"]) == ("first", "second")
        self._check(feed)
        again = feed.run(
            self.SHAPE, (1, "open", 10), (2, "closed", 20), **self._audited(blocks, "third")
        )
        assert again.rows_written == 0

    @pytest.mark.parametrize("replaced", [False, True], ids=["update", "replacement"])
    def test_a_change_feed_fills_in_a_missing_hash_too(
        self, spark: SparkSession, tmp_path: Path, replaced: bool
    ) -> None:
        table = MergeTable.at(spark, str(tmp_path / "target"))
        load = {**CDC, "watermark_inclusive": True}
        window = [(1, "open", 10, "U", 1)]
        if replaced:
            window = [(1, "open", 10, "D", 1), (1, "open", 10, "I", 1)]
        filled = None
        for run in ("first", "second"):
            source = str(tmp_path / run)
            shape = f"{self.SHAPE}, op string, seq long"
            spark.createDataFrame(window, shape).write.format("delta").save(source)
            result = table.run_thread(source, load=load, **self._audited(self._blocks(), run))
            if run == "first":
                filled = table.rows()[1]["h"]
                spark.sql(f"UPDATE delta.`{table.path}` SET h = NULL")
        assert result.rows_written == 1
        assert (table.rows()[1]["h"], table.rows()[1]["seen"]) == (filled, "first")

    @pytest.mark.parametrize("when", ["columns_differ", "hash_differs"])
    def test_a_hash_of_other_columns_than_before_is_only_corrected(
        self, spark: SparkSession, tmp_path: Path, when: str
    ) -> None:
        feed = Feed(spark, tmp_path, cdc=False)
        blocks = self._blocks(when=when)
        feed.run(self.SHAPE, (1, "open", 10), **self._audited(blocks, "first"))
        before = feed.row()["h"]
        blocks["keys"]["change_detection"]["columns"] = ["price"]
        feed.run(self.SHAPE, (1, "open", 10), **self._audited(blocks, "second"))
        assert feed.row()["h"] != before
        assert feed.row()["seen"] == "first"

    def test_a_hashed_column_the_warp_leaves_out_stops_a_first_write(self, feed: Feed) -> None:
        warp = [{"name": "id", "type": "bigint"}, {"name": "price", "type": "int"}]
        with pytest.raises(ExecutionError) as caught:
            feed.run(self.SHAPE, (1, "open", 10), warp=warp, **self._blocks())
        assert [(d.code, d.expected) for d in caught.value.diagnostics] == [("E147", ("status",))]
        assert not (Path(feed.table.path) / "_delta_log").exists()
        added = {"drift": {"columns": "add"}}
        feed.run(self.SHAPE, (1, "open", 10), warp=warp, target=added, **self._blocks())
        assert feed.row()["status"] == "open"

    def test_a_default_counts_as_the_stored_value(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        feed = Feed(spark, tmp_path, cdc=False)
        target = {"columns": {"status": {"type": "string", "default": "none"}}}
        for price in (10, 12):
            feed.run(self.SHAPE, (1, None, price), target=target, **self._blocks())
            assert feed.row()["status"] == "none"
            self._check(feed)

    def test_a_renamed_column_is_hashed_as_it_is_stored(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        feed = Feed(spark, tmp_path, cdc=False)
        blocks = self._blocks(update_rules={"max": ["amount"]})
        target = {
            "mapping_mode": "explicit",
            "columns": {name: {} for name in ("id", "status", "h")} | {"amount": {"expr": "price"}},
        }
        hashes = []
        for price in (10, 8, 12):
            feed.run(self.SHAPE, (1, "open", price), target=target, **blocks)
            hashes.append((feed.row()["amount"], feed.row()["h"]))
        assert [amount for amount, _ in hashes] == [10, 10, 12]
        assert hashes[0] == hashes[1] != hashes[2]

    def test_a_hashed_column_that_is_not_stored_stops_the_thread(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        feed = Feed(spark, tmp_path, cdc=False)
        target = {"columns": {"status": {"discard": True}}}
        with pytest.raises(ExecutionError) as caught:
            feed.run(self.SHAPE, (1, "open", 10), target=target, **self._blocks())
        [found] = caught.value.diagnostics
        assert (found.code, found.expected) == ("E147", ("status",))
        assert not (Path(feed.table.path) / "_delta_log").exists()
        # Without a rule on a hashed column the hash is the feed's, as before.
        blocks = self._blocks(update_rules={"never": ["id2"]})
        del blocks["write"]["update_rules"]
        feed.run(self.SHAPE, (1, "open", 10), target=target, **blocks)
        assert feed.row()["price"] == 10


class TestColumnNames:
    @pytest.mark.parametrize("drift", ["discard", "add"])
    def test_a_name_with_a_dot_merges(self, feed: Feed, drift: str) -> None:
        target = {"mapping_mode": "explicit", "drift": {"columns": drift}}
        feed.run("id long, `net.amount` int", (1, 5), target=target)
        feed.run("id long, `net.amount` int", (1, 7), (2, 1), target=target)
        assert (feed.row(1), feed.row(2)) == ({"net.amount": 7}, {"net.amount": 1})
