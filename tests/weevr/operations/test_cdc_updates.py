"""Which stored rows a window of changes updates."""

from __future__ import annotations

from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from merge_table import MergeTable, batch_of

pytestmark = pytest.mark.spark

NOTHING = {"inserts": 0, "updates": 0, "deletes": 0}


def _changes(spark: SparkSession, *values: str, run: int = 2) -> DataFrame:
    """``(op, ts, id, v)`` changes with an audit column."""
    df = spark.sql(f"SELECT * FROM VALUES {', '.join(values)} AS t(op, ts, id, v)")
    return df.withColumn("loaded_at", F.lit(run))


@pytest.fixture()
def table(spark: SparkSession, tmp_delta_path) -> MergeTable:
    first = batch_of(spark, "(1, 'a')", "(2, 'b')", "(3, NULL)", "(4, 'd')")
    return MergeTable(spark, tmp_delta_path("t"), first.withColumn("ts", F.lit(0)))


@pytest.fixture()
def flagged(spark: SparkSession, tmp_delta_path) -> MergeTable:
    """A soft-delete table: key 1 is live, key 2 is deleted."""
    first = batch_of(spark, "(1, 'a')", "(2, 'b')").withColumn("ts", F.lit(0))
    return MergeTable(
        spark, tmp_delta_path("soft"), first.withColumn("gone", F.expr("if(id = 2, true, null)"))
    )


WINDOW = ("('U', 1, 1, 'z')", "('D', 1, 2, 'b')", "('I', 1, 5, 'e')", "('D', 1, 3, 'x')")
REPLACED = ("('D', 1, 4, 'd')", "('I', 2, 4, 'D')")


class TestReplay:
    def test_a_replayed_window_makes_no_commit(
        self, spark: SparkSession, table: MergeTable
    ) -> None:
        assert table.apply(_changes(spark, *WINDOW, *REPLACED)) == {
            "inserts": 1,
            "updates": 2,
            "deletes": 2,
        }
        version, stored = table.version, table.rows()
        assert table.apply(_changes(spark, *WINDOW, *REPLACED, run=3)) == NOTHING
        assert table.version == version
        assert table.rows() == stored

    def test_always_updates_every_row_an_update_matches(
        self, spark: SparkSession, table: MergeTable
    ) -> None:
        window = _changes(spark, "('U', 0, 1, 'a')", *REPLACED)
        table.apply(window)
        assert table.apply(window, update_when="always") == {**NOTHING, "updates": 2}

    def test_an_update_with_the_stored_values_leaves_the_row(
        self, spark: SparkSession, table: MergeTable
    ) -> None:
        window = _changes(spark, "('U', 0, 1, 'a')", "('U', 0, 3, 'c')")
        assert table.apply(window) == {**NOTHING, "updates": 1}
        assert (table.rows()[1]["loaded_at"], table.rows()[3]["loaded_at"]) == (1, 2)


@pytest.mark.parametrize("active", [None, False])
class TestSoftDelete:
    def _apply(
        self, table: MergeTable, changes: DataFrame, active: bool | None, **write: Any
    ) -> dict[str, int]:
        flag = {"soft_delete_column": "gone", "soft_delete_active_value": active}
        return table.apply(changes, **flag, **write)

    @pytest.mark.parametrize("op", ["I", "U"])
    def test_a_deleted_row_comes_back_with_the_same_values(
        self, spark: SparkSession, flagged: MergeTable, active: bool | None, op: str
    ) -> None:
        counts = self._apply(flagged, _changes(spark, f"('{op}', 0, 2, 'b')"), active)
        assert counts == {**NOTHING, "updates": 1}
        assert flagged.rows()[2] == {"v": "b", "ts": 0, "loaded_at": 2, "gone": active}

    def test_a_live_row_keeps_its_flag(
        self, spark: SparkSession, flagged: MergeTable, active: bool | None
    ) -> None:
        self._apply(flagged, _changes(spark, "('U', 0, 1, 'z')"), active)
        assert flagged.rows()[1] == {"v": "z", "ts": 0, "loaded_at": 2, "gone": active}

    def test_a_live_row_flagged_false_stays_so_without_an_active_value(
        self, spark: SparkSession, flagged: MergeTable, active: bool | None
    ) -> None:
        spark.sql(f"UPDATE delta.`{flagged.path}` SET gone = false WHERE id = 1")
        self._apply(flagged, _changes(spark, "('U', 0, 1, 'z')"), active)
        assert (flagged.rows()[1]["v"], flagged.rows()[1]["gone"]) == ("z", False)

    @pytest.mark.parametrize("follows", [False, True], ids=["insert", "insert and update"])
    def test_a_feed_without_a_delete_value_restores_a_deleted_row(
        self, spark: SparkSession, flagged: MergeTable, active: bool | None, follows: bool
    ) -> None:
        window = ["('I', 1, 2, 'x')", *(["('U', 2, 2, 'y')"] if follows else [])]
        cdc = {"operation_column": "op", "insert_value": "I", "update_value": "U"}
        load = {"cdc": {**cdc, "on_delete": "soft_delete"}}
        self._apply(flagged, _changes(spark, *window), active, load=load)
        row = flagged.rows()[2]
        assert (row["v"], row["gone"]) == ("y" if follows else "x", active)

    def test_a_replayed_delete_and_return_changes_nothing(
        self, spark: SparkSession, flagged: MergeTable, active: bool | None
    ) -> None:
        window = ("('D', 1, 1, 'a')", "('D', 1, 2, 'b')", "('I', 2, 2, 'B')")
        self._apply(flagged, _changes(spark, *window), active)
        assert self._apply(flagged, _changes(spark, *window, run=3), active) == NOTHING
        assert flagged.rows()[1]["gone"] is True
        assert flagged.rows()[2] == {"v": "B", "ts": 2, "loaded_at": 2, "gone": active}
