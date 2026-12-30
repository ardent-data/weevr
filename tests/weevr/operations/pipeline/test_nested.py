"""The explode step: rows from arrays, and what it refuses."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import TypeAdapter
from pyspark.sql import DataFrame, SparkSession

from weevr.errors import ExecutionError
from weevr.model.pipeline import Step
from weevr.operations.pipeline import run_pipeline

pytestmark = pytest.mark.spark


def _run(df: DataFrame, step: dict[str, Any], scope: str | None = None) -> DataFrame:
    return run_pipeline(df, [TypeAdapter(Step).validate_python(step)], {}, scope=scope)


def _rows(df: DataFrame) -> list[tuple]:
    return [tuple(row) for row in df.collect()]


def _refused(df: DataFrame, step: dict[str, Any], scope: str | None = None) -> ExecutionError:
    with pytest.raises(ExecutionError) as caught:
        _run(df, step, scope)
    return caught.value


@pytest.fixture()
def orders(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [(1, ["a", "b"], "x"), (2, [], "y"), (3, None, "z")],
        "id int, items array<string>, note string",
    )


class TestExplode:
    """One row per array item."""

    def test_rows_without_items_are_kept(self, orders: DataFrame, ansi: str) -> None:
        out = _run(orders, {"explode": {"column": "items"}})
        assert out.columns == ["id", "items", "note"]
        assert _rows(out) == [(1, "a", "x"), (1, "b", "x"), (2, None, "y"), (3, None, "z")]

    def test_outer_false_drops_them(self, orders: DataFrame) -> None:
        out = _run(orders, {"explode": {"column": "items", "outer": False}})
        assert _rows(out) == [(1, "a", "x"), (1, "b", "x")]

    def test_as_renames_the_item_in_place(self, orders: DataFrame) -> None:
        out = _run(orders, {"explode": {"column": "items", "as": "item"}})
        assert out.columns == ["id", "item", "note"]

    def test_position_follows_the_item(self, orders: DataFrame) -> None:
        step = {"explode": {"column": "items", "as": "item", "position": "line"}}
        out = _run(orders, step)
        assert out.columns == ["id", "item", "line", "note"]
        assert _rows(out) == [
            (1, "a", 0, "x"),
            (1, "b", 1, "x"),
            (2, None, None, "y"),
            (3, None, None, "z"),
        ]

    def test_position_without_outer(self, orders: DataFrame) -> None:
        step = {"explode": {"column": "items", "outer": False, "position": "line"}}
        assert _rows(_run(orders, step)) == [(1, "a", 0, "x"), (1, "b", 1, "x")]

    def test_position_can_take_the_arrays_name(self, orders: DataFrame) -> None:
        step = {"explode": {"column": "items", "as": "item", "position": "items"}}
        assert _run(orders, step).columns == ["id", "item", "items", "note"]

    def test_names_with_dots_or_another_case(self, spark: SparkSession) -> None:
        df = spark.sql("SELECT array(1, 2) AS `Line.Items`, 5 AS `a.b`")
        out = _run(df, {"explode": {"column": "line.items", "as": "x.y", "position": "p.q"}})
        assert out.columns == ["x.y", "p.q", "a.b"]
        assert _rows(out) == [(1, 0, 5), (2, 1, 5)]

    def test_an_unnamed_item_keeps_the_columns_own_spelling(self, spark: SparkSession) -> None:
        df = spark.sql("SELECT array(1) AS Items")
        assert _run(df, {"explode": {"column": "items"}}).columns == ["Items"]


class TestExplodeRefuses:
    """What stops the thread while it is planned."""

    @pytest.mark.parametrize("column", ["id", "note"])
    def test_a_column_that_is_no_array(self, orders: DataFrame, column: str) -> None:
        error = _refused(orders, {"explode": {"column": column}})
        (problem,) = error.diagnostics
        assert (problem.code, problem.expected) == ("E140", (column,))
        assert (problem.step_index, problem.step_type) == (0, "explode")
        assert (error.step_index, error.step_type) == (0, "explode")

    def test_a_map_is_named_as_unsupported(self, spark: SparkSession) -> None:
        df = spark.sql("SELECT map('a', 1) AS tags")
        (problem,) = _refused(df, {"explode": {"column": "tags"}}).diagnostics
        assert problem.code == "E140"
        assert "map" in (problem.hint or "")

    @pytest.mark.parametrize(
        ("names", "taken"),
        [
            ({"as": "note"}, "note"),
            ({"as": "NOTE"}, "NOTE"),
            ({"position": "id"}, "id"),
        ],
    )
    def test_a_name_another_column_has(
        self, orders: DataFrame, names: dict[str, str], taken: str
    ) -> None:
        (problem,) = _refused(orders, {"explode": {"column": "items", **names}}).diagnostics
        assert (problem.code, problem.expected) == ("E141", (taken,))

    def test_the_with_block_is_named(self, orders: DataFrame) -> None:
        error = _refused(orders, {"explode": {"column": "id"}}, scope="lines")
        assert "with block 'lines'" in error.message

    def test_no_job_runs(self, orders: DataFrame, job_counter: Any) -> None:
        with job_counter() as counter:
            _refused(orders, {"explode": {"column": "id"}})
        assert counter.jobs == 0

    def test_a_missing_column(self, orders: DataFrame) -> None:
        error = _refused(orders, {"explode": {"column": "nope"}})
        assert (error.step_index, error.step_type) == (0, "explode")
