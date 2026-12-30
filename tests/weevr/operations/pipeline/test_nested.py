"""The explode and flatten steps: what they make of nested columns, and what they refuse."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import TypeAdapter
from pyspark.sql import DataFrame, SparkSession

from documents import write_document, write_project
from weevr.context import Context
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


@pytest.fixture()
def customers(spark: SparkSession) -> DataFrame:
    return spark.sql(
        """
        SELECT 1 AS id,
               named_struct('name', 'Ann', 'address',
                            named_struct('city', 'Oslo', 'tags', array('a'))) AS customer,
               'x' AS note
        UNION ALL
        SELECT 2, NULL, 'y'
        """
    )


class TestFlatten:
    """One column per struct field."""

    def test_fields_take_the_structs_place(self, customers: DataFrame, ansi: str) -> None:
        out = _run(customers, {"flatten": {"columns": ["customer"]}})
        assert out.columns == ["id", "customer_name", "customer_address", "note"]
        assert dict(out.dtypes)["customer_address"].startswith("struct<")

    def test_a_null_struct_keeps_its_row(self, customers: DataFrame) -> None:
        out = _run(customers, {"flatten": {"columns": ["customer"], "recursive": True}})
        assert _rows(out) == [(1, "Ann", "Oslo", ["a"], "x"), (2, None, None, None, "y")]

    def test_recursive_joins_the_names_on_the_way(self, customers: DataFrame) -> None:
        step = {"columns": ["customer"], "recursive": True, "separator": "__"}
        out = _run(customers, {"flatten": step})
        assert out.columns == [
            "id",
            "customer__name",
            "customer__address__city",
            "customer__address__tags",
            "note",
        ]

    def test_without_prefix(self, customers: DataFrame) -> None:
        out = _run(customers, {"flatten": {"columns": ["customer"], "prefix": False}})
        assert out.columns == ["id", "name", "address", "note"]

    def test_without_prefix_nested_structs_keep_their_own(self, customers: DataFrame) -> None:
        step = {"columns": ["customer"], "prefix": False, "recursive": True}
        out = _run(customers, {"flatten": step})
        assert out.columns == ["id", "name", "address_city", "address_tags", "note"]

    def test_several_columns(self, spark: SparkSession) -> None:
        df = spark.sql("SELECT struct(1 AS x) AS a, 9 AS m, struct(2 AS x) AS b")
        out = _run(df, {"flatten": {"columns": ["b", "a"]}})
        assert out.columns == ["a_x", "m", "b_x"]
        assert _rows(out) == [(1, 9, 2)]

    def test_a_field_can_take_the_structs_name(self, spark: SparkSession) -> None:
        df = spark.sql("SELECT struct(1 AS a, 2 AS b) AS a")
        assert _run(df, {"flatten": {"columns": ["a"], "prefix": False}}).columns == ["a", "b"]

    def test_names_with_dots_or_another_case(self, spark: SparkSession) -> None:
        df = spark.sql("SELECT named_struct('x.y', 1) AS `C.d`")
        out = _run(df, {"flatten": {"columns": ["c.D"]}})
        assert out.columns == ["C.d_x.y"]
        assert _rows(out) == [(1,)]


class TestFlattenRefuses:
    """What stops the thread while it is planned."""

    def test_every_clash_is_named(self, spark: SparkSession) -> None:
        df = spark.sql("SELECT 1 AS ID, struct(1 AS id, 2 AS x) AS a, struct(3 AS X, 4 AS y) AS b")
        error = _refused(df, {"flatten": {"columns": ["a", "b"], "prefix": False}})
        (problem,) = error.diagnostics
        assert (problem.code, problem.expected) == ("E141", ("id", "X"))
        assert (problem.step_index, problem.step_type) == (0, "flatten")

    def test_a_column_that_is_no_struct(self, customers: DataFrame) -> None:
        (problem,) = _refused(customers, {"flatten": {"columns": ["customer", "note"]}}).diagnostics
        assert (problem.code, problem.expected) == ("E140", ("note",))

    def test_variant_points_to_its_own_step(self, spark: SparkSession) -> None:
        df = spark.sql("SELECT parse_json('{}') AS v")
        (problem,) = _refused(df, {"flatten": {"columns": ["v"]}}).diagnostics
        assert problem.code == "E140"
        assert "variant_extract" in (problem.hint or "")


@pytest.mark.parametrize(
    ("step", "columns", "row"),
    [
        pytest.param(
            {"explode": {"column": "xs", "as": "x", "position": "at", "outer": False}},
            ["note", "x", "at", "st", "NOTE"],
            ("l", 7, 0, (1,), "r"),
            id="explode",
        ),
        pytest.param(
            {"flatten": {"columns": ["st"]}},
            ["note", "xs", "st_p", "NOTE"],
            ("l", [7], 1, "r"),
            id="flatten",
        ),
    ],
)
def test_other_columns_may_share_a_name(
    spark: SparkSession, step: dict[str, Any], columns: list[str], row: tuple
) -> None:
    """A join can leave two columns of one name, for a later step to drop."""
    df = spark.sql("SELECT 'l' AS note, array(7) AS xs, struct(1 AS p) AS st, 'r' AS NOTE")
    out = _run(df, step)
    assert out.columns == columns
    assert _rows(out) == [row]


def test_a_struct_without_fields_leaves_nothing(spark: SparkSession) -> None:
    df = spark.createDataFrame([(1, ())], "id int, empty struct<>")
    assert _run(df, {"flatten": {"columns": ["empty"]}}).columns == ["id"]


def test_both_steps_in_a_with_block_and_a_preview(spark: SparkSession, tmp_path: Path) -> None:
    root = tmp_path / "p.weevr"
    write_project(root)
    source = str(tmp_path / "source")
    spark.sql(
        "SELECT 1 AS id, array(struct('a' AS sku), struct('b' AS sku)) AS lines"
    ).write.format("delta").save(source)
    write_document(
        root / "lines.thread",
        {
            "config_version": "2.0",
            "sources": {"orders": {"type": "delta", "alias": source}},
            "with": {
                "lines": {
                    "from": "orders",
                    "steps": [
                        {"explode": {"column": "lines", "as": "line", "position": "no"}},
                        {"flatten": {"columns": ["line"]}},
                    ],
                }
            },
            "steps": [{"join": {"source": "lines", "on": ["id"], "include": ["line_sku", "no"]}}],
            "target": {"path": str(tmp_path / "target")},
        },
    )
    context = Context(spark, project=str(root))
    preview = context.run("lines.thread", mode="preview")
    assert preview.status == "success"
    assert context.run("lines.thread").status == "success"
    loaded = spark.read.format("delta").load(str(tmp_path / "target"))
    found = {(row["line_sku"], row["no"]) for row in loaded.collect()}
    assert found == {("a", 0), ("b", 1)}
