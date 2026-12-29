"""Steps that meet two types give one result, with ANSI mode off and on."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import TypeAdapter
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from weevr.errors import ExecutionError
from weevr.model.fact import FactConfig
from weevr.model.pipeline import ResolveParams, Step
from weevr.model.validation import Assertion
from weevr.operations.assertions import evaluate_assertions
from weevr.operations.fact import check_fact_sentinels
from weevr.operations.mixed_types import alike, one_type
from weevr.operations.pipeline import run_pipeline

pytestmark = pytest.mark.spark

SIMPLE = [
    "string",
    "int",
    "bigint",
    "float",
    "double",
    "decimal(10,2)",
    "boolean",
    "date",
    "timestamp",
    "timestamp_ntz",
]
PAIRS = [(a, b) for i, a in enumerate(SIMPLE) for b in SIMPLE[i + 1 :]]


def _run(
    df: DataFrame, step: dict[str, Any], lookups: dict[str, DataFrame] | None = None, **sources: Any
) -> DataFrame:
    return run_pipeline(df, [TypeAdapter(Step).validate_python(step)], sources, lookups=lookups)


def _with_ansi(spark: SparkSession, mode: str, make: Any) -> Any:
    before = spark.conf.get("spark.sql.ansi.enabled") or "false"
    spark.conf.set("spark.sql.ansi.enabled", mode)
    try:
        return make()
    finally:
        spark.conf.set("spark.sql.ansi.enabled", before)


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_the_common_type_is_the_one_ansi_off_gives(spark: SparkSession, a: str, b: str) -> None:
    pair = f"SELECT CAST(NULL AS {a}) AS a, CAST(NULL AS {b}) AS b"

    def ours() -> str:
        df = spark.sql(pair)
        kinds = [field.dataType for field in df.schema]
        values = one_type(list(zip((F.col("a"), F.col("b")), kinds, strict=True)))
        return df.select(F.coalesce(*values).alias("v")).schema[0].dataType.simpleString()

    def sparks() -> str | None:
        try:
            found = spark.sql(f"SELECT coalesce(a, b) AS v FROM ({pair})")
            return found.schema[0].dataType.simpleString()
        except Exception:
            return None  # no common type

    expected = _with_ansi(spark, "false", sparks)
    if expected is None and "string" not in (a, b):
        pytest.skip("Spark has no common type in either mode")
    assert _with_ansi(spark, "false", ours) == (expected or "string")
    assert _with_ansi(spark, "true", ours) == (expected or "string")


@pytest.mark.parametrize(
    ("left", "right", "equal"),
    [
        ("'01'", "1", True),
        ("'x'", "1", False),
        ("'1.50'", "cast(1.5 as decimal(10,2))", True),
        ("'x'", "cast(1.5 as decimal(10,2))", False),
        ("'2026-01-02'", "date'2026-01-02'", True),
        ("'soon'", "date'2026-01-02'", False),
        ("'true'", "true", True),
        ("true", "1", True),
        ("16777217", "cast(16777216 as float)", True),
        ("'0.1'", "cast(0.1 as float)", True),
    ],
)
@pytest.mark.usefixtures("ansi")
def test_values_are_compared_as_with_ansi_off(
    spark: SparkSession, left: str, right: str, equal: bool
) -> None:
    df = spark.sql(f"SELECT {left} AS a, {right} AS b")
    kinds = [field.dataType for field in df.schema]
    for one, other in ((0, 1), (1, 0)):
        names = ("a", "b")
        ours, theirs = alike(F.col(names[one]), kinds[one], F.col(names[other]), kinds[other])
        assert df.select(F.coalesce(ours == theirs, F.lit(False))).collect()[0][0] is equal


@pytest.mark.usefixtures("ansi")
class TestSteps:
    """Each step that compares or combines columns, with a number beside text."""

    @pytest.mark.parametrize("null_safe", [True, False])
    def test_join(self, spark: SparkSession, null_safe: bool) -> None:
        right = spark.createDataFrame([("x", 1), ("01", 2)], "id string, v int")
        step = {"join": {"source": "r", "on": ["id"], "type": "left", "null_safe": null_safe}}
        out = _run(spark.createDataFrame([(1,), (2,)], "id int"), step, r=right)
        assert sorted(tuple(row) for row in out.collect()) == [(1, 2), (2, None)]

    def test_a_null_safe_join_does_not_match_text_to_a_null_number(
        self, spark: SparkSession
    ) -> None:
        right = spark.createDataFrame([("x", 1), (None, 2)], "id string, v int")
        step = {"join": {"source": "r", "on": ["id"], "type": "left"}}
        out = _run(spark.createDataFrame([(None,)], "id int"), step, r=right)
        assert [row["v"] for row in out.collect()] == [2]

    def test_text_beside_a_column_of_nulls_matches_nothing(self, spark: SparkSession) -> None:
        nulls = spark.sql("SELECT NULL AS id, 1 AS v")
        step = {"join": {"source": "r", "on": ["id"], "type": "left"}}
        out = _run(spark.createDataFrame([("a",), (None,)], "id string"), step, r=nulls)
        assert {row["id"]: row["v"] for row in out.collect()} == {"a": None, None: 1}

    @pytest.mark.parametrize("mode", ["by_name", "by_position"])
    def test_union(self, spark: SparkSession, mode: str) -> None:
        df = spark.createDataFrame([(1, 1)], "id int, a int")
        other = spark.createDataFrame([(2, "x")], "id int, a string")
        out = _run(df, {"union": {"sources": ["r"], "mode": mode}}, r=other)
        assert out.schema.simpleString() == "struct<id:int,a:string>"
        assert sorted(tuple(row) for row in out.collect()) == [(1, "1"), (2, "x")]

    def test_coalesce(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1, "x"), (None, "x")], "a int, b string")
        out = _run(df, {"coalesce": {"columns": {"c": ["a", "b"]}}})
        assert sorted(row["c"] for row in out.collect()) == ["1", "x"]

    @pytest.mark.parametrize("case_sensitive", [True, False])
    def test_map(self, spark: SparkSession, case_sensitive: bool) -> None:
        df = spark.createDataFrame([(1,), (2,), (None,)], "a int")
        step = {"column": "a", "values": {"x": "y", "1": "one"}, "case_sensitive": case_sensitive}
        out = _run(df, {"map": step})
        assert [row["a"] for row in out.collect()] == ["one", "2", None]

    def test_map_warns_of_the_values_it_did_not_map(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1,), (2,), (None,)], "a int")
        step = {"map": {"column": "a", "values": {"x": 7, "01": 8}, "on_unmapped": "warn"}}
        out = _run(df, step)
        assert [row["a"] for row in out.collect()] == [8, 2, None]

    def test_a_large_map_is_one_flat_expression(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1999,)], "a int")
        out = _run(df, {"map": {"column": "a", "values": {str(n): n + 1 for n in range(2000)}}})
        assert out.collect()[0]["a"] == 2000

    def test_resolve(self, spark: SparkSession) -> None:
        lookup = spark.createDataFrame([("x", 7), ("01", 8)], "b string, sk int")
        step = {"resolve": {"name": "k", "lookup": "l", "match": {"b": "b"}, "pk": "sk"}}
        out = _run(spark.createDataFrame([(1,), (2,), (None,)], "b int"), step, {"l": lookup})
        found = {row["b"]: row["k"] for row in out.collect()}
        assert found[1] == 8
        params = ResolveParams.model_validate(step["resolve"])
        assert (found[2], found[None]) == (params.unknown_value, params.invalid_value)

    def test_resolve_counts_texts_of_one_number_as_duplicates(self, spark: SparkSession) -> None:
        lookup = spark.createDataFrame([("1", 7), ("01", 8)], "b string, sk int")
        step = {"name": "k", "lookup": "l", "match": {"b": "b"}, "pk": "sk"}
        step = {"resolve": {**step, "on_duplicate": "abort"}}
        with pytest.raises(ExecutionError, match="Duplicate matches"):
            _run(spark.createDataFrame([(1,)], "b int"), step, {"l": lookup}).collect()

    def test_resolve_a_key_that_is_text(self, spark: SparkSession) -> None:
        lookup = spark.createDataFrame([(1, "k7")], "b int, sk string")
        step = {
            "resolve": {
                "name": "k",
                "lookup": "l",
                "match": {"b": "b"},
                "pk": "sk",
                "unknown_value": -1,
            }
        }
        out = _run(spark.createDataFrame([(1,), (2,)], "b int"), step, {"l": lookup})
        assert {row["b"]: row["k"] for row in out.collect()} == {1: "k7", 2: "-1"}

    def test_a_pivot_value_that_is_no_value_of_the_column(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1, 2, 5)], "g int, p int, v int")
        step = {"group_by": ["g"], "pivot_column": "p", "aggregate": "sum(v)"}
        good = _run(df, {"pivot": {**step, "values": ["2"]}})
        assert good.collect()[0]["2"] == 5
        with pytest.raises(ExecutionError) as caught:
            _run(df, {"pivot": {**step, "values": ["2", "x"]}})
        assert caught.value.diagnostics[0].code == "E138"

    def test_sentinel_checks_on_a_text_key(self, spark: SparkSession, tmp_path: Any) -> None:
        df = spark.createDataFrame([("k1",), ("-1",)], "fk string")
        fact = FactConfig.model_validate({"foreign_keys": ["fk"]})
        assert check_fact_sentinels(df, fact) == []
        df.write.format("delta").save(str(tmp_path / "t"))
        assertion = Assertion.model_validate(
            {"type": "fk_sentinel_rate", "column": "fk", "sentinel": -1, "max_rate": 0.6}
        )
        outcome = evaluate_assertions(spark, [assertion], str(tmp_path / "t"))
        assert [result.status.value for result in outcome.results] == ["passed"]
