"""The variant_extract step: typed columns from JSON text or VARIANT."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from typing import Any

import pytest
from pydantic import TypeAdapter
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from weevr.errors import ExecutionError
from weevr.model.pipeline import Step, is_variant_path
from weevr.operations.pipeline import run_pipeline
from weevr.operations.safe_cast import CastChecks

pytestmark = pytest.mark.spark

UNREADABLE = [
    pytest.param("{bad", id="malformed"),
    pytest.param("", id="empty-text"),
    pytest.param('{"a": 1, "a": 2}', id="repeated-key"),
]

UNFIT = [
    pytest.param('{"a": "x"}', "int", None, id="text"),
    pytest.param('{"a": 300}', "tinyint", None, id="overflow"),
    pytest.param('{"a": "2026-13-45"}', "date", None, id="date"),
    pytest.param('{"a": {"b": 1}}', "int", None, id="object"),
    pytest.param('{"a": "x"}', "array<int>", None, id="no-array"),
    pytest.param('{"a": [1, "x"]}', "array<int>", [1, None], id="array-item"),
    pytest.param('{"a": [[1], "x"]}', "array<array<int>>", [[1], None], id="inner-array"),
    pytest.param('{"a": {"p": "x", "q": 1}}', "struct<p:int,q:int>", (None, 1), id="field"),
    pytest.param('{"a": {"p p": "x"}}', "struct<`p p`:int>", (None,), id="quoted-field"),
    pytest.param('{"a": {"k": "x"}}', "map<string,int>", {"k": None}, id="map-value"),
    pytest.param('{"a": [{"p": "x"}]}', "array<struct<p:int>>", [(None,)], id="field-in-array"),
]

FIT = [
    pytest.param('{"a": 12}', "bigint", 12, id="integer"),
    pytest.param('{"a": "12"}', "int", 12, id="integer-in-text"),
    pytest.param('{"a": 1.5}', "decimal(18,2)", Decimal("1.50"), id="decimal"),
    pytest.param('{"a": "2026-01-02"}', "date", dt.date(2026, 1, 2), id="date"),
    pytest.param('{"a": {"b": 1}}', "string", '{"b":1}', id="object-as-text"),
    pytest.param('{"a": [1, null]}', "array<int>", [1, None], id="null-item"),
    pytest.param('{"a": {"p": 1}}', "struct<p:int,q:int>", (1, None), id="absent-field"),
    pytest.param('{"a": null}', "int", None, id="json-null"),
    pytest.param('{"a": null}', "array<int>", None, id="json-null-for-an-array"),
    pytest.param("{}", "int", None, id="absent"),
    pytest.param('{"A": 1}', "int", None, id="another-case"),
    pytest.param("null", "int", None, id="null-document"),
    pytest.param(None, "int", None, id="null-source"),
]


def _source(spark: SparkSession, *documents: str | None, kind: str = "text") -> DataFrame:
    df = spark.createDataFrame(list(enumerate(documents)), "id int, body string")
    return df if kind == "text" else df.withColumn("body", F.try_parse_json("body"))


def _run(df: DataFrame, checks: CastChecks | None = None, **params: Any) -> DataFrame:
    params = {"column": "body", "fields": {"a": {"path": "$.a", "type": "int"}}, **params}
    step = TypeAdapter(Step).validate_python({"variant_extract": params})
    return run_pipeline(df, [step], {}, casts=checks)


def _failure(df: DataFrame, **params: Any) -> ExecutionError:
    checks = CastChecks()
    out = _run(df, checks, **params)
    with pytest.raises(Exception) as caught:
        out.collect()
    failure = checks.failure_behind(caught.value, thread="orders")
    assert failure is not None
    return failure


@pytest.mark.parametrize("kind", ["text", "variant"])
@pytest.mark.parametrize("on_error", ["abort", "set_null"])
@pytest.mark.parametrize(("document", "to", "expected"), FIT)
def test_what_fits_or_is_not_there_loads(
    spark: SparkSession, ansi: str, kind: str, on_error: str, document: str, to: str, expected: Any
) -> None:
    out = _run(
        _source(spark, document, kind=kind),
        fields={"a": {"path": "$.a", "type": to}},
        on_error=on_error,
    )
    assert out.select("a").collect()[0][0] == expected


@pytest.mark.parametrize("kind", ["text", "variant"])
@pytest.mark.parametrize(("document", "to", "nulled"), UNFIT)
def test_a_value_that_does_not_fit(
    spark: SparkSession, ansi: str, kind: str, document: str, to: str, nulled: Any
) -> None:
    df = _source(spark, document, "{}", document, kind=kind)
    fields = {"a": {"path": "$.a", "type": to}}
    failure = _failure(df, fields=fields)
    (problem,) = failure.diagnostics
    assert (problem.code, problem.expected) == ("E139", ("a",))
    assert (failure.step_index, failure.step_type) == (0, "variant_extract")
    for part in ("'orders', step 0", "2 values", "$.a", to):
        assert part in failure.message
    loaded = _run(df, fields=fields, on_error="set_null").orderBy("id").select("a").collect()
    assert [row[0] for row in loaded] == [nulled, None, nulled]


@pytest.mark.parametrize("document", UNREADABLE)
def test_text_that_is_no_json(spark: SparkSession, ansi: str, document: str) -> None:
    df = _source(spark, document, '{"a": 1}')
    failure = _failure(df)
    (problem,) = failure.diagnostics
    assert (problem.code, problem.expected) == ("E139", ("body",))
    assert "1 value" in failure.message
    loaded = _run(df, on_error="set_null").orderBy("id").select("a").collect()
    assert [row[0] for row in loaded] == [None, 1]


class TestWhoseOnError:
    """The step's option decides about the document, a field's own about its value."""

    def test_a_field_can_null_what_the_step_would_abort(self, spark: SparkSession) -> None:
        fields = {"a": {"path": "$.a", "type": "int", "on_error": "set_null"}}
        assert _run(_source(spark, '{"a": "x"}'), fields=fields).collect()[0]["a"] is None
        failure = _failure(_source(spark, "{bad"), fields=fields)
        assert failure.diagnostics[0].expected == ("body",)

    def test_a_field_can_abort_where_the_step_nulls(self, spark: SparkSession) -> None:
        params: dict[str, Any] = {
            "fields": {"a": {"path": "$.a", "type": "int", "on_error": "abort"}},
            "on_error": "set_null",
        }
        assert _run(_source(spark, "{bad"), **params).collect()[0]["a"] is None
        failure = _failure(_source(spark, '{"a": "x"}'), **params)
        assert failure.diagnostics[0].expected == ("a",)

    def test_each_problem_is_counted_beside_the_other(self, spark: SparkSession) -> None:
        failure = _failure(_source(spark, '{"a": "x"}', "{bad", '{"a": "y"}'))
        expected = {"a": "2 values", "body": "1 value"}
        assert expected[failure.diagnostics[0].expected[0]] in failure.message  # type: ignore[index]


class TestColumns:
    """What the step adds, and where."""

    def test_the_source_stays_and_no_variant_appears(self, spark: SparkSession) -> None:
        df = _source(spark, '{"a": 1, "b": "x"}').selectExpr("body", "id")
        fields = {"b": {"path": "$.b", "type": "string"}, "a": {"path": "$.a", "type": "int"}}
        out = _run(df, fields=fields)
        assert out.dtypes == [
            ("body", "string"),
            ("id", "int"),
            ("b", "string"),
            ("a", "int"),
        ]

    @pytest.mark.parametrize("kind", ["text", "variant"])
    def test_keep_adds_the_parsed_value_last(self, spark: SparkSession, kind: str) -> None:
        out = _run(_source(spark, '{"a": 1}', kind=kind), keep="parsed")
        assert out.columns == ["id", "body", "a", "parsed"]
        assert dict(out.dtypes)["parsed"] == "variant"
        assert out.selectExpr("to_json(parsed)").collect()[0][0] == '{"a":1}'

    def test_keep_alone_still_checks_the_document(self, spark: SparkSession) -> None:
        checks = CastChecks()
        out = _run(_source(spark, "{bad"), checks, keep="parsed").select("parsed")
        with pytest.raises(Exception) as caught:
            out.collect()
        assert checks.failure_behind(caught.value, thread="orders") is not None

    def test_a_field_can_stay_variant(self, spark: SparkSession) -> None:
        out = _run(_source(spark, '{"a": [1]}'), fields={"a": {"path": "$.a", "type": "variant"}})
        assert dict(out.dtypes)["a"] == "variant"

    def test_names_with_dots_or_another_case(self, spark: SparkSession) -> None:
        df = spark.sql("""SELECT '{"a": 1}' AS `Raw.Body`""")
        fields = {"x.y": {"path": "$.a", "type": "int"}}
        out = _run(df, column="raw.body", fields=fields)
        assert out.columns == ["Raw.Body", "x.y"]
        assert out.collect()[0][1] == 1

    def test_a_column_without_a_type_is_all_null(self, spark: SparkSession) -> None:
        assert _run(spark.sql("SELECT NULL AS body")).collect()[0]["a"] is None


class TestRefuses:
    """What stops the thread while it is planned."""

    @pytest.mark.parametrize(
        ("value", "hint"), [("1", "text or a variant"), ("struct(1 AS a)", "flatten")]
    )
    def test_a_source_of_another_type(self, spark: SparkSession, value: str, hint: str) -> None:
        with pytest.raises(ExecutionError) as caught:
            _run(spark.sql(f"SELECT {value} AS body"))
        (problem,) = caught.value.diagnostics
        assert (problem.code, problem.expected) == ("E140", ("body",))
        assert hint in (problem.hint or "")

    @pytest.mark.parametrize(
        ("params", "taken"),
        [
            ({"keep": "BODY"}, "BODY"),
            ({"fields": {"Id": {"path": "$.a", "type": "int"}}}, "Id"),
        ],
    )
    def test_a_name_another_column_has(
        self, spark: SparkSession, params: dict[str, Any], taken: str
    ) -> None:
        with pytest.raises(ExecutionError) as caught:
            _run(_source(spark, "{}"), **params)
        (problem,) = caught.value.diagnostics
        assert (problem.code, problem.expected) == ("E141", (taken,))

    @pytest.mark.parametrize("where", ["frame", "field"])
    def test_the_name_the_step_works_with(self, spark: SparkSession, where: str) -> None:
        df = _source(spark, "{}")
        params: dict[str, Any] = {}
        if where == "frame":
            df = df.withColumn("__weevr_document", F.lit(1))
        else:
            params = {"fields": {"__weevr_document": {"path": "$.a", "type": "int"}}}
        with pytest.raises(ExecutionError) as caught:
            _run(df, **params)
        (problem,) = caught.value.diagnostics
        assert (problem.code, problem.expected) == ("E141", ("__weevr_document",))

    def test_a_failing_multi_word_step_is_named_as_written(self, spark: SparkSession) -> None:
        with pytest.raises(ExecutionError) as caught:
            _run(_source(spark, "{}"), column="nope")
        assert caught.value.step_type == "variant_extract"
        assert "(variant_extract)" in caught.value.message


PATHS = [
    *("$", "$.a", "$.a.b", "$['a b']", '$["a b"]', "$[0]", "$[0][1].x", "$.a-b", "$.a b", "$.é"),
    *("$['a.b']", "$['a[b']", "$['']", "$.a]", "$[2147483647]", "$['a\"b']"),
    *("", "a", "a.b", "$a", "$.", "$..a", "$.a.", "$.a..b", "$[]", "$[-1]", "$[*]", "$[a]"),
    *("$['a'", "$.a[0]b", " $.a", "$[ 0 ]", "$[2147483648]", "$[٣]"),
]


@pytest.mark.parametrize("path", PATHS)
def test_the_path_check_agrees_with_spark(spark: SparkSession, path: str) -> None:
    row = spark.sql("SELECT parse_json('{}') AS v")
    try:
        row.select(F.try_variant_get("v", path, "int")).collect()
        accepted = True
    except Exception:
        accepted = False
    assert is_variant_path(path) is accepted
