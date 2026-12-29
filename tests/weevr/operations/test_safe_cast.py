"""Casts that give the same result, or the same error, with ANSI mode on and off."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from weevr.errors import ExecutionError
from weevr.operations.safe_cast import CastChecks

pytestmark = pytest.mark.spark

DIRTY = [
    pytest.param("string", "'abc'", "int", id="dirty-string"),
    pytest.param("string", "'1.5'", "int", id="fraction-for-an-integer"),
    pytest.param("string", "'99999999999'", "int", id="string-overflow"),
    pytest.param("bigint", "99999999999L", "int", id="integer-overflow"),
    pytest.param("double", "double('NaN')", "int", id="nan"),
    pytest.param("decimal(10,2)", "12345.67", "decimal(4,2)", id="decimal-overflow"),
    pytest.param("string", "'2026-13-45'", "date", id="invalid-date"),
    pytest.param("string", "'soon'", "timestamp", id="invalid-timestamp"),
    pytest.param("string", "'maybe'", "boolean", id="invalid-boolean"),
    pytest.param("array<string>", "array('1', 'x')", "array<int>", id="array-element"),
    pytest.param(
        "struct<a:string,b:string>",
        "named_struct('a', '1', 'b', 'x')",
        "struct<a:int,b:int>",
        id="struct-field",
    ),
    pytest.param("map<string,string>", "map('k', 'x')", "map<string,int>", id="map-value"),
    pytest.param(
        "array<struct<a:string>>",
        "array(named_struct('a', 'x'))",
        "array<struct<a:int>>",
        id="field-in-an-array",
    ),
]

CLEAN = [
    pytest.param("string", "' 12 '", "int", 12, id="padded-integer"),
    pytest.param("string", "'1.005'", "decimal(4,2)", Decimal("1.01"), id="rounded-decimal"),
    pytest.param("double", "1.9D", "int", 1, id="fraction-dropped"),
    pytest.param("int", "5", "string", "5", id="to-string"),
    pytest.param("decimal(38,10)", "-0.0000000001", "string", "-0.0000000001", id="decimal"),
    pytest.param("string", "cast(null as string)", "int", None, id="null"),
    pytest.param("array<string>", "array('1', null)", "array<int>", [1, None], id="null-element"),
    pytest.param("map<string,string>", "map('k', '1')", "map<string,int>", {"k": 1}, id="map"),
]


def _one(spark: SparkSession, kind: str, literal: str) -> DataFrame:
    """One row with ``v`` of type ``kind``, beside a row where it is null."""
    return spark.sql(
        f"SELECT 1 AS id, CAST({literal} AS {kind}) AS v UNION ALL SELECT 2, CAST(NULL AS {kind})"
    )


def _cast(df: DataFrame, to: str, on_error: str = "abort", checks: CastChecks | None = None) -> Any:
    checks = checks if checks is not None else CastChecks()
    value = checks.checked(df, F.col("v"), to, "v", on_error=on_error, step=3)  # type: ignore[arg-type]
    return df.select("id", value.alias("v"))


@pytest.mark.parametrize(("kind", "literal", "to"), DIRTY)
def test_a_value_that_cannot_be_cast_aborts(
    spark: SparkSession, ansi: str, kind: str, literal: str, to: str
) -> None:
    checks = CastChecks()
    out = _cast(_one(spark, kind, literal), to, checks=checks)
    with pytest.raises(Exception) as caught:
        out.collect()
    failure = checks.failure_behind(caught.value, thread="orders")
    assert failure is not None
    (problem,) = failure.diagnostics
    assert problem.code == "E137"
    assert problem.expected == ("v",)
    assert failure.step_index == 3
    assert "1 value" in problem.message
    assert to in problem.message


@pytest.mark.parametrize(("kind", "literal", "to"), DIRTY)
def test_a_value_that_cannot_be_cast_becomes_null(
    spark: SparkSession, ansi: str, kind: str, literal: str, to: str
) -> None:
    (row, other) = _cast(_one(spark, kind, literal), to, "set_null").orderBy("id").collect()
    assert other["v"] is None
    assert _has_null(row["v"])


@pytest.mark.parametrize("on_error", ["abort", "set_null"])
@pytest.mark.parametrize(("kind", "literal", "to", "expected"), CLEAN)
def test_a_value_that_can_be_cast_is_cast(
    spark: SparkSession,
    ansi: str,
    on_error: str,
    kind: str,
    literal: str,
    to: str,
    expected: Any,
) -> None:
    out = _cast(_one(spark, kind, literal), to, on_error)
    assert out.orderBy("id").first()["v"] == expected
    assert out.schema["v"].dataType == spark.sql(f"SELECT CAST(NULL AS {to}) v").schema[0].dataType


def test_the_error_holds_no_value(spark: SparkSession) -> None:
    checks = CastChecks()
    out = _cast(spark.sql("SELECT 1 AS id, 'secret-42' AS v"), "int", checks=checks)
    with pytest.raises(Exception) as caught:
        out.collect()
    failure = checks.failure_behind(caught.value, thread="orders")
    assert failure is not None
    assert "secret-42" not in str(failure)


def test_every_failing_row_is_counted(spark: SparkSession) -> None:
    checks = CastChecks()
    df = spark.sql("SELECT id, IF(id % 2 = 0, 'x', '1') AS v FROM range(10)")
    with pytest.raises(Exception) as caught:
        _cast(df, "int", checks=checks).collect()
    failure = checks.failure_behind(caught.value, thread="orders")
    assert failure is not None
    assert "5 values" in failure.message


def test_a_count_that_fails_leaves_the_error(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    checks = CastChecks()
    out = _cast(_one(spark, "string", "'x'"), "int", checks=checks)
    with pytest.raises(Exception) as caught:
        out.collect()

    def broken(self: Any, *_: Any) -> Any:
        raise RuntimeError("cluster gone")

    monkeypatch.setattr(type(out), "agg", broken)
    failure = checks.failure_behind(caught.value, thread="orders")
    assert failure is not None
    assert failure.diagnostics[0].code == "E137"
    assert "can't be cast to int" in failure.message


def test_another_error_is_not_a_failed_cast(spark: SparkSession) -> None:
    checks = CastChecks()
    out = _cast(_one(spark, "string", "'1'"), "int", checks=checks)
    with pytest.raises(Exception) as caught:
        out.select(F.raise_error(F.lit("something else"))).collect()
    assert checks.failure_behind(caught.value, thread="orders") is None


def test_a_missing_column_after_a_dirty_cast_is_its_own_error(spark: SparkSession) -> None:
    """Spark quotes the whole query, the cast's marker with it, when it can't analyse it."""
    checks = CastChecks()
    out = _cast(_one(spark, "string", "'x'"), "int", checks=checks)
    with pytest.raises(AnalysisException) as caught:
        out.filter("missing > 1")
    assert "[weevr cast" in str(caught.value)
    assert checks.failure_behind(caught.value, thread="orders") is None


def test_the_error_is_found_behind_other_errors(spark: SparkSession) -> None:
    checks = CastChecks()
    out = _cast(_one(spark, "string", "'x'"), "int", checks=checks)
    with pytest.raises(ExecutionError) as caught:
        try:
            out.collect()
        except Exception as exc:
            raise ExecutionError("Failed to write", cause=exc) from exc
    assert checks.failure_behind(caught.value, thread="orders") is not None


@pytest.mark.parametrize(
    ("kind", "to"), [("int", "string"), ("int", "bigint"), ("int", "int"), ("date", "timestamp")]
)
def test_a_cast_every_value_survives_is_not_checked(
    spark: SparkSession, kind: str, to: str
) -> None:
    df = _one(spark, kind, "NULL")
    plan = _cast(df, to)._jdf.queryExecution().analyzed().toString()
    assert "raise_error" not in plan


def _has_null(value: Any) -> bool:
    if isinstance(value, dict):
        return any(_has_null(v) for v in value.values())
    if isinstance(value, list | tuple):
        return any(_has_null(v) for v in value)
    return value is None
