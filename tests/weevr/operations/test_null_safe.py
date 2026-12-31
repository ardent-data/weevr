"""Comparing a merge's source and target columns, for types Spark can't compare itself."""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from weevr.operations.null_safe import same_sql

pytestmark = pytest.mark.spark

ONE = """parse_json('{"a": 1, "b": 2}')"""
ONE_REORDERED = """parse_json('{"b": 2, "a": 1.00}')"""
OTHER = """parse_json('{"a": 1, "b": 3}')"""
SQL_NULL = "CAST(NULL AS VARIANT)"
JSON_NULL = "parse_json('null')"

SHAPES = {
    "column": "{}",
    "struct field": "named_struct('n', 1, 'v', {})",
    "array element": "array({})",
    "map value": "map('k', {})",
    "map in a struct": "named_struct('m', map('k', {}))",
}


def _same(spark: SparkSession, left: str, right: str) -> object:
    source = spark.sql(f"SELECT {left} AS v").alias("source")
    target = spark.sql(f"SELECT {right} AS v").alias("target")
    same = same_sql("v", source.schema, target.schema)
    return source.crossJoin(target).select(F.expr(same).alias("same")).collect()[0]["same"]


@pytest.mark.parametrize("shape", SHAPES.values(), ids=SHAPES)
@pytest.mark.parametrize(
    ("left", "right", "same"),
    [
        (ONE, ONE, True),
        (ONE, ONE_REORDERED, True),
        (ONE, OTHER, False),
        (ONE, SQL_NULL, False),
        (SQL_NULL, SQL_NULL, True),
        (JSON_NULL, SQL_NULL, False),
        (JSON_NULL, JSON_NULL, True),
    ],
    ids=["equal", "reordered", "changed", "nulled", "nulls", "json null", "json nulls"],
)
def test_variants_are_compared_by_value(
    spark: SparkSession, shape: str, left: str, right: str, same: bool
) -> None:
    assert _same(spark, shape.format(left), shape.format(right)) is same


def test_a_text_that_looks_like_the_variant_is_compared_as_text(spark: SparkSession) -> None:
    assert _same(spark, """parse_json('"1"')""", "parse_json('1')") is False


def test_a_struct_field_one_side_lacks_counts_as_null(spark: SparkSession) -> None:
    longer = f"named_struct('n', 1, 'v', {SQL_NULL})"
    assert _same(spark, longer, "named_struct('n', 1)") is True
    assert _same(spark, longer.replace(SQL_NULL, ONE), "named_struct('n', 1)") is False
