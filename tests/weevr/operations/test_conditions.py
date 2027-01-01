"""Conditions over many columns stay shallow, and mean what a chain of them would."""

from __future__ import annotations

import itertools
from functools import reduce
from operator import and_, or_
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.model.pipeline import MapParams
from weevr.model.write import WriteConfig
from weevr.operations.batch_keys import _all_present
from weevr.operations.conditions import all_of, any_of
from weevr.operations.merge_update import matched_updates
from weevr.operations.pipeline.value_mapping import apply_map
from weevr.operations.value_fit import Retype, loadable_rows, reject_unfit_rows

pytestmark = pytest.mark.spark

WIDE = 200
LIMIT = 20
"""Fabric's native engine leaves a filter to Spark from about 50 nested expressions."""


def _depth(expression: Any) -> int:
    children = expression.children()
    return 1 + max((_depth(children.apply(i)) for i in range(children.size())), default=0)


def _deepest(df: DataFrame) -> int:
    """The depth of the deepest expression in a frame's plan."""
    found, plans = 0, [df._jdf.queryExecution().analyzed()]  # type: ignore[operator]
    while plans:
        plan = plans.pop()
        expressions, inputs = plan.expressions(), plan.children()
        plans += [inputs.apply(i) for i in range(inputs.size())]
        found = max([found, *(_depth(expressions.apply(i)) for i in range(expressions.size()))])
    return found


def _wide(spark: SparkSession, kind: str = "string") -> DataFrame:
    return spark.range(1).select(
        "id", *(F.col("id").cast(kind).alias(f"c{i}") for i in range(WIDE))
    )


class TestDepth:
    @pytest.mark.parametrize("rules", [None, {"ignore_nulls": "*"}])
    def test_a_merge_over_many_columns(self, spark: SparkSession, rules: Any) -> None:
        df = _wide(spark)
        write = WriteConfig(mode="merge", match_keys=["id"], update_rules=rules)
        (update,) = matched_updates(df.schema, df.schema, write)
        joined = df.alias("source").join(df.alias("target"), F.expr("source.id = target.id"))
        assert update.condition is not None
        assert _deepest(joined.filter(update.condition)) <= LIMIT

    def test_a_check_of_many_retyped_columns(self, spark: SparkSession) -> None:
        df = _wide(spark, "bigint")
        columns = [Retype(f"c{i}", T.LongType(), T.IntegerType()) for i in range(WIDE)]
        assert _deepest(loadable_rows(df, columns, None, ())) <= LIMIT
        fitted = reject_unfit_rows(df, columns, keep=True)
        try:
            assert _deepest(fitted.df) <= LIMIT
        finally:
            fitted.cached.unpersist()

    def test_a_check_of_many_keys(self, spark: SparkSession) -> None:
        keys = [f"c{i}" for i in range(WIDE)]
        assert _deepest(_wide(spark).filter(_all_present(keys))) <= LIMIT

    def test_the_unmapped_flag_of_many_values(self, spark: SparkSession) -> None:
        params = MapParams(
            column="v", values={f"k{i}": f"m{i}" for i in range(WIDE)}, on_unmapped="warn"
        )
        mapped = apply_map(spark.sql("SELECT 'k7' AS v"), params)
        assert _deepest(mapped.df) <= LIMIT


@pytest.mark.parametrize(("joined", "operator"), [(any_of, or_), (all_of, and_)])
@pytest.mark.parametrize("count", [1, 2, 3, 4, 5])
def test_a_tree_means_what_a_chain_does(
    spark: SparkSession, joined: Any, operator: Any, count: int
) -> None:
    names = [f"b{i}" for i in range(count)]
    rows = list(itertools.product([True, False, None], repeat=count))
    df = spark.createDataFrame(rows, ", ".join(f"{name} boolean" for name in names))
    columns = [F.col(name) for name in names]
    chain = reduce(operator, columns)
    assert df.filter(~joined(columns).eqNullSafe(chain)).count() == 0


def test_the_order_is_kept(spark: SparkSession) -> None:
    df = spark.range(1).select(*(F.lit(True).alias(name) for name in "abcde"))
    text = df.filter(any_of([F.col(name) for name in "abcde"]))
    condition = text._jdf.queryExecution().analyzed().condition().sql()  # type: ignore[operator]
    assert [part for part in condition if part in "abcde"] == list("abcde")
