"""Tests for the named DataFrame comparison modes.

Each mode is shown accepting what it should and rejecting what it shouldn't: these
tests are the modes' own negative controls.
"""

from __future__ import annotations

from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from assurance.frames import MODES, Mode, assert_frames_equal

pytestmark = pytest.mark.spark

NULLABLE = StructType([StructField("id", LongType(), True), StructField("v", StringType(), True)])
NOT_NULL_ID = StructType(
    [StructField("id", LongType(), False), StructField("v", StringType(), True)]
)
INT_ID = "id int, v string"
ROWS = [(1, "a"), (2, "b")]


def _df(spark: SparkSession, rows: list[tuple[Any, ...]], schema: Any = NULLABLE) -> Any:
    return spark.createDataFrame(rows, schema)


# (case, accepted by: exact, multiset, multiset-values, set)
MATRIX = {
    "identical": (True, True, True, True),
    "row-order": (False, True, True, True),
    "duplicate-row": (False, False, False, True),
    "column-type": (False, False, False, False),
    "nullability": (False, False, True, True),
    "different-value": (False, False, False, False),
}


def _pair(spark: SparkSession, case: str) -> tuple[Any, Any]:
    expected = _df(spark, ROWS)
    actual = {
        "identical": lambda: _df(spark, ROWS),
        "row-order": lambda: _df(spark, list(reversed(ROWS))),
        "duplicate-row": lambda: _df(spark, [*ROWS, ROWS[0]]),
        "column-type": lambda: spark.createDataFrame(ROWS, INT_ID),
        "nullability": lambda: _df(spark, ROWS, NOT_NULL_ID),
        "different-value": lambda: _df(spark, [(1, "a"), (2, "z")]),
    }[case]()
    return actual, expected


@pytest.mark.parametrize("case", sorted(MATRIX))
@pytest.mark.parametrize("mode", MODES)
def test_mode_matrix(spark: SparkSession, mode: Mode, case: str) -> None:
    actual, expected = _pair(spark, case)
    accepted = MATRIX[case][MODES.index(mode)]
    if accepted:
        assert_frames_equal(actual, expected, mode=mode)
    else:
        with pytest.raises(AssertionError, match=f"mode={mode}"):
            assert_frames_equal(actual, expected, mode=mode)


def test_mode_is_required(spark: SparkSession) -> None:
    df = _df(spark, ROWS)
    with pytest.raises(TypeError):
        assert_frames_equal(df, df)  # type: ignore[call-arg]


def test_unknown_mode(spark: SparkSession) -> None:
    df = _df(spark, ROWS)
    with pytest.raises(ValueError, match="unknown comparison mode"):
        assert_frames_equal(df, df, mode="loose")  # type: ignore[arg-type]


def test_failure_message_is_bounded(spark: SparkSession) -> None:
    expected = _df(spark, [(i, "x") for i in range(50)])
    actual = _df(spark, [(i, "y") for i in range(50)])
    with pytest.raises(AssertionError) as exc_info:
        assert_frames_equal(actual, expected, mode="multiset")
    message = str(exc_info.value)
    assert "50 missing" in message
    assert "50 unexpected" in message
    assert message.count("Row(") <= 20


def test_unhashable_values_compare(spark: SparkSession) -> None:
    rows = [(1, [1, 2], {"k": "v"})]
    schema = "id long, xs array<long>, m map<string,string>"
    expected = spark.createDataFrame(rows, schema)
    assert_frames_equal(spark.createDataFrame(rows, schema), expected, mode="multiset")
    with pytest.raises(AssertionError):
        assert_frames_equal(
            spark.createDataFrame([(1, [2, 1], {"k": "v"})], schema), expected, mode="multiset"
        )


@pytest.mark.parametrize("mode", MODES)
def test_nan_equals_nan(spark: SparkSession, mode: Mode) -> None:
    schema = "id long, x double"
    rows = [(1, float("nan")), (2, 1.0)]
    assert_frames_equal(
        spark.createDataFrame(rows, schema), spark.createDataFrame(rows, schema), mode=mode
    )
    with pytest.raises(AssertionError):
        assert_frames_equal(
            spark.createDataFrame([(1, 0.0), (2, 1.0)], schema),
            spark.createDataFrame(rows, schema),
            mode=mode,
        )
