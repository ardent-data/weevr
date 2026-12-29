"""What weevr's own operations give, with ANSI mode off and on."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest
from pydantic import TypeAdapter
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from weevr.errors import ExecutionError
from weevr.model.keys import KeyConfig
from weevr.model.pipeline import Step
from weevr.model.validation import ValidationRule
from weevr.model.warp import WarpColumn, WarpConfig
from weevr.operations.hashing import compute_keys
from weevr.operations.pipeline import run_pipeline
from weevr.operations.readers import typed_watermark_col
from weevr.operations.safe_cast import setting_fits
from weevr.operations.validation import validate_dataframe
from weevr.operations.warp import append_warp_only_columns, check_warp_defaults

pytestmark = [pytest.mark.spark, pytest.mark.usefixtures("ansi")]

TINY = "cast(0.0000000001 as decimal(20,10))"


def _run(df: DataFrame, step: dict[str, Any]) -> DataFrame:
    return run_pipeline(df, [TypeAdapter(Step).validate_python(step)], {})


class TestFormat:
    """The conversions a format step makes on its own."""

    @pytest.mark.parametrize(
        ("spec", "good", "expected"),
        [({"date": "yyyy"}, "2026-01-02", "2026"), ({"number": "#,##0.0"}, "1234.5", "1,234.5")],
        ids=["date", "number"],
    )
    def test_text_that_does_not_convert_gives_null(
        self, spark: SparkSession, spec: dict[str, str], good: str, expected: str
    ) -> None:
        df = spark.createDataFrame([(1, good), (2, "x")], "id int, a string")
        out = _run(df, {"format": {"columns": {"o": {"source": "a", **spec}}}})
        assert [row["o"] for row in out.orderBy("id").collect()] == [expected, None]

    def test_a_pattern_reads_a_decimal_as_plain_digits(self, spark: SparkSession) -> None:
        df = spark.sql(f"SELECT {TINY} AS a")
        out = _run(df, {"format": {"columns": {"o": {"source": "a", "pattern": "{1:4}"}}}})
        assert out.collect()[0]["o"] == "0.00"


def test_concat_writes_a_decimal_as_plain_digits(spark: SparkSession) -> None:
    df = spark.sql(f"SELECT {TINY} AS a, 'z' AS b")
    step = {"concat": {"output_column": "o", "columns": ["a", "b"], "separator": "-"}}
    assert _run(df, step).collect()[0]["o"] == "0.0000000001-z"


def test_a_copied_key_keeps_the_text_1x_stored(spark: SparkSession) -> None:
    keys = KeyConfig.model_validate(
        {"surrogate_key": {"name": "k", "columns": ["a"], "algorithm": "copy", "output": "string"}}
    )
    out = compute_keys(spark.sql(f"SELECT {TINY} AS a"), keys)
    assert out.collect()[0]["k"] == "1E-10"


def test_a_rule_that_gives_no_boolean_fails_the_row(spark: SparkSession) -> None:
    df = spark.createDataFrame([("true",), ("maybe",), (None,)], "a string")
    rule = ValidationRule.model_validate({"name": "r", "expr": "a", "on_failure": "quarantine"})
    outcome = validate_dataframe(df, [rule])
    assert [row["a"] for row in outcome.clean_df.collect()] == ["true"]
    assert outcome.rows_quarantined == 2


@pytest.mark.parametrize("kind", ["timestamp", "date"])
def test_a_watermark_that_does_not_parse_is_null(spark: SparkSession, kind: str) -> None:
    df = spark.createDataFrame([(1, "02/01/2026"), (2, "x"), (3, None)], "id int, w string")
    parsed = typed_watermark_col("w", kind, "dd/MM/yyyy").cast("string").alias("w")
    found = [row["w"] for row in df.orderBy("id").select(parsed).collect()]
    assert found == ["2026-01-02" if kind == "date" else "2026-01-02 00:00:00", None, None]


class TestFillValues:
    """A fill value its column can't hold stops the thread, with or without ``where``."""

    @pytest.mark.parametrize(
        "how",
        [
            {"mode": "type_defaults", "code": "unknown", "overrides": "fill"},
            {"mode": "type_defaults", "code": "unknown", "overrides": "fill", "where": "flag"},
            {"columns": "fill"},
        ],
        ids=["overrides", "where", "columns"],
    )
    @pytest.mark.parametrize(
        ("kind", "value"), [("int", "x"), ("int", 99_999_999_999), ("decimal(4,2)", 123)]
    )
    def test_it_is_refused(
        self, spark: SparkSession, how: dict[str, Any], kind: str, value: Any
    ) -> None:
        df = spark.sql(f"SELECT CAST(NULL AS {kind}) AS a, true AS flag")
        step = {key: {"a": value} if part == "fill" else part for key, part in how.items()}
        with pytest.raises(ExecutionError) as caught:
            _run(df, {"fill_null": step})
        (problem,) = caught.value.diagnostics
        assert (problem.code, problem.expected) == ("E138", ("a",))

    def test_a_decimal_is_refused(self, spark: SparkSession) -> None:
        df = spark.sql("SELECT CAST(NULL AS decimal(4,2)) AS a")
        overrides = {"a": Decimal("123.4")}
        with pytest.raises(ExecutionError) as caught:
            _run(
                df,
                {"fill_null": {"mode": "type_defaults", "code": "unknown", "overrides": overrides}},
            )
        assert caught.value.diagnostics[0].code == "E138"


class TestWarpDefault:
    """The default of a column only the warp declares."""

    def test_it_is_cast_to_the_columns_type(self, spark: SparkSession) -> None:
        columns = [WarpColumn(name="d", type="date", default="2026-01-02")]
        out = append_warp_only_columns(spark.range(1).toDF("id"), columns)
        assert out.select(F.col("d").cast("string")).collect()[0][0] == "2026-01-02"

    def test_one_that_does_not_fit_is_refused(self, spark: SparkSession) -> None:
        columns = [WarpColumn(name="n", type="int", default="none")]
        warp = WarpConfig(config_version="2.0", columns=columns)
        with pytest.raises(ExecutionError) as caught:
            check_warp_defaults(spark, warp)
        (problem,) = caught.value.diagnostics
        assert (problem.code, problem.expected) == ("E138", ("n",))


@pytest.mark.parametrize(
    ("value", "kind"),
    [
        (127, "tinyint"),
        (128, "tinyint"),
        (-129, "tinyint"),
        (-128.9, "tinyint"),
        (2.7, "int"),
        (2**63 - 1, "bigint"),
        (99.99, "decimal(4,2)"),
        (99.995, "decimal(4,2)"),
        (100, "decimal(4,2)"),
        (0.4, "decimal(2,0)"),
        (99.5, "decimal(2,0)"),
        (float("nan"), "int"),
        (1e300, "double"),
        (True, "int"),
        ("5", "int"),
        ("5.5", "int"),
        ("x", "string"),
        ("2026-02-30", "date"),
        (Decimal("12.345"), "decimal(4,2)"),
    ],
)
def test_a_setting_fits_when_spark_can_cast_it(spark: SparkSession, value: Any, kind: str) -> None:
    one = spark.range(1)
    spark_says = one.select(F.lit(value).try_cast(kind).isNotNull()).collect()[0][0]
    data_type = one.select(F.lit(None).cast(kind).alias("v")).schema[0].dataType
    assert setting_fits(one, value, data_type) is spark_says


@pytest.mark.parametrize(("value", "kind"), [(0, "date"), (True, "timestamp"), (1.5, "binary")])
def test_a_setting_spark_has_no_cast_for_does_not_fit(
    spark: SparkSession, value: Any, kind: str
) -> None:
    data_type = spark.sql(f"SELECT CAST(NULL AS {kind}) AS v").schema[0].dataType
    assert not setting_fits(spark.range(1), value, data_type)


def test_judging_a_number_costs_no_job(spark: SparkSession, job_counter) -> None:
    kind = spark.sql("SELECT CAST(NULL AS decimal(4,2)) AS v").schema[0].dataType
    with job_counter() as counted:
        assert setting_fits(spark.range(1), 5, kind)
    assert counted.jobs == 0
