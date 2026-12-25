"""Drift detection: which columns count as new or missing, and what each option does."""

from __future__ import annotations

from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from weevr.errors import SchemaDriftError
from weevr.model.drift import DriftConfig
from weevr.operations.drift import DriftBaseline, handle_drift, new_columns

TABLE = StructType([StructField("id", LongType()), StructField("name", StringType())])


@pytest.mark.parametrize(
    ("option", "table", "warp", "expected"),
    [
        ("discard", TABLE, None, ["x"]),
        ("discard", None, None, []),
        ("discard", None, ["id"], ["name", "x"]),
        # A warp that leaves out a stored column doesn't make it new ...
        ("discard", TABLE, ["id"], ["x"]),
        ("add", TABLE, ["id"], ["x"]),
        # ... and a listed column the table lacks still is.
        ("add", TABLE, ["id", "x"], ["x"]),
        # abort holds the output to the warp and the table.
        ("abort", TABLE, ["id"], ["name", "x"]),
        ("abort", TABLE, ["id", "name", "x"], ["x"]),
        ("abort", TABLE, None, ["x"]),
    ],
)
def test_what_counts_as_a_new_column(
    option: Any, table: StructType | None, warp: list[str] | None, expected: list[str]
) -> None:
    found = new_columns(
        ["id", "name", "x", "_sk"], DriftConfig(columns=option), DriftBaseline(table, warp), ["_sk"]
    )
    assert found == expected


@pytest.mark.spark
class TestHandleDrift:
    def _handle(self, spark: SparkSession, columns: str, option: Any, **kwargs: Any):
        frame = spark.createDataFrame([tuple(range(len(columns.split(","))))], columns)
        engine = kwargs.pop("engine", ())
        return handle_drift(
            frame, DriftConfig(columns=option), DriftBaseline(**{"table": TABLE, **kwargs}), engine
        )

    def test_a_missing_column_is_added_as_null_with_the_tables_type(self, spark: SparkSession):
        df, report = self._handle(spark, "id long", "discard")
        assert df.dtypes == [("id", "bigint"), ("name", "string")]
        assert df.collect()[0]["name"] is None
        assert report.missing_columns == ["name"]
        assert [d.code for d in report.diagnostics] == ["E129"]

    @pytest.mark.parametrize("option", ["discard", "add"])
    def test_a_missing_column_the_warp_lists_is_left_to_the_warp(
        self, spark: SparkSession, option: str
    ):
        df, report = self._handle(spark, "id long", option, warp=["id", "name"])
        assert df.columns == ["id"]
        assert not report.has_drift

    def test_new_and_missing_columns_are_reported_together(self, spark: SparkSession):
        df, report = self._handle(spark, "id long, x long", "discard")
        assert df.columns == ["id", "name"]
        assert [(d.code, d.expected) for d in report.diagnostics] == [
            ("E128", ("x",)),
            ("E129", ("name",)),
        ]

    def test_abort_names_every_column_in_one_error(self, spark: SparkSession):
        with pytest.raises(SchemaDriftError) as exc_info:
            self._handle(spark, "id long, x long", "abort")
        (found,) = exc_info.value.diagnostics
        assert (found.code, found.expected) == ("E127", ("x", "name"))
        assert exc_info.value.drift_report is not None

    @pytest.mark.parametrize("option", ["discard", "add", "abort"])
    def test_generated_columns_are_never_drift(self, spark: SparkSession, option: str):
        df, report = self._handle(spark, "id long, sk long", option, engine=["sk", "name"])
        assert df.columns == ["id", "sk"]
        assert not report.has_drift
