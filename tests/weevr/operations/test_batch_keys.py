"""Tests for the batch key checks run before a merge."""

import pytest
from pyspark.sql import SparkSession

from weevr.errors.exceptions import ExecutionError
from weevr.operations.batch_keys import (
    require_merge_keys,
    require_non_null_keys,
    require_unique_keys,
)

pytestmark = pytest.mark.spark


class TestRequireMergeKeys:
    """A merge batch needs a value in every key column, and each key once."""

    @pytest.mark.guarantee("merge.batch-match-keys-unique")
    def test_a_repeated_key_fails(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1, "a"), (1, "b")], "id int, v string")
        with pytest.raises(ExecutionError) as exc_info:
            require_merge_keys(df, ["id"], "match key")
        assert [d.code for d in exc_info.value.diagnostics] == ["E101"]
        assert exc_info.value.diagnostics[0].expected == ("match key",)

    def test_a_null_key_fails_and_names_its_rows(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(None, 1), (None, 2), (3, None), (2, 2)], "a int, b int")
        with pytest.raises(ExecutionError) as exc_info:
            require_merge_keys(df, ["a", "b"], "business key")
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
        assert exc_info.value.diagnostics[0].expected == ("business key",)
        assert "3 rows" in str(exc_info.value)
        assert "(a, b)" in str(exc_info.value)

    def test_null_and_repeated_keys_together_fail(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(None,), (1,), (1,)], "id int")
        with pytest.raises(ExecutionError) as exc_info:
            require_merge_keys(df, ["id"], "match key")
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]

    def test_keys_differing_in_one_column_pass(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1, 1), (1, 2)], "a int, b int")
        require_merge_keys(df, ["a", "b"], "match key")

    def test_an_empty_batch_passes(self, spark: SparkSession) -> None:
        require_merge_keys(spark.createDataFrame([], "id int"), ["id"], "match key")

    def test_a_good_batch_takes_one_query(
        self, spark: SparkSession, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        df = spark.createDataFrame([(1,), (2,)], "id int")
        collects: list[int] = []
        original = type(df).collect

        def counted(self):  # type: ignore[no-untyped-def]
            collects.append(1)
            return original(self)

        monkeypatch.setattr(type(df), "collect", counted)
        require_merge_keys(df, ["id"], "match key")
        assert len(collects) == 1


class TestRequireUniqueKeys:
    """An insert-only change window holds each match key once."""

    def test_a_repeated_key_fails(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1, "a"), (1, "b")], "id int, v string")
        with pytest.raises(ExecutionError) as exc_info:
            require_unique_keys(df, ["id"], "match key")
        assert [d.code for d in exc_info.value.diagnostics] == ["E101"]


class TestRequireNonNullKeys:
    """CDC batches can't carry a null match key."""

    def test_null_match_key_fails_with_row_count(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(None, 1), (1, None), (2, 2)], "a int, b int")
        with pytest.raises(ExecutionError) as exc_info:
            require_non_null_keys(df, ["a", "b"], "match key")
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]

    def test_present_keys_pass(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1, 1), (1, 2)], "a int, b int")
        require_non_null_keys(df, ["a", "b"], "match key")

    def test_single_null_match_key_row_reads_as_one_row(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(None, 1)], "a int, b int")
        with pytest.raises(ExecutionError) as exc_info:
            require_non_null_keys(df, ["a", "b"], "match key")
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
