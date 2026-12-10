"""Tests for the batch key checks run before a merge."""

import pytest
from pyspark.sql import SparkSession

from weevr.errors.exceptions import ExecutionError
from weevr.operations.batch_keys import require_non_null_keys, require_unique_keys

pytestmark = pytest.mark.spark


class TestRequireUniqueKeysIgnoringNulls:
    """``ignore_null_keys`` leaves rows with a null key column out of the check."""

    @pytest.mark.guarantee("merge.batch-match-keys-unique")
    def test_duplicate_match_key_fails(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1, "a"), (1, "b")], "id int, v string")
        with pytest.raises(ExecutionError) as exc_info:
            require_unique_keys(df, ["id"], "match key", ignore_null_keys=True)
        assert [d.code for d in exc_info.value.diagnostics] == ["E101"]
        assert exc_info.value.diagnostics[0].expected == ("match key",)

    def test_null_match_key_rows_are_not_duplicates(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(None, "a"), (None, "b"), (1, "c")], "id int, v string")
        require_unique_keys(df, ["id"], "match key", ignore_null_keys=True)

    def test_partly_null_composite_match_key_is_skipped(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1, None), (1, None)], "a int, b int")
        require_unique_keys(df, ["a", "b"], "match key", ignore_null_keys=True)

    def test_composite_match_key_compares_all_columns(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1, 1), (1, 2)], "a int, b int")
        require_unique_keys(df, ["a", "b"], "match key", ignore_null_keys=True)

    def test_default_still_groups_null_keys(self, spark: SparkSession) -> None:
        """Without the opt-in, null keys are duplicates of each other (dimension merge)."""
        df = spark.createDataFrame([(None, "a"), (None, "b")], "id int, v string")
        with pytest.raises(ExecutionError) as exc_info:
            require_unique_keys(df, ["id"], "business key")
        assert [d.code for d in exc_info.value.diagnostics] == ["E101"]
        assert exc_info.value.diagnostics[0].expected == ("business key",)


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
