"""End-to-end: merge and CDC threads fail on batches with bad match keys."""

from typing import Any

import pytest
from pyspark.sql import SparkSession

from weevr.engine.executor import execute_thread
from weevr.errors.exceptions import ExecutionError
from weevr.model.thread import Thread

pytestmark = pytest.mark.spark


def _thread(src: str, tgt: str, **extra: Any) -> Thread:
    return Thread.model_validate(
        {
            "name": "t",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": src}},
            "target": {"path": tgt},
            "write": {"mode": "merge", "match_keys": ["id"]},
            **extra,
        }
    )


def _rows(spark: SparkSession, path: str) -> list[tuple]:
    return sorted(tuple(r) for r in spark.read.format("delta").load(path).collect())


class TestStandardMergeThread:
    @pytest.mark.guarantee(
        "merge.batch-match-keys-unique",
        control="skip the match-key uniqueness check before a standard merge",
    )
    def test_duplicate_match_key_batch_fails_the_thread(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt = tmp_delta_path("e2e_dup_src"), tmp_delta_path("e2e_dup_tgt")
        spark.createDataFrame([(1, "a")], "id long, v string").write.format("delta").save(src)
        assert execute_thread(spark, _thread(src, tgt)).status == "success"
        spark.createDataFrame([(5, "x"), (5, "y")], "id long, v string").write.format("delta").mode(
            "overwrite"
        ).save(src)

        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, _thread(src, tgt))
        assert [d.code for d in exc_info.value.diagnostics] == ["E101"]
        assert _rows(spark, tgt) == [(1, "a")]


class TestCdcThread:
    def test_null_match_key_window_fails_the_thread(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt, store = (tmp_delta_path(f"e2e_cdc_null_{n}") for n in ("src", "tgt", "wm"))
        spark.createDataFrame(
            [(1, "a", "I", 1), (None, "n", "U", 2)], "id long, v string, op string, seq long"
        ).write.format("delta").save(src)
        thread = _thread(
            src,
            tgt,
            load={
                "mode": "cdc",
                "cdc": {
                    "operation_column": "op",
                    "insert_value": "I",
                    "update_value": "U",
                    "delete_value": "D",
                },
                "watermark_column": "seq",
                "watermark_type": "long",
                "watermark_store": {"type": "metadata_table", "table_path": store},
            },
        )
        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread)
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
