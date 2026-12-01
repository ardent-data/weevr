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
            "config_version": "1.0",
            "sources": {"main": {"type": "delta", "alias": src}},
            "target": {"path": tgt},
            "write": {"mode": "merge", "match_keys": ["id"]},
            **extra,
        }
    )


def _rows(spark: SparkSession, path: str) -> list[tuple]:
    return sorted(tuple(r) for r in spark.read.format("delta").load(path).collect())


class TestStandardMergeThread:
    def test_duplicate_match_key_batch_fails_the_thread(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt = tmp_delta_path("e2e_dup_src"), tmp_delta_path("e2e_dup_tgt")
        spark.createDataFrame([(1, "a")], "id long, v string").write.format("delta").save(src)
        assert execute_thread(spark, _thread(src, tgt)).status == "success"
        spark.createDataFrame([(5, "x"), (5, "y")], "id long, v string").write.format("delta").mode(
            "overwrite"
        ).save(src)

        with pytest.raises(ExecutionError, match="duplicate match keys"):
            execute_thread(spark, _thread(src, tgt))
        assert _rows(spark, tgt) == [(1, "a")]
