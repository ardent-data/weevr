"""End-to-end: merge and CDC threads fail on batches with bad match keys."""

from typing import Any

import pytest
from pyspark.sql import SparkSession

from weevr.delta import delta_table_exists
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


def _dimension(history: bool) -> dict[str, Any]:
    return {
        "business_key": ["id"],
        "surrogate_key": {"name": "sk", "columns": ["id"]},
        "track_history": history,
        "seed_system_members": True,
    }


SEEDED: dict[str, dict[str, Any]] = {
    "standard": {"target": {"seed": {"rows": [{"id": -1, "v": "seed"}]}}},
    "type-1": {"target": {"dimension": _dimension(False)}, "write": None},
    "scd2": {"target": {"dimension": _dimension(True)}, "write": None},
    "cdc": {
        "target": {"seed": {"rows": [{"id": -1, "v": "seed"}]}},
        "load": {"mode": "cdc", "cdc": {"operation_column": "op", "insert_value": "I"}},
    },
}


@pytest.mark.parametrize("route", list(SEEDED))
class TestSeededTarget:
    """The keys are checked before seeds are written, so a rejected batch leaves nothing."""

    def _seeded(self, route: str, src: str, tgt: str) -> Thread:
        blocks = SEEDED[route]
        extra = {k: v for k, v in blocks.items() if k != "target"}
        return _thread(src, tgt, target={"path": tgt, **blocks["target"]}, **extra)

    @pytest.mark.parametrize(
        ("ids", "code"), [([1, None], "E102"), ([1, 1], "E101")], ids=["null", "repeated"]
    )
    def test_a_rejected_first_batch_creates_no_table(
        self, spark: SparkSession, tmp_delta_path, route: str, ids: list[int | None], code: str
    ) -> None:
        src, tgt = tmp_delta_path(f"seed_{route}_src"), tmp_delta_path(f"seed_{route}_tgt")
        rows = [(i, f"v{n}", "I") for n, i in enumerate(ids)]
        spark.createDataFrame(rows, "id long, v string, op string").write.format("delta").save(src)
        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, self._seeded(route, src, tgt))
        assert [d.code for d in exc_info.value.diagnostics] == [code]
        assert not delta_table_exists(spark, tgt)

    def test_a_good_batch_is_checked_once_and_loads_with_its_seeds(
        self,
        spark: SparkSession,
        tmp_delta_path,
        monkeypatch: pytest.MonkeyPatch,
        route: str,
    ) -> None:
        from weevr.operations import batch_keys

        checked: list[str] = []
        original = batch_keys._all_present

        def counted(keys: list[str]):  # type: ignore[no-untyped-def]
            checked.append(",".join(keys))
            return original(keys)

        monkeypatch.setattr(batch_keys, "_all_present", counted)
        src, tgt = tmp_delta_path(f"ok_{route}_src"), tmp_delta_path(f"ok_{route}_tgt")
        spark.createDataFrame([(1, "a", "I")], "id long, v string, op string").write.format(
            "delta"
        ).save(src)
        assert execute_thread(spark, self._seeded(route, src, tgt)).status == "success"
        assert spark.read.format("delta").load(tgt).count() > 1
        assert checked == ["id"]

    def test_with_exports_the_checked_rows_are_the_cached_ones(
        self,
        spark: SparkSession,
        tmp_delta_path,
        monkeypatch: pytest.MonkeyPatch,
        route: str,
    ) -> None:
        from weevr.engine import executor
        from weevr.operations import batch_keys, writers

        cached: list[bool] = []

        def spying(original):  # type: ignore[no-untyped-def]
            def check(df, *args):  # type: ignore[no-untyped-def]
                cached.append(df.is_cached)
                return original(df, *args)

            return check

        monkeypatch.setattr(executor, "require_merge_keys", spying(batch_keys.require_merge_keys))
        monkeypatch.setattr(executor, "require_cdc_keys", spying(writers.require_cdc_keys))
        src, tgt = tmp_delta_path(f"exp_{route}_src"), tmp_delta_path(f"exp_{route}_tgt")
        spark.createDataFrame([(1, "a", "I")], "id long, v string, op string").write.format(
            "delta"
        ).save(src)
        export = {"name": "copy", "type": "parquet", "path": tmp_delta_path(f"exp_{route}_out")}
        thread = self._seeded(route, src, tgt)
        thread = Thread.model_validate({**thread.model_dump(by_alias=True), "exports": [export]})
        assert execute_thread(spark, thread).status == "success"
        assert cached == [True]
