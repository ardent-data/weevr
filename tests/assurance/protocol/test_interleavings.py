"""Each model counterexample, replayed against the engine.

A test drives the executor through the interleaving TLC found for one scenario in
``scenarios.yaml`` and asserts the same outcome. Where the scenario relaxes a registered
assumption, the replay shows the assumption is load-bearing: break it and the documented
guarantee breaks too.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest
from pyspark.sql import SparkSession

import weevr.engine.executor as executor
from assurance.protocol.engine import (
    Run,
    commit_after_capture,
    comparable_clocks,
    driver_clock_ahead,
    during,
    stop_at,
    stopped,
)
from weevr.operations.target_handle import TargetHandle

pytestmark = pytest.mark.spark


def _repeated(ids: list[int]) -> list[int]:
    return sorted({i for i in ids if ids.count(i) > 1})


@pytest.mark.guarantee(
    "watermark.reruns-do-not-duplicate", control="read the capture's source without pinning it"
)
def test_a_commit_between_capture_and_write_is_not_written_twice(
    spark: SparkSession, tmp_path: Path
) -> None:
    # Unpinned, the model writes row 4 now and again on the next run; the engine pins the read.
    run = Run(spark, tmp_path)
    run.add((1, 10), (2, 20))
    assert run.run() == "success"
    run.add((3, 30))
    with commit_after_capture(run, (4, 40)):
        assert run.run() == "success"
    assert run.run() == "success"
    assert run.ids() == [1, 2, 3, 4]


def test_without_stamp_recovery_a_failed_save_re_appends(
    spark: SparkSession, tmp_path: Path
) -> None:
    run = Run(spark, tmp_path)
    run.add((1, 10))
    assert run.run() == "success"
    run.add((2, 20))
    with stop_at("after-write"), stopped():
        run.run()
    with patch.object(executor, "_reconcile_stamped_hwm", lambda *args, **kwargs: args[2]):
        assert run.run() == "success"
    assert _repeated(run.ids()) == [2]


def test_a_storage_clock_behind_the_driver_re_appends(spark: SparkSession, tmp_path: Path) -> None:
    # runtime.comparable-clocks: the save's driver time is later than the next commit's
    # storage time, so the stamp in that commit looks older than the store and is ignored.
    run = Run(spark, tmp_path)
    run.add((1, 10))
    with driver_clock_ahead(120):
        assert run.run() == "success"
    run.add((2, 20))
    with stop_at("after-write"), stopped():
        run.run()
    assert run.run() == "success"
    assert _repeated(run.ids()) == [2]


def test_a_stamp_beyond_the_history_window_is_not_found(
    spark: SparkSession, tmp_path: Path
) -> None:
    # state.stamp-within-history-window, with the window scaled from 100 commits to 2.
    run = Run(spark, tmp_path)
    run.add((1, 10))
    assert run.run() == "success"
    run.add((2, 20))
    with stop_at("after-write"), stopped():
        run.run()
    for n in range(2):  # other commits to the target: another thread's save, OPTIMIZE, …
        spark.sql(f"ALTER TABLE delta.`{run.target}` SET TBLPROPERTIES ('x.n' = '{n}')")
    with patch.object(TargetHandle.latest_stamped_hwm, "__defaults__", (2,)):
        assert run.run() == "success"
    assert _repeated(run.ids()) == [2]


def test_overlapping_runs_append_the_same_rows(spark: SparkSession, tmp_path: Path) -> None:
    # runtime.no-overlapping-runs-of-a-thread: a second run starts inside the first's read.
    run = Run(spark, tmp_path)
    run.add((1, 10))
    assert run.run() == "success"
    run.add((2, 20))
    with during(lambda: run.run()):
        assert run.run() == "success"
    assert _repeated(run.ids()) == [2]


def test_a_tied_row_after_a_run_is_skipped_when_exclusive(
    spark: SparkSession, tmp_path: Path
) -> None:
    run = Run(spark, tmp_path)
    run.add((1, 10), (2, 20))
    assert run.run() == "success"
    run.add((3, 20))  # the stored HWM's value again, in a later commit
    assert run.run() == "success"
    assert run.ids() == [1, 2]


def test_inclusive_append_reads_the_row_at_the_hwm_again(
    spark: SparkSession, tmp_path: Path
) -> None:
    run = Run(spark, tmp_path, inclusive=True)
    run.add((1, 10), (2, 20))
    assert run.run() == "success"
    assert run.run() == "success"
    assert _repeated(run.ids()) == [2]


def test_a_row_below_the_stored_hwm_is_never_read(spark: SparkSession, tmp_path: Path) -> None:
    run = Run(spark, tmp_path, write="merge")
    run.add((1, 10), (2, 20))
    assert run.run() == "success"
    run.add((3, 15))  # arrives late, below the stored HWM
    assert run.run() == "success"
    run.add((4, 30))
    assert run.run() == "success"
    assert run.ids() == [1, 2, 4]


def test_a_failed_export_is_not_retried(spark: SparkSession, tmp_path: Path) -> None:
    run = Run(spark, tmp_path, exports=True)
    run.add((1, 10))
    assert run.run() == "success"
    run.add((2, 20))
    with (
        patch.object(executor, "write_export", side_effect=RuntimeError("export down")),
        pytest.raises(Exception, match="export"),
    ):
        run.run()
    run.add((3, 30))
    assert run.run() == "success"
    assert run.ids() == [1, 2, 3]
    assert run.exported() == [1, 3]


def test_a_failed_save_skips_the_runs_exports(spark: SparkSession, tmp_path: Path) -> None:
    # The run stops before its exports; the next run recovers the HWM from the commit and moves
    # past row 2, so no export ever delivers it (docs/guides/exports.md).
    run = Run(spark, tmp_path, exports=True)
    with comparable_clocks(lambda: run.ids() == [1, 2, 2, 3]):
        run.add((1, 10))
        assert run.run() == "success"
        run.add((2, 20))
        with stop_at("after-write"), stopped():
            run.run()
        run.add((3, 30))
        assert run.run() == "success"
        assert run.ids() == [1, 2, 3]
        assert run.exported() == [1, 3]
