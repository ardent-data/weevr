"""A run that stops at any step recovers as documented: every source row once, the HWM after it."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from assurance.protocol.engine import (
    POINTS,
    Run,
    commit_after_capture,
    comparable_clocks,
    stop_at,
    stopped,
)

pytestmark = pytest.mark.spark


@pytest.mark.guarantee(
    "watermark.failed-save-recovers-from-commit", control="skip the commit-stamp recovery"
)
@pytest.mark.guarantee(
    "watermark.reruns-do-not-duplicate", control="read the capture's source without pinning it"
)
@pytest.mark.parametrize("write", ["append", "merge"])
@pytest.mark.parametrize("commit", [False, True], ids=["quiet", "commit-mid-run"])
@pytest.mark.parametrize("point", POINTS)
def test_a_stopped_run_recovers_without_duplicates_or_gaps(
    spark: SparkSession, tmp_path: Path, point: str, commit: bool, write: str
) -> None:
    run = Run(spark, tmp_path, write=write)

    def reappended() -> bool:
        # A stale-store recovery appends the stopped run's row (id 2) a second time.
        return write == "append" and run.ids() == sorted([*run.source_ids(), 2])

    with comparable_clocks(reappended):
        run.add((1, 10))
        assert run.run() == "success"
        run.add((2, 20))
        with stop_at(point), stopped():
            if commit and point != "after-capture":
                with commit_after_capture(run, (3, 30)):
                    run.run()
            else:
                run.run()
        if commit and point == "after-capture":
            run.add((3, 30))
        assert run.run() == "success"  # recovery
        run.add((4, 40))
        assert run.run() == "success"  # and a later run
        assert run.ids() == run.source_ids(), "each source row exactly once"
        assert run.stored() == "40"
