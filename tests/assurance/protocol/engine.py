"""Driving the executor through the model's steps: one thread, failures and commits injected.

The model's steps map to executor names (see ``IncrementalProtocol.tla``): Capture is
``read_source_incremental``, Write is ``write_target``, Save is ``_persist_watermark`` (the store
write inside it), Export is ``write_export``. Failures and commits are injected by patching those
names only, so the executor's own order of steps is what runs.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from pyspark.sql import SparkSession

import weevr.engine.executor as executor
from weevr.engine.executor import execute_thread
from weevr.model.thread import Thread
from weevr.operations import readers
from weevr.state.metadata_table import MetadataTableStore

Row = tuple[int, int]  # (id, seq): seq is the watermark column


class Stop(RuntimeError):
    """The failure a test injects at one of the protocol's steps."""


class Run:
    """A thread with one Delta source, one Delta target and a metadata-table state store."""

    def __init__(
        self,
        spark: SparkSession,
        root: Path,
        *,
        write: str = "append",
        inclusive: bool = False,
        exports: bool = False,
    ) -> None:
        self.spark = spark
        self.source, self.target, self.store = (str(root / name) for name in ("src", "tgt", "wm"))
        self.exports = root / "exports"
        load: dict[str, Any] = {
            "mode": "incremental_watermark",
            "watermark_column": "seq",
            "watermark_type": "long",
            "watermark_store": {"type": "metadata_table", "table_path": self.store},
        }
        if inclusive:
            load["watermark_inclusive"] = True
        config: dict[str, Any] = {
            "name": "t",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": self.source}},
            "target": {"path": self.target},
            "write": {"mode": "append"}
            if write == "append"
            else {"mode": "merge", "match_keys": ["id"]},
            "load": load,
        }
        if exports:
            config["exports"] = [
                {
                    "name": "e",
                    "type": "delta",
                    "path": str(self.exports / "${run.id}"),
                    "on_failure": "abort",
                }
            ]
        self.thread = Thread.model_validate(config)

    def add(self, *rows: Row) -> None:
        """Commit rows to the source (one commit)."""
        self.spark.createDataFrame(list(rows), "id int, seq long").write.format("delta").mode(
            "append"
        ).save(self.source)

    def run(self) -> str:
        """Run the thread once; its status."""
        return execute_thread(self.spark, self.thread).status

    def ids(self, path: str | None = None) -> list[int]:
        """The ids in the target (or another Delta table), sorted, repeats kept."""
        frame = self.spark.read.format("delta").load(path or self.target)
        return sorted(row["id"] for row in frame.select("id").collect())

    def source_ids(self) -> list[int]:
        return self.ids(self.source)

    def stored(self) -> str | None:
        """The HWM in the state store."""
        state = MetadataTableStore(self.store).read(self.spark, "t")
        return state.last_value if state else None

    def exported(self) -> list[int]:
        """Every id some export delivered."""
        if not self.exports.exists():
            return []
        return sorted(i for run in self.exports.iterdir() for i in self.ids(str(run)))


def commit_after_capture(run: Run, *rows: Row) -> contextlib.AbstractContextManager[Any]:
    """Commit ``rows`` to the source once, after the capture and before the write."""
    return during(lambda: run.add(*rows))


@contextlib.contextmanager
def stopped() -> Iterator[None]:
    """Expect the run to fail because of an injected :class:`Stop` (the executor wraps it)."""
    try:
        yield
    except Exception as error:  # the executor's own error, caused by the injected one
        cause: BaseException | None = error
        while cause is not None and not isinstance(cause, Stop):
            cause = cause.__cause__ or cause.__context__
        if cause is None:
            raise
        return
    raise AssertionError("the run didn't stop at the injected step")


STEP_SLACK = 1.0  # seconds the wall clock may lag the monotonic one before it counts as a step


@contextlib.contextmanager
def comparable_clocks(excused: Callable[[], bool]) -> Iterator[None]:
    """Fail as usual, unless the host clock stepped back and the outcome is the one it causes.

    Stamp recovery compares the commit's storage time with the store's driver time, so it holds
    only under ``runtime.comparable-clocks``. A host whose wall clock steps back breaks that
    assumption: the stamp looks stale and the stopped run's rows are appended once more.
    ``excused`` says whether the target holds exactly that outcome. A failing check becomes an
    expected failure only when a backward step was observed **and** ``excused()`` is true; any
    other failure, or the same failure without a step, stays a failure.
    """
    wall, steady = time.time(), time.monotonic()
    try:
        yield
    except AssertionError:
        lag = (time.monotonic() - steady) - (time.time() - wall)
        if lag > STEP_SLACK and excused():
            pytest.xfail(
                f"the host clock stepped back {lag:.1f} s during the check, so "
                "runtime.comparable-clocks didn't hold: the stopped run's rows were re-appended "
                "because recovery compares wall-clock times"
            )
        raise


POINTS = ("after-capture", "in-write", "after-write", "after-save")


def stop_at(point: str) -> contextlib.AbstractContextManager[Any]:
    """Fail the run at ``point``: after the capture, inside the write, when saving the HWM (the
    write is done), or after the save (before the exports)."""
    if point == "after-capture":
        real_capture = readers.read_source_incremental

        def capture(*args: Any, **kwargs: Any) -> Any:
            real_capture(*args, **kwargs)
            raise Stop(point)

        return patch.object(executor, "read_source_incremental", capture)
    if point == "in-write":
        return patch.object(executor, "write_target", side_effect=Stop(point))
    if point == "after-write":
        return patch.object(MetadataTableStore, "write", side_effect=Stop(point))
    if point == "after-save":
        real_save = executor._persist_watermark

        def save(*args: Any, **kwargs: Any) -> Any:
            real_save(*args, **kwargs)
            raise Stop(point)

        return patch.object(executor, "_persist_watermark", save)
    raise ValueError(point)


@contextlib.contextmanager
def driver_clock_ahead(seconds: int) -> Iterator[None]:
    """Run with the executor's driver clock ``seconds`` ahead of the storage clock."""

    class Ahead(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:  # type: ignore[override]
            return datetime.now(tz) + timedelta(seconds=seconds)

    with patch.object(executor, "datetime", Ahead):
        yield


def during(capture_hook: Callable[[], object]) -> contextlib.AbstractContextManager[Any]:
    """Call ``capture_hook`` once, right after the first capture of the run."""
    real = readers.read_source_incremental
    left = [1]

    def capture(*args: Any, **kwargs: Any) -> Any:
        out = real(*args, **kwargs)
        if left[0]:
            left[0] = 0
            capture_hook()
        return out

    return patch.object(executor, "read_source_incremental", capture)
