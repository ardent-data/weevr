"""Observation reads: one shared, bounded worker per reader.

Spark-free — the reader only touches ``observation.get``, so stubs stand in
for :class:`pyspark.sql.Observation`.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from weevr.operations.pipeline._observations import (
    WORKER_NAME,
    ObservationReader,
    ObservationTimeout,
    read_observation,
    timeout_diagnostic,
)


class _Ready:
    """An observation already fulfilled."""

    def __init__(self, values: dict[str, Any]) -> None:
        self._values = values

    @property
    def get(self) -> dict[str, Any]:
        return self._values


class _Never:
    """An observation whose ``get`` blocks until the test releases it."""

    def __init__(self, release: threading.Event) -> None:
        self._release = release

    @property
    def get(self) -> dict[str, Any]:
        self._release.wait()
        return {}


class _Broken:
    """An observation whose read fails."""

    @property
    def get(self) -> dict[str, Any]:
        raise RuntimeError("toPyRow failed")


class _Exiting:
    """An observation whose read ends the worker thread with ``SystemExit``."""

    @property
    def get(self) -> dict[str, Any]:
        raise SystemExit(1)


def _workers() -> set[threading.Thread]:
    """Live worker threads, by identity.

    A worker released by an earlier test may still be exiting; comparing sets
    rather than counts keeps it from cancelling out a new worker.
    """
    return {t for t in threading.enumerate() if t.name == WORKER_NAME and t.is_alive()}


@pytest.fixture
def release() -> Iterator[threading.Event]:
    """Release every blocked stub at teardown, so parked workers exit."""
    event = threading.Event()
    yield event
    event.set()


class TestObservationReader:
    def test_reads_values(self) -> None:
        with ObservationReader(timeout=5) as reader:
            assert reader.read(_Ready({"n": 3}), "rows") == {"n": 3}  # type: ignore[arg-type]

    def test_reads_share_one_worker(self) -> None:
        before = _workers()
        with ObservationReader(timeout=5) as reader:
            for i in range(5):
                assert reader.read(_Ready({"n": i}), f"r{i}") == {"n": i}  # type: ignore[arg-type]
            assert len(_workers() - before) <= 1

    def test_close_stops_the_worker(self) -> None:
        reader = ObservationReader(timeout=5)
        reader.read(_Ready({"n": 1}), "rows")  # type: ignore[arg-type]
        worker = reader._shared._worker
        assert worker is not None
        reader.close()
        worker.join(5)
        assert not worker.is_alive()

    def test_read_after_close_is_refused_without_a_new_worker(self) -> None:
        reader = ObservationReader(timeout=5)
        reader.read(_Ready({"n": 1}), "first")  # type: ignore[arg-type]
        worker = reader._shared._worker
        assert worker is not None
        reader.close()
        worker.join(5)
        before = _workers()
        with pytest.raises(ObservationTimeout):
            reader.read(_Ready({"n": 2}), "after_close")  # type: ignore[arg-type]
        assert read_observation(_Ready({"n": 3}), reader, "via_helper") is None  # type: ignore[arg-type]
        assert reader.timed_out == ["after_close", "via_helper"]
        assert not _workers() - before
        assert reader._shared._worker is worker  # never replaced

    def test_scope_of_a_closed_reader_is_refused(self) -> None:
        reader = ObservationReader(timeout=5)
        scoped = reader.scope()
        reader.close()
        before = _workers()
        with pytest.raises(ObservationTimeout):
            scoped.read(_Ready({"n": 1}), "late")  # type: ignore[arg-type]
        assert not _workers() - before

    def test_scope_does_not_own_the_worker(self) -> None:
        reader = ObservationReader(timeout=5)
        scoped = reader.scope()
        assert scoped._shared is reader._shared
        assert scoped.timeout == reader.timeout
        scoped.close()
        assert scoped.read(_Ready({"n": 1}), "ok") == {"n": 1}  # type: ignore[arg-type]
        reader.close()

    def test_read_error_propagates(self) -> None:
        with ObservationReader(timeout=5) as reader, pytest.raises(RuntimeError, match="toPyRow"):
            reader.read(_Broken(), "rows")  # type: ignore[arg-type]

    def test_worker_exit_releases_the_caller(self) -> None:
        # A long timeout: the caller must be released by the worker, not by waiting it out.
        reader = ObservationReader(timeout=30)
        started = time.monotonic()
        with pytest.raises(ObservationTimeout):
            reader.read(_Exiting(), "rows")  # type: ignore[arg-type]
        assert time.monotonic() - started < 5
        reader.close()

    def test_timeouts_leave_at_most_one_parked_worker(self, release: threading.Event) -> None:
        before = _workers()
        reader = ObservationReader(timeout=0.05)
        for i in range(6):
            with pytest.raises(ObservationTimeout):
                reader.read(_Never(release), f"step{i}")  # type: ignore[arg-type]
        reader.close()
        assert len(_workers() - before) <= 1
        assert reader.timed_out == [f"step{i}" for i in range(6)]

    def test_reads_after_a_timeout_do_not_block(self, release: threading.Event) -> None:
        reader = ObservationReader(timeout=0.05)
        with pytest.raises(ObservationTimeout):
            reader.read(_Never(release), "first")  # type: ignore[arg-type]
        # The worker is parked: a ready observation is skipped, not queued
        # behind it and not given a new thread.
        with pytest.raises(ObservationTimeout):
            reader.read(_Ready({"n": 1}), "second")  # type: ignore[arg-type]
        assert reader.timed_out == ["first", "second"]

    def test_drain_timeouts_clears(self, release: threading.Event) -> None:
        reader = ObservationReader(timeout=0.05)
        with pytest.raises(ObservationTimeout):
            reader.read(_Never(release), "first")  # type: ignore[arg-type]
        assert reader.drain_timeouts() == ["first"]
        assert reader.drain_timeouts() == []


class TestSharedAcrossThreads:
    """One run's reader serves concurrent thread executions through scopes."""

    def test_scopes_share_one_worker_and_keep_their_own_timeouts(
        self, release: threading.Event
    ) -> None:
        reader = ObservationReader(timeout=0.05)
        first, second = reader.scope(), reader.scope()
        with pytest.raises(ObservationTimeout):
            first.read(_Never(release), "a.rows")  # type: ignore[arg-type]
        with pytest.raises(ObservationTimeout):
            second.read(_Ready({"n": 1}), "b.rows")  # type: ignore[arg-type]
        assert first.timed_out == ["a.rows"]
        assert second.timed_out == ["b.rows"]
        assert reader.timed_out == []
        second.close()  # a scope never stops the shared worker
        assert reader._shared._worker is not None
        reader.close()

    @pytest.mark.parametrize("callers", [4, 8])
    def test_concurrent_callers_park_one_worker_and_return_promptly(
        self, release: threading.Event, callers: int
    ) -> None:
        timeout = 0.3
        before = _workers()
        reader = ObservationReader(timeout=timeout)

        def _caller(i: int) -> tuple[list[str], float]:
            scoped = reader.scope()
            started = time.monotonic()
            for step in range(3):
                with pytest.raises(ObservationTimeout):
                    scoped.read(_Never(release), f"t{i}.{step}")  # type: ignore[arg-type]
            return scoped.timed_out, time.monotonic() - started

        with ThreadPoolExecutor(max_workers=callers) as pool:
            outcomes = list(pool.map(_caller, range(callers)))
        parked = len(_workers() - before)
        reader.close()

        assert parked == 1
        for i, (labels, elapsed) in enumerate(outcomes):
            assert labels == [f"t{i}.{step}" for step in range(3)]
            # Every caller waits at most one timeout: the first timeout wakes
            # the waiters and later reads are refused without blocking.
            assert elapsed < timeout * 2
            found = timeout_diagnostic(labels, timeout=timeout, node=f"w.t{i}")
            assert found is not None
            assert found.code == "E113"
            assert found.node == f"w.t{i}"
            assert f"t{i}.0" in found.message


class TestReadObservation:
    def test_returns_none_on_failure(self) -> None:
        with ObservationReader(timeout=5) as reader:
            assert read_observation(_Broken(), reader) is None  # type: ignore[arg-type]

    def test_returns_values(self) -> None:
        assert read_observation(_Ready({"n": 2})) == {"n": 2}  # type: ignore[arg-type]

    def test_timeout_is_recorded_on_the_reader(self, release: threading.Event) -> None:
        reader = ObservationReader(timeout=0.05)
        assert read_observation(_Never(release), reader, "rows_read") is None  # type: ignore[arg-type]
        assert reader.timed_out == ["rows_read"]


class TestTimeoutDiagnostic:
    def test_none_without_timeouts(self) -> None:
        assert timeout_diagnostic([], timeout=30, node="t") is None

    def test_e113_names_the_reads(self) -> None:
        found = timeout_diagnostic(["main.step0.rows", "rows_read"], timeout=30, node="w.t")
        assert found is not None
        assert found.code == "E113"
        assert found.severity == "warning"
        assert found.category == "platform"
        assert found.node == "w.t"
        assert "2 observation reads" in found.message
        assert "rows_read" in found.message

    def test_long_lists_are_capped(self) -> None:
        labels = [f"r{i}" for i in range(20)]
        found = timeout_diagnostic(labels, timeout=1, node="t")
        assert found is not None
        assert "r19" not in found.message
        assert "15 more" in found.message
