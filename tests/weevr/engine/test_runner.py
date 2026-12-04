"""Unit tests for WeaveRunner, LoomRunner, and CacheManager logic.

All tests are fast (no Spark required). execute_thread is patched to return
controlled ThreadResult objects, allowing pure logic testing.
"""

from concurrent.futures import ThreadPoolExecutor
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import SparkSession

from weevr.config.connection_registry import ConnectionRegistry
from weevr.engine.cache_manager import CacheManager
from weevr.engine.executor import RunObservation
from weevr.engine.planner import build_plan
from weevr.engine.result import ThreadResult, WeaveResult
from weevr.engine.runner import execute_loom, execute_weave
from weevr.errors.exceptions import ExecutionError
from weevr.model.execution import ExecutionConfig
from weevr.model.loom import Loom
from weevr.model.thread import Thread
from weevr.model.weave import ConditionSpec, ThreadEntry, Weave

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_MOCK_SPARK = MagicMock()


def _make_thread(
    name: str,
    target_alias: str | None = None,
    source_aliases: list[str] | None = None,
    on_failure: str | None = None,
    cache: bool | None = None,
) -> Thread:
    """Create a minimal Thread with configurable source/target and failure policy."""
    sources: dict[str, Any] = {}
    if source_aliases:
        for alias in source_aliases:
            sources[alias] = {"type": "delta", "alias": alias}
    else:
        sources["_src"] = {"type": "delta", "alias": "_src"}

    target: dict[str, Any] = {"alias": target_alias or f"test.{name}"}

    data: dict[str, Any] = {
        "name": name,
        "config_version": "2.0",
        "sources": sources,
        "target": target,
    }
    if on_failure is not None:
        data["failure"] = {"on_failure": on_failure}
    if cache is not None:
        data["cache"] = cache
    return Thread.model_validate(data)


def _make_result(name: str, status: str = "success") -> ThreadResult:
    return ThreadResult(
        status=status,  # type: ignore[arg-type]
        thread_name=name,
        rows_written=10,
        write_mode="overwrite",
        target_path=f"/data/{name}",
    )


def _entries(*names: str) -> list[ThreadEntry]:
    return [ThreadEntry(name=n) for n in names]


def _run_weave(threads: dict[str, Thread], thread_names: list[str] | None = None) -> WeaveResult:
    """Build a plan for the given threads and run execute_weave."""
    names = thread_names or list(threads.keys())
    plan = build_plan("test_weave", threads, _entries(*names))
    return execute_weave(_MOCK_SPARK, plan, threads)


# ---------------------------------------------------------------------------
# WeaveRunner tests — happy path
# ---------------------------------------------------------------------------


class TestWeaveRunnerHappyPath:
    @patch("weevr.engine.runner.execute_thread")
    def test_single_thread_succeeds(self, mock_exec):
        """Single thread weave with success → status='success'."""
        mock_exec.return_value = _make_result("A")
        threads = {"A": _make_thread("A")}
        result = _run_weave(threads)
        assert result.status == "success"
        assert len(result.thread_results) == 1
        assert result.threads_skipped == []

    @patch("weevr.engine.runner.execute_thread")
    def test_independent_threads_all_complete(self, mock_exec):
        """Independent threads all execute and all complete."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {
            "A": _make_thread("A"),
            "B": _make_thread("B"),
            "C": _make_thread("C"),
        }
        result = _run_weave(threads)
        assert result.status == "success"
        assert len(result.thread_results) == 3
        assert result.threads_skipped == []

    @patch("weevr.engine.runner.execute_thread")
    def test_dependent_thread_executes_after_dependency(self, mock_exec):
        """B depends on A — both succeed, result contains both."""
        completed: list[str] = []

        def side_effect(spark, thread, **kwargs):
            completed.append(thread.name)
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"]),
        }
        result = _run_weave(threads)
        assert result.status == "success"
        assert len(result.thread_results) == 2
        # A must complete before B (A is at level 0, B at level 1)
        assert completed.index("A") < completed.index("B")

    @patch("weevr.engine.runner.execute_thread")
    def test_weave_result_duration_ms_positive(self, mock_exec):
        """WeaveResult.duration_ms is a non-negative integer."""
        mock_exec.return_value = _make_result("A")
        threads = {"A": _make_thread("A")}
        result = _run_weave(threads)
        assert isinstance(result.duration_ms, int)
        assert result.duration_ms >= 0


# ---------------------------------------------------------------------------
# WeaveRunner tests — failure handling
# ---------------------------------------------------------------------------


class TestWeaveRunnerFailureHandling:
    @patch("weevr.engine.runner.execute_thread")
    def test_abort_weave_skips_remaining(self, mock_exec):
        """on_failure=abort_weave: A fails → B and C (both depend on A) skipped.

        A is alone at level 0. B and C are at level 1 (both depend on A),
        so they are still pending when abort_weave triggers.
        """

        def side_effect(spark, thread, **kwargs):
            if thread.name == "A":
                raise ExecutionError("A failed", thread_name="A")
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect
        # B and C both depend on A — they're at level 1, guaranteed pending when A fails
        threads = {
            "A": _make_thread("A", target_alias="out_a", on_failure="abort_weave"),
            "B": _make_thread("B", source_aliases=["out_a"]),
            "C": _make_thread("C", source_aliases=["out_a"]),
        }
        result = _run_weave(threads)
        assert result.status == "failure"
        # B and C should be skipped (abort stops everything)
        assert set(result.threads_skipped) >= {"B", "C"}
        # Failed thread result carries the error message
        failed = [r for r in result.thread_results if r.status == "failure"]
        assert len(failed) == 1
        assert failed[0].thread_name == "A"
        assert failed[0].error is not None
        assert "A failed" in failed[0].error
        assert failed[0].error.startswith("ExecutionError:")

    @patch("weevr.engine.runner.execute_thread")
    def test_skip_downstream_skips_only_dependents(self, mock_exec):
        """on_failure=skip_downstream: A fails → B (depends on A) skipped, C continues."""

        def side_effect(spark, thread, **kwargs):
            if thread.name == "A":
                raise ExecutionError("A failed", thread_name="A")
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect
        threads = {
            "A": _make_thread("A", target_alias="out_a", on_failure="skip_downstream"),
            "B": _make_thread("B", source_aliases=["out_a"]),
            "C": _make_thread("C"),
        }
        result = _run_weave(threads)
        assert result.status == "partial"
        assert "B" in result.threads_skipped
        assert "C" not in result.threads_skipped
        succeeded = [r.thread_name for r in result.thread_results if r.status == "success"]
        assert "C" in succeeded

    @patch("weevr.engine.runner.execute_thread")
    def test_continue_same_as_skip_downstream(self, mock_exec):
        """on_failure=continue: dependents skipped, independents continue."""

        def side_effect(spark, thread, **kwargs):
            if thread.name == "A":
                raise ExecutionError("A failed", thread_name="A")
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect
        threads = {
            "A": _make_thread("A", target_alias="out_a", on_failure="continue"),
            "B": _make_thread("B", source_aliases=["out_a"]),
            "C": _make_thread("C"),
        }
        result = _run_weave(threads)
        assert result.status == "partial"
        assert "B" in result.threads_skipped
        succeeded = [r.thread_name for r in result.thread_results if r.status == "success"]
        assert "C" in succeeded

    @patch("weevr.engine.runner.execute_thread")
    def test_all_threads_succeed_status_success(self, mock_exec):
        """All threads succeed → status='success'."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {"A": _make_thread("A"), "B": _make_thread("B")}
        result = _run_weave(threads)
        assert result.status == "success"

    @patch("weevr.engine.runner.execute_thread")
    def test_all_threads_fail_abort_weave_status_failure(self, mock_exec):
        """All threads fail → status='failure'."""

        def side_effect(spark, thread, **kwargs):
            raise ExecutionError(f"{thread.name} failed", thread_name=thread.name)

        mock_exec.side_effect = side_effect
        threads = {
            "A": _make_thread("A", on_failure="abort_weave"),
            "B": _make_thread("B"),
        }
        result = _run_weave(threads)
        assert result.status == "failure"

    @patch("weevr.engine.runner.execute_thread")
    def test_thread_failure_logged_at_error_with_traceback(self, mock_exec, caplog):
        """A failed thread is logged at ERROR with its exception attached."""
        import logging

        def side_effect(spark, thread, **kwargs):
            raise ExecutionError(f"{thread.name} failed", thread_name=thread.name)

        mock_exec.side_effect = side_effect
        with caplog.at_level(logging.ERROR, logger="weevr.engine.runner"):
            result = _run_weave({"A": _make_thread("A")})

        assert result.status == "failure"
        failed = [
            r
            for r in caplog.records
            if r.name == "weevr.engine.runner" and r.levelno == logging.ERROR
        ]
        assert len(failed) == 1
        assert failed[0].exc_info is not None
        assert isinstance(failed[0].exc_info[1], ExecutionError)

    @patch("weevr.engine.runner.execute_thread")
    def test_mix_success_and_failure_partial_status(self, mock_exec):
        """Some succeed, some fail → status='partial'."""

        def side_effect(spark, thread, **kwargs):
            if thread.name == "B":
                raise ExecutionError("B failed", thread_name="B")
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect
        threads = {
            "A": _make_thread("A"),
            "B": _make_thread("B", on_failure="continue"),
        }
        result = _run_weave(threads)
        assert result.status == "partial"

    @patch("weevr.engine.runner.execute_thread")
    def test_threads_skipped_contains_correct_names(self, mock_exec):
        """threads_skipped accurately tracks which threads were skipped."""

        def side_effect(spark, thread, **kwargs):
            if thread.name == "A":
                raise ExecutionError("A failed", thread_name="A")
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect
        threads = {
            "A": _make_thread("A", target_alias="out_a", on_failure="skip_downstream"),
            "B": _make_thread("B", source_aliases=["out_a"]),
        }
        result = _run_weave(threads)
        assert "B" in result.threads_skipped

    @patch("weevr.engine.runner.execute_thread")
    def test_default_on_failure_is_abort_weave(self, mock_exec):
        """Thread with no failure config defaults to abort_weave behaviour.

        A is alone at level 0; B and C are at level 1 (both depend on A).
        """

        def side_effect(spark, thread, **kwargs):
            if thread.name == "A":
                raise ExecutionError("A failed", thread_name="A")
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect
        # A writes to out_a; B and C both read from it — they're at level 1
        threads = {
            "A": _make_thread("A", target_alias="out_a"),  # no on_failure set → abort_weave
            "B": _make_thread("B", source_aliases=["out_a"]),
            "C": _make_thread("C", source_aliases=["out_a"]),
        }
        result = _run_weave(threads)
        assert result.status == "failure"
        assert set(result.threads_skipped) >= {"B", "C"}


# ---------------------------------------------------------------------------
# LoomRunner tests
# ---------------------------------------------------------------------------


class TestLoomRunner:
    @patch("weevr.engine.runner.execute_thread")
    def test_two_weaves_execute_sequentially(self, mock_exec):
        """Loom with 2 weaves: both execute in order, LoomResult has 2 WeaveResults."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)

        loom = Loom.model_validate(
            {"name": "nightly", "config_version": "2.0", "weaves": ["dims", "facts"]}
        )
        weaves = {
            "dims": Weave.model_validate(
                {"config_version": "2.0", "name": "dims", "threads": ["dim_a"]}
            ),
            "facts": Weave.model_validate(
                {"config_version": "2.0", "name": "facts", "threads": ["fact_b"]}
            ),
        }
        threads = {
            "dims": {"dim_a": _make_thread("dim_a")},
            "facts": {"fact_b": _make_thread("fact_b")},
        }
        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)
        assert result.status == "success"
        assert result.loom_name == "nightly"
        assert len(result.weave_results) == 2
        assert result.weave_results[0].weave_name == "dims"
        assert result.weave_results[1].weave_name == "facts"

    @patch("weevr.engine.runner.execute_thread")
    def test_first_weave_fails_loom_stops(self, mock_exec):
        """First weave fails → loom stops; LoomResult.status='failure'."""

        def side_effect(spark, thread, **kwargs):
            if thread.name == "dim_a":
                raise ExecutionError("dim_a failed", thread_name="dim_a")
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect

        loom = Loom.model_validate(
            {"name": "nightly", "config_version": "2.0", "weaves": ["dims", "facts"]}
        )
        weaves = {
            "dims": Weave.model_validate(
                {"config_version": "2.0", "name": "dims", "threads": ["dim_a"]}
            ),
            "facts": Weave.model_validate(
                {"config_version": "2.0", "name": "facts", "threads": ["fact_b"]}
            ),
        }
        threads = {
            "dims": {"dim_a": _make_thread("dim_a")},
            "facts": {"fact_b": _make_thread("fact_b")},
        }
        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)
        assert result.status == "failure"
        assert len(result.weave_results) == 1  # second weave never ran
        assert result.weave_results[0].weave_name == "dims"

    @patch("weevr.engine.runner.execute_thread")
    def test_all_weaves_succeed_loom_success(self, mock_exec):
        """All weaves succeed → LoomResult.status='success'."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)

        loom = Loom.model_validate({"name": "l", "config_version": "2.0", "weaves": ["w1", "w2"]})
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]}),
            "w2": Weave.model_validate({"config_version": "2.0", "name": "w2", "threads": ["t2"]}),
        }
        threads = {
            "w1": {"t1": _make_thread("t1")},
            "w2": {"t2": _make_thread("t2")},
        }
        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)
        assert result.status == "success"

    @patch("weevr.engine.runner.execute_thread")
    def test_first_succeeds_second_fails_partial(self, mock_exec):
        """First weave succeeds, second fails → LoomResult.status='partial'."""

        def side_effect(spark, thread, **kwargs):
            if thread.name == "t2":
                raise ExecutionError("t2 failed", thread_name="t2")
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect

        loom = Loom.model_validate({"name": "l", "config_version": "2.0", "weaves": ["w1", "w2"]})
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]}),
            "w2": Weave.model_validate({"config_version": "2.0", "name": "w2", "threads": ["t2"]}),
        }
        threads = {
            "w1": {"t1": _make_thread("t1")},
            "w2": {"t2": _make_thread("t2")},
        }
        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)
        assert result.status == "partial"
        assert len(result.weave_results) == 2

    @patch("weevr.engine.runner.execute_thread")
    def test_single_partial_weave_loom_status_is_partial(self, mock_exec):
        """Loom with a single partial weave → LoomResult.status='partial', not 'failure'."""

        def side_effect(spark, thread, **kwargs):
            if thread.name == "t_fail":
                raise ExecutionError("t_fail failed", thread_name="t_fail")
            return _make_result(thread.name)

        mock_exec.side_effect = side_effect

        loom = Loom.model_validate({"name": "l", "config_version": "2.0", "weaves": ["w1"]})
        weaves = {
            "w1": Weave.model_validate(
                {"config_version": "2.0", "name": "w1", "threads": ["t_ok", "t_fail"]}
            ),
        }
        threads = {
            "w1": {
                "t_ok": _make_thread("t_ok"),
                "t_fail": _make_thread("t_fail", on_failure="continue"),
            },
        }
        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)
        assert result.status == "partial"
        assert len(result.weave_results) == 1
        assert result.weave_results[0].status == "partial"

    @patch("weevr.engine.runner.execute_thread")
    def test_loom_result_duration_ms_positive(self, mock_exec):
        """LoomResult.duration_ms is a non-negative integer."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)

        loom = Loom.model_validate({"name": "l", "config_version": "2.0", "weaves": ["w1"]})
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]})
        }
        threads = {"w1": {"t1": _make_thread("t1")}}
        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)
        assert isinstance(result.duration_ms, int)
        assert result.duration_ms >= 0


# ---------------------------------------------------------------------------
# Parallelism cap
# ---------------------------------------------------------------------------


class TestStepRowsPassThrough:
    """The per-step counting switch reaches every thread; off unless asked for."""

    @pytest.mark.parametrize("step_rows", [None, False, True])
    @patch("weevr.engine.runner.execute_thread")
    def test_weave_passes_switch(self, mock_exec, step_rows: bool | None) -> None:
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {"A": _make_thread("A")}
        plan = build_plan("rows_weave", threads, _entries("A"))
        if step_rows is None:
            execute_weave(_MOCK_SPARK, plan, threads)
        else:
            execute_weave(
                _MOCK_SPARK, plan, threads, observation=RunObservation(step_rows=step_rows)
            )
        assert mock_exec.call_args.kwargs["observation"].step_rows is bool(step_rows)

    @patch("weevr.engine.runner.execute_thread")
    def test_loom_passes_switch(self, mock_exec) -> None:
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        loom = Loom.model_validate({"name": "n", "config_version": "2.0", "weaves": ["dims"]})
        weaves = {
            "dims": Weave.model_validate(
                {"config_version": "2.0", "name": "dims", "threads": ["dim_a"]}
            )
        }
        threads = {"dims": {"dim_a": _make_thread("dim_a")}}
        execute_loom(_MOCK_SPARK, loom, weaves, threads, observation=RunObservation(step_rows=True))
        assert mock_exec.call_args.kwargs["observation"].step_rows is True


class TestParallelismCap:
    def _tracking_side_effect(self):
        """Return (side_effect, state) tracking peak concurrent executions."""
        import threading
        import time

        state = {"active": 0, "peak": 0}
        lock = threading.Lock()

        def side_effect(spark, thread, **kwargs):
            with lock:
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
            time.sleep(0.05)
            with lock:
                state["active"] -= 1
            return _make_result(thread.name)

        return side_effect, state

    @patch("weevr.engine.runner.execute_thread")
    def test_cap_bounds_group_concurrency(self, mock_exec):
        """Effective cap 3 over a 6-thread group → at most 3 in flight."""
        side_effect, state = self._tracking_side_effect()
        mock_exec.side_effect = side_effect
        threads = {n: _make_thread(n) for n in "ABCDEF"}
        plan = build_plan("capped", threads, _entries(*threads))

        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            execution=ExecutionConfig(max_parallel_threads=3),
        )

        assert result.status == "success"
        assert len(result.thread_results) == 6
        assert state["peak"] <= 3

    @patch("weevr.engine.runner.ThreadPoolExecutor", wraps=ThreadPoolExecutor)
    @patch("weevr.engine.runner.execute_thread")
    def test_unset_cap_preserves_pool_sizing(self, mock_exec, mock_pool):
        """No cap anywhere → pool sized to the full group (today's behavior)."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {n: _make_thread(n) for n in "ABCD"}
        plan = build_plan("uncapped", threads, _entries(*threads))

        result = execute_weave(_MOCK_SPARK, plan, threads)

        assert result.status == "success"
        assert mock_pool.call_args_list[0].kwargs["max_workers"] == 4

    @patch("weevr.engine.runner.ThreadPoolExecutor", wraps=ThreadPoolExecutor)
    @patch("weevr.engine.runner.execute_thread")
    def test_cap_larger_than_group_uses_group_size(self, mock_exec, mock_pool):
        """Cap 8 over a 2-thread group → pool sized to the group, not the cap."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {n: _make_thread(n) for n in "AB"}
        plan = build_plan("wide_cap", threads, _entries(*threads))

        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            execution=ExecutionConfig(max_parallel_threads=8),
        )

        assert result.status == "success"
        assert mock_pool.call_args_list[0].kwargs["max_workers"] == 2

    @patch("weevr.engine.runner.execute_thread")
    def test_loom_cap_applies_to_weave_groups(self, mock_exec):
        """A loom-level cap bounds a weave group even when the weave
        declares a logging-only execution block (field-level merge)."""
        side_effect, state = self._tracking_side_effect()
        mock_exec.side_effect = side_effect

        loom = Loom.model_validate(
            {
                "name": "nightly",
                "config_version": "2.0",
                "weaves": ["facts"],
                "execution": {"max_parallel_threads": 2},
            }
        )
        weaves = {
            "facts": Weave.model_validate(
                {
                    "config_version": "2.0",
                    "name": "facts",
                    "threads": ["A", "B", "C", "D"],
                    "execution": {"log_level": "verbose"},
                }
            )
        }
        threads = {"facts": {n: _make_thread(n) for n in "ABCD"}}

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.status == "success"
        assert len(result.weave_results[0].thread_results) == 4
        assert state["peak"] <= 2

    @patch("weevr.engine.runner.execute_thread")
    def test_cap_attributes_on_weave_span(self, mock_exec):
        """Weave span records the effective cap and per-group thread counts."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {n: _make_thread(n) for n in "ABC"}
        plan = build_plan("attr_weave", threads, _entries(*threads))

        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        collector = SpanCollector(generate_trace_id())
        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            collector=collector,
            execution=ExecutionConfig(max_parallel_threads=2),
        )

        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.span is not None
        attrs = result.telemetry.span.attributes
        assert attrs["weevr.execution.max_parallel_threads"] == 2
        assert attrs["weevr.execution.group_thread_counts"] == "3"


# ---------------------------------------------------------------------------
# Per-weave log-level apply/restore during loom runs
# ---------------------------------------------------------------------------


class TestLoomLogLevelOverride:
    def _loom_fixtures(self, weave_execution: dict | None, thread_fails: bool = False):
        loom = Loom.model_validate({"name": "nightly", "config_version": "2.0", "weaves": ["w1"]})
        weave_data: dict[str, Any] = {
            "config_version": "2.0",
            "name": "w1",
            "threads": ["A"],
        }
        if weave_execution is not None:
            weave_data["execution"] = weave_execution
        weaves = {"w1": Weave.model_validate(weave_data)}
        threads = {"w1": {"A": _make_thread("A")}}
        return loom, weaves, threads

    @patch("weevr.engine.runner.configure_logging")
    @patch("weevr.engine.runner.execute_thread")
    def test_weave_level_applied_and_restored(self, mock_exec, mock_log):
        """A weave whose effective level differs from the baseline is
        applied at weave start and restored after."""
        from weevr.model.execution import LogLevel

        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        loom, weaves, threads = self._loom_fixtures({"log_level": "debug"})

        execute_loom(_MOCK_SPARK, loom, weaves, threads, log_level=LogLevel.STANDARD)

        applied = [c.args[0] for c in mock_log.call_args_list]
        assert applied == [LogLevel.DEBUG, LogLevel.STANDARD]

    @patch("weevr.engine.runner.configure_logging")
    @patch("weevr.engine.runner.execute_thread")
    def test_restored_when_weave_fails(self, mock_exec, mock_log):
        """Restore runs on the failure path too (finally)."""
        from weevr.model.execution import LogLevel

        def _fail(spark, thread, **kwargs):
            raise ExecutionError("boom", thread_name=thread.name)

        mock_exec.side_effect = _fail
        loom, weaves, threads = self._loom_fixtures({"log_level": "verbose"})

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads, log_level=LogLevel.STANDARD)

        assert result.status == "failure"
        applied = [c.args[0] for c in mock_log.call_args_list]
        assert applied == [LogLevel.VERBOSE, LogLevel.STANDARD]

    @patch("weevr.engine.runner.configure_logging")
    @patch("weevr.engine.runner.execute_thread")
    def test_no_switch_when_levels_match(self, mock_exec, mock_log):
        """No reconfiguration churn when the weave matches the baseline."""
        from weevr.model.execution import LogLevel

        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        loom, weaves, threads = self._loom_fixtures(None)

        execute_loom(_MOCK_SPARK, loom, weaves, threads, log_level=LogLevel.STANDARD)

        assert mock_log.call_args_list == []

    @patch("weevr.engine.runner.configure_logging")
    @patch("weevr.engine.runner.execute_thread")
    def test_yaml_suppressed_when_baseline_absent(self, mock_exec, mock_log):
        """log_level=None (explicit Context argument given) → YAML levels
        never applied by the loom."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        loom, weaves, threads = self._loom_fixtures({"log_level": "debug"})

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert mock_log.call_args_list == []


# ---------------------------------------------------------------------------
# Trace gating
# ---------------------------------------------------------------------------


class TestTraceGating:
    def _loom_fixtures(
        self,
        loom_execution: dict | None = None,
        weave_execution: dict | None = None,
    ):
        loom_data: dict[str, Any] = {
            "name": "nightly",
            "config_version": "2.0",
            "weaves": ["w1"],
        }
        if loom_execution is not None:
            loom_data["execution"] = loom_execution
        loom = Loom.model_validate(loom_data)
        weave_data: dict[str, Any] = {
            "config_version": "2.0",
            "name": "w1",
            "threads": ["A"],
        }
        if weave_execution is not None:
            weave_data["execution"] = weave_execution
        weaves = {"w1": Weave.model_validate(weave_data)}
        threads = {"w1": {"A": _make_thread("A")}}
        return loom, weaves, threads

    @patch("weevr.engine.runner.execute_thread")
    def test_loom_trace_false_yields_no_telemetry(self, mock_exec):
        """Effective trace: false at loom scope → no collector, telemetry None."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        loom, weaves, threads = self._loom_fixtures(loom_execution={"trace": False})

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.status == "success"
        assert len(result.weave_results) == 1
        assert result.weave_results[0].status == "success"
        assert result.telemetry is None
        assert result.weave_results[0].telemetry is None

    @patch("weevr.engine.runner.execute_thread")
    def test_loom_trace_default_keeps_telemetry(self, mock_exec):
        """Default (trace unset) → telemetry populated as today."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        loom, weaves, threads = self._loom_fixtures()

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.telemetry is not None
        assert result.weave_results[0].telemetry is not None

    @patch("weevr.engine.runner.execute_thread")
    def test_weave_trace_false_under_tracing_loom(self, mock_exec):
        """Weave-level trace: false narrows: that weave's nodes are absent
        while loom telemetry remains."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        loom, weaves, threads = self._loom_fixtures(weave_execution={"trace": False})

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.status == "success"
        assert result.telemetry is not None
        assert result.weave_results[0].telemetry is None
        assert "w1" not in result.telemetry.weaves

    @patch("weevr.engine.runner.execute_thread")
    def test_loom_trace_false_still_runs_hooks(self, mock_exec):
        """A traceless loom still executes pre/post hook steps."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        loom = Loom.model_validate(
            {
                "name": "nightly",
                "config_version": "2.0",
                "weaves": ["w1"],
                "execution": {"trace": False},
                "pre_steps": [{"type": "log_message", "message": "starting"}],
            }
        )
        _, weaves, threads = self._loom_fixtures()

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.status == "success"


# ---------------------------------------------------------------------------
# Telemetry tests — weave and loom
# ---------------------------------------------------------------------------


class TestWeaveTelemetry:
    @patch("weevr.engine.runner.execute_thread")
    def test_weave_telemetry_populated_with_collector(self, mock_exec):
        """WeaveResult includes telemetry when a collector is provided."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {"A": _make_thread("A")}
        plan = build_plan("tel_weave", threads, _entries("A"))

        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        collector = SpanCollector(generate_trace_id())
        result = execute_weave(_MOCK_SPARK, plan, threads, collector=collector)

        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.span is not None
        assert result.telemetry.span.name == "weave:tel_weave"

    @patch("weevr.engine.runner.execute_thread")
    def test_weave_telemetry_span_uses_qualified_key(self, mock_exec):
        """Weave span label uses weave_span_label when provided."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {"A": _make_thread("A")}
        plan = build_plan("tel_weave", threads, _entries("A"))

        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        collector = SpanCollector(generate_trace_id())
        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            collector=collector,
            weave_span_label="staging.weave",
        )

        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.span is not None
        assert result.telemetry.span.name == "weave:staging.weave"

    @patch("weevr.engine.runner.execute_thread")
    def test_weave_telemetry_none_without_collector(self, mock_exec):
        """WeaveResult.telemetry is None when no collector is provided."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {"A": _make_thread("A")}
        result = _run_weave(threads)

        assert result.status == "success"
        assert result.telemetry is None

    @patch("weevr.engine.runner.execute_thread")
    def test_weave_node_carries_hook_spans_not_thread_spans(self, mock_exec):
        """Spans under the weave span outside its threads become the node's child spans."""
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)
        threads = {"A": _make_thread("A")}
        plan = build_plan("tel_weave", threads, _entries("A"))
        weave = Weave.model_validate(
            {
                "config_version": "2.0",
                "name": "tel_weave",
                "threads": ["A"],
                "pre_steps": [{"type": "log_message", "message": "starting"}],
            }
        )

        collector = SpanCollector(generate_trace_id())
        result = execute_weave(
            _MOCK_SPARK, plan, threads, collector=collector, pre_steps=weave.pre_steps
        )

        assert result.telemetry is not None
        assert [s.name for s in result.telemetry.child_spans] == ["hook:pre:log_message"]
        assert all(
            s.parent_span_id == result.telemetry.span.span_id for s in result.telemetry.child_spans
        )


def _failing_thread(error: Exception):
    """An execute_thread stand-in that records an ERROR thread span, then raises *error*."""
    from weevr.telemetry.span import SpanStatus

    def run(spark: Any, thread: Thread, **kwargs: Any) -> ThreadResult:
        collector = kwargs.get("collector")
        if collector is not None:
            builder = collector.start_span(
                f"thread:{thread.name}", parent_span_id=kwargs.get("parent_span_id")
            )
            collector.add_span(builder.finish(status=SpanStatus.ERROR))
        raise error

    return run


class TestFailedThreadNode:
    """A failed thread's node holds the error diagnostics that failed it."""

    def _run(self, mock_exec: Any, error: Exception, *, traced: bool = True) -> WeaveResult:
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        mock_exec.side_effect = _failing_thread(error)
        threads = {"A": _make_thread("A")}
        plan = build_plan("fail_weave", threads, _entries("A"))
        collector = SpanCollector(generate_trace_id()) if traced else None
        return execute_weave(_MOCK_SPARK, plan, threads, collector=collector)

    @patch("weevr.engine.runner.execute_thread")
    def test_coded_error_lands_on_the_failed_thread_node(self, mock_exec):
        from weevr.diagnostics import diagnostic

        result = self._run(
            mock_exec, ExecutionError("merge failed", diagnostics=[diagnostic("E101", "dup")])
        )

        assert result.status == "failure"
        failed = result.thread_results[0]
        assert failed.status == "failure"
        assert failed.telemetry is not None
        assert [d.code for d in failed.telemetry.diagnostics] == ["E101"]
        assert failed.telemetry.span.name == "thread:A"
        assert result.telemetry is not None
        assert result.telemetry.threads["A"] is failed.telemetry
        assert all(s.name != "thread:A" for s in result.telemetry.child_spans)

    @patch("weevr.engine.runner.execute_thread")
    def test_uncoded_error_lands_as_e103(self, mock_exec):
        result = self._run(mock_exec, RuntimeError("boom"))

        node = result.thread_results[0].telemetry
        assert node is not None
        assert [d.code for d in node.diagnostics] == ["E103"]
        assert node.diagnostics[0].expected == ("RuntimeError",)

    @patch("weevr.engine.runner.execute_thread")
    def test_traceless_run_has_no_failed_node(self, mock_exec):
        result = self._run(mock_exec, RuntimeError("boom"), traced=False)

        assert result.thread_results[0].telemetry is None
        assert result.thread_results[0].error is not None


class TestLoomTelemetry:
    @patch("weevr.engine.runner.execute_weave")
    def test_weave_condition_probe_failure_lands_on_the_loom_node(self, mock_weave, monkeypatch):
        """A weave condition's E110 is on the loom node; the masked value decides the weave."""
        _unreadable_table(monkeypatch)
        mock_weave.return_value = WeaveResult(
            status="success",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=1,
        )
        loom = Loom.model_validate(
            {
                "name": "l",
                "config_version": "2.0",
                "weaves": [{"name": "w1", "condition": {"when": "table_empty('t')"}}],
            }
        )
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]})
        }
        result = execute_loom(_MOCK_SPARK, loom, weaves, {"w1": {"t1": _make_thread("t1")}})

        mock_weave.assert_called_once()
        assert result.telemetry is not None
        assert [d.code for d in result.telemetry.diagnostics] == ["E110"]

    @patch("weevr.engine.runner.execute_thread")
    def test_loom_telemetry_always_populated(self, mock_exec):
        """LoomResult always has telemetry (collector created internally)."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)

        loom = Loom.model_validate({"name": "l", "config_version": "2.0", "weaves": ["w1"]})
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]})
        }
        threads = {"w1": {"t1": _make_thread("t1")}}
        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.telemetry is not None
        assert result.telemetry.span is not None
        assert result.telemetry.span.name == "loom:l"

    @patch("weevr.engine.runner.execute_thread")
    def test_loom_node_contains_weave_nodes(self, mock_exec):
        """The loom node holds a node per weave."""
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)

        loom = Loom.model_validate({"name": "l", "config_version": "2.0", "weaves": ["w1", "w2"]})
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]}),
            "w2": Weave.model_validate({"config_version": "2.0", "name": "w2", "threads": ["t2"]}),
        }
        threads = {
            "w1": {"t1": _make_thread("t1")},
            "w2": {"t2": _make_thread("t2")},
        }
        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.telemetry is not None
        assert "w1" in result.telemetry.weaves
        assert "w2" in result.telemetry.weaves


class TestNodeOutcome:
    """Weave, loom and failed-thread nodes record their outcome."""

    @patch("weevr.engine.runner.execute_thread")
    def test_failed_thread_node_holds_status_and_error(self, mock_exec):
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        mock_exec.side_effect = _failing_thread(RuntimeError("boom"))
        threads = {"A": _make_thread("A")}
        plan = build_plan("w", threads, _entries("A"))
        result = execute_weave(
            _MOCK_SPARK, plan, threads, collector=SpanCollector(generate_trace_id())
        )
        node = result.thread_results[0].telemetry
        assert node is not None
        assert node.status == "failure"
        assert node.error == result.thread_results[0].error
        assert result.telemetry is not None
        assert result.telemetry.status == "failure"

    @patch("weevr.engine.runner.execute_thread")
    def test_weave_node_lists_skipped_threads_and_reasons(self, mock_exec):
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        mock_exec.side_effect = lambda spark, thread, **kw: _make_result(thread.name)
        threads = {"A": _make_thread("A"), "B": _make_thread("B")}
        plan = build_plan("w", threads, _entries("A", "B"))
        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            thread_conditions={"B": ConditionSpec(when="false")},
            collector=SpanCollector(generate_trace_id()),
        )
        node = result.telemetry
        assert node is not None
        assert node.status == "success"
        assert node.threads_skipped == ["B"]
        assert node.skip_reasons == {"B": "false"}

    @patch("weevr.engine.runner.execute_thread")
    def test_loom_node_lists_skipped_weaves(self, mock_exec):
        mock_exec.side_effect = lambda spark, thread, **kw: _make_result(thread.name)
        loom = Loom.model_validate(
            {
                "name": "l",
                "config_version": "2.0",
                "weaves": ["w1", {"name": "w2", "condition": {"when": "false"}}],
            }
        )
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]}),
            "w2": Weave.model_validate({"config_version": "2.0", "name": "w2", "threads": ["t2"]}),
        }
        threads = {"w1": {"t1": _make_thread("t1")}, "w2": {"t2": _make_thread("t2")}}
        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)
        node = result.telemetry
        assert node is not None
        assert node.status == "success"
        assert node.weaves_skipped == ["w2"]
        assert node.skip_reasons == {"w2": "false"}
        assert node.weaves["w1"].status == "success"


# ---------------------------------------------------------------------------
# CacheManager unit tests
# ---------------------------------------------------------------------------


class TestCacheManager:
    def test_cache_targets_tracked(self):
        """CacheManager tracks declared cache targets."""
        cm = CacheManager(cache_targets=["A"], dependents={"A": ["B", "C"]})
        assert cm.is_cache_target("A")
        assert not cm.is_cache_target("B")

    def test_cleanup_called_on_empty_cache(self):
        """cleanup() on empty cache does not raise."""
        cm = CacheManager(cache_targets=[], dependents={})
        cm.cleanup()  # must not raise

    def test_notify_complete_does_not_raise_without_cached_df(self):
        """notify_complete for a consumer of a non-cached thread does not raise."""
        cm = CacheManager(cache_targets=["A"], dependents={"A": ["B"]})
        # A was never persisted — notify_complete("B") should be a no-op
        cm.notify_complete("B")

    def test_persist_failure_does_not_raise(self):
        """persist() failure is silently logged, not raised."""
        mock_spark = MagicMock()
        mock_spark.read.format.return_value.load.side_effect = RuntimeError("disk full")
        cm = CacheManager(cache_targets=["A"], dependents={"A": ["B", "C"]})
        # Should not raise
        cm.persist("A", mock_spark, "/data/A")
        assert "A" not in cm._cached

    def test_cleanup_unpersists_remaining(self):
        """cleanup() unpersists any still-cached DataFrames."""
        mock_df = MagicMock()
        mock_spark = MagicMock()
        mock_spark.read.format.return_value.load.return_value = mock_df
        cm = CacheManager(cache_targets=["A"], dependents={"A": ["B", "C"]})
        cm.persist("A", mock_spark, "/data/A")
        assert "A" in cm._cached
        cm.cleanup()
        mock_df.unpersist.assert_called_once()
        assert "A" not in cm._cached


# ---------------------------------------------------------------------------
# Conditional Execution tests
# ---------------------------------------------------------------------------


def _unreadable_table(monkeypatch):
    """Make every condition builtin find a table it cannot read; returns the read log."""
    from weevr.engine import conditions as cond_mod

    reads: list[str] = []

    class _Frame:
        def limit(self, _n):
            return self

        def count(self):
            raise RuntimeError("unreadable")

    def read(_spark, path):
        reads.append(path)
        return _Frame()

    monkeypatch.setattr(cond_mod, "delta_table_exists", lambda spark, path: True)
    monkeypatch.setattr(cond_mod, "read_delta", read)
    return reads


class TestConditionalThreadExecution:
    """Test that threads with conditions are evaluated and skipped correctly."""

    @patch("weevr.engine.runner.execute_thread")
    def test_real_probe_failure_evaluates_masked_and_lands_on_weave_node(
        self, mock_exec, monkeypatch
    ):
        """An unreadable table masks to True/0 and the weave node holds the E110."""
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        _unreadable_table(monkeypatch)
        mock_exec.side_effect = lambda spark, thread, **kw: _make_result(thread.name)
        threads = {"A": _make_thread("A"), "B": _make_thread("B")}
        plan = build_plan("test_weave", threads, [ThreadEntry(name="A"), ThreadEntry(name="B")])
        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            thread_conditions={
                "A": ConditionSpec(when="table_empty('t')"),
                "B": ConditionSpec(when="row_count('t') > 0"),
            },
            collector=SpanCollector(generate_trace_id()),
        )
        assert "B" in result.threads_skipped
        assert "A" not in result.threads_skipped
        assert result.telemetry is not None
        assert [d.code for d in result.telemetry.diagnostics] == ["E110", "E110"]

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.evaluate_condition")
    def test_probe_failure_lands_on_the_weave_node(self, mock_eval, mock_exec):
        """E110s the condition evaluation records appear on the weave's node."""
        from weevr.diagnostics import diagnostic

        def evaluate(_condition, **kwargs):
            kwargs["diagnostics"].append(diagnostic("E110", "probe failed"))
            return True

        mock_eval.side_effect = evaluate
        mock_exec.return_value = _make_result("A")
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, [ThreadEntry(name="A")])
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        collector = SpanCollector(generate_trace_id())
        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            thread_conditions={"A": ConditionSpec(when="table_empty('t')")},
            collector=collector,
        )
        assert result.telemetry is not None
        assert [d.code for d in result.telemetry.diagnostics] == ["E110"]

    @patch("weevr.engine.runner.execute_thread")
    def test_condition_true_executes(self, mock_exec):
        """Thread with condition=True executes normally."""
        mock_exec.return_value = _make_result("A")
        threads = {"A": _make_thread("A")}
        entries = [ThreadEntry(name="A", condition=ConditionSpec(when="true"))]
        plan = build_plan("test_weave", threads, entries)
        conditions = {"A": ConditionSpec(when="true")}
        result = execute_weave(_MOCK_SPARK, plan, threads, thread_conditions=conditions)
        assert result.status == "success"
        assert len(result.thread_results) == 1
        mock_exec.assert_called_once()

    @patch("weevr.engine.runner.execute_thread")
    def test_condition_false_skips(self, mock_exec):
        """Thread with condition=False is skipped without execution."""
        threads = {"A": _make_thread("A")}
        entries = [ThreadEntry(name="A")]
        plan = build_plan("test_weave", threads, entries)
        conditions = {"A": ConditionSpec(when="false")}
        result = execute_weave(_MOCK_SPARK, plan, threads, thread_conditions=conditions)
        assert result.status == "success"  # all threads skipped → success
        assert "A" in result.threads_skipped
        mock_exec.assert_not_called()
        # Check the skipped result
        skipped = [r for r in result.thread_results if r.status == "skipped"]
        assert len(skipped) == 1
        assert skipped[0].thread_name == "A"
        assert skipped[0].skip_reason == "false"

    @patch("weevr.engine.runner.execute_thread")
    def test_mixed_conditions(self, mock_exec):
        """Some threads have conditions, others don't."""
        mock_exec.return_value = _make_result("B")
        threads = {
            "A": _make_thread("A"),
            "B": _make_thread("B"),
        }
        entries = [ThreadEntry(name="A"), ThreadEntry(name="B")]
        plan = build_plan("test_weave", threads, entries)
        conditions = {"A": ConditionSpec(when="false")}  # B has no condition
        result = execute_weave(_MOCK_SPARK, plan, threads, thread_conditions=conditions)
        assert result.status == "success"
        assert "A" in result.threads_skipped
        assert any(r.thread_name == "B" and r.status == "success" for r in result.thread_results)

    @patch("weevr.engine.runner.execute_thread")
    def test_param_condition(self, mock_exec):
        """Thread condition with param reference evaluates correctly."""
        mock_exec.return_value = _make_result("A")
        threads = {"A": _make_thread("A")}
        entries = [ThreadEntry(name="A")]
        plan = build_plan("test_weave", threads, entries)
        conditions = {"A": ConditionSpec(when="${param.env} == 'prod'")}
        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            thread_conditions=conditions,
            params={"env": "prod"},
        )
        assert result.status == "success"
        mock_exec.assert_called_once()

    @patch("weevr.engine.runner.execute_thread")
    def test_param_condition_false(self, mock_exec):
        """Thread condition with param that doesn't match is skipped."""
        threads = {"A": _make_thread("A")}
        entries = [ThreadEntry(name="A")]
        plan = build_plan("test_weave", threads, entries)
        conditions = {"A": ConditionSpec(when="${param.env} == 'prod'")}
        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            thread_conditions=conditions,
            params={"env": "dev"},
        )
        assert "A" in result.threads_skipped
        mock_exec.assert_not_called()


class TestConditionalWeaveExecution:
    """Test that weaves with conditions are evaluated in loom execution."""

    @patch("weevr.engine.runner.execute_weave")
    def test_weave_condition_false_skips(self, mock_weave_exec):
        """Weave with condition=False is skipped with a WeaveResult."""
        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": [
                    {"name": "dims", "condition": {"when": "false"}},
                ],
            }
        )
        weaves = {
            "dims": Weave.model_validate({"config_version": "2.0", "threads": ["t1"]}),
        }
        thread_map = {"dims": {"t1": _make_thread("t1")}}
        result = execute_loom(_MOCK_SPARK, loom, weaves, thread_map)
        # Weave was skipped — result recorded with status="skipped"
        assert len(result.weave_results) == 1
        assert result.weave_results[0].status == "skipped"
        assert result.weave_results[0].weave_name == "dims"
        assert result.weave_results[0].skip_reason == "false"
        assert result.weave_results[0].thread_results == []
        assert result.weave_results[0].duration_ms == 0
        # Skipped weaves still count as success for loom
        assert result.status == "success"
        mock_weave_exec.assert_not_called()

    @patch("weevr.engine.runner.execute_weave")
    @patch("weevr.engine.runner.evaluate_condition")
    def test_weave_condition_true_executes(self, mock_eval, mock_weave_exec):
        """Weave with condition=True executes normally."""
        mock_eval.return_value = True
        mock_weave_exec.return_value = WeaveResult(
            status="success",
            weave_name="dims",
            thread_results=[],
            threads_skipped=[],
            duration_ms=100,
        )
        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": [
                    {"name": "dims", "condition": {"when": "true"}},
                ],
            }
        )
        weaves = {
            "dims": Weave.model_validate({"config_version": "2.0", "threads": ["t1"]}),
        }
        thread_map = {"dims": {"t1": _make_thread("t1")}}
        result = execute_loom(_MOCK_SPARK, loom, weaves, thread_map)
        assert len(result.weave_results) == 1
        assert result.weave_results[0].status == "success"

    @patch("weevr.engine.runner.execute_weave")
    def test_weave_param_condition_skips(self, mock_weave_exec):
        """Weave with param condition that doesn't match is skipped."""
        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": [
                    {"name": "dims", "condition": {"when": "${param.schedule} == 'daily'"}},
                ],
            }
        )
        weaves = {
            "dims": Weave.model_validate({"config_version": "2.0", "threads": ["t1"]}),
        }
        thread_map = {"dims": {"t1": _make_thread("t1")}}
        result = execute_loom(_MOCK_SPARK, loom, weaves, thread_map, params={"schedule": "monthly"})
        assert result.weave_results[0].status == "skipped"
        assert result.weave_results[0].skip_reason == "${param.schedule} == 'daily'"
        mock_weave_exec.assert_not_called()

    @patch("weevr.engine.runner.execute_weave")
    @patch("weevr.engine.runner.evaluate_condition")
    def test_weave_param_condition_executes(self, mock_eval, mock_weave_exec):
        """Weave with param condition that matches executes normally."""
        mock_eval.return_value = True
        mock_weave_exec.return_value = WeaveResult(
            status="success",
            weave_name="dims",
            thread_results=[],
            threads_skipped=[],
            duration_ms=100,
        )
        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": [
                    {"name": "dims", "condition": {"when": "${param.schedule} == 'daily'"}},
                ],
            }
        )
        weaves = {
            "dims": Weave.model_validate({"config_version": "2.0", "threads": ["t1"]}),
        }
        thread_map = {"dims": {"t1": _make_thread("t1")}}
        result = execute_loom(_MOCK_SPARK, loom, weaves, thread_map, params={"schedule": "daily"})
        assert len(result.weave_results) == 1
        assert result.weave_results[0].status == "success"
        # Verify params were passed to evaluate_condition
        mock_eval.assert_called_once()
        call_kwargs = mock_eval.call_args
        assert call_kwargs.kwargs.get("params") == {"schedule": "daily"}

    @patch("weevr.engine.runner.execute_weave")
    def test_loom_params_passed_to_execute_weave(self, mock_weave_exec):
        """Loom params are forwarded to execute_weave for thread conditions."""
        mock_weave_exec.return_value = WeaveResult(
            status="success",
            weave_name="dims",
            thread_results=[],
            threads_skipped=[],
            duration_ms=100,
        )
        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": ["dims"],
            }
        )
        weaves = {
            "dims": Weave.model_validate({"config_version": "2.0", "threads": ["t1"]}),
        }
        thread_map = {"dims": {"t1": _make_thread("t1")}}
        execute_loom(_MOCK_SPARK, loom, weaves, thread_map, params={"env": "prod"})
        # Verify params passed through to execute_weave
        call_kwargs = mock_weave_exec.call_args
        assert call_kwargs.kwargs.get("params") == {"env": "prod"}


# ---------------------------------------------------------------------------
# Hook and lookup integration tests
# ---------------------------------------------------------------------------


class TestWeaveHooksIntegration:
    """Test hook lifecycle in execute_weave."""

    @patch("weevr.engine.runner.execute_thread")
    def test_pre_steps_execute_before_threads(self, mock_exec):
        """Pre-steps run before threads."""
        mock_exec.return_value = _make_result("A")

        from weevr.model.hooks import LogMessageStep

        pre = [LogMessageStep(type="log_message", message="starting")]
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))

        with patch("weevr.engine.runner.run_hook_steps", return_value=[]) as mock_hooks:
            result = execute_weave(_MOCK_SPARK, plan, threads, pre_steps=pre)

        assert result.status == "success"
        mock_hooks.assert_called_once()
        call_args = mock_hooks.call_args
        assert call_args[0][2] == "pre"  # phase arg

    @patch("weevr.engine.runner.execute_thread")
    def test_post_steps_execute_after_threads(self, mock_exec):
        """Post-steps run after threads complete."""
        mock_exec.return_value = _make_result("A")

        from weevr.model.hooks import LogMessageStep

        post = [LogMessageStep(type="log_message", message="done")]
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))

        with patch("weevr.engine.runner.run_hook_steps", return_value=[]) as mock_hooks:
            execute_weave(_MOCK_SPARK, plan, threads, post_steps=post)

        mock_hooks.assert_called_once()
        call_args = mock_hooks.call_args
        assert call_args[0][2] == "post"

    @patch("weevr.engine.runner.execute_thread")
    def test_pre_abort_skips_threads(self, mock_exec):
        """HookError from pre-steps prevents thread execution."""
        from weevr.errors.exceptions import HookError
        from weevr.model.hooks import QualityGateStep

        pre = [
            QualityGateStep(
                type="quality_gate",
                check="table_exists",
                source="db.missing",
            )
        ]
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))

        import contextlib

        with (
            patch(
                "weevr.engine.runner.run_hook_steps",
                side_effect=HookError("gate failed"),
            ),
            contextlib.suppress(HookError),
        ):
            execute_weave(_MOCK_SPARK, plan, threads, pre_steps=pre)

        mock_exec.assert_not_called()

    @patch("weevr.engine.runner.execute_thread")
    def test_no_hooks_backward_compat(self, mock_exec):
        """execute_weave without hooks works as before."""
        mock_exec.return_value = _make_result("A")
        threads = {"A": _make_thread("A")}
        result = _run_weave(threads)
        assert result.status == "success"


class TestWeaveLookupIntegration:
    """Test lookup lifecycle in execute_weave."""

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_lookups_materialized(self, mock_mat, mock_exec):
        """Lookups are materialized before thread execution."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        mock_df = MagicMock()
        mock_mat.return_value = (
            {"ref": mock_df},
            [LookupResult(name="ref", materialized=True, row_count=10)],
        )
        mock_exec.return_value = _make_result("A")

        lookups = {
            "ref": Lookup(
                source=Source(type="delta", alias="db.ref"),
                materialize=True,
            )
        }
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))

        result = execute_weave(_MOCK_SPARK, plan, threads, lookups=lookups)

        assert result.status == "success"
        mock_mat.assert_called_once()

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.cleanup_lookups")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_lookups_cleaned_up(self, mock_mat, mock_cleanup, mock_exec):
        """Lookups are cleaned up after execution."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        mock_df = MagicMock()
        mock_mat.return_value = (
            {"ref": mock_df},
            [LookupResult(name="ref", materialized=True, row_count=5)],
        )
        mock_exec.return_value = _make_result("A")

        lookups = {
            "ref": Lookup(
                source=Source(type="delta", alias="db.ref"),
                materialize=True,
            )
        }
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))

        execute_weave(_MOCK_SPARK, plan, threads, lookups=lookups)

        mock_cleanup.assert_called_once_with({"ref": mock_df})


class TestDeferredLookupMaterialization:
    """Test schedule-aware lookup materialization in execute_weave."""

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_deferred_lookup_materialized_at_scheduled_group(self, mock_mat, mock_exec):
        """Internal lookup is materialized after its producer group, not upfront."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        # Track call ordering to verify materialization happens after producer
        call_order: list[str] = []

        mock_df = MagicMock()
        mock_mat.side_effect = lambda spark, lk_dict, **kwargs: (
            call_order.append(f"materialize:{','.join(lk_dict.keys())}"),
            (
                {n: mock_df for n in lk_dict},
                [LookupResult(name=n, materialized=True, row_count=10) for n in lk_dict],
            ),
        )[1]

        def exec_side_effect(spark, thread, **kwargs):
            call_order.append(f"execute:{thread.name}")
            return _make_result(thread.name)

        mock_exec.side_effect = exec_side_effect

        # A produces silver.dim_customer; lookup reads it; B consumes lookup
        lookups = {
            "cust": Lookup(
                source=Source(type="delta", alias="silver.dim_customer"),
                materialize=True,
            )
        }
        threads = {
            "A": _make_thread("A", target_alias="silver.dim_customer"),
            "B": Thread.model_validate(
                {
                    "name": "B",
                    "config_version": "2.0",
                    "sources": {"lk_cust": {"lookup": "cust"}},
                    "target": {"alias": "test"},
                }
            ),
        }
        plan = build_plan("test_weave", threads, _entries("A", "B"), lookups=lookups)
        assert plan.lookup_schedule is not None
        assert 1 in plan.lookup_schedule
        assert "cust" in plan.lookup_schedule[1]

        result = execute_weave(_MOCK_SPARK, plan, threads, lookups=lookups)
        assert result.status == "success"
        # materialize_lookups should be called once (deferred to after group 0)
        assert mock_mat.call_count == 1
        # The call should be for the "cust" lookup only
        call_lookups = mock_mat.call_args[0][1]
        assert "cust" in call_lookups
        # Producer must execute BEFORE the lookup is materialized
        assert call_order.index("execute:A") < call_order.index("materialize:cust")

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_no_schedule_falls_back_to_upfront(self, mock_mat, mock_exec):
        """Without lookup_schedule, all lookups are materialized upfront."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        mock_df = MagicMock()
        mock_mat.return_value = (
            {"ref": mock_df},
            [LookupResult(name="ref", materialized=True, row_count=5)],
        )
        mock_exec.return_value = _make_result("A")

        lookups = {
            "ref": Lookup(
                source=Source(type="delta", alias="ext.table"),
                materialize=True,
            )
        }
        threads = {"A": _make_thread("A")}
        # Build plan without lookups → no schedule
        plan = build_plan("test_weave", threads, _entries("A"))
        assert plan.lookup_schedule is None

        result = execute_weave(_MOCK_SPARK, plan, threads, lookups=lookups)
        assert result.status == "success"
        # Upfront materialization should be called once with all lookups
        mock_mat.assert_called_once()

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_external_lookup_materialized_at_group_0(self, mock_mat, mock_exec):
        """External lookup (no producer) is materialized before first group."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        mock_df = MagicMock()
        mock_mat.return_value = (
            {"ext": mock_df},
            [LookupResult(name="ext", materialized=True, row_count=3)],
        )
        mock_exec.return_value = _make_result("A")

        lookups = {
            "ext": Lookup(
                source=Source(type="delta", alias="external.codes"),
                materialize=True,
            )
        }
        threads = {
            "A": Thread.model_validate(
                {
                    "name": "A",
                    "config_version": "2.0",
                    "sources": {"lk_ext": {"lookup": "ext"}},
                    "target": {"alias": "test"},
                }
            )
        }
        plan = build_plan("test_weave", threads, _entries("A"), lookups=lookups)
        assert plan.lookup_schedule is not None
        assert 0 in plan.lookup_schedule

        result = execute_weave(_MOCK_SPARK, plan, threads, lookups=lookups)
        assert result.status == "success"
        mock_mat.assert_called_once()

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.cleanup_lookups")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_cleanup_handles_deferred_lookups(self, mock_mat, mock_cleanup, mock_exec):
        """Cleanup receives all cached lookups regardless of materialization timing."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        mock_df = MagicMock()
        mock_mat.return_value = (
            {"cust": mock_df},
            [LookupResult(name="cust", materialized=True, row_count=5)],
        )
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)

        lookups = {
            "cust": Lookup(
                source=Source(type="delta", alias="silver.dim"),
                materialize=True,
            )
        }
        threads = {
            "A": _make_thread("A", target_alias="silver.dim"),
            "B": Thread.model_validate(
                {
                    "name": "B",
                    "config_version": "2.0",
                    "sources": {"lk_cust": {"lookup": "cust"}},
                    "target": {"alias": "test"},
                }
            ),
        }
        plan = build_plan("test_weave", threads, _entries("A", "B"), lookups=lookups)
        execute_weave(_MOCK_SPARK, plan, threads, lookups=lookups)

        mock_cleanup.assert_called_once()
        cleaned = mock_cleanup.call_args[0][0]
        assert "cust" in cleaned

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_mixed_lookups_materialized_at_different_groups(self, mock_mat, mock_exec):
        """External lookup at group 0, internal lookup deferred to after producer."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        call_log: list[dict] = []

        def mat_side_effect(spark, lk_dict, **kwargs):
            names = list(lk_dict.keys())
            call_log.append({"lookups": names})
            result_dfs = {n: MagicMock() for n in names}
            results = [LookupResult(name=n, materialized=True, row_count=1) for n in names]
            return result_dfs, results

        mock_mat.side_effect = mat_side_effect
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)

        lookups = {
            "ext_codes": Lookup(
                source=Source(type="delta", alias="external.codes"),
                materialize=True,
            ),
            "cust": Lookup(
                source=Source(type="delta", alias="silver.dim"),
                materialize=True,
            ),
        }
        threads = {
            "A": _make_thread("A", target_alias="silver.dim"),
            "B": Thread.model_validate(
                {
                    "name": "B",
                    "config_version": "2.0",
                    "sources": {"lk_cust": {"lookup": "cust"}, "lk_ext": {"lookup": "ext_codes"}},
                    "target": {"alias": "test"},
                }
            ),
        }
        plan = build_plan("test_weave", threads, _entries("A", "B"), lookups=lookups)
        result = execute_weave(_MOCK_SPARK, plan, threads, lookups=lookups)

        assert result.status == "success"
        # Two separate calls: ext_codes at group 0, cust after group 0
        assert len(call_log) == 2
        assert "ext_codes" in call_log[0]["lookups"]
        assert "cust" in call_log[1]["lookups"]


class TestLoomSeededLookupOwnership:
    """Weave cleanup must not evict lookups seeded from the loom scope.

    Loom-level materialized lookups are shared across all weaves via
    pre_cached_lookups; only the loom's own cleanup may unpersist them.
    A weave unpersists only what it materialized itself.
    """

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.cleanup_lookups")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_weave_cleanup_excludes_loom_seeded_lookups(self, mock_mat, mock_cleanup, mock_exec):
        """Loom-seeded entries are excluded from the weave's cleanup call."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        loom_df = MagicMock()
        weave_df = MagicMock()
        mock_mat.return_value = (
            {"weave_ref": weave_df},
            [LookupResult(name="weave_ref", materialized=True, row_count=5)],
        )
        mock_exec.return_value = _make_result("A")

        lookups = {
            "weave_ref": Lookup(
                source=Source(type="delta", alias="gold.other"),
                materialize=True,
            )
        }
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"), lookups=lookups)

        execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            lookups=lookups,
            pre_cached_lookups={"loom_ref": loom_df},
        )

        mock_cleanup.assert_called_once()
        cleaned = mock_cleanup.call_args[0][0]
        assert cleaned == {"weave_ref": weave_df}
        loom_df.unpersist.assert_not_called()

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.cleanup_lookups")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_weave_cleanup_includes_shadowing_weave_lookup(self, mock_mat, mock_cleanup, mock_exec):
        """A weave lookup that shadows a loom lookup by name is still cleaned up.

        The weave's own DataFrame replaces the seeded entry in the cache dict;
        exclusion is by object identity, not by name, so the weave-materialized
        DataFrame must not leak.
        """
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        loom_df = MagicMock()
        weave_df = MagicMock()
        mock_mat.return_value = (
            {"ref": weave_df},
            [LookupResult(name="ref", materialized=True, row_count=5)],
        )
        mock_exec.return_value = _make_result("A")

        lookups = {
            "ref": Lookup(
                source=Source(type="delta", alias="gold.other"),
                materialize=True,
            )
        }
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"), lookups=lookups)

        execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            lookups=lookups,
            pre_cached_lookups={"ref": loom_df},
        )

        mock_cleanup.assert_called_once()
        cleaned = mock_cleanup.call_args[0][0]
        assert cleaned == {"ref": weave_df}

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.cleanup_lookups")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_upfront_materialization_preserves_seeded_lookups(
        self, mock_mat, mock_cleanup, mock_exec
    ):
        """The no-schedule fallback merges into the seeded cache, not over it.

        When the plan carries no lookup_schedule, upfront materialization must
        keep loom-seeded entries available to threads and still exclude them
        from the weave's cleanup.
        """
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        loom_df = MagicMock()
        weave_df = MagicMock()
        mock_mat.return_value = (
            {"weave_ref": weave_df},
            [LookupResult(name="weave_ref", materialized=True, row_count=5)],
        )
        mock_exec.return_value = _make_result("A")

        lookups = {
            "weave_ref": Lookup(
                source=Source(type="delta", alias="gold.other"),
                materialize=True,
            )
        }
        threads = {"A": _make_thread("A")}
        # Plan built without lookups — no lookup_schedule, upfront fallback path
        plan = build_plan("test_weave", threads, _entries("A"))
        assert plan.lookup_schedule is None

        execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            lookups=lookups,
            pre_cached_lookups={"loom_ref": loom_df},
        )

        # Threads see both the seeded and the weave-materialized lookups
        thread_cached = mock_exec.call_args.kwargs.get("cached_lookups")
        assert thread_cached is not None
        assert thread_cached.get("loom_ref") is loom_df
        assert thread_cached.get("weave_ref") is weave_df

        # Cleanup releases only the weave-materialized entry
        mock_cleanup.assert_called_once()
        cleaned = mock_cleanup.call_args[0][0]
        assert cleaned == {"weave_ref": weave_df}

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.cleanup_lookups")
    def test_seeded_lookups_survive_weave_exception(self, mock_cleanup, mock_exec):
        """Seeded entries stay excluded from cleanup when the weave raises.

        The exclusion filter lives in the finally block, so it must hold on
        the exception path (e.g. a pre-hook failure), not just on success.
        """
        from weevr.errors.exceptions import HookError
        from weevr.model.hooks import QualityGateStep

        loom_df = MagicMock()
        pre = [
            QualityGateStep(
                type="quality_gate",
                check="table_exists",
                source="db.missing",
            )
        ]
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))

        import contextlib

        with (
            patch(
                "weevr.engine.runner.run_hook_steps",
                side_effect=HookError("gate failed"),
            ),
            contextlib.suppress(HookError),
        ):
            execute_weave(
                _MOCK_SPARK,
                plan,
                threads,
                pre_steps=pre,
                pre_cached_lookups={"loom_ref": loom_df},
            )

        mock_exec.assert_not_called()
        mock_cleanup.assert_called_once_with({})
        loom_df.unpersist.assert_not_called()


class TestWeaveVariableIntegration:
    """Test variable context in execute_weave."""

    @patch("weevr.engine.runner.execute_thread")
    def test_variables_initialized(self, mock_exec):
        """VariableContext is initialized from variable specs."""
        mock_exec.return_value = _make_result("A")

        from weevr.model.variable import VariableSpec

        variables = {"batch": VariableSpec(type="string", default="B001")}
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))

        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        collector = SpanCollector(generate_trace_id())

        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            collector=collector,
            variables=variables,
        )

        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.variables == {"batch": "B001"}


# ---------------------------------------------------------------------------
# column_sets cascade tests (loom → weave inheritance)
# ---------------------------------------------------------------------------


class TestColumnSetsCascade:
    """Test that column_sets defined at loom level cascade to weaves."""

    @patch("weevr.engine.runner.execute_weave")
    def test_loom_column_sets_forwarded_when_weave_has_none(self, mock_exec):
        """Weave with no column_sets receives loom-level definitions."""
        from weevr.model.column_set import ColumnSet, ColumnSetSource

        mock_exec.return_value = WeaveResult(
            status="success",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

        loom_cs = ColumnSet(
            source=ColumnSetSource(type="delta", alias="gold.sap_map"),
        )
        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": ["w1"],
                "column_sets": {"sap": loom_cs.model_dump()},
            }
        )
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]})
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        call_kwargs = mock_exec.call_args.kwargs
        merged = call_kwargs.get("column_set_defs")
        assert merged is not None
        assert "sap" in merged
        assert merged["sap"] == loom_cs

    @patch("weevr.engine.runner.execute_weave")
    def test_weave_column_sets_override_loom(self, mock_exec):
        """Weave-level column_sets win over loom-level for the same key."""
        from weevr.model.column_set import ColumnSet, ColumnSetSource

        mock_exec.return_value = WeaveResult(
            status="success",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

        loom_cs = ColumnSet(
            source=ColumnSetSource(type="delta", alias="gold.loom_map"),
        )
        weave_cs = ColumnSet(
            source=ColumnSetSource(type="delta", alias="gold.weave_map"),
        )

        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": ["w1"],
                "column_sets": {"sap": loom_cs.model_dump()},
            }
        )
        weaves = {
            "w1": Weave.model_validate(
                {
                    "config_version": "2.0",
                    "name": "w1",
                    "threads": ["t1"],
                    "column_sets": {"sap": weave_cs.model_dump()},
                }
            )
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        call_kwargs = mock_exec.call_args.kwargs
        merged = call_kwargs.get("column_set_defs")
        assert merged is not None
        assert "sap" in merged
        # Weave definition wins
        assert merged["sap"] == weave_cs

    @patch("weevr.engine.runner.execute_weave")
    def test_loom_and_weave_column_sets_merged(self, mock_exec):
        """Loom and weave column_sets with different keys are merged together."""
        from weevr.model.column_set import ColumnSet, ColumnSetSource

        mock_exec.return_value = WeaveResult(
            status="success",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

        loom_cs = ColumnSet(
            source=ColumnSetSource(type="delta", alias="gold.sap_map"),
        )
        weave_cs = ColumnSet(
            source=ColumnSetSource(type="delta", alias="gold.erp_map"),
        )

        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": ["w1"],
                "column_sets": {"sap": loom_cs.model_dump()},
            }
        )
        weaves = {
            "w1": Weave.model_validate(
                {
                    "config_version": "2.0",
                    "name": "w1",
                    "threads": ["t1"],
                    "column_sets": {"erp": weave_cs.model_dump()},
                }
            )
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        call_kwargs = mock_exec.call_args.kwargs
        merged = call_kwargs.get("column_set_defs")
        assert merged is not None
        assert "sap" in merged
        assert "erp" in merged
        assert merged["sap"] == loom_cs
        assert merged["erp"] == weave_cs

    @patch("weevr.engine.runner.execute_weave")
    def test_no_column_sets_passes_none(self, mock_exec):
        """When neither loom nor weave define column_sets, None is forwarded."""

        mock_exec.return_value = WeaveResult(
            status="success",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

        loom = Loom.model_validate({"config_version": "2.0", "weaves": ["w1"]})
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]})
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        call_kwargs = mock_exec.call_args.kwargs
        assert call_kwargs.get("column_set_defs") is None


# ---------------------------------------------------------------------------
# Connection cascade tests (loom → weave inheritance)
# ---------------------------------------------------------------------------


class TestConnectionsCascade:
    """Test that connections defined at loom level cascade to weaves and
    reach the column set materialization site."""

    @patch("weevr.engine.runner.execute_weave")
    def test_loom_connections_forwarded_to_weave(self, mock_exec):
        """Loom-level connections are forwarded into execute_weave's
        connections kwarg when the weave declares none of its own."""
        from weevr.model.connection import OneLakeConnection

        mock_exec.return_value = WeaveResult(
            status="success",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": ["w1"],
                "connections": {
                    "ref": {"type": "onelake", "workspace": "ws-1", "lakehouse": "lh-1"},
                },
            }
        )
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]})
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        call_kwargs = mock_exec.call_args.kwargs
        forwarded = call_kwargs["registry"].connections
        assert forwarded is not None
        assert "ref" in forwarded
        assert isinstance(forwarded["ref"], OneLakeConnection)
        assert forwarded["ref"].lakehouse == "lh-1"

    @patch("weevr.engine.runner.execute_weave")
    def test_loom_and_weave_connections_merged(self, mock_exec):
        """Distinct loom- and weave-level connections are merged additively
        before being forwarded to execute_weave."""
        mock_exec.return_value = WeaveResult(
            status="success",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": ["w1"],
                "connections": {
                    "ref": {"type": "onelake", "workspace": "ws", "lakehouse": "ref-lh"},
                },
            }
        )
        weaves = {
            "w1": Weave.model_validate(
                {
                    "config_version": "2.0",
                    "name": "w1",
                    "threads": ["t1"],
                    "connections": {
                        "bronze": {"type": "onelake", "workspace": "ws", "lakehouse": "bronze-lh"},
                    },
                }
            )
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        forwarded = mock_exec.call_args.kwargs["registry"].connections
        assert forwarded is not None
        assert {"ref", "bronze"} <= set(forwarded.keys())
        assert forwarded["ref"].lakehouse == "ref-lh"
        assert forwarded["bronze"].lakehouse == "bronze-lh"

    @patch("weevr.engine.runner.execute_weave")
    def test_weave_connection_overrides_loom_on_collision(self, mock_exec):
        """When loom and weave declare a connection with the same name, the
        weave-level definition wins in the merged dict passed to
        execute_weave."""
        mock_exec.return_value = WeaveResult(
            status="success",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": ["w1"],
                "connections": {
                    "ref": {"type": "onelake", "workspace": "ws", "lakehouse": "loom-lh"},
                },
            }
        )
        weaves = {
            "w1": Weave.model_validate(
                {
                    "config_version": "2.0",
                    "name": "w1",
                    "threads": ["t1"],
                    "connections": {
                        "ref": {"type": "onelake", "workspace": "ws", "lakehouse": "weave-lh"},
                    },
                }
            )
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        forwarded = mock_exec.call_args.kwargs["registry"].connections
        assert forwarded is not None
        assert forwarded["ref"].lakehouse == "weave-lh"

    @patch("weevr.engine.runner.execute_weave")
    def test_no_connections_forwarded_as_none(self, mock_exec):
        """When neither level declares connections, execute_weave receives
        None (not an empty dict) — matches the `merged or None` guard."""
        mock_exec.return_value = WeaveResult(
            status="success",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

        loom = Loom.model_validate({"config_version": "2.0", "weaves": ["w1"]})
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]})
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert not mock_exec.call_args.kwargs["registry"].connections


class TestExecuteWeaveConnectionsForwarding:
    """Test that execute_weave forwards its connections kwarg to
    materialize_column_sets for connection-backed column sets."""

    @patch("weevr.engine.runner.materialize_column_sets")
    @patch("weevr.engine.runner.execute_thread")
    def test_execute_weave_forwards_connections_to_materialize(
        self, mock_exec_thread, mock_materialize
    ):
        """execute_weave plumbs the connections kwarg through to
        materialize_column_sets when column_set_defs are present."""
        from weevr.model.column_set import ColumnSet, ColumnSetSource
        from weevr.model.connection import OneLakeConnection

        mock_materialize.return_value = ({}, [])
        mock_exec_thread.return_value = _make_result("t1", "success")

        thread = _make_thread("t1")
        threads = {"t1": thread}
        plan = build_plan(weave_name="w1", threads=threads, thread_entries=[ThreadEntry(name="t1")])

        cs_defs = {
            "sap": ColumnSet(
                source=ColumnSetSource(type="delta", connection="ref", table="rename_map")
            ),
        }
        connections = {
            "ref": OneLakeConnection(type="onelake", workspace="ws", lakehouse="lh"),
        }

        execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            column_set_defs=cs_defs,
            registry=ConnectionRegistry(connections),
        )

        mock_materialize.assert_called_once()
        call_kwargs = mock_materialize.call_args.kwargs
        assert call_kwargs["registry"].connections == connections


# ---------------------------------------------------------------------------
# Lifecycle order tests
# ---------------------------------------------------------------------------


class TestWeaveLifecycleOrder:
    """Verify that execute_weave runs lifecycle phases in the correct order.

    Lifecycle phases in order: variables → pre_steps → lookups → column_sets →
    threads → post_steps → cleanup.
    """

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.materialize_column_sets")
    @patch("weevr.engine.runner.materialize_lookups")
    @patch("weevr.engine.runner.run_hook_steps")
    def test_pre_steps_run_before_lookups_and_column_sets(
        self, mock_hooks, mock_mat_lookups, mock_mat_cs, mock_exec
    ):
        """Pre-steps must execute before lookups and column sets are materialized."""
        from weevr.model.column_set import ColumnSet, ColumnSetSource
        from weevr.model.hooks import LogMessageStep
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        call_order: list[str] = []

        mock_hooks.side_effect = lambda spark, steps, phase, *a, **kw: (
            call_order.append(f"hooks:{phase}"),
            [],
        )[1]

        mock_df = MagicMock()
        mock_mat_lookups.side_effect = lambda spark, lk_dict, **kw: (
            call_order.append("materialize_lookups"),
            (
                {n: mock_df for n in lk_dict},
                [LookupResult(name=n, materialized=True, row_count=1) for n in lk_dict],
            ),
        )[1]

        mock_mat_cs.side_effect = lambda spark, cs_defs, params, **kw: (
            call_order.append("materialize_column_sets"),
            ({}, []),
        )[1]

        mock_exec.side_effect = lambda spark, thread, **kw: (
            call_order.append(f"execute:{thread.name}"),
            _make_result(thread.name),
        )[1]

        pre = [LogMessageStep(type="log_message", message="pre")]
        post = [LogMessageStep(type="log_message", message="post")]
        lookups = {"ref": Lookup(source=Source(type="delta", alias="db.ref"), materialize=True)}
        col_set = ColumnSet(source=ColumnSetSource(type="delta", alias="gold.map"))
        column_set_defs = {"cs": col_set}

        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))

        result = execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            pre_steps=pre,
            post_steps=post,
            lookups=lookups,
            column_set_defs=column_set_defs,
        )

        assert result.status == "success"

        # pre_steps must come before lookups and column_sets
        pre_idx = call_order.index("hooks:pre")
        lookups_idx = call_order.index("materialize_lookups")
        cs_idx = call_order.index("materialize_column_sets")
        exec_idx = call_order.index("execute:A")
        post_idx = call_order.index("hooks:post")

        assert pre_idx < lookups_idx, (
            f"pre_steps ({pre_idx}) must run before lookups ({lookups_idx})"
        )
        assert pre_idx < cs_idx, f"pre_steps ({pre_idx}) must run before column_sets ({cs_idx})"
        assert lookups_idx < exec_idx, (
            f"lookups ({lookups_idx}) must be materialized before thread execution ({exec_idx})"
        )
        assert cs_idx < exec_idx, (
            f"column_sets ({cs_idx}) must be materialized before thread execution ({exec_idx})"
        )
        assert exec_idx < post_idx, f"threads ({exec_idx}) must run before post_steps ({post_idx})"

    @patch("weevr.engine.runner.execute_thread")
    def test_params_forwarded_to_execute_thread(self, mock_exec):
        """Weave-level params are forwarded as resolved_params to execute_thread."""
        mock_exec.side_effect = lambda spark, thread, **kw: _make_result(thread.name)

        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))
        runtime_params = {"env": "prod", "pk_columns": ["id", "ts"]}

        execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            params=runtime_params,
        )

        call_kwargs = mock_exec.call_args[1]
        assert call_kwargs["resolved_params"] == runtime_params


# ---------------------------------------------------------------------------
# Loom resource lifecycle tests
# ---------------------------------------------------------------------------


class TestLoomResourceLifecycle:
    """Test loom-level resource lifecycle: variables, pre/post_steps, lookups.

    These tests mock execute_weave (and supporting functions) at the runner
    module level, verifying that execute_loom orchestrates the lifecycle in
    the correct order and passes merged resources to each weave.
    """

    def _make_loom(self, **overrides):
        """Build a minimal Loom with optional resource overrides."""
        data = {"config_version": "2.0", "weaves": ["w1"], **overrides}
        return Loom.model_validate(data)

    def _make_weave(self, name="w1", **overrides):
        data = {"config_version": "2.0", "name": name, "threads": ["t1"], **overrides}
        return Weave.model_validate(data)

    def _weave_result(self, name="w1"):
        return WeaveResult(
            status="success",
            weave_name=name,
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

    @patch("weevr.engine.runner.execute_weave")
    @patch("weevr.engine.runner.run_hook_steps", return_value=[])
    def test_loom_pre_steps_run_before_weaves(self, mock_hooks, mock_weave_exec):
        """Loom pre_steps execute before any weave runs."""
        from weevr.model.hooks import LogMessageStep

        mock_weave_exec.return_value = self._weave_result()

        call_order: list[str] = []
        mock_hooks.side_effect = lambda spark, steps, phase, *a, **kw: (
            call_order.append(f"hooks:{phase}"),
            [],
        )[1]
        mock_weave_exec.side_effect = lambda *a, **kw: (
            call_order.append("execute_weave"),
            self._weave_result(),
        )[1]

        pre = [LogMessageStep(type="log_message", message="loom start")]
        loom = self._make_loom(pre_steps=[s.model_dump() for s in pre])
        weaves = {"w1": self._make_weave()}
        threads = {"w1": {"t1": _make_thread("t1")}}

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.status == "success"
        assert "hooks:pre" in call_order
        assert "execute_weave" in call_order
        pre_idx = call_order.index("hooks:pre")
        weave_idx = call_order.index("execute_weave")
        assert pre_idx < weave_idx, "pre_steps must run before weave execution"

    @patch("weevr.engine.runner.execute_weave")
    @patch("weevr.engine.runner.run_hook_steps", return_value=[])
    def test_loom_post_steps_run_after_weaves(self, mock_hooks, mock_weave_exec):
        """Loom post_steps execute after all weaves complete."""
        from weevr.model.hooks import LogMessageStep

        call_order: list[str] = []
        mock_hooks.side_effect = lambda spark, steps, phase, *a, **kw: (
            call_order.append(f"hooks:{phase}"),
            [],
        )[1]
        mock_weave_exec.side_effect = lambda *a, **kw: (
            call_order.append("execute_weave"),
            self._weave_result(),
        )[1]

        post = [LogMessageStep(type="log_message", message="loom done")]
        loom = self._make_loom(post_steps=[s.model_dump() for s in post])
        weaves = {"w1": self._make_weave()}
        threads = {"w1": {"t1": _make_thread("t1")}}

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.status == "success"
        weave_idx = call_order.index("execute_weave")
        post_idx = call_order.index("hooks:post")
        assert weave_idx < post_idx, "post_steps must run after weave execution"

    @patch("weevr.engine.runner.execute_weave")
    @patch("weevr.engine.runner.cleanup_lookups")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_loom_lookups_materialize_and_cleanup(self, mock_mat, mock_cleanup, mock_weave_exec):
        """Loom lookups are materialized before weaves and cleaned up after."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        mock_df = MagicMock()
        mock_mat.return_value = (
            {"ref": mock_df},
            [LookupResult(name="ref", materialized=True, row_count=10)],
        )
        mock_weave_exec.return_value = self._weave_result()

        loom_lookup = Lookup(
            source=Source(type="delta", alias="gold.ref"),
            materialize=True,
        )
        loom = self._make_loom(lookups={"ref": loom_lookup.model_dump()})
        weaves = {"w1": self._make_weave()}
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        # Loom lookups materialized
        mock_mat.assert_called_once()
        mat_lookups = mock_mat.call_args[0][1]
        assert "ref" in mat_lookups

        # Cleanup called with the cached DFs
        mock_cleanup.assert_called_once()
        cleaned = mock_cleanup.call_args[0][0]
        assert "ref" in cleaned

    @patch("weevr.engine.runner.execute_weave")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_loom_lookups_passed_as_pre_cached(self, mock_mat, mock_weave_exec):
        """Loom cached lookup DFs are passed to execute_weave as pre_cached_lookups."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        mock_df = MagicMock()
        mock_mat.return_value = (
            {"ref": mock_df},
            [LookupResult(name="ref", materialized=True, row_count=5)],
        )
        mock_weave_exec.return_value = self._weave_result()

        loom_lookup = Lookup(
            source=Source(type="delta", alias="gold.ref"),
            materialize=True,
        )
        loom = self._make_loom(lookups={"ref": loom_lookup.model_dump()})
        weaves = {"w1": self._make_weave()}
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        call_kwargs = mock_weave_exec.call_args.kwargs
        pre_cached = call_kwargs.get("pre_cached_lookups")
        assert pre_cached is not None
        assert "ref" in pre_cached
        assert pre_cached["ref"] is mock_df
        # Definitions travel separately: visible to threads, not re-materialized
        assert set(call_kwargs["effective_lookups"]) == {"ref"}
        assert call_kwargs["lookups"] is None

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.cleanup_lookups")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_loom_lookups_survive_weave_completion(self, mock_mat, mock_cleanup, mock_exec):
        """A loom lookup outlives each weave; only loom cleanup releases it.

        Regression for the multi-weave case: weave 1's cleanup used to
        unpersist the shared loom cache, forcing weaves 2..N to recompute.
        """
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        loom_df = MagicMock()
        mock_mat.return_value = (
            {"ref": loom_df},
            [LookupResult(name="ref", materialized=True, row_count=10)],
        )
        mock_exec.side_effect = lambda spark, thread, **kwargs: _make_result(thread.name)

        loom_lookup = Lookup(
            source=Source(type="delta", alias="gold.ref"),
            materialize=True,
        )
        loom = self._make_loom(weaves=["w1", "w2"], lookups={"ref": loom_lookup.model_dump()})
        weaves = {"w1": self._make_weave("w1"), "w2": self._make_weave("w2")}
        threads = {
            "w1": {"t1": _make_thread("t1")},
            "w2": {"t1": _make_thread("t1")},
        }

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.status == "success"
        # Both weaves ran with real execute_weave, so cleanup fires per weave
        # plus once at loom end. The loom lookup appears only in the final call.
        assert mock_cleanup.call_count == 3
        weave_cleanups = [c.args[0] for c in mock_cleanup.call_args_list[:2]]
        assert all("ref" not in cleaned for cleaned in weave_cleanups)
        loom_cleanup = mock_cleanup.call_args_list[2].args[0]
        assert loom_cleanup == {"ref": loom_df}

    @patch("weevr.engine.runner.execute_weave")
    def test_loom_variables_cascade_into_weave(self, mock_weave_exec):
        """Loom variables merge with weave variables; weave wins on conflict."""
        mock_weave_exec.return_value = self._weave_result()

        loom = self._make_loom(
            variables={
                "batch": {"type": "string", "default": "L001"},
                "env": {"type": "string", "default": "prod"},
            }
        )
        weaves = {
            "w1": self._make_weave(
                variables={
                    "batch": {"type": "string", "default": "W001"},
                }
            ),
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        call_kwargs = mock_weave_exec.call_args.kwargs
        merged_vars = call_kwargs.get("variables")
        assert merged_vars is not None
        # Weave wins on "batch"
        assert merged_vars["batch"].default == "W001"
        # Loom "env" is inherited
        assert "env" in merged_vars
        assert merged_vars["env"].default == "prod"

    @patch("weevr.engine.runner.execute_weave")
    @patch("weevr.engine.runner.cleanup_lookups")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_loom_cleanup_runs_on_failure(self, mock_mat, mock_cleanup, mock_weave_exec):
        """Loom lookup cleanup runs even when a weave fails."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        mock_df = MagicMock()
        mock_mat.return_value = (
            {"ref": mock_df},
            [LookupResult(name="ref", materialized=True, row_count=5)],
        )
        mock_weave_exec.return_value = WeaveResult(
            status="failure",
            weave_name="w1",
            thread_results=[],
            threads_skipped=[],
            duration_ms=0,
        )

        loom_lookup = Lookup(
            source=Source(type="delta", alias="gold.ref"),
            materialize=True,
        )
        loom = self._make_loom(lookups={"ref": loom_lookup.model_dump()})
        weaves = {"w1": self._make_weave()}
        threads = {"w1": {"t1": _make_thread("t1")}}

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.status == "failure"
        # Cleanup must still be called
        mock_cleanup.assert_called_once()
        cleaned = mock_cleanup.call_args[0][0]
        assert "ref" in cleaned

    @patch("weevr.engine.runner.execute_weave")
    def test_loom_column_sets_use_merge_helper(self, mock_weave_exec):
        """Column sets reach the weave as its effective registry: its own over the loom's."""
        from weevr.model.column_set import ColumnSet, ColumnSetSource

        mock_weave_exec.return_value = self._weave_result()

        loom_cs = ColumnSet(
            source=ColumnSetSource(type="delta", alias="gold.loom_map"),
        )
        weave_cs = ColumnSet(
            source=ColumnSetSource(type="delta", alias="gold.weave_map"),
        )

        loom = self._make_loom(column_sets={"shared": loom_cs.model_dump()})
        weaves = {
            "w1": self._make_weave(
                column_sets={"shared": weave_cs.model_dump(), "extra": weave_cs.model_dump()}
            ),
        }
        threads = {"w1": {"t1": _make_thread("t1")}}

        execute_loom(_MOCK_SPARK, loom, weaves, threads)

        call_kwargs = mock_weave_exec.call_args.kwargs
        merged = call_kwargs.get("column_set_defs")
        assert merged is not None
        # Weave wins on conflict
        assert merged["shared"] == weave_cs
        # Weave-only key present
        assert "extra" in merged

    @patch("weevr.engine.runner.execute_weave")
    @patch("weevr.engine.runner.run_hook_steps", return_value=[])
    def test_loom_post_steps_run_after_weave_failure(self, mock_hooks, mock_weave_exec):
        """Loom post_steps execute even when a weave fails."""
        from weevr.model.hooks import LogMessageStep

        call_order: list[str] = []
        mock_hooks.side_effect = lambda spark, steps, phase, *a, **kw: (
            call_order.append(f"hooks:{phase}"),
            [],
        )[1]
        mock_weave_exec.side_effect = lambda *a, **kw: (
            call_order.append("execute_weave"),
            WeaveResult(
                status="failure",
                weave_name="w1",
                thread_results=[],
                threads_skipped=[],
                duration_ms=0,
            ),
        )[1]

        post = [LogMessageStep(type="log_message", message="loom done")]
        loom = self._make_loom(post_steps=[s.model_dump() for s in post])
        weaves = {"w1": self._make_weave()}
        threads = {"w1": {"t1": _make_thread("t1")}}

        result = execute_loom(_MOCK_SPARK, loom, weaves, threads)

        assert result.status == "failure"
        assert "hooks:post" in call_order, "post_steps must run even after weave failure"
        weave_idx = call_order.index("execute_weave")
        post_idx = call_order.index("hooks:post")
        assert weave_idx < post_idx


class TestConnectionPropagation:
    """Verify connections are forwarded to materialize_lookups."""

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_weave_upfront_lookups_receive_connections(self, mock_mat, mock_exec):
        """Upfront materialize_lookups receives connections from execute_weave."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        mock_df = MagicMock()
        mock_mat.return_value = (
            {"ref": mock_df},
            [LookupResult(name="ref", materialized=True, row_count=5)],
        )
        mock_exec.return_value = _make_result("A")

        lookups = {
            "ref": Lookup(
                source=Source(type="delta", alias="ext.table"),
                materialize=True,
            )
        }
        threads = {"A": _make_thread("A")}
        plan = build_plan("test_weave", threads, _entries("A"))

        fake_conn = MagicMock()
        execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            lookups=lookups,
            registry=ConnectionRegistry({"gold": fake_conn}),
        )

        mock_mat.assert_called_once()
        call_kwargs = mock_mat.call_args[1]
        assert call_kwargs["registry"].resolve("gold") is fake_conn

    @patch("weevr.engine.runner.execute_thread")
    @patch("weevr.engine.runner.materialize_lookups")
    def test_weave_scheduled_lookups_receive_connections(self, mock_mat, mock_exec):
        """Scheduled materialize_lookups receives connections from execute_weave."""
        from weevr.model.lookup import Lookup
        from weevr.model.source import Source
        from weevr.telemetry.payloads import LookupResult

        call_order: list[str] = []
        mock_df = MagicMock()
        mock_mat.side_effect = lambda spark, lk_dict, **kwargs: (
            call_order.append(f"materialize:{','.join(lk_dict.keys())}"),
            (
                {n: mock_df for n in lk_dict},
                [LookupResult(name=n, materialized=True, row_count=10) for n in lk_dict],
            ),
        )[1]

        def exec_side_effect(spark, thread, **kwargs):
            call_order.append(f"execute:{thread.name}")
            return _make_result(thread.name)

        mock_exec.side_effect = exec_side_effect

        lookups = {
            "cust": Lookup(
                source=Source(type="delta", alias="silver.dim_customer"),
                materialize=True,
            )
        }
        threads = {
            "A": _make_thread("A", target_alias="silver.dim_customer"),
            "B": Thread.model_validate(
                {
                    "name": "B",
                    "config_version": "2.0",
                    "sources": {"lk_cust": {"lookup": "cust"}},
                    "target": {"alias": "test"},
                }
            ),
        }
        plan = build_plan("test_weave", threads, _entries("A", "B"), lookups=lookups)

        fake_conn = MagicMock()
        execute_weave(
            _MOCK_SPARK,
            plan,
            threads,
            lookups=lookups,
            registry=ConnectionRegistry({"gold": fake_conn}),
        )

        for call in mock_mat.call_args_list:
            call_kwargs = call[1]
            assert call_kwargs["registry"].resolve("gold") is fake_conn


@pytest.mark.spark
class TestCaptureSamplesWiring:
    """execution.capture_samples rides weave config → runner → executor."""

    def test_weave_execution_flag_reaches_thread_sampling(
        self,
        spark: SparkSession,
        tmp_path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from spark_helpers import dataframe_class

        DataFrame = dataframe_class()

        attempts: list[int] = []
        original = DataFrame.toPandas

        def _spy(inner_self):  # type: ignore[no-untyped-def]
            attempts.append(1)
            return original(inner_self)

        monkeypatch.setattr(DataFrame, "toPandas", _spy)

        src = str(tmp_path / "csw_src")
        tgt = str(tmp_path / "csw_tgt")
        spark.createDataFrame([{"id": 1}]).write.format("delta").save(src)

        thread = Thread.model_validate(
            {
                "name": "csw_t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {"path": tgt},
                "write": {"mode": "overwrite"},
            }
        )
        threads = {"csw_t": thread}
        plan = build_plan("csw_weave", threads, _entries("csw_t"))

        # Flag off (default): no sampling attempts
        result_off = execute_weave(spark, plan, threads)
        assert result_off.status == "success"
        assert attempts == []

        # Flag on via the weave's execution block: sampling attempted
        result_on = execute_weave(
            spark,
            plan,
            threads,
            execution=ExecutionConfig(capture_samples=True),
        )
        assert result_on.status == "success"
        assert len(attempts) >= 1


class TestHookStepsReceiveTheScopeRegistry:
    """Loom and weave hook steps get their scope's registry, seed included."""

    @patch("weevr.engine.runner.run_hook_steps", return_value=[])
    @patch("weevr.engine.runner.execute_weave")
    def test_loom_hooks_and_weave_registry(self, mock_exec, mock_hooks):
        from weevr.config.connection_registry import SessionSeed

        mock_exec.return_value = WeaveResult(
            status="success", weave_name="w1", thread_results=[], threads_skipped=[], duration_ms=0
        )
        lake = {"type": "onelake", "workspace": "ws-1", "lakehouse": "lh-1"}
        log = [{"type": "log_message", "message": "hi"}]
        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "weaves": ["w1"],
                "connections": {"lake": lake},
                "pre_steps": log,
                "post_steps": log,
            }
        )
        weaves = {
            "w1": Weave.model_validate({"config_version": "2.0", "name": "w1", "threads": ["t1"]})
        }
        seed = SessionSeed(workspace="ws", lakehouse="lh")
        execute_loom(
            _MOCK_SPARK,
            loom,
            weaves,
            {"w1": {"t1": _make_thread("t1")}},
            registry=ConnectionRegistry(seed=seed),
        )

        assert mock_hooks.call_count == 2
        for call in mock_hooks.call_args_list:
            hook_registry = call.kwargs["registry"]
            assert hook_registry.resolve("lake").lakehouse == "lh-1"
            assert hook_registry.seed == seed
        weave_registry = mock_exec.call_args.kwargs["registry"]
        assert weave_registry.seed == seed
        assert "lake" in weave_registry
        assert weave_registry.resolve(None).lakehouse == "lh"
