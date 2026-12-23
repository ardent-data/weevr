"""Each thread reports its pipeline steps; rows in/out come from observed metrics when on.

Per-step counting is opt-in (``step_rows``): by default the plan carries no
observation beyond what the engine attached before steps were reported.
"""

from __future__ import annotations

import re
import threading
from typing import Any

import pytest
from pyspark.sql import Observation, SparkSession

from spark_helpers import create_delta_table
from weevr.engine import executor
from weevr.engine.executor import RunObservation, execute_thread
from weevr.engine.planner import build_plan
from weevr.engine.runner import execute_weave
from weevr.model.pipeline import DeriveStep, FilterStep, MapStep, Step
from weevr.model.source import Source
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.weave import ThreadEntry
from weevr.model.write import WriteConfig
from weevr.operations.pipeline import ObservationRegistry, _observations, run_pipeline
from weevr.operations.pipeline._observations import WORKER_NAME

pytestmark = pytest.mark.spark

_STEPS: list[Step] = [
    FilterStep.model_validate({"filter": {"expr": "id > 3"}}),
    DeriveStep.model_validate({"derive": {"columns": {"doubled": "id * 2"}}}),
]


# A step that attaches its own stat observation (unmapped count), as on main.
_MAP_STEPS: list[Step] = [
    *_STEPS,
    DeriveStep.model_validate({"derive": {"columns": {"code": "'A'"}}}),
    MapStep.model_validate(
        {"map": {"column": "code", "values": {"A": "alpha"}, "on_unmapped": "warn"}}
    ),
]


def _thread(
    source: str,
    target: str,
    *,
    write: WriteConfig | None = None,
    steps: list[Step] | None = None,
) -> Thread:
    return Thread(
        name="steps_t",
        config_version="2.0",
        sources={"main": Source(type="delta", alias=source)},
        steps=_STEPS if steps is None else steps,
        target=Target(path=target),
        write=write,
    )


@pytest.fixture
def ten_rows(spark: SparkSession, tmp_delta_path: Any) -> str:
    path = tmp_delta_path("ten_rows")
    create_delta_table(spark, path, [{"id": i} for i in range(10)])
    return path


class TestThreadSteps:
    def test_steps_carry_plan_and_observed_rows(
        self, spark: SparkSession, ten_rows: str, tmp_delta_path: Any
    ) -> None:
        result = execute_thread(
            spark,
            _thread(ten_rows, tmp_delta_path("out")),
            observation=RunObservation(step_rows=True),
        )

        assert result.status == "success"
        steps = result.telemetry.steps  # type: ignore[union-attr]
        assert [(s.index, s.type, s.scope) for s in steps] == [
            (0, "filter", "main"),
            (1, "derive", "main"),
        ]
        assert steps[0].label == "id > 3"
        assert steps[0].settings == {"expr": "id > 3"}
        assert steps[1].label == "doubled"
        # Observed: 10 rows in, 6 survive the filter (ids 4-9), derive keeps them
        assert (steps[0].rows_in, steps[0].rows_out) == (10, 6)
        assert (steps[1].rows_in, steps[1].rows_out) == (6, 6)
        assert result.rows_written == 6
        assert result.telemetry.diagnostics == []  # type: ignore[union-attr]

    def test_merge_path_reports_full_scale_rows(
        self, spark: SparkSession, ten_rows: str, tmp_delta_path: Any
    ) -> None:
        # Merge fires observations with zero rows; the eager counts on the
        # merge-terminal path fix them first, so steps still read true counts.
        write = WriteConfig(mode="merge", match_keys=["id"])
        result = execute_thread(
            spark,
            _thread(ten_rows, tmp_delta_path("merged"), write=write),
            observation=RunObservation(step_rows=True),
        )

        steps = result.telemetry.steps  # type: ignore[union-attr]
        assert (steps[0].rows_in, steps[0].rows_out) == (10, 6)
        assert (steps[1].rows_in, steps[1].rows_out) == (6, 6)

    def test_step_rows_start_no_extra_spark_jobs(
        self,
        spark: SparkSession,
        ten_rows: str,
        tmp_delta_path: Any,
        job_counter: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Warm up once so first-use work (Delta log setup, class loading
        # jobs) lands in neither measured run.
        execute_thread(spark, _thread(ten_rows, tmp_delta_path("warm")))

        with job_counter() as with_steps:
            counted = execute_thread(
                spark,
                _thread(ten_rows, tmp_delta_path("with")),
                observation=RunObservation(step_rows=True),
            )
        with job_counter() as without_steps:
            bare = execute_thread(spark, _thread(ten_rows, tmp_delta_path("without")))

        assert counted.telemetry.steps[0].rows_out == 6  # type: ignore[union-attr]
        assert bare.telemetry.steps[0].rows_out is None  # type: ignore[union-attr]
        assert with_steps.jobs > 0  # the counter sees the run's jobs
        assert with_steps.jobs == without_steps.jobs


def _mapped(spark: SparkSession, codes: list[str | None], path: str, target: str) -> Thread:
    """A thread whose first step maps ``code``, listing only ``A``, under ``on_unmapped: warn``."""
    rows = [{"id": i, "code": code} for i, code in enumerate(codes)]
    spark.createDataFrame(rows, "id INT, code STRING").write.format("delta").save(path)
    step = {"map": {"column": "code", "values": {"A": "alpha"}, "on_unmapped": "warn"}}
    return _thread(path, target, steps=[MapStep.model_validate(step)])


class TestUnmappedWarning:
    """``on_unmapped: warn`` keeps the values and reports how many there were."""

    def test_unmapped_values_are_kept_and_reported_once(
        self, spark: SparkSession, tmp_delta_path: Any
    ) -> None:
        target = tmp_delta_path("kept")
        thread = _mapped(spark, ["A", "X", "Y", None], tmp_delta_path("src"), target)
        result = execute_thread(spark, thread)

        [found] = [d for d in result.telemetry.diagnostics if d.code == "E126"]  # type: ignore[union-attr]
        assert (found.severity.value, found.step_index, found.step_type) == ("warning", 0, "map")
        assert "2 values" in found.message and "'code'" in found.message
        assert found.node == (thread.qualified_key or thread.name)
        written = {r["code"] for r in spark.read.format("delta").load(target).collect()}
        assert written == {"alpha", "X", "Y", None}

    def test_no_warning_when_every_value_is_mapped(
        self, spark: SparkSession, tmp_delta_path: Any
    ) -> None:
        thread = _mapped(spark, ["A", None], tmp_delta_path("src"), tmp_delta_path("out"))
        result = execute_thread(spark, thread)
        assert [d.code for d in result.telemetry.diagnostics] == []  # type: ignore[union-attr]

    def test_the_warning_starts_no_spark_job(
        self,
        spark: SparkSession,
        tmp_delta_path: Any,
        job_counter: Any,
    ) -> None:
        source = tmp_delta_path("src")
        thread = _mapped(spark, ["A", "X"], source, tmp_delta_path("warm"))
        execute_thread(spark, thread)
        jobs = []
        for on_unmapped in ("warn", "keep"):
            step = {"map": {"column": "code", "values": {"A": "alpha"}, "on_unmapped": on_unmapped}}
            again = _thread(
                source, tmp_delta_path(on_unmapped), steps=[MapStep.model_validate(step)]
            )
            with job_counter() as counted:
                execute_thread(spark, again)
            jobs.append(counted.jobs)
        assert jobs[0] == jobs[1] > 0


class TestStepRowsOffByDefault:
    """Default runs list their steps but add nothing to the Spark plan."""

    def test_default_steps_have_plan_facts_and_no_counts(
        self, spark: SparkSession, ten_rows: str, tmp_delta_path: Any
    ) -> None:
        result = execute_thread(spark, _thread(ten_rows, tmp_delta_path("out"), steps=_MAP_STEPS))

        steps = result.telemetry.steps  # type: ignore[union-attr]
        assert [(s.index, s.type, s.label) for s in steps] == [
            (0, "filter", "id > 3"),
            (1, "derive", "doubled"),
            (2, "derive", "code"),
            (3, "map", "code"),
        ]
        assert all(s.rows_in is None and s.rows_out is None for s in steps)
        # Step-specific stats are harvested exactly as before
        assert steps[3].extras == {"code": {"unmapped_count": 0}}

    @pytest.mark.parametrize(
        ("step_rows", "expected"),
        [
            # main's observations: rows_read + rows_after_transforms + the map stat
            (False, 3),
            # plus the pipeline input and one per step (4 steps)
            (True, 3 + 1 + 4),
        ],
    )
    def test_executed_plan_collect_metrics_count(
        self,
        spark: SparkSession,
        ten_rows: str,
        tmp_delta_path: Any,
        monkeypatch: pytest.MonkeyPatch,
        step_rows: bool,
        expected: int,
    ) -> None:
        captured: list[Any] = []
        original = executor._validate_and_key

        def _capture(spark_: Any, thread: Any, df: Any, *args: Any, **kwargs: Any) -> Any:
            captured.append(df)
            return original(spark_, thread, df, *args, **kwargs)

        monkeypatch.setattr(executor, "_validate_and_key", _capture)
        execute_thread(
            spark,
            _thread(ten_rows, tmp_delta_path("out"), steps=_MAP_STEPS),
            observation=RunObservation(step_rows=step_rows),
        )

        plan = captured[0]._jdf.queryExecution().optimizedPlan().toString()
        assert plan.count("CollectMetrics") == expected

    def test_selective_filter_plan_is_unchanged(self, spark: SparkSession, ten_rows: str) -> None:
        # Without per-step counting, a registry on a pipeline without stat steps attaches
        # nothing, so the plan equals a registry-free build. The filter
        # still reaches the Delta scan.
        source = spark.read.format("delta").load(ten_rows)

        def _plan(observations: ObservationRegistry | None) -> str:
            df = run_pipeline(source, _STEPS, {}, observations=observations)
            jdf: Any = df._jdf
            text = jdf.queryExecution().executedPlan().toString()
            return re.sub(r"#\d+L?", "#", text)

        default = _plan(ObservationRegistry())
        assert default == _plan(None)
        assert "CollectMetrics" not in default
        assert "GreaterThan(id,3)" in default
        # With counting on, the input observation sits between the scan and
        # the filter, so the filter is no longer pushed into the scan.
        counted = _plan(ObservationRegistry(step_rows=True))
        assert "GreaterThan(id,3)" not in counted


class TestHarvestTimeout:
    def test_timed_out_reads_emit_e113_and_park_one_worker(
        self,
        spark: SparkSession,
        ten_rows: str,
        tmp_delta_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        release = threading.Event()

        def _never(self: Observation) -> dict[str, Any]:
            release.wait()
            return {}

        def _workers() -> int:
            return sum(1 for t in threading.enumerate() if t.name == WORKER_NAME and t.is_alive())

        before = _workers()
        monkeypatch.setattr(_observations, "_HARVEST_TIMEOUT_S", 0.2)
        monkeypatch.setattr(Observation, "get", property(_never))
        try:
            result = execute_thread(spark, _thread(ten_rows, tmp_delta_path("out")))
            parked = _workers() - before
        finally:
            release.set()

        assert result.status == "success"
        node = result.telemetry
        assert node is not None
        assert [d.code for d in node.diagnostics] == ["E113"]
        assert node.diagnostics[0].node == "steps_t"
        assert all(s.rows_out is None for s in node.steps)
        assert parked <= 1

    def test_weave_threads_share_one_parked_worker_and_each_get_e113(
        self,
        spark: SparkSession,
        ten_rows: str,
        tmp_delta_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        release = threading.Event()

        def _never(self: Observation) -> dict[str, Any]:
            release.wait()
            return {}

        def _workers() -> int:
            return sum(1 for t in threading.enumerate() if t.name == WORKER_NAME and t.is_alive())

        threads = {
            name: _thread(ten_rows, tmp_delta_path(f"out_{name}")).model_copy(update={"name": name})
            for name in ("a", "b")
        }
        plan = build_plan("w", threads, [ThreadEntry(name=n) for n in threads])

        before = _workers()
        monkeypatch.setattr(_observations, "_HARVEST_TIMEOUT_S", 0.2)
        monkeypatch.setattr(Observation, "get", property(_never))
        try:
            result = execute_weave(spark, plan, threads)
            parked = _workers() - before
        finally:
            release.set()

        assert result.status == "success"
        assert parked <= 1
        for tr in result.thread_results:
            node = tr.telemetry
            assert node is not None
            assert [d.code for d in node.diagnostics] == ["E113"], tr.thread_name
            assert node.diagnostics[0].node == tr.thread_name
