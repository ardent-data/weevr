"""The context spine: every weevr log record says which run, node and step it belongs to.

The attribution lives in a ContextVar set at each node boundary. Pool workers
do not inherit ContextVars from the thread that submits to them, so a weave
hands its attribution to each thread explicitly and the thread resets it when
it ends: a worker reused for another thread must never carry the first
thread's attribution.
"""

from __future__ import annotations

import logging
import threading
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from documents import loom_body, weave_body, write_document, write_project
from weevr.telemetry.context import (
    LOG_FIELDS,
    Attribution,
    AttributionFilter,
    attribution_scope,
    current_attribution,
    install_attribution_filter,
    restores_attribution,
    set_attribution,
)

TRACE = "a" * 32


class Capture(logging.Handler):
    """Keeps every record it handles."""

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.fixture
def captured() -> Iterator[Capture]:
    """A capturing handler on the ``weevr`` logger at DEBUG, removed afterwards."""
    weevr_logger = logging.getLogger("weevr")
    handler = Capture()
    level = weevr_logger.level
    weevr_logger.addHandler(handler)
    weevr_logger.setLevel(logging.DEBUG)
    try:
        yield handler
    finally:
        weevr_logger.removeHandler(handler)
        weevr_logger.setLevel(level)


def _held(filters: list[Any]) -> int:
    """How many attribution filters a logger or handler holds."""
    return sum(isinstance(f, AttributionFilter) for f in filters)


def _fields(record: logging.LogRecord) -> dict[str, Any]:
    return {name: getattr(record, name) for name in LOG_FIELDS}


# ---------------------------------------------------------------------------
# The attribution value
# ---------------------------------------------------------------------------


class TestAttribution:
    def test_nodes_nest_into_the_tree_path(self) -> None:
        run = Attribution(run_id="r1", trace_id=TRACE)
        loom = run.for_node("loom", "daily", span_id="1" * 16)
        weave = loom.for_node("weave", "sales", span_id="2" * 16)
        thread = weave.for_node("thread", "orders", span_id="3" * 16)
        assert (thread.loom, thread.weave, thread.thread) == ("daily", "sales", "orders")
        assert thread.node_path == "daily/sales/orders"
        assert (thread.run_id, thread.trace_id, thread.span_id) == ("r1", TRACE, "3" * 16)

    def test_a_root_node_takes_its_trace_as_run_id(self) -> None:
        root = Attribution().for_node("weave", "sales", span_id="2" * 16, trace_id=TRACE)
        assert (root.run_id, root.trace_id, root.node_path) == (TRACE, TRACE, "sales")
        assert root.loom is None

    def test_a_node_drops_the_step_and_deeper_names_of_its_parent(self) -> None:
        stale = Attribution(
            loom="old", weave="w", thread="t", node_path="old/w/t", step_index=2, step_type="x"
        )
        loom = stale.for_node("loom", "daily")
        assert (loom.weave, loom.thread, loom.step_index, loom.step_type) == (None,) * 4
        assert loom.node_path == "daily"

    def test_a_step_keeps_its_node(self) -> None:
        thread = Attribution().for_node("thread", "orders", span_id="3" * 16)
        step = thread.for_step(1, "filter")
        assert (step.node_path, step.span_id, step.step_index, step.step_type) == (
            "orders",
            "3" * 16,
            1,
            "filter",
        )

    def test_record_attributes_use_the_published_names(self) -> None:
        step = Attribution().for_node("thread", "orders").for_step(0, "derive")
        assert step.record_attributes() == {
            "weevr.node.path": "orders",
            "weevr.step.index": 0,
            "weevr.step.type": "derive",
        }
        assert Attribution().record_attributes() == {}


# ---------------------------------------------------------------------------
# Stamping stdlib records
# ---------------------------------------------------------------------------


class TestStamping:
    def test_a_weevr_record_carries_the_current_attribution(self, captured: Capture) -> None:
        log = logging.getLogger("weevr.engine.runner")
        where = Attribution(run_id="r1", trace_id=TRACE).for_node(
            "thread", "orders", span_id="b" * 16
        )
        with attribution_scope(where):
            log.info("inside")
        record = captured.records[-1]
        assert _fields(record) == where.log_fields()

    def test_a_logger_created_after_the_scope_opened_is_stamped_at_the_next(
        self, captured: Capture
    ) -> None:
        name = "weevr.tests.context_spine.created_late"
        where = Attribution().for_node("thread", "late")
        with attribution_scope(where):
            logging.getLogger(name).info("late")
        with attribution_scope(where):
            logging.getLogger(name).info("again")
        assert captured.records[-1].node_path == "late"  # type: ignore[attr-defined]

    def test_outside_any_scope_every_field_is_none(self, captured: Capture) -> None:
        install_attribution_filter()
        logging.getLogger("weevr.engine.runner").info("outside")
        assert set(_fields(captured.records[-1]).values()) == {None}

    def test_values_already_on_the_record_win(self, captured: Capture) -> None:
        mirror = logging.getLogger("weevr.telemetry.records")
        where = Attribution().for_node("thread", "orders", span_id="b" * 16)
        with attribution_scope(where):
            mirror.info("mirrored", extra={"span_id": "c" * 16, "node_path": None})
        record = captured.records[-1]
        assert (record.span_id, record.node_path, record.thread_name) == (  # type: ignore[attr-defined]
            "c" * 16,
            None,
            "orders",
        )

    def test_other_loggers_and_the_record_factory_are_untouched(self) -> None:
        factory = logging.getLogRecordFactory()
        with attribution_scope(Attribution().for_node("thread", "orders")):
            pass
        assert logging.getLogRecordFactory() is factory
        assert logging.getLogger().filters == []
        assert all(
            not any(type(f).__name__ == "AttributionFilter" for f in logger.filters)
            for name, logger in logging.Logger.manager.loggerDict.items()
            if isinstance(logger, logging.Logger)
            and name != "weevr"
            and not name.startswith("weevr.")
        )

    def test_the_filter_is_on_the_loggers_and_the_library_handler_once(self) -> None:
        install_attribution_filter()
        install_attribution_filter()
        weevr_logger = logging.getLogger("weevr")
        assert _held(weevr_logger.filters) == 1
        (handler,) = weevr_logger.handlers
        assert _held(handler.filters) == 1
        assert all(_held(h.filters) == 0 for h in logging.getLogger().handlers)

    def test_a_logger_created_inside_a_scope_is_stamped_for_a_root_handler(self) -> None:
        root = logging.getLogger()
        handler = Capture()
        root.addHandler(handler)
        try:
            where = Attribution().for_node("thread", "fresh", span_id="d" * 16)
            with attribution_scope(where):
                fresh = logging.getLogger(f"weevr.tests.context_spine.fresh_{uuid.uuid4().hex}")
                fresh.warning("first record of a new logger")
        finally:
            root.removeHandler(handler)
        (record,) = [r for r in handler.records if r.name == fresh.name]
        assert _fields(record) == where.log_fields()

    def test_a_logger_created_inside_a_scope_is_stamped_from_the_next_scope(
        self, captured: Capture
    ) -> None:
        where = Attribution().for_node("thread", "fresh", span_id="d" * 16)
        with attribution_scope(where):
            fresh = logging.getLogger(f"weevr.tests.context_spine.fresh_{uuid.uuid4().hex}")
            with attribution_scope(where.for_step(0, "filter")):
                fresh.warning("logged after the next scope opened")
        (record,) = [r for r in captured.records if r.name == fresh.name]
        assert _fields(record) == where.for_step(0, "filter").log_fields()

    def test_concurrent_installs_add_the_filter_once_per_logger(self) -> None:
        created = [
            logging.getLogger(f"weevr.tests.context_spine.race_{uuid.uuid4().hex}")
            for _ in range(8)
        ]
        start = threading.Barrier(4)

        def install() -> None:
            start.wait()
            install_attribution_filter()

        with ThreadPoolExecutor(max_workers=4) as pool:
            for future in [pool.submit(install) for _ in range(4)]:
                future.result()
        weevr_logger = logging.getLogger("weevr")
        for logger in [weevr_logger, *created]:
            assert _held(logger.filters) == 1
        assert [_held(h.filters) for h in weevr_logger.handlers] == [1]


# ---------------------------------------------------------------------------
# Scopes and resets
# ---------------------------------------------------------------------------


class TestScopes:
    def test_a_scope_restores_what_was_there(self) -> None:
        outer = Attribution().for_node("weave", "sales")
        with attribution_scope(outer):
            with attribution_scope(outer.for_node("thread", "orders")):
                assert current_attribution() is not outer
            assert current_attribution() is outer
        assert current_attribution() is None

    def test_restores_attribution_undoes_every_set_in_the_call_even_on_error(self) -> None:
        @restores_attribution
        def body() -> None:
            set_attribution(Attribution().for_node("thread", "a"))
            set_attribution(Attribution().for_node("thread", "b"))
            raise ValueError("boom")

        with pytest.raises(ValueError):
            body()
        assert current_attribution() is None


# ---------------------------------------------------------------------------
# The engine's own scopes: action spans, pipeline steps, the dispatcher
# ---------------------------------------------------------------------------


def _missing(found: dict[str, Any], key: str) -> Any:
    """Look ``key`` up; raises KeyError when absent."""
    return found[key]


class TestEngineScopes:
    def test_an_action_span_is_the_active_span_while_it_runs(self) -> None:
        from weevr.telemetry.collector import SpanCollector, action_span

        thread = Attribution().for_node("thread", "orders", span_id="b" * 16)
        with attribution_scope(thread):
            with action_span(SpanCollector(TRACE), "write", "b" * 16) as builder:
                inside = current_attribution()
            after = current_attribution()
        assert builder is not None and inside is not None
        assert (inside.span_id, inside.node_path) == (builder.span_id, "orders")
        assert after is thread

    def test_an_action_span_that_raises_puts_the_node_back(self) -> None:
        from weevr.telemetry.collector import SpanCollector, action_span

        thread = Attribution().for_node("thread", "orders", span_id="b" * 16)
        with attribution_scope(thread):
            with pytest.raises(KeyError), action_span(SpanCollector(TRACE), "read:x", None):
                _missing({}, "x")
            assert current_attribution() is thread

    def test_a_pipeline_step_is_named_while_it_is_planned(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import weevr.operations.pipeline as pipeline
        from weevr.model.pipeline import FilterParams, FilterStep

        seen: list[Attribution | None] = []

        def planning(df: Any, params: Any) -> Any:
            seen.append(current_attribution())
            return df

        monkeypatch.setattr(pipeline, "apply_filter", planning)
        frame = type("Frame", (), {"columns": []})()
        step = FilterStep(filter=FilterParams(expr="id > 0"))
        thread = Attribution().for_node("thread", "orders")
        with attribution_scope(thread):
            pipeline.run_pipeline(frame, [step, step], {})  # type: ignore[arg-type]
            assert current_attribution() is thread
        assert [(a.step_index, a.step_type, a.node_path) for a in seen if a] == [
            (0, "filter", "orders"),
            (1, "filter", "orders"),
        ]

    def test_an_action_under_no_reported_node_takes_the_context_path(self) -> None:
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.dispatch import SinkDispatcher
        from weevr.telemetry.redaction import Redactor

        kept: list[Any] = []

        class Keep:
            name = "keep"
            level = "debug"

            def open(self, run: Any) -> None: ...

            def emit(self, record: Any) -> None:
                kept.append(record)

            def close(self, summary: Any) -> None: ...

        dispatch = SinkDispatcher([Keep()], redactor=Redactor(), trace_id=TRACE)
        with attribution_scope(Attribution().for_node("weave", "sales").for_node("thread", "o")):
            SpanCollector(TRACE, dispatch=dispatch).start_span("read:x", parent_span_id=None)
        assert kept[-1].attributes["weevr.node.path"] == "sales/o"


# ---------------------------------------------------------------------------
# Concurrency: a weave's pool, fake thread bodies
# ---------------------------------------------------------------------------

_body_log = logging.getLogger("weevr.tests.context_spine.body")


@restores_attribution
def _fake_thread(name: str, attribution: Attribution | None) -> dict[str, Any]:
    """A thread body as the engine's: take the weave's attribution, add the thread, log."""
    parent = attribution if attribution is not None else current_attribution()
    set_attribution((parent or Attribution()).for_node("thread", name, span_id=f"{name:0>16}"))
    seen: dict[str, Any] = {}
    for index, step_type in enumerate(("filter", "derive")):
        with attribution_scope(current_attribution().for_step(index, step_type)):  # type: ignore[union-attr]
            _body_log.debug("step of %s", name)
            seen[step_type] = current_attribution()
    _body_log.info("done %s", name)
    return seen


def _probe() -> Attribution | None:
    return current_attribution()


def _probe_every_worker(pool: ThreadPoolExecutor, workers: int) -> dict[int, Attribution | None]:
    """Run one probe on each worker at once: each waits until all workers hold one."""
    together = threading.Barrier(workers, timeout=30)

    def probe() -> tuple[int, Attribution | None]:
        together.wait()
        return threading.get_ident(), current_attribution()

    return dict(f.result() for f in [pool.submit(probe) for _ in range(workers)])


@pytest.mark.parametrize("workers", [1, 4])
def test_parallel_threads_keep_their_own_attribution(captured: Capture, workers: int) -> None:
    names = [f"t{i:02d}" for i in range(20)]
    weave = (
        Attribution(run_id="run-1", trace_id=TRACE)
        .for_node("loom", "daily", span_id="1" * 16)
        .for_node("weave", "sales", span_id="2" * 16)
    )

    with ThreadPoolExecutor(max_workers=workers) as pool:
        with attribution_scope(weave):
            handed = current_attribution()
            futures = {name: pool.submit(_fake_thread, name, handed) for name in names}
            seen = {name: future.result() for name, future in futures.items()}
        probes = _probe_every_worker(pool, workers)

    body = [r for r in captured.records if r.name == _body_log.name]
    assert len(body) == 20 * 3
    for record in body:
        name = record.getMessage().split()[-1]
        assert record.thread_name == name  # type: ignore[attr-defined]
        assert record.node_path == f"daily/sales/{name}"  # type: ignore[attr-defined]
        assert record.span_id == f"{name:0>16}"  # type: ignore[attr-defined]
        assert (record.run_id, record.trace_id, record.loom_name, record.weave_name) == (  # type: ignore[attr-defined]
            "run-1",
            TRACE,
            "daily",
            "sales",
        )
    for name, steps in seen.items():
        assert {k: v.thread for k, v in steps.items()} == {"filter": name, "derive": name}
    # Every worker that ran a thread was probed after the weave, and each is empty.
    assert set(probes) == {r.thread for r in body}
    assert len(probes) == workers
    assert set(probes.values()) == {None}


def test_a_worker_reused_after_a_failed_thread_starts_empty() -> None:
    @restores_attribution
    def failing() -> None:
        set_attribution(Attribution().for_node("thread", "broken"))
        raise RuntimeError("thread failed")

    with ThreadPoolExecutor(max_workers=1) as pool:
        with pytest.raises(RuntimeError):
            pool.submit(failing).result()
        assert pool.submit(_probe).result() is None


class _StubbedBody(Exception):
    """Raised by the stubbed thread body once it has logged."""


@pytest.mark.parametrize("workers", [1, 4])
def test_the_engine_weave_hands_its_attribution_to_pooled_threads(
    captured: Capture, monkeypatch: pytest.MonkeyPatch, workers: int
) -> None:
    """execute_weave → pool → execute_thread(attribution=...), with a stubbed thread body."""
    from unittest.mock import MagicMock

    import weevr.engine.executor as executor
    from weevr.engine.planner import build_plan
    from weevr.engine.runner import execute_weave
    from weevr.model.execution import ExecutionConfig
    from weevr.model.thread import Thread
    from weevr.model.weave import ThreadEntry
    from weevr.telemetry.collector import SpanCollector

    body_log = logging.getLogger("weevr.engine.executor")
    seen: dict[str, tuple[int, Attribution | None]] = {}

    def body(spark: Any, thread: Thread, cleanup: Any, **kwargs: Any) -> Any:
        seen[thread.name] = (threading.get_ident(), current_attribution())
        body_log.debug("stub body of %s", thread.name)
        raise _StubbedBody(thread.name)

    monkeypatch.setattr(executor, "_prepare_thread_resources", body)
    names = [f"t{i:02d}" for i in range(20)]
    threads = {
        n: Thread.model_validate(
            {
                "name": n,
                "config_version": "2.0",
                "sources": {"src": {"type": "delta", "alias": "src"}},
                "target": {"alias": f"out.{n}"},
                "failure": {"on_failure": "continue"},
            }
        )
        for n in names
    }
    plan = build_plan("sales", threads, [ThreadEntry(name=n) for n in names])
    collector = SpanCollector(TRACE)

    with attribution_scope(Attribution(run_id="run-1", trace_id=TRACE)):
        result = execute_weave(
            MagicMock(),
            plan,
            threads,
            collector=collector,
            weave_name="sales",
            execution=ExecutionConfig(max_parallel_threads=workers),
        )
        # The weave put back the run's attribution on the calling thread.
        assert current_attribution() == Attribution(run_id="run-1", trace_id=TRACE)

    assert {r.thread_name for r in result.thread_results} == set(names)
    assert set(seen) == set(names)
    # The pool's workers were reused across the 20 threads.
    assert len({ident for ident, _ in seen.values()}) <= workers
    weave_span = next(s for s in collector.get_spans() if s.name == "weave:sales")
    thread_spans = {
        s.name.removeprefix("thread:"): s.span_id
        for s in collector.get_spans()
        if s.name.startswith("thread:")
    }
    for name, (_, where) in seen.items():
        assert where is not None
        assert (where.run_id, where.weave, where.thread, where.node_path) == (
            "run-1",
            "sales",
            name,
            f"sales/{name}",
        )
        assert where.span_id == thread_spans[name]
        assert where.span_id != weave_span.span_id
    stubbed = [r for r in captured.records if r.getMessage().startswith("stub body of ")]
    assert len(stubbed) == 20
    for record in stubbed:
        assert record.thread_name == record.getMessage().split()[-1]  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# Through a real weave
# ---------------------------------------------------------------------------


@pytest.mark.spark
def test_a_real_loom_attributes_its_threads_records(
    spark: Any, tmp_path: Path, captured: Capture
) -> None:
    from spark_helpers import create_delta_table
    from weevr import Context

    source = str(tmp_path / "src")
    create_delta_table(spark, source, [{"id": 1, "code": "a"}, {"id": 2, "code": "b"}])
    root = write_project(tmp_path / "p")
    names = ["alpha", "beta", "gamma"]
    for name in names:
        write_document(
            root / f"{name}.thread",
            {
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": source}},
                "steps": [{"filter": {"expr": "id > 0"}}],
                "target": {"path": str(tmp_path / f"{name}_out")},
            },
        )
    write_document(
        root / "sales.weave",
        weave_body([{"ref": f"{n}.thread"} for n in names], execution={"max_parallel_threads": 2}),
    )
    write_document(root / "daily.loom", loom_body([{"ref": "sales.weave"}]))

    result = Context(spark, root).run("daily.loom")

    assert result.status == "success"
    records = captured.records
    assert all(hasattr(r, "thread_name") for r in records)
    run_ids = {r.run_id for r in records if r.run_id is not None}  # type: ignore[attr-defined]
    assert run_ids == {result.telemetry.trace_id}  # type: ignore[union-attr]
    threaded = [r for r in records if r.thread_name is not None]  # type: ignore[attr-defined]
    assert {r.thread_name for r in threaded} == set(names)  # type: ignore[attr-defined]
    for record in threaded:
        assert record.node_path == f"daily/sales/{record.thread_name}"  # type: ignore[attr-defined]
        assert (record.loom_name, record.weave_name) == ("daily", "sales")  # type: ignore[attr-defined]
    # The dispatcher's path for a node record agrees with the context's.
    mirrored = [r for r in records if r.name == "weevr.telemetry.records"]
    node_records = [r for r in mirrored if r.attributes.get("weevr.node.kind")]  # type: ignore[attr-defined]
    assert node_records
    for record in node_records:
        context_path = "/".join(
            n
            for n in (record.loom_name, record.weave_name, record.thread_name)  # type: ignore[attr-defined]
            if n is not None
        )
        assert record.node_path == context_path  # type: ignore[attr-defined]
    stepped = [r for r in threaded if r.step_index is not None]  # type: ignore[attr-defined]
    assert {(r.step_index, r.step_type) for r in stepped} <= {(0, "filter")}  # type: ignore[attr-defined]
    assert current_attribution() is None
