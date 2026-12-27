"""End-to-end integration tests for telemetry, validation, and assertions.

These tests use a real SparkSession to verify the full execution path from
loom → weave → thread with validation rules, assertions, quarantine writes,
and telemetry collection.
"""

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from quarantine_store import local_store, quarantined
from spark_helpers import create_delta_table
from weevr.engine.executor import execute_thread
from weevr.engine.planner import build_plan
from weevr.engine.runner import execute_loom, execute_weave
from weevr.errors.exceptions import DataValidationError
from weevr.model.loom import Loom
from weevr.model.source import Source
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.types import SparkExpr
from weevr.model.validation import Assertion, ValidationRule
from weevr.model.weave import Weave
from weevr.telemetry.collector import SpanCollector
from weevr.telemetry.span import SpanStatus, generate_trace_id

pytestmark = pytest.mark.spark


def _make_thread(
    name: str,
    source_path: str,
    target_path: str,
    *,
    validations: list[ValidationRule] | None = None,
    assertions: list[Assertion] | None = None,
) -> Thread:
    return Thread(
        name=name,
        config_version="2.0",
        sources={"main": Source(type="delta", alias=source_path)},
        steps=[],
        target=Target(path=target_path),
        validations=validations,
        assertions=assertions,
    )


class TestThreadTelemetryIntegration:
    """Thread-level telemetry with collector."""

    def test_thread_span_created_with_collector(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("tel_int_src")
        tgt = tmp_delta_path("tel_int_tgt")
        create_delta_table(spark, src, [{"id": 1}, {"id": 2}])

        collector = SpanCollector(generate_trace_id())
        thread = _make_thread("t1", src, tgt)
        result = execute_thread(spark, thread, collector=collector)

        assert result.telemetry is not None
        assert result.telemetry.span.name == "thread:t1"
        assert result.telemetry.span.status == SpanStatus.OK
        assert result.telemetry.rows_read == 2
        assert result.telemetry.rows_written == 2

        # Span should be recorded in the collector
        spans = collector.get_spans()
        thread_spans = [s for s in spans if s.name == "thread:t1"]
        assert len(thread_spans) == 1

    def test_thread_span_with_parent(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("parent_src")
        tgt = tmp_delta_path("parent_tgt")
        create_delta_table(spark, src, [{"id": 1}])

        collector = SpanCollector(generate_trace_id())
        parent_builder = collector.start_span("weave:test")
        parent_id = parent_builder.span_id

        thread = _make_thread("t1", src, tgt)
        result = execute_thread(spark, thread, collector=collector, parent_span_id=parent_id)

        assert result.telemetry is not None
        assert result.telemetry.span.parent_span_id == parent_id


class TestWeaveExecutionIntegration:
    """Weave-level telemetry through real Spark execution."""

    def test_weave_with_validation_and_assertions(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src = tmp_delta_path("weave_val_src")
        tgt = tmp_delta_path("weave_val_tgt")
        create_delta_table(spark, src, [{"id": 1, "amount": 100}, {"id": 2, "amount": -5}])

        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="positive")
        ]
        assertions = [Assertion(type="row_count", min=1)]
        thread = _make_thread("val_thread", src, tgt, validations=rules, assertions=assertions)
        threads = {"val_thread": thread}

        plan = build_plan(
            "val_weave",
            threads,
            list(
                Weave.model_validate(
                    {"config_version": "2.0", "name": "val_weave", "threads": ["val_thread"]}
                ).threads
            ),
        )

        collector = SpanCollector(generate_trace_id())
        store = local_store(Path(tgt).parent)
        result = execute_weave(spark, plan, threads, collector=collector, quarantine_store=store)

        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.span.name == "weave:val_weave"

        # Thread telemetry should be in weave telemetry
        assert "val_thread" in result.telemetry.threads
        t_tel = result.telemetry.threads["val_thread"]
        assert t_tel.rows_read == 2
        assert t_tel.rows_written == 1  # 1 clean row
        assert t_tel.rows_quarantined == 1
        assert len(t_tel.validation_results) == 1
        assert len(t_tel.assertion_results) == 1

        assert quarantined(spark, store).count() == 1

    def test_weave_row_count_reconciliation(self, spark: SparkSession, tmp_delta_path) -> None:
        """rows_read == rows_written + rows_quarantined for quarantine rules."""
        src = tmp_delta_path("recon_src")
        tgt = tmp_delta_path("recon_tgt")
        create_delta_table(
            spark,
            src,
            [
                {"id": 1, "val": 10},
                {"id": 2, "val": -1},
                {"id": 3, "val": 20},
                {"id": 4, "val": -2},
            ],
        )

        rules = [
            ValidationRule(expr=SparkExpr("val > 0"), on_failure="quarantine", name="positive_val")
        ]
        thread = _make_thread("recon_thread", src, tgt, validations=rules)
        threads = {"recon_thread": thread}

        plan = build_plan(
            "recon_weave",
            threads,
            list(
                Weave.model_validate(
                    {"config_version": "2.0", "name": "recon_weave", "threads": ["recon_thread"]}
                ).threads
            ),
        )

        collector = SpanCollector(generate_trace_id())
        store = local_store(Path(tgt).parent)
        result = execute_weave(spark, plan, threads, collector=collector, quarantine_store=store)

        assert result.telemetry is not None
        t_tel = result.telemetry.threads["recon_thread"]
        assert t_tel.rows_read == 4
        assert t_tel.rows_written == 2
        assert t_tel.rows_quarantined == 2
        assert t_tel.rows_read == t_tel.rows_written + t_tel.rows_quarantined


class TestLoomExecutionIntegration:
    """Full loom → weave → thread execution with telemetry."""

    def test_loom_telemetry_hierarchy(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("loom_src")
        tgt = tmp_delta_path("loom_tgt")
        create_delta_table(spark, src, [{"id": 1}, {"id": 2}, {"id": 3}])

        thread = _make_thread("loom_thread", src, tgt)
        loom = Loom.model_validate({"name": "test_loom", "config_version": "2.0", "weaves": ["w1"]})
        weaves = {
            "w1": Weave.model_validate(
                {"config_version": "2.0", "name": "w1", "threads": ["loom_thread"]}
            )
        }
        threads = {"w1": {"loom_thread": thread}}

        result = execute_loom(spark, loom, weaves, threads)

        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.span.name == "loom:test_loom"

        # Weave telemetry nested
        assert "w1" in result.telemetry.weaves
        w_tel = result.telemetry.weaves["w1"]
        assert w_tel.span.name == "weave:w1"

        # Thread telemetry nested inside weave
        assert "loom_thread" in w_tel.threads
        t_tel = w_tel.threads["loom_thread"]
        assert t_tel.rows_read == 3
        assert t_tel.rows_written == 3

    def test_loom_with_validation_quarantine_assertions(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src = tmp_delta_path("full_src")
        tgt = tmp_delta_path("full_tgt")
        create_delta_table(
            spark,
            src,
            [{"id": 1, "score": 90}, {"id": 2, "score": -10}, {"id": 3, "score": 75}],
        )

        rules = [
            ValidationRule(
                expr=SparkExpr("score >= 0"), on_failure="quarantine", name="non_negative"
            )
        ]
        assertions = [Assertion(type="row_count", min=1, max=100)]

        thread = _make_thread("scored_thread", src, tgt, validations=rules, assertions=assertions)
        loom = Loom.model_validate(
            {"name": "scoring_loom", "config_version": "2.0", "weaves": ["scoring"]}
        )
        weaves = {
            "scoring": Weave.model_validate(
                {"config_version": "2.0", "name": "scoring", "threads": ["scored_thread"]}
            )
        }
        threads = {"scoring": {"scored_thread": thread}}

        store = local_store(Path(tgt).parent)
        result = execute_loom(spark, loom, weaves, threads, quarantine_store=store)

        assert result.status == "success"
        assert result.telemetry is not None

        # Navigate telemetry hierarchy
        t_tel = result.telemetry.weaves["scoring"].threads["scored_thread"]
        assert t_tel.rows_read == 3
        assert t_tel.rows_written == 2
        assert t_tel.rows_quarantined == 1
        assert len(t_tel.validation_results) == 1
        assert t_tel.validation_results[0].rows_failed == 1
        assert len(t_tel.assertion_results) == 1
        assert t_tel.assertion_results[0].status == "passed"

        assert quarantined(spark, store).count() == 1

        # Target table written with clean rows
        tgt_df = spark.read.format("delta").load(tgt)
        assert tgt_df.count() == 2


class TestFatalValidationIntegration:
    """An aborting rule stops the thread, span has ERROR status."""

    def test_fatal_validation_error_span_status(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("fatal_src")
        tgt = tmp_delta_path("fatal_tgt")
        create_delta_table(spark, src, [{"id": 1, "val": -5}])

        rules = [
            ValidationRule(expr=SparkExpr("val > 0"), on_failure="abort", name="must_positive")
        ]

        collector = SpanCollector(generate_trace_id())
        thread = _make_thread("fatal_thread", src, tgt, validations=rules)

        with pytest.raises(DataValidationError):
            execute_thread(spark, thread, collector=collector)

        # Span should have ERROR status
        spans = collector.get_spans()
        thread_spans = [s for s in spans if s.name == "thread:fatal_thread"]
        assert len(thread_spans) == 1
        assert thread_spans[0].status == SpanStatus.ERROR

    def test_execution_error_span_recorded_in_collector(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """ExecutionError path adds the error span to the collector."""
        src = tmp_delta_path("exec_err_src")
        # Source exists but target path is non-writable — triggers ExecutionError
        create_delta_table(spark, src, [{"id": 1}])

        thread = Thread(
            name="err_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=src)},
            steps=[],
            # Write to an unresolvable path to trigger ExecutionError
            target=Target(path="/nonexistent_path/bad_target"),
        )

        collector = SpanCollector(generate_trace_id())

        from weevr.errors.exceptions import ExecutionError

        with pytest.raises(ExecutionError):
            execute_thread(spark, thread, collector=collector)

        spans = collector.get_spans()
        err_spans = [s for s in spans if s.name == "thread:err_thread"]
        assert len(err_spans) == 1
        assert err_spans[0].status == SpanStatus.ERROR


class TestSpanLinksIntegration:
    """The weave DAG shows up as span links."""

    def test_dependent_thread_links_upstream_and_lookup(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src_a = tmp_delta_path("lnk_src_a")
        tgt_a = tmp_delta_path("lnk_tgt_a")
        tgt_b = tmp_delta_path("lnk_tgt_b")
        lk = tmp_delta_path("lnk_lk")
        create_delta_table(spark, src_a, [{"id": 1}, {"id": 2}])
        create_delta_table(spark, lk, [{"id": 1, "label": "x"}])
        thread_a = _make_thread("la", src_a, tgt_a)
        thread_b = Thread.model_validate(
            {
                "name": "lb",
                "config_version": "2.0",
                "sources": {
                    "main": {"type": "delta", "alias": tgt_a},
                    "lk": {"lookup": "labels"},
                },
                "steps": [
                    {"join": {"source": "lk", "on": [{"left": "id", "right": "id"}]}},
                ],
                "target": {"path": tgt_b},
            }
        )
        weave = Weave.model_validate(
            {
                "config_version": "2.0",
                "name": "lw",
                "threads": ["la", "lb"],
                "lookups": {
                    "labels": {"source": {"type": "delta", "alias": lk}, "materialize": True}
                },
            }
        )
        threads = {"la": thread_a, "lb": thread_b}
        plan = build_plan("lw", threads, list(weave.threads), lookups=dict(weave.lookups or {}))
        collector = SpanCollector(generate_trace_id())
        result = execute_weave(spark, plan, threads, collector=collector, lookups=weave.lookups)
        assert result.status == "success"

        spans = {s.name: s for s in collector.get_spans()}
        assert spans["thread:la"].links == []
        links = {link.attributes["weevr.link.kind"]: link for link in spans["thread:lb"].links}
        assert links["upstream"].span_id == spans["thread:la"].span_id
        assert links["lookup"].span_id == spans["lookup:materialize:labels"].span_id
        assert links["upstream"].trace_id == collector.trace_id

    def test_failed_thread_span_has_status_message(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("lnk_fail_tgt")
        collector = SpanCollector(generate_trace_id())
        thread = _make_thread("failing", "/nonexistent/path/src", tgt)
        with pytest.raises(Exception):  # noqa: B017
            execute_thread(spark, thread, collector=collector)
        span = next(s for s in collector.get_spans() if s.name == "thread:failing")
        assert span.status == SpanStatus.ERROR
        assert span.status_message

    def test_loom_lookup_link_ignores_sibling_weave_lookup(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A weave-scoped lookup of an earlier weave is not the target of a later weave."""
        lk1 = tmp_delta_path("lnk2_lk1")
        lk_loom = tmp_delta_path("lnk2_lk_loom")
        create_delta_table(spark, lk1, [{"id": 1, "label": "w1"}])
        create_delta_table(spark, lk_loom, [{"id": 1, "label": "loom"}])
        src1 = tmp_delta_path("lnk2_src1")
        src2 = tmp_delta_path("lnk2_src2")
        create_delta_table(spark, src1, [{"id": 1}])
        create_delta_table(spark, src2, [{"id": 1}])

        def reader(name: str, src: str, tgt: str) -> Thread:
            return Thread.model_validate(
                {
                    "name": name,
                    "config_version": "2.0",
                    "sources": {
                        "main": {"type": "delta", "alias": src},
                        "lk": {"lookup": "labels"},
                    },
                    "steps": [{"join": {"source": "lk", "on": [{"left": "id", "right": "id"}]}}],
                    "target": {"path": tgt},
                }
            )

        threads = {
            "r1": reader("r1", src1, tmp_delta_path("lnk2_tgt1")),
            "r2": reader("r2", src2, tmp_delta_path("lnk2_tgt2")),
        }
        loom = Loom.model_validate(
            {
                "config_version": "2.0",
                "name": "lloom",
                "weaves": ["w1", "w2"],
                "lookups": {
                    "labels": {"source": {"type": "delta", "alias": lk_loom}, "materialize": True}
                },
            }
        )
        w1 = Weave.model_validate(
            {
                "config_version": "2.0",
                "name": "w1",
                "threads": ["r1"],
                "lookups": {
                    "labels": {"source": {"type": "delta", "alias": lk1}, "materialize": True}
                },
            }
        )
        w2 = Weave.model_validate({"config_version": "2.0", "name": "w2", "threads": ["r2"]})
        result = execute_loom(
            spark,
            loom,
            {"w1": w1, "w2": w2},
            {"w1": {"r1": threads["r1"]}, "w2": {"r2": threads["r2"]}},
        )
        assert result.status == "success"
        assert result.telemetry is not None
        spans = result.telemetry.to_spans()
        loom_span = next(s for s in spans if s.name.startswith("loom:"))
        mats = [s for s in spans if s.name == "lookup:materialize:labels"]
        loom_mat = next(s for s in mats if s.parent_span_id == loom_span.span_id)
        w1_mat = next(s for s in mats if s.parent_span_id != loom_span.span_id)
        r1 = next(s for s in spans if s.name == "thread:r1")
        r2 = next(s for s in spans if s.name == "thread:r2")
        assert [link.span_id for link in r1.links] == [w1_mat.span_id]
        assert [link.span_id for link in r2.links] == [loom_mat.span_id]
