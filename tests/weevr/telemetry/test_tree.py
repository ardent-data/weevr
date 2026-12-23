"""Tests for the unified telemetry tree (RunTelemetry and its nodes)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from telemetry_goldens import GOLDENS, STORED_RUN, normalize, span_structure
from weevr.diagnostics import Diagnostic, diagnostic
from weevr.model.pipeline import DeriveStep, FilterStep, ResolveStep
from weevr.telemetry.payloads import HookResult, LookupResult
from weevr.telemetry.results import AssertionResult, ExportResult, ValidationResult
from weevr.telemetry.span import ExecutionSpan, InstrumentationScope, Resource, SpanStatus
from weevr.telemetry.tree import (
    LoomNode,
    RunTelemetry,
    StepRecord,
    ThreadNode,
    WeaveNode,
    _step_label,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
FIXTURES = STORED_RUN
ENGINE_SRC = REPO_ROOT / "packages" / "weevr" / "src"
CORE_SRC = REPO_ROOT / "packages" / "weevr-core" / "src"

_START = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


def _span(name: str, span_id: str, parent: str | None = None, *, ms: int = 100) -> ExecutionSpan:
    return ExecutionSpan(
        trace_id="a" * 32,
        span_id=span_id.ljust(16, "0")[:16],
        parent_span_id=parent.ljust(16, "0")[:16] if parent else None,
        name=name,
        status=SpanStatus.OK,
        start_time=_START,
        end_time=_START + timedelta(milliseconds=ms),
    )


def _thread(name: str, sid: str, parent: str | None = None, **kwargs: object) -> ThreadNode:
    return ThreadNode(span=_span(f"thread:{name}", sid, parent), **kwargs)  # type: ignore[arg-type]


def _loom_tree() -> LoomNode:
    weave = WeaveNode(
        span=_span("weave:dim", "w1", "l1"),
        child_spans=[_span("hook:pre:log_message", "h1", "w1")],
        threads={
            "customer": _thread(
                "customer",
                "t1",
                "w1",
                rows_read=10,
                child_spans=[_span("cte:none", "c1", "t1")],
            ),
            "orders": _thread("orders", "t2", "w1"),
        },
        hook_results=[HookResult(step_type="log_message", phase="pre", status="passed")],
        lookup_results=[LookupResult(name="ref", materialized=True, strategy="cache")],
    )
    return LoomNode(span=_span("loom:nightly", "l1"), weaves={"dim": weave})


class TestThreadNode:
    def test_create_empty(self) -> None:
        node = _thread("customer", "t1")
        assert node.key_strategies is None
        assert node.hash_encoding is None
        assert node.kind == "thread"
        assert node.validation_results == []
        assert node.assertion_results == []
        assert node.export_results == []
        assert node.child_spans == []
        assert node.rows_read == 0
        assert node.rows_written == 0
        assert node.rows_quarantined == 0
        assert node.steps == []
        assert node.diagnostics == []
        assert "step_stats" not in ThreadNode.model_fields

    def test_create_with_results(self) -> None:
        node = _thread(
            "customer",
            "t1",
            validation_results=[
                ValidationResult(
                    rule_name="r",
                    expression="x > 0",
                    on_failure="quarantine",
                    severity="error",
                    rows_passed=9,
                    rows_failed=1,
                )
            ],
            assertion_results=[
                AssertionResult(
                    assertion_type="row_count", severity="warn", status="passed", details="ok"
                )
            ],
            export_results=[
                ExportResult(
                    name="archive",
                    type="parquet",
                    target="/x",
                    rows_written=5,
                    duration_ms=3.0,
                    status="success",
                )
            ],
        )
        assert node.validation_results[0].rows_failed == 1
        assert node.assertion_results[0].status == "passed"
        assert node.export_results[0].name == "archive"

    def test_duration_delegates_to_span(self) -> None:
        assert _thread("customer", "t1").duration_ms == 100.0

    def test_immutable(self) -> None:
        node = _thread("customer", "t1")
        with pytest.raises(ValidationError):
            node.rows_read = 5  # type: ignore[misc]

    def test_to_spans(self) -> None:
        node = _thread("customer", "t1", child_spans=[_span("cte:x", "c1", "t1")])
        assert [s.name for s in node.to_spans()] == ["thread:customer", "cte:x"]


class TestStepRecord:
    """A thread's pipeline step: planned facts plus observed row counts."""

    def test_defaults(self) -> None:
        record = StepRecord(index=0, type="filter", label="amount > 0")
        assert record.scope == "main"
        assert record.settings == {}
        assert record.rows_in is None
        assert record.rows_out is None
        assert record.extras == {}

    def test_planned_from_filter_step(self) -> None:
        step = FilterStep.model_validate({"filter": {"expr": "amount > 0"}})
        record = StepRecord.planned(0, step)
        assert record.index == 0
        assert record.type == "filter"
        assert record.label == "amount > 0"
        assert record.settings == {"expr": "amount > 0"}
        assert record.scope == "main"

    def test_planned_label_names_derived_columns(self) -> None:
        step = DeriveStep.model_validate({"derive": {"columns": {"a": "1", "b": "2"}}})
        record = StepRecord.planned(3, step, scope="prepped")
        assert record.type == "derive"
        assert record.label == "a, b"
        assert record.scope == "prepped"
        assert record.settings == {"columns": {"a": "1", "b": "2"}}

    def test_planned_resolve_settings_omit_unset_values(self) -> None:
        step = ResolveStep.model_validate(
            {"resolve": {"name": "customer_sk", "lookup": "dim", "match": {"id": "id"}, "pk": "sk"}}
        )
        record = StepRecord.planned(1, step)
        assert record.type == "resolve"
        assert record.label == "customer_sk"
        assert "where" not in record.settings
        assert record.settings["lookup"] == "dim"

    @pytest.mark.parametrize("step_type", ["map", "concat"])
    def test_label_names_the_output_column(self, step_type: str) -> None:
        settings = {"column": "code", "columns": ["a", "b"], "output_column": "label"}
        assert _step_label(step_type, settings) == "label"

    def test_label_names_list_of_dict_items_instead_of_reprs(self) -> None:
        label = _step_label(
            "window", {"functions": [{"name": "rn", "expr": "row_number()"}, {"name": "tot"}]}
        )
        assert label == "rn, tot"
        assert "{" not in _step_label("window", {"functions": [{"expr": "row_number()"}]})

    def test_planned_long_label_is_shortened(self) -> None:
        step = FilterStep.model_validate({"filter": {"expr": "x = '" + "y" * 200 + "'"}})
        record = StepRecord.planned(0, step)
        assert len(record.label) <= 80
        assert record.label.endswith("\u2026")

    def test_json_round_trip(self) -> None:
        record = StepRecord(
            index=2,
            type="map",
            label="code",
            settings={"column": "code", "values": {"A": "alpha"}},
            rows_in=10,
            rows_out=10,
            extras={"code": {"unmapped_count": 3}},
        )
        assert StepRecord.model_validate_json(record.model_dump_json()) == record


class TestThreadNodeSteps:
    def test_steps_round_trip(self) -> None:
        node = _thread(
            "customer",
            "t1",
            steps=[StepRecord(index=0, type="filter", label="x", rows_in=5, rows_out=3)],
        )
        back = ThreadNode.model_validate_json(node.model_dump_json())
        assert back.steps == node.steps

    def test_diagnostics_round_trip_through_json(self) -> None:
        found = diagnostic("E113", "1 observation read timed out", node="customer")
        node = _thread("customer", "t1", diagnostics=[found])
        data = json.loads(node.model_dump_json())
        assert data["diagnostics"][0]["code"] == "E113"
        back = ThreadNode.model_validate(data)
        assert back.diagnostics == [found]
        assert isinstance(back.diagnostics[0], Diagnostic)

    def test_diagnostics_reject_non_diagnostic(self) -> None:
        with pytest.raises(ValidationError):
            _thread("customer", "t1", diagnostics=["not a diagnostic"])


class TestWeaveNode:
    def test_defaults(self) -> None:
        node = WeaveNode(span=_span("weave:dim", "w1"))
        assert node.kind == "weave"
        assert node.threads == {}
        assert node.hook_results == []
        assert node.lookup_results == []
        assert node.column_set_results == []
        assert node.variables == {}
        assert node.resolved_params is None

    def test_to_spans_tree_order(self) -> None:
        weave = _loom_tree().weaves["dim"]
        assert [s.name for s in weave.to_spans()] == [
            "weave:dim",
            "hook:pre:log_message",
            "thread:customer",
            "cte:none",
            "thread:orders",
        ]


class TestLoomNode:
    def test_defaults(self) -> None:
        node = LoomNode(span=_span("loom:nightly", "l1"))
        assert node.kind == "loom"
        assert node.weaves == {}
        assert node.resolved_params is None

    def test_navigation(self) -> None:
        assert _loom_tree().weaves["dim"].threads["customer"].rows_read == 10

    def test_to_spans_tree_order(self) -> None:
        assert [s.name for s in _loom_tree().to_spans()] == [
            "loom:nightly",
            "weave:dim",
            "hook:pre:log_message",
            "thread:customer",
            "cte:none",
            "thread:orders",
        ]


class TestRunTelemetry:
    @pytest.mark.parametrize(
        ("root", "cls"),
        [
            (_thread("customer", "t1"), ThreadNode),
            (WeaveNode(span=_span("weave:dim", "w1")), WeaveNode),
            (LoomNode(span=_span("loom:nightly", "l1")), LoomNode),
        ],
    )
    def test_root_round_trips_by_kind(self, root: object, cls: type) -> None:
        run = RunTelemetry(trace_id="a" * 32, root=root)  # type: ignore[arg-type]
        restored = RunTelemetry.model_validate_json(run.model_dump_json())
        assert type(restored.root) is cls
        assert restored == run

    def test_full_tree_round_trip(self) -> None:
        run = RunTelemetry(
            trace_id="a" * 32, source_kind="local", correlation_id="job-1", root=_loom_tree()
        )
        restored = RunTelemetry.model_validate_json(run.model_dump_json())
        assert restored == run
        assert isinstance(restored.root, LoomNode)
        assert restored.root.weaves["dim"].threads["customer"].child_spans[0].name == "cte:none"
        assert restored.root.weaves["dim"].hook_results[0].status == "passed"

    @pytest.mark.parametrize("node", [_thread("c", "t1"), _loom_tree()], ids=["thread", "loom"])
    def test_a_node_without_hooks_lists_none(self, node: ThreadNode | LoomNode) -> None:
        data = json.loads(node.model_dump_json())
        assert data["hook_results"] == []
        del data["hook_results"]  # a tree written before the field existed
        assert type(node).model_validate(data).hook_results == []

    def test_unknown_kind_rejected(self) -> None:
        data = json.loads(
            RunTelemetry(trace_id="a" * 32, root=_thread("c", "t1")).model_dump_json()
        )
        data["root"]["kind"] = "pipeline"
        with pytest.raises(ValidationError):
            RunTelemetry.model_validate(data)

    def test_kind_discriminates_without_shape_guessing(self) -> None:
        """A weave payload tagged ``thread`` is read as a thread, not inferred."""
        data = json.loads(
            RunTelemetry(
                trace_id="a" * 32, root=WeaveNode(span=_span("weave:w", "w1"))
            ).model_dump_json()
        )
        data["root"]["kind"] = "thread"
        del data["root"]["threads"]
        assert type(RunTelemetry.model_validate(data).root) is ThreadNode

    def test_duration_in_json(self) -> None:
        data = json.loads(RunTelemetry(trace_id="a" * 32, root=_loom_tree()).model_dump_json())
        assert data["root"]["span"]["duration_ms"] == 100.0
        assert data["root"]["weaves"]["dim"]["threads"]["orders"]["span"]["duration_ms"] == 100.0

    def test_to_spans_delegates_to_root(self) -> None:
        run = RunTelemetry(trace_id="a" * 32, root=_loom_tree())
        assert run.to_spans() == run.root.to_spans()

    def test_resource_and_scope_round_trip(self) -> None:
        run = RunTelemetry(
            trace_id="a" * 32,
            root=_thread("c", "t1"),
            resource=Resource(attributes={"service.name": "weevr"}),
            scope=InstrumentationScope(name="weevr", version="9.9.9"),
        )
        restored = RunTelemetry.model_validate_json(run.model_dump_json())
        assert restored == run
        assert restored.scope is not None
        assert restored.scope.version == "9.9.9"

    def test_resource_and_scope_default_reserved(self) -> None:
        data = json.loads(
            RunTelemetry(trace_id="a" * 32, root=_thread("c", "t1")).model_dump_json()
        )
        assert data["resource"] == {"attributes": {}, "dropped_attributes_count": 0}
        assert data["scope"] is None

    def test_optional_identity_defaults(self) -> None:
        run = RunTelemetry(trace_id="a" * 32, root=_thread("c", "t1"))
        assert run.source_kind is None
        assert run.correlation_id is None


def _diagnosed_loom_run() -> RunTelemetry:
    """A loom run with a diagnostic on the root, the loom, the weave and each thread."""
    tree = _loom_tree()
    weave = tree.weaves["dim"]
    threads = {
        name: node.model_copy(update={"diagnostics": [diagnostic("E113", f"timeout in {name}")]})
        for name, node in weave.threads.items()
    }
    weave = weave.model_copy(
        update={"threads": threads, "diagnostics": [diagnostic("E114", "weave advisory")]}
    )
    loom = tree.model_copy(
        update={"weaves": {"dim": weave}, "diagnostics": [diagnostic("E103", "loom failed")]}
    )
    return RunTelemetry(
        trace_id="a" * 32, root=loom, diagnostics=[diagnostic("E112", "run advisory")]
    )


class TestNodeDiagnostics:
    @pytest.mark.parametrize(
        "node",
        [
            _thread("customer", "t1"),
            WeaveNode(span=_span("weave:dim", "w1")),
            LoomNode(span=_span("loom:nightly", "l1")),
        ],
    )
    def test_every_node_defaults_to_none(self, node: object) -> None:
        assert node.diagnostics == []  # type: ignore[attr-defined]

    def test_run_telemetry_defaults_to_none(self) -> None:
        assert RunTelemetry(trace_id="a" * 32, root=_thread("c", "t1")).diagnostics == []

    def test_json_round_trip_is_lossless_at_every_level(self) -> None:
        run = _diagnosed_loom_run()
        data = json.loads(run.model_dump_json())
        assert data["diagnostics"][0]["code"] == "E112"
        assert data["root"]["diagnostics"][0]["code"] == "E103"
        assert data["root"]["weaves"]["dim"]["diagnostics"][0]["code"] == "E114"
        restored = RunTelemetry.model_validate_json(run.model_dump_json())
        assert restored == run
        assert isinstance(restored.root, LoomNode)
        assert isinstance(restored.root.weaves["dim"].diagnostics[0], Diagnostic)

    def test_all_diagnostics_lists_root_then_tree_depth_first(self) -> None:
        run = _diagnosed_loom_run()
        assert [d.code for d in run.all_diagnostics()] == ["E112", "E103", "E114", "E113", "E113"]
        assert [d.message for d in run.all_diagnostics()[-2:]] == [
            "timeout in customer",
            "timeout in orders",
        ]

    def test_node_all_diagnostics_covers_its_subtree_only(self) -> None:
        weave = _diagnosed_loom_run().root.weaves["dim"]  # type: ignore[union-attr]
        assert [d.code for d in weave.all_diagnostics()] == ["E114", "E113", "E113"]


# ---------------------------------------------------------------------------
# Stored-run lock
# ---------------------------------------------------------------------------


def test_stored_run_fixture_is_a_real_loom_run() -> None:
    """The checked-in ``telemetry.json`` holds the characterization loom run's full span set."""
    run = RunTelemetry.model_validate_json((FIXTURES / "telemetry.json").read_text())
    assert isinstance(run.root, LoomNode)
    actual = span_structure(run.to_spans())
    expected = json.loads((GOLDENS / "collector_spans_loom.json").read_text())
    assert actual == expected


# Runs with the engine wheel's src root removed from sys.path, so only weevr-core
# is importable. Rebuilds the result from the tree alone (plus the config-derived
# thread models) and prints the rendered HTML, a separator and the text summary.
_CORE_ONLY_RENDER = """
import json, sys
engine_src = sys.argv[1]
sys.path[:] = [p for p in sys.path if p.rstrip("/") != engine_src.rstrip("/")]
from pathlib import Path
from weevr.telemetry.tree import RunTelemetry
from weevr.engine.result import LoomResult, ThreadResult, WeaveResult
from weevr.model.thread import Thread
from weevr.result import ExecutionMode, RunResult
from weevr.engine.display import render_result_html

fixtures = Path(sys.argv[2])
run = RunTelemetry.model_validate_json((fixtures / "telemetry.json").read_text())
models = json.loads((fixtures / "thread_models.json").read_text())
root = run.root

def ms(node):
    return int(node.duration_ms or 0)

def thread_result(name, node):
    return ThreadResult(
        status=node.status, thread_name=name, rows_written=node.rows_written,
        write_mode=node.write_mode or "", target_path=node.target_path or "",
        telemetry=node, error=node.error, output_schema=node.output_schema,
    )

weaves = [
    WeaveResult(
        status=wnode.status, weave_name=wname, duration_ms=ms(wnode), telemetry=wnode,
        thread_results=[thread_result(n, t) for n, t in wnode.threads.items()],
        threads_skipped=wnode.threads_skipped,
    )
    for wname, wnode in root.weaves.items()
]
loom_name = root.span.name.split(":", 1)[1]
detail = LoomResult(
    status=root.status, loom_name=loom_name, weave_results=weaves, duration_ms=ms(root),
    telemetry=root,
)
result = RunResult(
    status=root.status,
    mode=ExecutionMode.EXECUTE,
    config_type=root.kind,
    config_name=loom_name,
    duration_ms=ms(root),
    detail=detail,
    telemetry=run,
    thread_models={n: Thread.model_validate(t) for n, t in models.items()},
)
html = render_result_html(result)
summary = str(result.summary())
leaked = sorted(m for m in sys.modules if m == "pyspark" or m.startswith("weevr.operations"))
assert not leaked, leaked
for mod in ("weevr.result", "weevr.engine.display", "weevr.telemetry.tree"):
    assert engine_src not in (sys.modules[mod].__file__ or ""), mod
sys.stdout.write(html + "\\n=====SUMMARY=====\\n" + summary)
"""


def test_stored_run_renders_without_engine_wheel() -> None:
    """``telemetry.json`` deserializes and renders with only weevr-core importable."""
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    proc = subprocess.run(
        [sys.executable, "-c", _CORE_ONLY_RENDER, str(ENGINE_SRC), str(FIXTURES)],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    html, summary = proc.stdout.split("\n=====SUMMARY=====\n")
    assert normalize(html) + "\n" == (GOLDENS / "html_loom.html").read_text()
    assert normalize(summary) + "\n" == (GOLDENS / "summary_loom.txt").read_text()
