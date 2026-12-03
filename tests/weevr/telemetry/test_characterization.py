"""Characterization goldens for the telemetry contract.

Recorded against the v1 shapes (``*Telemetry`` plus the ``*Trace`` wrappers) and
kept unchanged since, so the unified tree is measured against them:

* Span structure (``test_span_structure_*``): name, parent (as the parent's span
  name), status, sorted attribute keys and events for a thread-, weave- and
  loom-root run. The v1 ``*Trace`` family carried only loom, weave and thread
  spans; the tree's ``to_spans()`` restricted to those node spans must match
  ``spans_<root>.json`` (span parity). Span ids, timestamps and attribute values
  are not recorded.
* Collector spans (``test_collector_span_structure``): the same structure from
  ``SpanCollector.get_spans()`` of the run's root collector, which also holds the
  hook, lookup, CTE and column-set spans. The tree carries those as each node's
  ``child_spans``, so the tree's full ``to_spans()`` must match too
  (``test_tree_span_structure``). The loom's collector is captured by wrapping
  ``SpanCollector`` in the runner.
* Rendered output (``test_render_*``): ``RunResult.summary()`` and
  ``render_result_html`` for the same runs (the weave and loom runs use two
  dependent threads, a materialized lookup, a CTE and pre/post hooks), with
  durations, timestamps, ids and temp paths normalized.

The v1 public field inventory, ``v1_public_fields.json``, is a frozen record of
the classes before the reshape; most of them no longer exist, so it is no longer
regenerated. ``test_mapping_completeness.py`` checks the migration table covers it.

Regenerating: set ``WEEVR_REGEN_GOLDENS=1`` to rewrite the golden files from
current behavior instead of asserting against them, e.g.
``WEEVR_REGEN_GOLDENS=1 uv run pytest tests/weevr/telemetry/test_characterization.py -m ""``.
The same run rewrites the stored-run fixture (``tests/fixtures/telemetry/``) from
the loom run.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from telemetry_goldens import (
    GOLDENS,
    STORED_RUN,
    TMP_BASENAME,
    node_spans,
    normalize,
    span_structure,
)

REGEN = os.environ.get("WEEVR_REGEN_GOLDENS") == "1"


def _check_json(path: Path, actual: Any) -> None:
    text = json.dumps(actual, indent=2, sort_keys=True) + "\n"
    _check_text(path, text)


def _check_text(path: Path, actual: str) -> None:
    if REGEN:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(actual, encoding="utf-8")
        # A regeneration run verifies nothing; make that visible instead of passing.
        pytest.skip(f"golden regenerated: {path.name}")
    assert path.exists(), f"missing golden {path}; run with WEEVR_REGEN_GOLDENS=1"
    assert actual == path.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# Spark fixtures
# ---------------------------------------------------------------------------


def _build_runs(spark: Any, tmp_delta_path: Any) -> dict[str, Any]:
    """Run a thread, a weave and a loom; return RunResults keyed by root kind."""
    from spark_helpers import create_delta_table
    from weevr.engine.executor import execute_thread
    from weevr.engine.planner import build_plan
    from weevr.engine.runner import execute_loom, execute_weave
    from weevr.model.loom import Loom
    from weevr.model.source import Source
    from weevr.model.target import Target
    from weevr.model.thread import Thread
    from weevr.model.types import SparkExpr
    from weevr.model.validation import Assertion, ValidationRule
    from weevr.model.weave import Weave
    from weevr.result import ExecutionMode, RunResult
    from weevr.telemetry.collector import SpanCollector
    from weevr.telemetry.span import generate_trace_id
    from weevr.telemetry.tree import RunTelemetry

    def _run_telemetry(root: Any) -> RunTelemetry:
        return RunTelemetry(trace_id=root.span.trace_id, root=root)

    def make_thread(name: str) -> Thread:
        src = tmp_delta_path(f"{name}_src")
        tgt = tmp_delta_path(f"{name}_tgt")
        create_delta_table(spark, src, [{"id": 1, "v": 10}, {"id": 2, "v": -5}, {"id": 3, "v": 7}])
        return Thread(
            name=name,
            config_version="2.0",
            sources={"main": Source(type="delta", alias=src)},
            steps=[],
            target=Target(path=tgt),
            validations=[ValidationRule(rule=SparkExpr("v > 0"), severity="error", name="pos")],
            assertions=[Assertion(type="row_count", min=1)],
        )

    runs: dict[str, Any] = {}
    collectors: dict[str, Any] = {}

    # thread-root
    t_thread = make_thread("t_thread")
    t_collector = SpanCollector(generate_trace_id())
    t_res = execute_thread(spark, t_thread, collector=t_collector)
    collectors["thread"] = t_collector
    runs["thread"] = RunResult(
        status="success",
        mode=ExecutionMode.EXECUTE,
        config_type="thread",
        config_name="t_thread",
        duration_ms=1,
        detail=t_res,
        telemetry=_run_telemetry(t_res.telemetry),
        thread_models={"t_thread": t_thread},
    )

    def make_weave(prefix: str) -> tuple[Weave, dict[str, Thread]]:
        """Two dependent threads, a materialized lookup, a CTE and hooks."""
        src_a = tmp_delta_path(f"{prefix}_src_a")
        tgt_a = tmp_delta_path(f"{prefix}_tgt_a")
        tgt_b = tmp_delta_path(f"{prefix}_tgt_b")
        lk_path = tmp_delta_path(f"{prefix}_lk")
        create_delta_table(
            spark, src_a, [{"id": 1, "v": 10}, {"id": 2, "v": -5}, {"id": 3, "v": 7}]
        )
        create_delta_table(spark, lk_path, [{"id": 1, "label": "x"}, {"id": 2, "label": "y"}])
        thread_a = Thread.model_validate(
            {
                "name": f"{prefix}_a",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src_a}},
                "with": {
                    "none": {"from": "main", "steps": [{"filter": {"expr": "id < 0"}}]},
                },
                "steps": [{"union": {"sources": ["none"]}}],
                "target": {"path": tgt_a},
                "validations": [{"rule": "v > 0", "severity": "error", "name": "pos"}],
                "assertions": [{"type": "row_count", "min": 1}],
            }
        )
        thread_b = Thread.model_validate(
            {
                "name": f"{prefix}_b",
                "config_version": "2.0",
                "sources": {
                    "main": {"type": "delta", "alias": tgt_a},
                    "lk": {"lookup": "labels"},
                },
                "steps": [
                    {
                        "join": {
                            "source": "lk",
                            "on": [{"left": "id", "right": "id"}],
                            "type": "left",
                        }
                    }
                ],
                "target": {"path": tgt_b},
            }
        )
        weave = Weave.model_validate(
            {
                "config_version": "2.0",
                "name": f"{prefix}_weave",
                "threads": [f"{prefix}_a", f"{prefix}_b"],
                "lookups": {
                    "labels": {"source": {"type": "delta", "alias": lk_path}, "materialize": True}
                },
                "pre_steps": [{"type": "log_message", "message": "starting"}],
                "post_steps": [
                    {"type": "quality_gate", "check": "row_count", "target": tgt_b, "min_count": 1}
                ],
            }
        )
        return weave, {thread_a.name: thread_a, thread_b.name: thread_b}

    # weave-root
    weave, w_threads = make_weave("w")
    plan = build_plan(
        weave.name,
        w_threads,
        list(weave.threads),
        lookups=dict(weave.lookups or {}),
    )
    # The fixture exists to exercise a thread dependency; fail loudly if it stops doing so.
    assert plan.execution_order == [["w_a"], ["w_b"]]
    w_res = execute_weave(
        spark,
        plan,
        w_threads,
        collector=(w_collector := SpanCollector(generate_trace_id())),
        pre_steps=weave.pre_steps,
        post_steps=weave.post_steps,
        lookups=dict(weave.lookups or {}),
    )
    collectors["weave"] = w_collector
    runs["weave"] = RunResult(
        status="success",
        mode=ExecutionMode.EXECUTE,
        config_type="weave",
        config_name=weave.name,
        duration_ms=1,
        detail=w_res,
        telemetry=_run_telemetry(w_res.telemetry),
        thread_models=w_threads,
    )

    # loom-root
    l_weave, l_threads = make_weave("l")
    loom = Loom.model_validate({"name": "l_loom", "config_version": "2.0", "weaves": ["l_weave"]})
    created: list[Any] = []

    class _RecordingCollector(SpanCollector):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            created.append(self)

    with patch("weevr.engine.runner.SpanCollector", _RecordingCollector):
        l_res = execute_loom(spark, loom, {"l_weave": l_weave}, {"l_weave": l_threads})
    collectors["loom"] = created[0]  # the loom's root collector is created first
    runs["loom"] = RunResult(
        status="success",
        mode=ExecutionMode.EXECUTE,
        config_type="loom",
        config_name="l_loom",
        duration_ms=1,
        detail=l_res,
        telemetry=_run_telemetry(l_res.telemetry),
        thread_models=l_threads,
    )
    runs["_collectors"] = collectors
    if REGEN:
        _write_stored_run(runs["loom"])
    return runs


def _write_stored_run(result: Any) -> None:
    """Write the loom run as the stored-run fixture: its tree plus the rest of the facade.

    ``telemetry.json`` is the run's ``RunTelemetry``. ``run_facade.json`` holds what the
    renderer reads beyond telemetry (status, the engine result without its telemetry,
    the thread models); ``test_tree.py`` re-attaches the tree's nodes to it.
    """
    STORED_RUN.mkdir(parents=True, exist_ok=True)
    (STORED_RUN / "telemetry.json").write_text(
        result.telemetry.model_dump_json(indent=2) + "\n", encoding="utf-8"
    )
    no_telemetry = {
        "telemetry": True,
        "weave_results": {
            "__all__": {"telemetry": True, "thread_results": {"__all__": {"telemetry"}}}
        },
    }
    facade = {
        "status": result.status,
        "mode": str(result.mode),
        "config_type": result.config_type,
        "config_name": result.config_name,
        "duration_ms": result.duration_ms,
        "diagnostics": [d.to_dict() for d in result.diagnostics],
        "detail": result.detail.model_dump(mode="json", exclude=no_telemetry),
        "thread_models": {
            name: model.model_dump(mode="json", by_alias=True, exclude_unset=True)
            for name, model in result.thread_models.items()
        },
    }
    (STORED_RUN / "run_facade.json").write_text(
        json.dumps(facade, indent=2) + "\n", encoding="utf-8"
    )


@pytest.fixture(scope="module")
def runs(spark: Any, tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    base = tmp_path_factory.mktemp(TMP_BASENAME)

    def tmp_delta_path(name: str) -> str:
        p = base / name
        p.mkdir(parents=True, exist_ok=True)
        return str(p)

    return _build_runs(spark, tmp_delta_path)


@pytest.mark.spark
@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_span_structure(runs: dict[str, Any], root: str) -> None:
    """Span parity: the tree's node spans match the v1 ``*Trace`` span set."""
    spans = node_spans(runs[root].telemetry.to_spans())
    _check_json(GOLDENS / f"spans_{root}.json", span_structure(spans))


@pytest.mark.spark
@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_collector_span_structure(runs: dict[str, Any], root: str) -> None:
    spans = runs["_collectors"][root].get_spans()
    _check_json(GOLDENS / f"collector_spans_{root}.json", span_structure(spans))


@pytest.mark.spark
@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_tree_span_structure(runs: dict[str, Any], root: str) -> None:
    """The tree's full span set (node and child spans) matches the collector's."""
    if REGEN:
        pytest.skip("checks against the collector golden; nothing to regenerate")
    spans = runs[root].telemetry.to_spans()
    expected = json.loads((GOLDENS / f"collector_spans_{root}.json").read_text(encoding="utf-8"))
    assert span_structure(spans) == expected


@pytest.mark.spark
@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_render_summary(runs: dict[str, Any], root: str) -> None:
    _check_text(GOLDENS / f"summary_{root}.txt", normalize(str(runs[root].summary())) + "\n")


@pytest.mark.spark
@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_render_html(runs: dict[str, Any], root: str) -> None:
    from weevr.engine.display import render_result_html

    _check_text(GOLDENS / f"html_{root}.html", normalize(render_result_html(runs[root])) + "\n")
