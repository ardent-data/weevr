"""Characterization goldens for the telemetry contract as it stands today.

Pins four things so a later reshape is measured, not assumed:

* Span structure (``test_span_structure_*``): name, parent (as the parent's span
  name), status, sorted attribute keys and events for a thread-, weave- and
  loom-root run. Spans come from ``ThreadTrace`` / ``WeaveTrace`` / ``LoomTrace``
  ``.to_spans()``, built from the run's telemetry (the engine does not build
  traces itself). Span ids, timestamps and attribute values are not recorded.
* Collector spans (``test_collector_span_structure``): the same structure from
  ``SpanCollector.get_spans()`` of the run's root collector, which also holds the
  hook, lookup, CTE and column-set spans that the ``*Trace`` family does not.
  The loom's collector is captured by wrapping ``SpanCollector`` in the runner.
* Rendered output (``test_render_*``): ``RunResult.summary()`` and
  ``render_result_html`` for the same runs (the weave and loom runs use two
  dependent threads, a materialized lookup, a CTE and pre/post hooks), with
  durations, timestamps, ids and temp paths normalized.
* Public field inventory (``test_public_field_inventory``): every public field of
  the telemetry/result classes, checked in as ``v1_public_fields.json``. Spark-free.

Regenerating: set ``WEEVR_REGEN_GOLDENS=1`` to rewrite the golden files and the
inventory from current behavior instead of asserting against them, e.g.
``WEEVR_REGEN_GOLDENS=1 uv run pytest tests/weevr/telemetry/test_characterization.py -m ""``.
"""

from __future__ import annotations

import importlib
import json
import os
import re
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from weevr.telemetry.span import ExecutionSpan
from weevr.telemetry.trace import LoomTrace, ThreadTrace, WeaveTrace

HERE = Path(__file__).parent
GOLDENS = HERE / "goldens"
# Shared by the tmp-dir fixture and the path normalizer; keep them in step.
_TMP_BASENAME = "characterization"
INVENTORY = HERE / "v1_public_fields.json"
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
# Public field inventory (Spark-free)
# ---------------------------------------------------------------------------

_MODELS: list[tuple[str, str]] = [
    ("ThreadTelemetry", "weevr.telemetry.results"),
    ("WeaveTelemetry", "weevr.telemetry.results"),
    ("LoomTelemetry", "weevr.telemetry.results"),
    ("ThreadTrace", "weevr.telemetry.trace"),
    ("WeaveTrace", "weevr.telemetry.trace"),
    ("LoomTrace", "weevr.telemetry.trace"),
    ("ExecutionSpan", "weevr.telemetry.span"),
    ("SpanEvent", "weevr.telemetry.span"),
    ("LogEvent", "weevr.telemetry.events"),
    ("ValidationResult", "weevr.telemetry.results"),
    ("AssertionResult", "weevr.telemetry.results"),
    ("ExportResult", "weevr.telemetry.results"),
    ("ColumnSetResult", "weevr.telemetry.results"),
    ("HookResult", "weevr.telemetry.payloads"),
    ("LookupResult", "weevr.telemetry.payloads"),
    ("GateResult", "weevr.telemetry.payloads"),
]


def _generate_inventory() -> dict[str, dict[str, Any]]:
    inventory: dict[str, dict[str, Any]] = {}
    for name, module in _MODELS:
        cls = getattr(importlib.import_module(module), name)
        inventory[name] = {"module": module, "fields": sorted(cls.model_fields)}
    # ThreadResult and RunResult are pinned for their ``warnings`` field only: it is the
    # one field of theirs the telemetry reshape moves (warnings become diagnostics).
    inventory["ThreadResult"] = {"module": "weevr.engine.result", "fields": ["warnings"]}
    from weevr.engine.result import ThreadResult
    from weevr.result import RunResult

    assert "warnings" in ThreadResult.model_fields

    assert "warnings" in RunResult.__slots__
    inventory["RunResult"] = {"module": "weevr.result", "fields": ["warnings"]}
    return dict(sorted(inventory.items()))


def test_public_field_inventory() -> None:
    _check_json(INVENTORY, _generate_inventory())


# ---------------------------------------------------------------------------
# Span-structure goldens (Spark)
# ---------------------------------------------------------------------------


def _span_structure(spans: list[ExecutionSpan]) -> list[dict[str, Any]]:
    by_id = {s.span_id: s.name for s in spans}
    rows = [
        {
            "name": s.name,
            "parent": by_id.get(s.parent_span_id) if s.parent_span_id else None,
            "status": str(s.status),
            "attribute_keys": sorted(s.attributes),
            "events": sorted(
                [{"name": e.name, "attribute_keys": sorted(e.attributes)} for e in s.events],
                key=lambda e: e["name"],
            ),
        }
        for s in spans
    ]
    return sorted(rows, key=lambda r: (r["name"], r["parent"] or ""))


def _thread_trace(tel: Any) -> ThreadTrace:
    return ThreadTrace(span=tel.span, telemetry=tel)


def _weave_trace(tel: Any) -> WeaveTrace:
    return WeaveTrace(
        span=tel.span,
        threads={n: _thread_trace(t) for n, t in tel.thread_telemetry.items()},
    )


def _loom_trace(tel: Any) -> LoomTrace:
    return LoomTrace(
        span=tel.span,
        weaves={n: _weave_trace(w) for n, w in tel.weave_telemetry.items()},
    )


# ---------------------------------------------------------------------------
# Normalization for rendered output
# ---------------------------------------------------------------------------

_SUBS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"/[^\s\"'<>]*pytest-[^\s\"'<>]*"), "<TMP>"),
    # Truncated tmp paths ("…9/characterization0/x") lose the pytest- prefix.
    (re.compile(rf"[^\s\"'<>]*{_TMP_BASENAME}\d+/"), "<TMP>/"),
    (re.compile(r"\b[0-9a-f]{32}\b"), "<TRACE_ID>"),
    (re.compile(r"\b[0-9a-f]{16}\b"), "<SPAN_ID>"),
    (re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?"), "<TS>"),
    (re.compile(r"\b\d+(\.\d+)?\s?(ms|s|m|h)\b"), "<DUR>"),
    (re.compile(r"\b\d+m \d+s\b"), "<DUR>"),
]


_SVG = re.compile(r"<svg.*?</svg>", re.DOTALL)
_SVG_NUM_ATTR = re.compile(r'="-?\d+(\.\d+)?"')


def _normalize(text: str) -> str:
    # Timeline bars are positioned from durations: blank numeric attributes inside SVG.
    text = _SVG.sub(lambda m: _SVG_NUM_ATTR.sub('="N"', m.group(0)), text)
    for pattern, repl in _SUBS:
        text = pattern.sub(repl, text)
    return text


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
        telemetry=t_res.telemetry,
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
        telemetry=w_res.telemetry,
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
        telemetry=l_res.telemetry,
        thread_models=l_threads,
    )
    runs["_collectors"] = collectors
    return runs


@pytest.fixture(scope="module")
def runs(spark: Any, tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    base = tmp_path_factory.mktemp(_TMP_BASENAME)

    def tmp_delta_path(name: str) -> str:
        p = base / name
        p.mkdir(parents=True, exist_ok=True)
        return str(p)

    return _build_runs(spark, tmp_delta_path)


@pytest.mark.spark
@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_span_structure(runs: dict[str, Any], root: str) -> None:
    tel = runs[root].telemetry
    trace = {"thread": _thread_trace, "weave": _weave_trace, "loom": _loom_trace}[root](tel)
    _check_json(GOLDENS / f"spans_{root}.json", _span_structure(trace.to_spans()))


@pytest.mark.spark
@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_collector_span_structure(runs: dict[str, Any], root: str) -> None:
    spans = runs["_collectors"][root].get_spans()
    _check_json(GOLDENS / f"collector_spans_{root}.json", _span_structure(spans))


@pytest.mark.spark
@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_render_summary(runs: dict[str, Any], root: str) -> None:
    _check_text(GOLDENS / f"summary_{root}.txt", _normalize(str(runs[root].summary())) + "\n")


@pytest.mark.spark
@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_render_html(runs: dict[str, Any], root: str) -> None:
    from weevr.engine.display import render_result_html

    _check_text(GOLDENS / f"html_{root}.html", _normalize(render_result_html(runs[root])) + "\n")
