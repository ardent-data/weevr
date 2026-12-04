"""Action spans: a thread's span has a child span wherever Spark runs work.

The span tree is loom → weave → thread → action spans. Action spans mark
source reads (``read:<alias>``), lookup materialization
(``lookup:materialize:<name>``), ``with:`` CTEs (``cte:<name>``), hook steps
(``hook:<phase>:<type>[:<name>]``), column-set resolution
(``column_set:resolve:<name>``), validation (``validation``), the target
write (``write``) and exports (``export:<name>``). Pipeline steps get no span:
they are lazy, so a span around one would time plan building, not work.

Goldens (``action_spans_<root>.json``) record the span structure of an execute
run per root kind; regenerate with ``WEEVR_REGEN_GOLDENS=1``. Validate, plan
and preview record no spans.
"""

from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from documents import write_document, write_project
from spark_helpers import create_delta_table
from telemetry_goldens import GOLDENS, NODE_SPAN_PREFIXES, span_structure

pytestmark = pytest.mark.spark

REGEN = os.environ.get("WEEVR_REGEN_GOLDENS") == "1"

# Tier-1 attribute keys an action span may carry: config-defined names, enums
# and counts. Never paths, expressions, parameter values or error text.
ACTION_ATTRIBUTE_KEYS = frozenset(
    {
        # read:<alias>
        "weevr.source.alias",
        "weevr.source.type",
        "weevr.lookup.name",
        "weevr.load.mode",
        # validation
        "weevr.validation.rule_count",
        "weevr.rows.quarantined",
        # write
        "weevr.write.mode",
        "weevr.write.route",
        "weevr.rows.written",
        # export:<name>
        "weevr.export.name",
        "weevr.export.type",
        "weevr.export.status",
        # cte:<name>
        "from",
        "row_count",
        "step_count",
        # hook:<phase>:...
        "hook.phase",
        "hook.step_type",
        "hook.step_index",
        "hook.step_name",
        # lookup:materialize:<name>
        "lookup.name",
        "lookup.strategy",
        "lookup.row_count",
        "lookup.key_columns",
        "lookup.value_columns",
        "lookup.filter_applied",
        "lookup.unique_key_checked",
        # column_set:resolve:<name>
        "column_set.name",
        "column_set.source_type",
        "column_set.mappings_loaded",
        "column_set.skipped",
    }
)


def _check_golden(path: Path, actual: Any) -> None:
    text = json.dumps(actual, indent=2, sort_keys=True) + "\n"
    if REGEN:
        path.write_text(text, encoding="utf-8")
        pytest.skip(f"golden regenerated: {path.name}")
    assert path.exists(), f"missing golden {path}; run with WEEVR_REGEN_GOLDENS=1"
    assert text == path.read_text(encoding="utf-8")


def _action_spans(spans: list[Any]) -> list[Any]:
    return [s for s in spans if not s.name.startswith(NODE_SPAN_PREFIXES)]


def _children(spans: list[Any], parent_name: str) -> set[str]:
    by_id = {s.span_id: s.name for s in spans}
    return {s.name for s in spans if by_id.get(s.parent_span_id) == parent_name}


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _thread_a(path: Any, prefix: str, spark: Any) -> Any:
    """Two sources, a lookup-bound source, a CTE, validation, hooks and an export."""
    from weevr.model.thread import Thread

    main = path(f"{prefix}_main")
    side = path(f"{prefix}_side")
    codes = path(f"{prefix}_codes")
    tgt = path(f"{prefix}_a_tgt")
    create_delta_table(spark, main, [{"id": 1, "v": 10}, {"id": 2, "v": -5}, {"id": 3, "v": 7}])
    create_delta_table(spark, side, [{"id": 1, "w": "a"}, {"id": 3, "w": "c"}])
    create_delta_table(spark, codes, [{"id": 1, "code": "x"}])
    return Thread.model_validate(
        {
            "name": f"{prefix}_a",
            "config_version": "2.0",
            "sources": {
                "main": {"type": "delta", "alias": main},
                "side": {"type": "delta", "alias": side},
                "cd": {"lookup": "codes"},
            },
            "lookups": {
                "codes": {"source": {"type": "delta", "alias": codes}, "materialize": True}
            },
            "column_sets": {"cs": {"param": "cs_map"}},
            "with": {"pos": {"from": "main", "steps": [{"filter": {"expr": "id > 0"}}]}},
            "steps": [
                {"union": {"sources": ["pos"]}},
                {"join": {"source": "side", "on": [{"left": "id", "right": "id"}], "type": "left"}},
            ],
            "validations": [{"rule": "v > 0", "severity": "error", "name": "pos"}],
            "target": {"path": tgt},
            "exports": [{"name": "snap", "type": "parquet", "path": path(f"{prefix}_snap")}],
            "pre_steps": [{"type": "log_message", "name": "hello", "message": "start"}],
            "post_steps": [
                {
                    "type": "quality_gate",
                    "check": "row_count",
                    "target": f"delta.`{tgt}`",
                    "min_count": 1,
                }
            ],
        }
    )


def _weave(path: Any, prefix: str, spark: Any) -> tuple[Any, dict[str, Any]]:
    """Thread A, and thread B over A's target with a materialized and an on-demand lookup."""
    from weevr.model.thread import Thread
    from weevr.model.weave import Weave

    thread_a = _thread_a(path, prefix, spark)
    labels = path(f"{prefix}_labels")
    tags = path(f"{prefix}_tags")
    create_delta_table(spark, labels, [{"id": 1, "label": "x"}])
    create_delta_table(spark, tags, [{"id": 3, "tag": "t"}])
    thread_b = Thread.model_validate(
        {
            "name": f"{prefix}_b",
            "config_version": "2.0",
            "sources": {
                "main": {"type": "delta", "alias": thread_a.target.path},
                "lk": {"lookup": "labels"},
                "tg": {"lookup": "tags"},
            },
            "steps": [
                {"join": {"source": "lk", "on": [{"left": "id", "right": "id"}], "type": "left"}},
                {"join": {"source": "tg", "on": [{"left": "id", "right": "id"}], "type": "left"}},
            ],
            "target": {"path": path(f"{prefix}_b_tgt")},
        }
    )
    weave = Weave.model_validate(
        {
            "config_version": "2.0",
            "name": f"{prefix}_weave",
            "threads": [thread_a.name, thread_b.name],
            "lookups": {
                "labels": {"source": {"type": "delta", "alias": labels}, "materialize": True},
                "tags": {"source": {"type": "delta", "alias": tags}},
            },
            "pre_steps": [{"type": "log_message", "message": "starting"}],
            "post_steps": [
                {
                    "type": "quality_gate",
                    "check": "row_count",
                    "target": f"delta.`{thread_b.target.path}`",
                    "min_count": 1,
                }
            ],
        }
    )
    return weave, {thread_a.name: thread_a, thread_b.name: thread_b}


PARAMS = {"cs_map": {"w": "w2"}}


@pytest.fixture(scope="module")
def collectors(spark: Any, tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Run a thread, a weave and a loom; return each run's root collector."""
    from weevr.engine.executor import execute_thread
    from weevr.engine.planner import build_plan
    from weevr.engine.runner import execute_loom, execute_weave
    from weevr.model.loom import Loom
    from weevr.telemetry.collector import SpanCollector
    from weevr.telemetry.span import generate_trace_id

    base = tmp_path_factory.mktemp("action_spans")

    def path(name: str) -> str:
        p = base / name
        p.mkdir(parents=True, exist_ok=True)
        return str(p)

    out: dict[str, Any] = {}

    thread = _thread_a(path, "t", spark)
    out["thread"] = SpanCollector(generate_trace_id())
    res = execute_thread(spark, thread, collector=out["thread"], resolved_params=PARAMS)
    assert res.status == "success"

    weave, threads = _weave(path, "w", spark)
    plan = build_plan(weave.name, threads, list(weave.threads), lookups=dict(weave.lookups or {}))
    out["weave"] = SpanCollector(generate_trace_id())
    w_res = execute_weave(
        spark,
        plan,
        threads,
        collector=out["weave"],
        params=PARAMS,
        pre_steps=weave.pre_steps,
        post_steps=weave.post_steps,
        lookups=dict(weave.lookups or {}),
    )
    assert w_res.status == "success", w_res

    l_weave, l_threads = _weave(path, "l", spark)
    loom = Loom.model_validate({"name": "l_loom", "config_version": "2.0", "weaves": ["l_weave"]})
    created: list[Any] = []

    class _RecordingCollector(SpanCollector):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            created.append(self)

    with patch("weevr.engine.runner.SpanCollector", _RecordingCollector):
        l_res = execute_loom(
            spark, loom, {"l_weave": l_weave}, {"l_weave": l_threads}, params=PARAMS
        )
    assert l_res.status == "success", l_res
    out["loom"] = created[0]
    out["_loom_result"] = l_res
    return out


# ---------------------------------------------------------------------------
# Execute mode — goldens and structure per root kind
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_action_span_golden(collectors: dict[str, Any], root: str) -> None:
    """The execute run's full span structure per root kind."""
    spans = collectors[root].get_spans()
    _check_golden(GOLDENS / f"action_spans_{root}.json", span_structure(spans))


@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_thread_a_has_a_span_per_action(collectors: dict[str, Any], root: str) -> None:
    spans = collectors[root].get_spans()
    prefix = root[0]
    assert _children(spans, f"thread:{prefix}_a") == {
        "column_set:resolve:cs",
        "lookup:materialize:codes",
        "hook:pre:log_message:hello",
        "read:main",
        "read:side",
        "cte:pos",
        "validation",
        "write",
        "export:snap",
        "hook:post:quality_gate",
    }


@pytest.mark.parametrize("root", ["weave", "loom"])
def test_thread_b_reads_its_lookup_bound_sources(collectors: dict[str, Any], root: str) -> None:
    """A materialized lookup is served from cache (no read); an on-demand one is read."""
    spans = collectors[root].get_spans()
    prefix = root[0]
    assert _children(spans, f"thread:{prefix}_b") == {"read:main", "read:tg", "write"}
    assert "lookup:materialize:labels" in _children(spans, f"weave:{prefix}_weave")


@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_no_step_spans(collectors: dict[str, Any], root: str) -> None:
    assert not [s for s in collectors[root].get_spans() if s.name.startswith("step:")]


@pytest.mark.parametrize("root", ["thread", "weave", "loom"])
def test_action_span_attributes_are_tier_one(collectors: dict[str, Any], root: str) -> None:
    for span in _action_spans(collectors[root].get_spans()):
        extra = set(span.attributes) - ACTION_ATTRIBUTE_KEYS
        assert not extra, f"{span.name} carries {sorted(extra)}"


def test_action_span_attribute_values(collectors: dict[str, Any]) -> None:
    by_name = {s.name: s for s in collectors["thread"].get_spans()}
    assert by_name["read:main"].attributes == {
        "weevr.source.alias": "main",
        "weevr.source.type": "delta",
        "weevr.load.mode": "full",
    }
    assert by_name["validation"].attributes == {
        "weevr.validation.rule_count": 1,
        "weevr.rows.quarantined": 2,
    }
    assert by_name["write"].attributes == {
        "weevr.write.mode": "overwrite",
        "weevr.write.route": "standard",
        "weevr.rows.written": 4,
    }
    assert by_name["export:snap"].attributes == {
        "weevr.export.name": "snap",
        "weevr.export.type": "parquet",
        "weevr.export.status": "success",
    }


def test_loom_tree_carries_action_spans_as_thread_child_spans(collectors: dict[str, Any]) -> None:
    """The action spans land in the thread node's child_spans and in to_spans()."""
    from weevr.telemetry.tree import RunTelemetry

    root = collectors["_loom_result"].telemetry
    thread_a = root.weaves["l_weave"].threads["l_a"]
    names = {s.name for s in thread_a.child_spans}
    assert {"read:main", "validation", "write", "export:snap", "cte:pos"} <= names
    all_names = {s.name for s in RunTelemetry(trace_id=root.span.trace_id, root=root).to_spans()}
    assert names <= all_names


# ---------------------------------------------------------------------------
# Failures
# ---------------------------------------------------------------------------


def _single_thread(path: Any, spark: Any, **extra: Any) -> Any:
    from weevr.model.thread import Thread

    src = path("fail_src")
    create_delta_table(spark, src, [{"id": 1, "v": 10}])
    return Thread.model_validate(
        {
            "name": "f",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": src}},
            "target": {"path": path("fail_tgt")},
            **extra,
        }
    )


def _run_failing(spark: Any, thread: Any) -> list[Any]:
    from weevr.engine.executor import execute_thread
    from weevr.errors.exceptions import WeevError
    from weevr.telemetry.collector import SpanCollector
    from weevr.telemetry.span import generate_trace_id

    collector = SpanCollector(generate_trace_id())
    with pytest.raises(WeevError):
        execute_thread(spark, thread, collector=collector)
    return collector.get_spans()


def test_failed_cte_finishes_its_span_as_error(spark: Any, tmp_delta_path: Any) -> None:
    thread = _single_thread(
        tmp_delta_path,
        spark,
        **{"with": {"bad": {"from": "main", "steps": [{"filter": {"expr": "nope > 0"}}]}}},
    )
    spans = {s.name: s for s in _run_failing(spark, thread)}
    cte = spans["cte:bad"]
    assert str(cte.status) == "ERROR"
    assert cte.status_message
    assert cte.parent_span_id == spans["thread:f"].span_id
    assert str(spans["thread:f"].status) == "ERROR"


def test_fatal_validation_finishes_the_validation_span_as_error(
    spark: Any, tmp_delta_path: Any
) -> None:
    thread = _single_thread(
        tmp_delta_path,
        spark,
        validations=[{"rule": "v < 0", "severity": "fatal", "name": "neg"}],
    )
    spans = {s.name: s for s in _run_failing(spark, thread)}
    assert str(spans["validation"].status) == "ERROR"
    assert spans["validation"].status_message
    assert "write" not in spans


def test_failed_read_finishes_the_read_span_as_error(spark: Any, tmp_delta_path: Any) -> None:
    from weevr.model.thread import Thread

    thread = Thread.model_validate(
        {
            "name": "f",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": tmp_delta_path("no_table")}},
            "target": {"path": tmp_delta_path("fail_tgt")},
        }
    )
    spans = {s.name: s for s in _run_failing(spark, thread)}
    assert str(spans["read:main"].status) == "ERROR"
    assert spans["read:main"].status_message


# ---------------------------------------------------------------------------
# Load modes with eager reads
# ---------------------------------------------------------------------------


def test_cdc_window_read_is_a_read_span(spark: Any, tmp_delta_path: Any) -> None:
    from weevr.engine.executor import execute_thread
    from weevr.model.thread import Thread
    from weevr.telemetry.collector import SpanCollector
    from weevr.telemetry.span import generate_trace_id

    src = tmp_delta_path("cdc_src")
    create_delta_table(spark, src, [{"id": 1, "name": "a", "op": "I"}])
    thread = Thread.model_validate(
        {
            "name": "c",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": src}},
            "target": {"path": tmp_delta_path("cdc_tgt")},
            "write": {"mode": "merge", "match_keys": ["id"]},
            "load": {"mode": "cdc", "cdc": {"operation_column": "op", "insert_value": "I"}},
        }
    )
    collector = SpanCollector(generate_trace_id())
    execute_thread(spark, thread, collector=collector)
    spans = {s.name: s for s in collector.get_spans()}
    assert spans["read:main"].attributes["weevr.load.mode"] == "cdc"
    assert spans["write"].attributes["weevr.write.route"] == "cdc"
    assert spans["write"].attributes["weevr.write.mode"] == "merge"


# ---------------------------------------------------------------------------
# Standalone runs through Context
# ---------------------------------------------------------------------------


def _standalone_project(tmp_path: Path, spark: Any) -> Path:
    """A project column set renamed by a standalone thread."""
    src = str(tmp_path / "src")
    create_delta_table(spark, src, [{"old_col": 1}])
    project = write_project(tmp_path / "p.weevr", column_sets={"my_mapping": {"param": "col_map"}})
    write_document(
        project / "t.thread",
        {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": src}},
            "steps": [{"rename": {"column_set": "my_mapping"}}],
            "target": {"path": str(tmp_path / "tgt")},
        },
    )
    return project


def test_standalone_thread_project_column_sets_sit_under_the_thread(
    spark: Any, tmp_path: Path
) -> None:
    from weevr import Context

    project = _standalone_project(tmp_path, spark)
    result = Context(spark, project, params={"col_map": {"old_col": "new_col"}}).run("t.thread")
    assert result.status == "success"
    assert result.telemetry is not None
    thread_node = result.telemetry.root
    names = {s.name for s in thread_node.child_spans}
    assert "column_set:resolve:my_mapping" in names
    cs = next(s for s in thread_node.child_spans if s.name == "column_set:resolve:my_mapping")
    assert cs.parent_span_id == thread_node.span.span_id


def _duplicate_column_set_project(tmp_path: Path, spark: Any) -> Path:
    """A standalone thread renaming with a project column set whose source repeats a name."""
    src = str(tmp_path / "src")
    mapping = str(tmp_path / "mapping")
    create_delta_table(spark, src, [{"old_col": 1}])
    create_delta_table(
        spark,
        mapping,
        [
            {"source_name": "old_col", "target_name": "a"},
            {"source_name": "old_col", "target_name": "b"},
        ],
    )
    project = write_project(
        tmp_path / "dup.weevr",
        column_sets={"my_mapping": {"source": {"type": "delta", "alias": mapping}}},
    )
    write_document(
        project / "t.thread",
        {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": src}},
            "steps": [{"rename": {"column_set": "my_mapping"}}],
            "target": {"path": str(tmp_path / "tgt")},
        },
    )
    return project


def test_standalone_project_column_set_config_error_keeps_its_type(
    spark: Any, tmp_path: Path
) -> None:
    """A config error resolving the thread's resources is raised as is, span ERROR."""
    from weevr import Context
    from weevr.errors.exceptions import ConfigError, ExecutionError
    from weevr.telemetry.collector import SpanCollector

    project = _duplicate_column_set_project(tmp_path, spark)
    created: list[SpanCollector] = []

    class _RecordingCollector(SpanCollector):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            created.append(self)

    with (
        patch("weevr.telemetry.collector.SpanCollector", _RecordingCollector),
        pytest.raises(ConfigError) as info,
    ):
        Context(spark, project).run("t.thread")
    assert not isinstance(info.value, ExecutionError)
    # The duplicate check raises a plain ConfigError: no diagnostic code.
    assert not info.value.diagnostics
    spans = {s.name: s for s in created[0].get_spans()}
    [thread_span] = [s for s in spans.values() if s.name.startswith("thread:")]
    assert str(thread_span.status) == "ERROR"
    assert thread_span.status_message == str(info.value)
    cs = spans["column_set:resolve:my_mapping"]
    assert str(cs.status) == "ERROR"
    assert cs.parent_span_id == thread_span.span_id


def test_cli_exits_4_on_a_standalone_project_column_set_config_error(
    spark: Any, tmp_path: Path
) -> None:
    import weevr.__main__ as cli

    project = _duplicate_column_set_project(tmp_path, spark)
    assert cli.main(["run", "t.thread", "--project", str(project)]) == 4


@pytest.mark.parametrize("mode", ["validate", "plan", "preview"])
def test_non_execute_modes_record_no_spans(spark: Any, tmp_path: Path, mode: str) -> None:
    from weevr import Context

    project = _standalone_project(tmp_path, spark)
    result = Context(spark, project, params={"col_map": {"old_col": "new_col"}}).run(
        "t.thread", mode=mode
    )
    assert result.telemetry is None


# ---------------------------------------------------------------------------
# Job description (thread-local, restored after the thread)
# ---------------------------------------------------------------------------


def test_job_description_names_the_thread_and_is_restored(spark: Any, tmp_delta_path: Any) -> None:
    """Two threads on one pool worker: each job carries its own description."""
    from pyspark import TaskContext

    from weevr.engine.executor import execute_thread
    from weevr.model.thread import Thread

    seen: list[tuple[str, str | None]] = []

    def probe(name: str) -> None:
        desc = (
            spark.range(1)
            .rdd.mapPartitions(
                lambda _: [TaskContext.get().getLocalProperty("spark.job.description")]  # type: ignore[union-attr]
            )
            .collect()[0]
        )
        seen.append((name, desc))

    def make(name: str) -> Thread:
        src = tmp_delta_path(f"{name}_src")
        create_delta_table(spark, src, [{"id": 1}])
        return Thread.model_validate(
            {
                "name": name,
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "target": {"path": tmp_delta_path(f"{name}_tgt")},
                "post_steps": [{"type": "log_message", "message": "x"}],
            }
        )

    from weevr.engine.hooks import run_hook_steps as original

    def spying_hooks(spark_: Any, steps: Any, phase: str, *args: Any, **kwargs: Any) -> Any:
        probe(f"inside:{phase}")
        return original(spark_, steps, phase, *args, **kwargs)

    def run(thread: Thread, loom: str, weave: str) -> str | None:
        execute_thread(spark, thread, loom_name=loom, weave_name=weave)
        return spark.sparkContext.getLocalProperty("spark.job.description")

    spark.sparkContext.setLocalProperty("spark.job.description", "outer")
    try:
        with (
            patch("weevr.engine.executor.run_hook_steps", spying_hooks),
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            after_one = pool.submit(run, make("one"), "lm", "wv").result()
            after_two = pool.submit(run, make("two"), "", "").result()
            pool.submit(probe, "worker-after").result()
        assert spark.sparkContext.getLocalProperty("spark.job.description") == "outer"
    finally:
        spark.sparkContext.setLocalProperty("spark.job.description", None)  # type: ignore[arg-type]

    assert seen == [
        ("inside:post", "weevr lm/wv/one"),
        ("inside:post", "weevr //two"),
        ("worker-after", None),
    ]
    assert after_one is None
    assert after_two is None
