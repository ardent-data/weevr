"""The records a sink receives, per run mode and root kind.

A thread, a weave over it and a downstream thread, and a loom over the weave
run through ``Context.run`` in every mode with a recording sink at level
``debug``. Goldens (``event_sequence_<root>.json``) hold each mode's record
sequence, reduced to event, node path, action or step, and outcome; ids,
times and paths are left out. Regenerate with ``WEEVR_REGEN_GOLDENS=1``.
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from pyspark.sql import SparkSession

from documents import write_document, write_project
from telemetry_attributes import attribute_problems
from telemetry_goldens import GOLDENS
from weevr.context import Context
from weevr.telemetry.dispatch import SinkDispatcher
from weevr.telemetry.record import EventName, TelemetryRecord, validate_record
from weevr.telemetry.summary import RunSummary

pytestmark = pytest.mark.spark

REGEN = os.environ.get("WEEVR_REGEN_GOLDENS") == "1"
MODES = ("validate", "plan", "preview", "execute")
ROOTS = {"thread": "a.thread", "weave": "w.weave", "loom": "l.loom"}


class RecordingSink:
    """Keeps every call; raises in the phases named in ``fail_in``."""

    def __init__(self, level: str = "debug", fail_in: tuple[str, ...] = ()) -> None:
        self.name = "recording"
        self.level = level
        self.fail_in = fail_in
        self.records: list[TelemetryRecord] = []
        self.opened: list[Any] = []
        self.closed: list[RunSummary] = []

    def open(self, run: Any) -> None:
        self.opened.append(run)
        if "open" in self.fail_in:
            raise RuntimeError("open failed")

    def emit(self, record: TelemetryRecord) -> None:
        if "emit" in self.fail_in:
            raise RuntimeError("emit failed")
        self.records.append(record)

    def close(self, summary: RunSummary) -> None:
        self.closed.append(summary)
        if "close" in self.fail_in:
            raise RuntimeError("close failed")


def _row(record: TelemetryRecord) -> str:
    """One record reduced to what the sequence golden compares."""
    a = record.attributes
    event = record.event_name.value
    status = f" -> {a['weevr.status']}" if "weevr.status" in a else ""
    if record.event_name in (EventName.RUN_STARTED, EventName.RUN_COMPLETED):
        return f"{event} {a['weevr.mode']} {a['weevr.config.kind']}{status}"
    if record.event_name in (EventName.NODE_STARTED, EventName.NODE_COMPLETED):
        progress = ""
        if "weevr.progress.ordinal" in a:
            progress = f" [{a['weevr.progress.ordinal']}/{a.get('weevr.progress.total', '?')}]"
        return f"{event} {a['weevr.node.path']}{progress}{status}"
    if record.event_name in (EventName.ACTION_STARTED, EventName.ACTION_COMPLETED):
        return f"{event} {a['weevr.node.path']} {a['weevr.action.name']}{status}"
    if record.event_name in (EventName.STEP_PLANNED, EventName.STEP_STATS):
        step = f"{a['weevr.step.scope']}.{a['weevr.step.index']}:{a['weevr.step.type']}"
        return f"{event} {a['weevr.node.path']} {step}"
    return f"{event} {a['weevr.diagnostic.code']} {a.get('weevr.node.path', '-')}"


def _thread(name: str, source: Path, target: Path, **extra: str) -> str:
    text = (
        'config_version: "2.0"\n'
        f"name: {name}\n"
        f'sources:\n  main:\n    type: delta\n    alias: "{source}"\n'
        "steps:\n  - filter:\n      expr: id > 0\n"
        f'target:\n  path: "{target}"\n'
        "write:\n  mode: overwrite\n"
    )
    return text + "".join(extra.values())


@pytest.fixture(scope="module")
def project(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("event_sequence")
    tables = base / "tables"
    rows = [(1, "x"), (2, "y")]
    # Every table exists up front, so validate and preview see the same world in any order.
    for name in ("src", "out_a", "out_b"):
        spark.createDataFrame(rows, ["id", "v"]).write.format("delta").save(str(tables / name))
    root = write_project(base / "events.weevr")
    assertion = "assertions:\n  - type: row_count\n    min: 1\n    severity: warn\n"
    write_document(
        root / "a.thread",
        _thread("a", tables / "src", tables / "out_a", assertions=assertion),
    )
    write_document(root / "b.thread", _thread("b", tables / "out_a", tables / "out_b"))
    gate = (
        "post_steps:\n  - type: quality_gate\n    check: row_count_delta\n"
        f'    target: "delta.`{tables / "out_b"}`"\n    max_decrease_pct: 100.0\n'
        "    on_failure: warn\n"
    )
    write_document(
        root / "w.weave",
        'config_version: "2.0"\nthreads:\n  - ref: a.thread\n  - ref: b.thread\n' + gate,
    )
    write_document(root / "l.loom", 'config_version: "2.0"\nweaves:\n  - ref: w.weave\n')
    return root


@pytest.fixture(scope="module")
def runs(spark: SparkSession, project: Path) -> dict[tuple[str, str], dict[str, Any]]:
    """Every root kind in every mode, each with its own recording sink."""
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for root, path in ROOTS.items():
        for mode in MODES:
            sink = RecordingSink()
            result = Context(spark, str(project), sinks=[sink]).run(path, mode=mode)
            out[(root, mode)] = {"sink": sink, "result": result}
    return out


def _check_golden(path: Path, actual: Any) -> None:
    text = json.dumps(actual, indent=2) + "\n"
    if REGEN:
        path.write_text(text, encoding="utf-8")
        pytest.skip(f"golden regenerated: {path.name}")
    assert path.exists(), f"missing golden {path}; run with WEEVR_REGEN_GOLDENS=1"
    assert text == path.read_text(encoding="utf-8")


@pytest.mark.parametrize("root", list(ROOTS))
def test_event_sequence_golden(runs: dict[tuple[str, str], Any], root: str) -> None:
    # E112 (a preview sample capture that failed) depends on whether pandas is installed.
    sequences = {
        mode: [
            _row(r)
            for r in runs[(root, mode)]["sink"].records
            if r.attributes.get("weevr.diagnostic.code") != "E112"
        ]
        for mode in MODES
    }
    _check_golden(GOLDENS / f"event_sequence_{root}.json", sequences)


@pytest.mark.parametrize("root", list(ROOTS))
@pytest.mark.parametrize("mode", MODES)
def test_every_record_conforms(runs: dict[tuple[str, str], Any], root: str, mode: str) -> None:
    records = runs[(root, mode)]["sink"].records
    assert [p for r in records for p in validate_record(r)] == []
    assert attribute_problems(records=records) == []


@pytest.mark.parametrize("root", list(ROOTS))
@pytest.mark.parametrize("mode", MODES)
def test_a_run_opens_and_closes_once(
    runs: dict[tuple[str, str], Any], root: str, mode: str
) -> None:
    run = runs[(root, mode)]
    sink, result = run["sink"], run["result"]
    assert [o.mode for o in sink.opened] == [mode]
    (summary,) = sink.closed
    assert (summary.mode, summary.status, summary.config_kind) == (mode, result.status, root)
    events = [r.event_name for r in sink.records]
    assert events[0] is EventName.RUN_STARTED
    assert events[-1] is EventName.RUN_COMPLETED
    assert {r.trace_id for r in sink.records} == {sink.opened[0].trace_id}


@pytest.mark.parametrize("root", list(ROOTS))
def test_execute_records_join_the_tree(runs: dict[tuple[str, str], Any], root: str) -> None:
    run = runs[(root, "execute")]
    sink, result = run["sink"], run["result"]
    assert result.status == "success"
    assert result.run_summary.sink_errors == 0
    spans = {s.span_id: s for s in result.telemetry.to_spans()}
    assert {r.trace_id for r in sink.records} == {result.telemetry.trace_id}
    scoped = [r for r in sink.records if r.span_id is not None]
    assert scoped
    assert all(r.span_id in spans for r in scoped)
    # Every node of the tree has its measurements, and node_completed carries them.
    completed = [r for r in sink.records if r.event_name is EventName.NODE_COMPLETED]
    assert all(r.attributes["weevr.measurements"] for r in completed)
    assert result.telemetry.root.measurements


def test_root_node_started_carries_param_provenance(runs: dict[tuple[str, str], Any]) -> None:
    sink = runs[("loom", "execute")]["sink"]
    started = [r for r in sink.records if r.event_name is EventName.NODE_STARTED]
    assert "weevr.param_provenance" in started[0].attributes
    assert all("weevr.param_provenance" not in r.attributes for r in started[1:])


def test_unspanned_spark_work_has_action_records(runs: dict[tuple[str, str], Any]) -> None:
    sink = runs[("weave", "execute")]["sink"]
    actions = {
        r.attributes["weevr.action.name"]
        for r in sink.records
        if r.event_name is EventName.ACTION_COMPLETED
    }
    assert {"assert", "snapshot:row_count_delta", "write"} <= actions


@pytest.mark.parametrize("phase", ["open", "emit", "close"])
def test_a_failing_sink_never_fails_the_run(spark: SparkSession, project: Path, phase: str) -> None:
    bad, good = RecordingSink(fail_in=(phase,)), RecordingSink()
    result = Context(spark, str(project), sinks=[bad, good]).run("w.weave")
    assert result.status == "success"
    assert result.run_summary.sink_errors == 1
    assert [d.code for d in result.telemetry.root.diagnostics] == ["E120"]
    assert "E120" in [d.code for d in result.run_summary.diagnostics]
    assert [r.event_name for r in good.records][-1] is EventName.RUN_COMPLETED


def test_step_stats_follow_the_switch(spark: SparkSession, project: Path, tmp_path: Path) -> None:
    counted = _project_with(project, tmp_path / "counted.weevr", "telemetry:\n  step_rows: true\n")
    sink = RecordingSink(level="standard")
    assert Context(spark, str(counted), sinks=[sink]).run("a.thread").status == "success"
    rows = [_row(r) for r in sink.records]
    assert "step_stats a main.0:filter" in rows
    assert rows.index("step_stats a main.0:filter") < rows.index(
        "node_completed a [1/1] -> success"
    )
    # A standard sink gets no step_planned records.
    assert not [r for r in sink.records if r.event_name is EventName.STEP_PLANNED]
    stats = next(r for r in sink.records if r.event_name is EventName.STEP_STATS)
    assert (stats.attributes["weevr.step.rows_in"], stats.attributes["weevr.step.rows_out"]) == (
        2,
        2,
    )


@pytest.mark.parametrize(
    ("telemetry", "counted"),
    [
        ("", False),
        ("telemetry:\n  step_rows: true\n", True),
        ("telemetry:\n  level: verbose\n", True),
        ("telemetry:\n  level: verbose\n  step_rows: false\n", False),
    ],
    ids=["default", "step_rows", "verbose", "verbose_but_off"],
)
def test_step_rows_follow_the_config(
    spark: SparkSession, project: Path, tmp_path: Path, telemetry: str, counted: bool
) -> None:
    root = _project_with(project, tmp_path / "step_rows.weevr", telemetry)
    result = Context(spark, str(root)).run("a.thread")
    assert result.status == "success"
    [step] = result.telemetry.root.steps
    if counted:
        assert (step.rows_in, step.rows_out) == (2, 2)
    else:
        assert (step.rows_in, step.rows_out) == (None, None)


def test_a_verbose_level_override_counts_step_rows(
    spark: SparkSession, project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WEEVR_LOG_LEVEL", "verbose")
    result = Context(spark, str(project)).run("a.thread")
    assert result.status == "success"
    [step] = result.telemetry.root.steps
    assert (step.rows_in, step.rows_out) == (2, 2)


def test_a_node_record_failure_never_fails_the_run(spark: SparkSession, project: Path) -> None:
    sink = RecordingSink()
    with patch.object(SinkDispatcher, "_identity", side_effect=RuntimeError("bug")):
        result = Context(spark, str(project), sinks=[sink]).run("w.weave")
    assert result.status == "success"
    assert result.run_summary.sink_errors == 0
    assert len(sink.closed) == 1
    events = {r.event_name for r in sink.records}
    assert EventName.NODE_STARTED not in events
    assert EventName.ACTION_COMPLETED in events


def _project_with(project: Path, dest: Path, telemetry: str) -> Path:
    """A copy of the event project whose ``weevr.yaml`` declares ``telemetry``."""
    shutil.copytree(project, dest)
    (dest / "weevr.yaml").write_text(
        (project / "weevr.yaml").read_text(encoding="utf-8") + telemetry, encoding="utf-8"
    )
    return dest


@pytest.mark.parametrize("root", list(ROOTS))
def test_spans_off_streams_the_same_records_without_a_tree(
    spark: SparkSession,
    project: Path,
    runs: dict[tuple[str, str], Any],
    tmp_path: Path,
    root: str,
) -> None:
    spanless = _project_with(project, tmp_path / "spanless.weevr", "telemetry:\n  spans: false\n")
    sink = RecordingSink()
    result = Context(spark, str(spanless), sinks=[sink]).run(ROOTS[root])
    assert result.status == "success"
    assert result.telemetry is None
    expected = [_row(r) for r in runs[(root, "execute")]["sink"].records]
    assert [_row(r) for r in sink.records] == expected


def test_a_spanless_weave_under_a_loom_with_spans_still_streams(
    spark: SparkSession, project: Path, runs: dict[tuple[str, str], Any], tmp_path: Path
) -> None:
    root = _project_with(project, tmp_path / "weave_spanless.weevr", "")
    weave = root / "w.weave"
    weave.write_text(
        weave.read_text(encoding="utf-8") + "telemetry:\n  spans: false\n", encoding="utf-8"
    )
    sink = RecordingSink()
    result = Context(spark, str(root), sinks=[sink]).run("l.loom")
    assert result.status == "success"
    assert result.telemetry is not None
    assert result.telemetry.root.weaves == {}
    expected = [_row(r) for r in runs[("loom", "execute")]["sink"].records]
    assert [_row(r) for r in sink.records] == expected


@pytest.mark.parametrize("mode", ["execute", "validate"])
def test_redaction_off_streams_one_warning(
    spark: SparkSession, project: Path, tmp_path: Path, mode: str
) -> None:
    root = _project_with(project, tmp_path / "unredacted.weevr", "telemetry:\n  redact: false\n")
    sink = RecordingSink()
    result = Context(spark, str(root), sinks=[sink]).run("w.weave", mode=mode)
    streamed = [r for r in sink.records if r.attributes.get("weevr.diagnostic.code") == "E123"]
    assert len(streamed) == 1
    assert [d.code for d in result._run_time_diagnostics()].count("E123") == 1
    if mode == "execute":
        assert "E123" in [d.code for d in result.run_summary.diagnostics]


def test_redaction_on_raises_no_warning(runs: dict[tuple[str, str], Any]) -> None:
    for run in runs.values():
        codes = [r.attributes.get("weevr.diagnostic.code") for r in run["sink"].records]
        assert "E123" not in codes
