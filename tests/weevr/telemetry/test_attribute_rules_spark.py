"""The attribute rule over real runs: published attributes, no secrets, no row values.

Threads, a weave and a loom run through ``Context.run`` on local Spark. A
known secret is registered and written into a filter literal, a hook log
message and a failing step's expression (so it reaches an error message);
a distinctive value sits in the source rows. Every output a run serializes —
``telemetry.json``, the run summary, and records built from the tree — must
hold neither, and every emitted attribute must be published at its tier.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from documents import loom_body, weave_body, write_document, write_project
from spark_helpers import create_delta_table
from telemetry_attributes import attribute_problems, tree_measurements
from weevr.telemetry.attributes import apply_record_rules
from weevr.telemetry.record import EventName, SeverityNumber, TelemetryRecord
from weevr.telemetry.redaction import KNOWN_SECRETS, Redactor
from weevr.telemetry.serialize import to_json_line
from weevr.telemetry.tree import ThreadNode

pytestmark = pytest.mark.spark

SECRET = "Kx9-known-secret-4471"
ROW_VALUE = "ROWVAL-7f3e9b2c"


@pytest.fixture(scope="module")
def secret() -> Any:
    KNOWN_SECRETS.register(SECRET)
    yield SECRET
    KNOWN_SECRETS.discard(SECRET)


def _project(tmp_path: Path, spark: Any) -> Path:
    source = str(tmp_path / "src")
    create_delta_table(
        spark,
        source,
        [{"id": 1, "code": "a", "payload": ROW_VALUE}, {"id": 2, "code": "b", "payload": "x"}],
    )
    root = write_project(tmp_path / "p")
    write_document(
        root / "good.thread",
        {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": source}},
            "steps": [
                {"filter": {"expr": f"code != '{SECRET}'"}},
                {"derive": {"columns": {"flag": f"code = '{SECRET}'"}}},
            ],
            "target": {"path": str(tmp_path / "good_out")},
            "pre_steps": [{"type": "log_message", "message": f"starting {SECRET}"}],
        },
    )
    write_document(
        root / "bad.thread",
        {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": source}},
            "steps": [{"filter": {"expr": f"no_such_column = '{SECRET}'"}}],
            "target": {"path": str(tmp_path / "bad_out")},
        },
    )
    write_document(root / "w.weave", weave_body([{"ref": "good.thread"}, {"ref": "bad.thread"}]))
    write_document(root / "nightly.loom", loom_body([{"ref": "w.weave"}]))
    return root


def _threads(node: Any) -> list[ThreadNode]:
    if isinstance(node, ThreadNode):
        return [node]
    children = getattr(node, "weaves", None) or getattr(node, "threads", {})
    return [thread for child in children.values() for thread in _threads(child)]


def _record_lines(result: Any) -> list[str]:
    """Records a run's tree yields — its diagnostics and planned steps — as JSON lines."""
    redactor = Redactor()
    records = [TelemetryRecord.from_diagnostic(d) for d in result.telemetry.all_diagnostics()]
    for thread in _threads(result.telemetry.root):
        for step in thread.steps:
            records.append(
                TelemetryRecord.create(
                    EventName.STEP_PLANNED,
                    {
                        "weevr.node.path": thread.span.name,
                        "weevr.step.index": step.index,
                        "weevr.step.type": step.type,
                        "weevr.step.scope": step.scope,
                        "weevr.step.label": step.label,
                        "weevr.step.settings": step.settings,
                    },
                    severity=SeverityNumber.DEBUG,
                )
            )
    return [to_json_line(apply_record_rules(r, redactor=redactor)) for r in records]


@pytest.fixture(scope="module")
def runs(spark: Any, tmp_path_factory: pytest.TempPathFactory, secret: str) -> dict[str, Any]:
    from weevr import Context

    context = Context(spark, _project(tmp_path_factory.mktemp("attribute_rules"), spark))
    return {
        "thread": context.run("good.thread"),
        "failed_thread": context.run("bad.thread"),
        "weave": context.run("w.weave"),
        "loom": context.run("nightly.loom"),
    }


RUN_NAMES = ["thread", "failed_thread", "weave", "loom"]


@pytest.mark.parametrize("name", RUN_NAMES)
def test_emitted_attributes_are_published(runs: dict[str, Any], name: str) -> None:
    telemetry = runs[name].telemetry
    assert telemetry is not None
    problems = attribute_problems(
        spans=telemetry.to_spans(), measurements=tree_measurements(telemetry.root)
    )
    assert problems == []


@pytest.mark.parametrize("name", RUN_NAMES)
def test_no_output_holds_a_secret_or_a_row_value(runs: dict[str, Any], name: str) -> None:
    result = runs[name]
    assert result.telemetry is not None
    assert result.run_summary is not None
    outputs = {
        "telemetry.json": result.telemetry.model_dump_json(),
        "run summary": result.run_summary.model_dump_json(),
        "records": "\n".join(_record_lines(result)),
    }
    for where, text in outputs.items():
        assert SECRET not in text, where
        assert ROW_VALUE not in text, where


def test_the_secret_reached_the_places_it_is_masked_in(runs: dict[str, Any]) -> None:
    """Guard against a vacuous pass: the secret was in the config, error and hook paths."""
    good = runs["thread"].telemetry.root
    assert "[REDACTED]" in good.steps[0].settings["expr"]
    events = [e for s in good.to_spans() for e in s.events]
    assert any("[REDACTED]" in str(e.attributes) for e in events)
    failed = runs["failed_thread"]
    assert failed.status == "failure"
    assert "[REDACTED]" in (failed.telemetry.root.error or "")


WATERMARK = 918273645
"""A distinctive high-water mark: run state, allowed in telemetry.json only."""


def _bounded_values(telemetry: Any) -> list[str]:
    """Every span attribute, link attribute and metric label value of a run, as text."""
    values: list[str] = []
    for span in telemetry.to_spans():
        values += [str(v) for v in span.attributes.values()]
        values += [str(v) for link in span.links for v in link.attributes.values()]
    values += [str(v) for m in tree_measurements(telemetry.root) for v in m.labels.values()]
    return values


def test_watermark_values_stay_off_spans_links_and_labels(spark: Any, tmp_path: Path) -> None:
    """Watermark values are run state: in the tree's watermark fields, never tier 1."""
    from weevr import Context

    source = str(tmp_path / "wm_src")
    create_delta_table(spark, source, [{"id": 1, "seq": 5}, {"id": 2, "seq": WATERMARK}])
    root = write_project(tmp_path / "wm")
    write_document(
        root / "inc.thread",
        {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": source}},
            "target": {"path": str(tmp_path / "wm_out")},
            "write": {"mode": "append"},
            "load": {
                "mode": "incremental_watermark",
                "watermark_column": "seq",
                "watermark_type": "int",
            },
        },
    )
    context = Context(spark, root)
    first = context.run("inc.thread")
    second = context.run("inc.thread")
    for result in (first, second):
        assert result.status == "success"
        assert result.telemetry is not None
        assert not any(str(WATERMARK) in value for value in _bounded_values(result.telemetry))
    assert first.telemetry.root.watermark_new_value == str(WATERMARK)
    assert second.telemetry.root.watermark_previous_value == str(WATERMARK)
    assert str(WATERMARK) in second.telemetry.model_dump_json()
