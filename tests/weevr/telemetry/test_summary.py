"""Tests for the run summary derived from the telemetry tree."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from weevr.diagnostics import Diagnostic, Severity, diagnostic
from weevr.telemetry.results import AssertionResult, AssertionStatus, ValidationResult
from weevr.telemetry.span import ExecutionSpan, InstrumentationScope, SpanStatus
from weevr.telemetry.summary import STABILITY_KEY, ModeReason, RunSummary
from weevr.telemetry.tree import LoomNode, RunTelemetry, ThreadNode, WeaveNode

_START = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
_TRACE = "a" * 32


def _span(name: str, sid: str, *, ms: int = 100, error: bool = False) -> ExecutionSpan:
    return ExecutionSpan(
        trace_id=_TRACE,
        span_id=sid.ljust(16, "0")[:16],
        name=name,
        status=SpanStatus.ERROR if error else SpanStatus.OK,
        start_time=_START,
        end_time=_START + timedelta(milliseconds=ms),
    )


def _ok_thread(name: str, sid: str, **kwargs: object) -> ThreadNode:
    fields: dict[str, object] = {
        "status": "success",
        "rows_read": 3,
        "rows_written": 2,
        "rows_quarantined": 1,
        "load_mode": "full",
        "write_mode": "overwrite",
        "target_path": f"/t/{name}",
    }
    fields.update(kwargs)
    return ThreadNode(span=_span(f"thread:{name}", sid), **fields)  # type: ignore[arg-type]


def _failed_thread(name: str, sid: str) -> ThreadNode:
    return ThreadNode(
        span=_span(f"thread:{name}", sid, error=True),
        status="failure",
        error="ExecutionError: boom",
        diagnostics=[diagnostic("E103", "boom")],
    )


def _summary(tree: RunTelemetry | None, kind: str = "loom", **kwargs: object) -> RunSummary:
    return RunSummary.from_telemetry(
        tree,
        config_name="nightly",
        config_kind=kind,  # type: ignore[arg-type]
        **kwargs,  # type: ignore[arg-type]
    )


def _loom(status: str = "success", **weave_kwargs: object) -> RunTelemetry:
    weave = WeaveNode(
        span=_span("weave:dim", "w1"),
        status=status,  # type: ignore[arg-type]
        threads={"customer": _ok_thread("customer", "t1")},
        **weave_kwargs,  # type: ignore[arg-type]
    )
    loom = LoomNode(span=_span("loom:nightly", "l1"), status=status, weaves={"dim": weave})  # type: ignore[arg-type]
    return RunTelemetry(
        trace_id=_TRACE,
        root=loom,
        source_kind="local",
        correlation_id="job-1",
        scope=InstrumentationScope(name="weevr", version="9.9.9"),
    )


class TestIdentity:
    def test_success_run(self) -> None:
        summary = _summary(_loom(), project_id="p-1", project_name="sales", config_version="2.0")
        assert summary.version == "1"
        assert summary.run_id == _TRACE
        assert summary.correlation_id == "job-1"
        assert summary.source_kind == "local"
        assert summary.engine_version == "9.9.9"
        assert (summary.project_id, summary.project_name) == ("p-1", "sales")
        assert (summary.config_kind, summary.config_name) == ("loom", "nightly")
        assert summary.config_version == "2.0"
        assert summary.mode == "execute"
        assert summary.status == "success"
        assert summary.started_at == _START
        assert summary.duration_ms == 100
        assert summary.error is None
        assert summary.sink_errors == 0
        assert summary.artifacts == []

    def test_tree_values_win_over_keywords(self) -> None:
        summary = _summary(_loom(), source_kind="remote", engine_version="0.0.1", status="failure")
        assert summary.source_kind == "local"
        assert summary.engine_version == "9.9.9"
        assert summary.status == "success"


class TestRollups:
    def test_loom_rollups_name_paths_and_targets(self) -> None:
        summary = _summary(_loom())
        assert [w.path for w in summary.weaves] == ["nightly/dim"]
        thread = summary.threads[0]
        assert thread.path == "nightly/dim/customer"
        assert thread.weave == "dim"
        assert thread.target == "/t/customer"
        assert thread.write_mode == "overwrite"
        assert thread.mode_reason is ModeReason.FULL
        assert (thread.rows_read, thread.rows_written, thread.rows_quarantined) == (3, 2, 1)
        assert summary.totals.threads == 1
        assert summary.totals.rows_written == 2

    def test_weave_root(self) -> None:
        weave = WeaveNode(
            span=_span("weave:dim", "w1"),
            status="success",
            threads={"a": _ok_thread("a", "t1")},
        )
        summary = _summary(RunTelemetry(trace_id=_TRACE, root=weave), "weave")
        assert [w.path for w in summary.weaves] == ["nightly"]
        assert [t.path for t in summary.threads] == ["nightly/a"]

    def test_thread_root(self) -> None:
        tree = RunTelemetry(trace_id=_TRACE, root=_ok_thread("t", "t1"))
        summary = _summary(tree, "thread")
        assert summary.weaves == []
        assert [(t.path, t.weave) for t in summary.threads] == [("nightly", None)]

    def test_skipped_threads_and_weaves(self) -> None:
        tree = _loom(threads_skipped=["late", "after"], skip_reasons={"late": "1 = 0"})
        root = tree.root.model_copy(
            update={"weaves_skipped": ["facts"], "skip_reasons": {"facts": "false"}}
        )
        summary = _summary(tree.model_copy(update={"root": root}))
        skipped = {t.name: t for t in summary.threads if t.status == "skipped"}
        assert skipped["late"].skip_reason == "1 = 0"
        assert skipped["after"].skip_reason is None
        assert summary.weaves[0].threads_skipped == 2
        assert summary.weaves[1].status == "skipped"
        assert summary.weaves[1].skip_reason == "false"
        assert summary.totals.threads_skipped == 2
        assert summary.totals.weaves == 2

    def test_validation_and_assertion_counts(self) -> None:
        node = _ok_thread(
            "t",
            "t1",
            validation_results=[
                ValidationResult(
                    rule_name="pos",
                    expression="v>0",
                    on_failure="quarantine",
                    severity="error",
                    rows_passed=2,
                    rows_failed=1,
                ),
                ValidationResult(
                    rule_name="ok",
                    expression="1=1",
                    on_failure="warn",
                    severity="warn",
                    rows_passed=3,
                    rows_failed=0,
                ),
            ],
            assertion_results=[
                AssertionResult(
                    assertion_type="row_count",
                    severity="error",
                    status=AssertionStatus.FAILED,
                    details="",
                ),
                AssertionResult(
                    assertion_type="unique",
                    severity="warn",
                    status=AssertionStatus.ERRORED,
                    details="",
                ),
            ],
        )
        thread = _summary(RunTelemetry(trace_id=_TRACE, root=node), "thread").threads[0]
        assert (thread.validations_failed, thread.assertions_failed) == (1, 1)
        assert thread.assertions_errored == 1

    def test_unknown_rows_written_counted(self) -> None:
        node = _ok_thread("t", "t1", rows_written=None)
        totals = _summary(RunTelemetry(trace_id=_TRACE, root=node), "thread").totals
        assert (totals.rows_written, totals.rows_written_unknown) == (0, 1)

    @pytest.mark.parametrize(
        ("load_mode", "first_run", "reason"),
        [
            ("full", False, ModeReason.FULL),
            ("incremental_watermark", True, ModeReason.WATERMARK_FIRST_RUN),
            ("incremental_watermark", False, ModeReason.WATERMARK),
            ("incremental_parameter", False, ModeReason.PARAMETER),
            ("cdc", True, ModeReason.CDC_FIRST_RUN),
            ("cdc", False, ModeReason.CDC),
            (None, False, None),
        ],
    )
    def test_mode_reason(self, load_mode: str | None, first_run: bool, reason: object) -> None:
        node = _ok_thread("t", "t1", load_mode=load_mode, watermark_first_run=first_run)
        thread = _summary(RunTelemetry(trace_id=_TRACE, root=node), "thread").threads[0]
        assert thread.mode_reason == reason


class TestFailure:
    def test_failed_thread_fails_the_run_with_its_error(self) -> None:
        weave = WeaveNode(
            span=_span("weave:dim", "w1", error=True),
            status="partial",
            threads={"a": _ok_thread("a", "t1"), "b": _failed_thread("b", "t2")},
        )
        loom = LoomNode(
            span=_span("loom:nightly", "l1", error=True), status="failure", weaves={"dim": weave}
        )
        summary = _summary(RunTelemetry(trace_id=_TRACE, root=loom))
        assert summary.status == "failure"
        assert summary.error is not None
        assert (summary.error.path, summary.error.code) == ("nightly/dim/b", "E103")
        failed = summary.threads[1]
        assert failed.status == "failure"
        assert failed.error is not None and failed.error.code == "E103"
        assert summary.weaves[0].status == "partial"
        assert summary.weaves[0].threads_failed == 1
        assert summary.weaves[0].error is not None
        assert summary.weaves[0].error.code == "E103"

    def test_partial_run(self) -> None:
        assert _summary(_loom("partial")).status == "partial"

    def test_status_falls_back_to_the_root_span(self) -> None:
        tree = RunTelemetry(
            trace_id=_TRACE, root=ThreadNode(span=_span("thread:t", "t1", error=True))
        )
        assert _summary(tree, "thread").status == "failure"

    def test_failure_before_the_tree_existed(self) -> None:
        summary = _summary(
            None,
            status="failure",
            duration_ms=12,
            correlation_id="job-1",
            diagnostics=[diagnostic("E103", "aborted")],
        )
        assert summary.run_id is None
        assert summary.status == "failure"
        assert summary.duration_ms == 12
        assert summary.correlation_id == "job-1"
        assert summary.error is not None
        assert summary.error.code == "E103"
        assert summary.threads == []
        assert summary.diagnostic_counts.error == 1


def _gate_failed(code: str = "Q101", text: str = "soft gate") -> Diagnostic:
    return diagnostic(code, text, severity=Severity.ERROR)


class TestGateAttribution:
    """A gate that didn't stop its node is reported, never named as the failure."""

    @staticmethod
    def _run(status: str, thread: ThreadNode, **weave: object) -> RunSummary:
        node = WeaveNode(
            span=_span("weave:dim", "w1"),
            status=status,  # type: ignore[arg-type]
            threads={"customer": thread},
            **weave,  # type: ignore[arg-type]
        )
        return _summary(RunTelemetry(trace_id=_TRACE, root=node), "weave")

    def test_a_weave_gate_is_not_blamed_for_a_failed_thread(self) -> None:
        summary = self._run(
            "failure", _failed_thread("customer", "t1"), diagnostics=[_gate_failed()]
        )
        assert summary.error is not None
        assert (summary.error.code, summary.error.path) == ("E103", "nightly/customer")
        assert summary.weaves[0].error is not None
        assert summary.weaves[0].error.code == "E103"

    @pytest.mark.parametrize("code", ["Q101", "Q102"])
    def test_the_thread_gate_that_aborted_is_blamed(self, code: str) -> None:
        thread = _failed_thread("customer", "t1").model_copy(
            update={"diagnostics": [_gate_failed(code, "hard gate"), _gate_failed()]}
        )
        summary = self._run("failure", thread, diagnostics=[_gate_failed()])
        assert summary.error is not None
        assert (summary.error.code, summary.error.message) == (code, "hard gate")
        assert summary.threads[0].error == summary.error

    def test_a_thread_failure_comes_before_its_earlier_gate(self) -> None:
        thread = _failed_thread("customer", "t1")
        thread = thread.model_copy(update={"diagnostics": [*thread.diagnostics, _gate_failed()]})
        summary = self._run("failure", thread)
        assert summary.error is not None
        assert summary.error.code == "E103"

    def test_a_successful_run_with_failed_gates_has_no_error(self) -> None:
        thread = _ok_thread("customer", "t1", diagnostics=[_gate_failed()])
        summary = self._run("success", thread, diagnostics=[_gate_failed(text="other")])
        assert (summary.status, summary.error) == ("success", None)
        assert summary.threads[0].error is None
        assert summary.weaves[0].error is None
        assert summary.diagnostic_counts.error == 2

    def test_a_gate_that_stopped_the_run_before_its_tree(self) -> None:
        summary = _summary(None, status="failure", diagnostics=[_gate_failed(text="hard")])
        assert summary.error is not None
        assert (summary.error.code, summary.error.message) == ("Q101", "hard")


class TestDiagnostics:
    def test_flattened_with_paths_and_counts(self) -> None:
        tree = _loom()
        weave = tree.root.weaves["dim"]  # type: ignore[union-attr]
        thread = weave.threads["customer"].model_copy(
            update={"diagnostics": [diagnostic("E113", "timeout")]}
        )
        weave = weave.model_copy(
            update={"threads": {"customer": thread}, "diagnostics": [diagnostic("E114", "adv")]}
        )
        root = tree.root.model_copy(update={"weaves": {"dim": weave}})
        tree = tree.model_copy(
            update={"root": root, "diagnostics": [diagnostic("E115", "no match", node="nightly/x")]}
        )
        summary = _summary(tree)
        assert [(d.code, d.path) for d in summary.diagnostics] == [
            ("E115", "nightly/x"),
            ("E114", "nightly/dim"),
            ("E113", "nightly/dim/customer"),
        ]
        counts = summary.diagnostic_counts
        assert counts.warning + counts.error + counts.info == 3

    def test_equal_diagnostics_listed_once(self) -> None:
        same = diagnostic("E103", "aborted")
        tree = _loom().model_copy(update={"diagnostics": [same]})
        summary = _summary(tree, diagnostics=[same])
        assert [d.code for d in summary.diagnostics] == ["E103"]


class TestShape:
    def test_json_round_trip(self) -> None:
        summary = _summary(_loom())
        assert RunSummary.model_validate_json(summary.model_dump_json()) == summary

    def test_unknown_keys_rejected(self) -> None:
        data = json.loads(_summary(_loom()).model_dump_json())
        data["surprise"] = 1
        with pytest.raises(ValidationError):
            RunSummary.model_validate(data)

    def test_mode_reason_marked_experimental_in_schema(self) -> None:
        schema = RunSummary.model_json_schema()
        prop = schema["$defs"]["ThreadRollup"]["properties"]["mode_reason"]
        assert prop[STABILITY_KEY] == "experimental"
        assert schema["additionalProperties"] is False
