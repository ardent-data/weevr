"""Unit tests for RunResult, LoadedConfig, and ExecutionMode."""

from __future__ import annotations

import inspect
import json
from datetime import UTC, datetime
from typing import Any

import pytest

from weevr.diagnostics import diagnostic
from weevr.engine.planner import ExecutionPlan
from weevr.engine.result import ThreadResult, WeaveResult
from weevr.errors import ConfigError
from weevr.model.loom import Loom, WeaveEntry
from weevr.model.source import Source
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.weave import ThreadEntry, Weave
from weevr.result import ExecutionMode, FormattedText, LoadedConfig, PlanIssue, RunResult


class TestFormattedText:
    def test_repr_shows_raw_text(self) -> None:
        text = FormattedText("line one\nline two")
        assert repr(text) == "line one\nline two"

    def test_str_unchanged(self) -> None:
        text = FormattedText("line one\nline two")
        assert str(text) == "line one\nline two"

    def test_is_str_instance(self) -> None:
        text = FormattedText("hello")
        assert isinstance(text, str)

    def test_equality_with_str(self) -> None:
        assert FormattedText("abc") == "abc"
        assert FormattedText("") == ""

    def test_contains_operator(self) -> None:
        text = FormattedText("Status: success\nRows: 10")
        assert "success" in text
        assert "Rows" in text

    def test_split(self) -> None:
        text = FormattedText("a:b:c")
        assert text.split(":") == ["a", "b", "c"]

    def test_summary_returns_formatted_text(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="t",
            duration_ms=100,
        )
        s = result.summary()
        assert isinstance(s, FormattedText)
        assert "\n" in s
        assert "\\n" not in repr(s)

    def test_explain_empty_returns_formatted_text(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="t",
        )
        e = result.explain()
        assert isinstance(e, FormattedText)
        assert e == ""

    def test_explain_plan_mode_returns_formatted_text(self) -> None:
        plan = ExecutionPlan(
            weave_name="dimensions",
            threads=["a", "b"],
            dependencies={"a": [], "b": ["a"]},
            dependents={"a": ["b"], "b": []},
            execution_order=[["a"], ["b"]],
            cache_targets=[],
            inferred_dependencies={"a": [], "b": ["a"]},
            explicit_dependencies={"a": [], "b": []},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="dimensions",
            execution_plan=[plan],
        )
        e = result.explain()
        assert isinstance(e, FormattedText)
        assert "\n" in e
        assert "\\n" not in repr(e)


class TestExecutionMode:
    def test_values(self) -> None:
        assert ExecutionMode.EXECUTE == "execute"
        assert ExecutionMode.VALIDATE == "validate"
        assert ExecutionMode.PLAN == "plan"
        assert ExecutionMode.PREVIEW == "preview"

    def test_string_coercion(self) -> None:
        assert str(ExecutionMode.EXECUTE) == "execute"
        assert str(ExecutionMode.PREVIEW) == "preview"

    def test_membership(self) -> None:
        assert "execute" in ExecutionMode.__members__.values()
        assert "plan" in ExecutionMode.__members__.values()

    def test_from_string(self) -> None:
        assert ExecutionMode("execute") is ExecutionMode.EXECUTE
        assert ExecutionMode("preview") is ExecutionMode.PREVIEW

    def test_invalid_raises(self) -> None:
        with pytest.raises(ValueError):
            ExecutionMode("bogus")


class TestRunResult:
    def test_execute_mode(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="dim_customer",
            duration_ms=123,
        )
        assert result.status == "success"
        assert result.mode == ExecutionMode.EXECUTE
        assert result.config_type == "thread"
        assert result.config_name == "dim_customer"
        assert result.duration_ms == 123
        assert result.detail is None
        assert result.telemetry is None
        assert result.execution_plan is None
        assert result.preview_data is None
        assert result.diagnostics == []
        assert result.warnings == []

    def test_validate_mode(self) -> None:
        result = RunResult(
            status="failure",
            mode=ExecutionMode.VALIDATE,
            config_type="weave",
            config_name="dimensions",
            validation_errors=["Source 'raw' not found"],
        )
        assert result.status == "failure"
        assert result.mode == ExecutionMode.VALIDATE
        with pytest.deprecated_call(match="diagnostics"):
            assert result.validation_errors == ["Source 'raw' not found"]
        assert result.detail is None

    def test_plan_mode(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="loom",
            config_name="nightly",
            execution_plan=[],
        )
        assert result.execution_plan == []
        assert result.detail is None
        assert result.preview_data is None

    def test_preview_mode(self) -> None:
        mock_data = {"dim_customer": "mock_dataframe"}
        result = RunResult(
            status="success",
            mode=ExecutionMode.PREVIEW,
            config_type="thread",
            config_name="dim_customer",
            preview_data=mock_data,
        )
        assert result.preview_data == mock_data

    def test_warnings_default_empty(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="t",
        )
        assert result.warnings == []

    def test_warnings_lists_run_level_warnings_whatever_their_category(self) -> None:
        load_warning = diagnostic("P121", "Param 'x' is supplied but unused")
        run_config_warning = diagnostic("C315", "Warp file 'w.warp' is not used")
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="w",
            diagnostics=[load_warning],
            run_diagnostics=[
                diagnostic("E115", "No threads matched filter"),
                run_config_warning,
                diagnostic("E103", "Thread 't' failed unexpectedly: boom"),
            ],
        )
        # A config-category warning raised at run time is listed; a load
        # warning is not; errors never are.
        assert result.warnings == ["No threads matched filter", run_config_warning.message]
        assert [d.code for d in result.diagnostics] == ["P121", "E115", "C315", "E103"]

    def test_warnings_view_walks_the_tree_after_result_level(self) -> None:
        from weevr.telemetry.tree import RunTelemetry, ThreadNode, WeaveNode

        thread = ThreadNode(
            span=_span(),
            diagnostics=[
                diagnostic("Q202", "Thread 't': rule 'r' not applied"),
                diagnostic("E103", "Thread 't' failed unexpectedly: boom"),
            ],
        )
        weave = WeaveNode(span=_span(), threads={"t": thread})
        telemetry = RunTelemetry(
            trace_id="a" * 32,
            root=weave,
            diagnostics=[diagnostic("E115", "No threads matched filter in weave 'w2'")],
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="w",
            telemetry=telemetry,
            run_diagnostics=[diagnostic("E116", "Orphan warp check skipped")],
        )
        assert result.warnings == [
            "Orphan warp check skipped",
            "No threads matched filter in weave 'w2'",
            "Thread 't': rule 'r' not applied",
        ]

    def test_run_level_diagnostics_is_the_run_level_tuple(self) -> None:
        run_level = diagnostic("E116", "Orphan warp check skipped")
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="w",
            diagnostics=[diagnostic("P121", "unused")],
            run_diagnostics=[run_level],
        )
        assert result.run_level_diagnostics == (run_level,)

    def test_warnings_view_reads_thread_nodes_of_a_traceless_run(self) -> None:
        from weevr.telemetry.tree import ThreadNode

        node = ThreadNode(span=_span(), diagnostics=[diagnostic("E119", "rows unknown")])
        weave = WeaveResult(
            status="success",
            weave_name="w",
            thread_results=[
                ThreadResult(
                    status="success",
                    thread_name="t",
                    rows_written=None,
                    write_mode="append",
                    target_path="/t",
                    telemetry=node,
                )
            ],
            threads_skipped=[],
            duration_ms=1,
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="w",
            detail=weave,
        )
        assert result.warnings == ["rows unknown"]

    def _failed_weave(self) -> tuple[Any, Any]:
        from weevr.telemetry.tree import RunTelemetry, ThreadNode, WeaveNode

        error = diagnostic("E101", "Duplicate keys in batch")
        advisory = diagnostic("Q202", "Thread 'ok': rule 'r' not applied")
        failed = ThreadNode(span=_span(), diagnostics=[error])
        ok = ThreadNode(span=_span(), diagnostics=[advisory])
        detail = WeaveResult(
            status="partial",
            weave_name="w",
            thread_results=[
                ThreadResult(
                    status="failure",
                    thread_name="bad",
                    rows_written=0,
                    write_mode="",
                    target_path="",
                    telemetry=failed,
                    error="ExecutionError: Duplicate keys in batch",
                ),
                ThreadResult(
                    status="success",
                    thread_name="ok",
                    rows_written=1,
                    write_mode="append",
                    target_path="/ok",
                    telemetry=ok,
                ),
            ],
            threads_skipped=[],
            duration_ms=1,
        )
        root = WeaveNode(span=_span(), threads={"bad": failed, "ok": ok})
        return detail, RunTelemetry(trace_id="a" * 32, root=root)

    def test_node_errors_are_listed_in_diagnostics_once(self) -> None:
        detail, telemetry = self._failed_weave()
        node_error = telemetry.root.threads["bad"].diagnostics[0]
        result = RunResult(
            status="partial",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="w",
            detail=detail,
            telemetry=telemetry,
            run_diagnostics=[node_error],
        )
        assert [d.code for d in result.diagnostics] == ["E101"]
        assert result.warnings == ["Thread 'ok': rule 'r' not applied"]

    def test_diagnostics_is_a_view_not_assignable(self) -> None:
        load_warning = diagnostic("P121", "Param 'x' is supplied but unused")
        supplied = [load_warning]
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="t",
            diagnostics=supplied,
        )
        result.diagnostics.append(diagnostic("E115", "x"))
        result.warnings.append("x")
        assert result.diagnostics == [load_warning]
        assert result.warnings == []
        assert supplied == [load_warning]
        with pytest.raises(AttributeError):
            result.diagnostics = []  # type: ignore[misc]

    def test_round_tripped_errors_are_listed_once(self) -> None:
        """Equal-but-not-identical diagnostics (read back from JSON) are listed once."""
        from weevr.diagnostics import Diagnostic
        from weevr.engine.display import render_result_html
        from weevr.telemetry.tree import RunTelemetry

        detail, telemetry = self._failed_weave()
        node_error = telemetry.root.threads["bad"].diagnostics[0]
        load_warning = diagnostic("P121", "Param 'x' is supplied but unused")
        stored = json.loads(json.dumps([node_error.to_dict(), load_warning.to_dict()]))
        restored_tree = RunTelemetry.model_validate_json(telemetry.model_dump_json())
        restored = [Diagnostic.from_dict(d) for d in stored]
        assert restored[0] == node_error
        assert restored[0] is not node_error
        result = RunResult(
            status="partial",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="w",
            detail=detail,
            telemetry=restored_tree,
            diagnostics=restored,
        )
        assert [d.code for d in result.diagnostics] == ["E101", "P121"]
        errors_section = result.summary().split("Errors:")[1]
        assert errors_section.count("E101") == 1
        assert render_result_html(result).count("E101 duplicate-batch-keys") == 1

    def test_summary_lists_a_node_error_once(self) -> None:
        detail, telemetry = self._failed_weave()
        result = RunResult(
            status="partial",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="w",
            detail=detail,
            telemetry=telemetry,
        )
        assert [d.code for d in result.diagnostics] == ["E101"]
        s = result.summary()
        assert s.count("E101") == 1
        assert "[bad]" not in s
        assert s.count("Q202") == 1

    def test_failed_thread_without_a_node_keeps_its_error_text(self) -> None:
        detail = ThreadResult(
            status="failure",
            thread_name="bad",
            rows_written=0,
            write_mode="",
            target_path="",
            error="overlap",
        )
        result = RunResult(
            status="failure",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="bad",
            detail=detail,
        )
        assert "[bad] overlap" in result.summary()

    def test_warnings_is_read_only_and_ctor_takes_no_warnings(self) -> None:
        result = RunResult(
            status="success", mode=ExecutionMode.EXECUTE, config_type="thread", config_name="t"
        )
        with pytest.raises(AttributeError):
            result.warnings = ["x"]  # type: ignore[misc]
        assert "warnings" not in inspect.signature(RunResult).parameters

    def test_summary_lists_error_diagnostics_outside_validate(self) -> None:
        result = RunResult(
            status="failure",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="t",
            run_diagnostics=[diagnostic("E103", "Thread 't' failed unexpectedly: boom")],
        )
        s = result.summary()
        assert "Errors:" in s
        assert "E103 execution-failed: Thread 't' failed unexpectedly: boom" in s
        assert "Warnings:" not in s

    def test_summary_lists_tree_warnings_with_codes(self) -> None:
        from weevr.telemetry.tree import RunTelemetry, ThreadNode

        node = ThreadNode(span=_span(), diagnostics=[diagnostic("E119", "rows unknown")])
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="t",
            telemetry=RunTelemetry(trace_id="a" * 32, root=node),
        )
        s = result.summary()
        assert "Warnings:" in s
        assert "E119 rows-written-unknown: rows unknown" in s
        assert s.count("rows unknown") == 1

    def test_summary_execute_thread(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="dim_customer",
            duration_ms=1200,
        )
        s = result.summary()
        assert "Status: success" in s
        assert "thread:dim_customer" in s
        assert "1.2s" in s

    def test_summary_execute_thread_with_detail(self) -> None:
        from weevr.engine.result import ThreadResult

        detail = ThreadResult(
            status="success",
            thread_name="dim_customer",
            rows_written=1234,
            write_mode="overwrite",
            target_path="/data/dim_customer",
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="dim_customer",
            duration_ms=800,
            detail=detail,
        )
        s = result.summary()
        assert "1,234 written" in s

    def test_summary_execute_thread_unknown_rows(self) -> None:
        from weevr.engine.result import ThreadResult

        detail = ThreadResult(
            status="success",
            thread_name="dim_customer",
            rows_written=None,
            write_mode="append",
            target_path="/data/dim_customer",
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="dim_customer",
            duration_ms=800,
            detail=detail,
        )
        s = result.summary()
        assert "unknown" in s
        assert "0 written" not in s

    def test_summary_execute_weave_sums_known_rows(self) -> None:
        from weevr.engine.result import ThreadResult, WeaveResult

        def _tr(name: str, rows: int | None) -> ThreadResult:
            return ThreadResult(
                status="success",
                thread_name=name,
                rows_written=rows,
                write_mode="append",
                target_path=f"/data/{name}",
            )

        weave = WeaveResult(
            status="success",
            weave_name="dims",
            thread_results=[_tr("a", 10), _tr("b", None), _tr("c", 5)],
            threads_skipped=[],
            duration_ms=100,
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="dims",
            duration_ms=100,
            detail=weave,
            run_diagnostics=[
                diagnostic("E119", "Thread 'b': rows written could not be attributed")
            ],
        )
        s = result.summary()
        assert "15 written" in s
        assert "Warnings:" in s

    def test_summary_validate_success(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.VALIDATE,
            config_type="weave",
            config_name="dimensions",
        )
        s = result.summary()
        assert "validate" in s
        assert "\u2713" in s  # checkmark

    def test_summary_validate_failure(self) -> None:
        result = RunResult(
            status="failure",
            mode=ExecutionMode.VALIDATE,
            config_type="thread",
            config_name="dim_customer",
            diagnostics=[diagnostic("S101", "Source 'raw' not found: /data/raw", node="t")],
        )
        s = result.summary()
        assert "Errors:" in s
        assert "S101 source-not-found: Source 'raw' not found" in s

    def test_summary_plan(self) -> None:
        plan = ExecutionPlan(
            weave_name="dimensions",
            threads=["dim_product", "dim_customer"],
            dependencies={"dim_customer": ["dim_product"]},
            dependents={"dim_product": ["dim_customer"]},
            execution_order=[["dim_product"], ["dim_customer"]],
            cache_targets=[],
            inferred_dependencies={},
            explicit_dependencies={"dim_customer": ["dim_product"]},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="dimensions",
            execution_plan=[plan],
        )
        s = result.summary()
        assert "plan" in s
        assert "Execution order:" in s
        assert "dim_product" in s
        assert "dim_customer" in s

    def test_summary_preview(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.PREVIEW,
            config_type="thread",
            config_name="dim_customer",
        )
        s = result.summary()
        assert "preview" in s
        assert "thread:dim_customer" in s

    def test_summary_with_warnings(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="dims",
            run_diagnostics=[diagnostic("E115", "No threads matched filter")],
        )
        s = result.summary()
        assert "Warnings:" in s
        assert "No threads matched filter" in s

    def test_summary_duration_formatting(self) -> None:
        # Milliseconds
        r1 = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="t",
            duration_ms=500,
        )
        assert "500ms" in r1.summary()

        # Seconds
        r2 = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="t",
            duration_ms=2100,
        )
        assert "2.1s" in r2.summary()

        # Minutes
        r3 = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="t",
            duration_ms=135000,
        )
        assert "2m" in r3.summary()

    def test_partial_status(self) -> None:
        result = RunResult(
            status="partial",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="dims",
        )
        assert result.status == "partial"

    def test_summary_execute_thread_with_error(self) -> None:
        from weevr.engine.result import ThreadResult

        detail = ThreadResult(
            status="failure",
            thread_name="dim_customer",
            rows_written=0,
            write_mode="",
            target_path="",
            error="Source path not found: /data/raw_customers",
        )
        result = RunResult(
            status="failure",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="dim_customer",
            duration_ms=50,
            detail=detail,
        )
        s = result.summary()
        assert "Errors:" in s
        assert "[dim_customer] Source path not found: /data/raw_customers" in s

    def test_summary_execute_weave_with_thread_errors(self) -> None:
        from weevr.engine.result import ThreadResult, WeaveResult

        detail = WeaveResult(
            status="partial",
            weave_name="dims",
            thread_results=[
                ThreadResult(
                    status="success",
                    thread_name="dim_product",
                    rows_written=50,
                    write_mode="overwrite",
                    target_path="/data/dim_product",
                ),
                ThreadResult(
                    status="failure",
                    thread_name="dim_customer",
                    rows_written=0,
                    write_mode="",
                    target_path="",
                    error="Column 'email' not found",
                ),
            ],
            threads_skipped=[],
            duration_ms=200,
        )
        result = RunResult(
            status="partial",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="dims",
            duration_ms=200,
            detail=detail,
        )
        s = result.summary()
        assert "Errors:" in s
        assert "[dim_customer] Column 'email' not found" in s
        assert "dim_product" not in s.split("Errors:")[1]

    def test_summary_execute_loom_with_thread_errors(self) -> None:
        from weevr.engine.result import LoomResult, ThreadResult, WeaveResult

        detail = LoomResult(
            status="partial",
            loom_name="nightly",
            weave_results=[
                WeaveResult(
                    status="success",
                    weave_name="dims",
                    thread_results=[
                        ThreadResult(
                            status="success",
                            thread_name="dim_product",
                            rows_written=100,
                            write_mode="overwrite",
                            target_path="/data/dim_product",
                        ),
                    ],
                    threads_skipped=[],
                    duration_ms=100,
                ),
                WeaveResult(
                    status="failure",
                    weave_name="facts",
                    thread_results=[
                        ThreadResult(
                            status="failure",
                            thread_name="fact_orders",
                            rows_written=0,
                            write_mode="",
                            target_path="",
                            error="Bad Request: file not found",
                        ),
                    ],
                    threads_skipped=["fact_revenue"],
                    duration_ms=50,
                ),
            ],
            duration_ms=150,
        )
        result = RunResult(
            status="partial",
            mode=ExecutionMode.EXECUTE,
            config_type="loom",
            config_name="nightly",
            duration_ms=150,
            detail=detail,
        )
        s = result.summary()
        assert "Errors:" in s
        assert "[fact_orders] Bad Request: file not found" in s

    def test_summary_execute_no_errors_when_all_succeed(self) -> None:
        from weevr.engine.result import ThreadResult, WeaveResult

        detail = WeaveResult(
            status="success",
            weave_name="dims",
            thread_results=[
                ThreadResult(
                    status="success",
                    thread_name="dim_product",
                    rows_written=50,
                    write_mode="overwrite",
                    target_path="/data/dim_product",
                ),
            ],
            threads_skipped=[],
            duration_ms=100,
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="dims",
            duration_ms=100,
            detail=detail,
        )
        s = result.summary()
        assert "Errors:" not in s


class TestSummaryPlanEnriched:
    """Tests for enriched plan summary with cache markers and footer counts."""

    def _make_plan_result(
        self,
        *,
        cache_targets: list[str] | None = None,
        lookup_schedule: dict[int, list[str]] | None = None,
    ) -> RunResult:
        plan = ExecutionPlan(
            weave_name="dimensions",
            threads=["a", "b", "c"],
            dependencies={"a": [], "b": ["a"], "c": ["b"]},
            dependents={"a": ["b"], "b": ["c"], "c": []},
            execution_order=[["a"], ["b"], ["c"]],
            cache_targets=cache_targets or [],
            inferred_dependencies={"a": [], "b": ["a"], "c": ["b"]},
            explicit_dependencies={"a": [], "b": [], "c": []},
            lookup_schedule=lookup_schedule,
        )
        return RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="dimensions",
            execution_plan=[plan],
        )

    def test_summary_plan_cache_markers(self) -> None:
        result = self._make_plan_result(cache_targets=["a"])
        s = result.summary()
        assert "a*" in s
        assert "b*" not in s

    def test_summary_plan_no_cache(self) -> None:
        result = self._make_plan_result()
        s = result.summary()
        assert "*" not in s

    def test_summary_plan_footer_counts(self) -> None:
        result = self._make_plan_result(
            cache_targets=["a"],
            lookup_schedule={0: ["ext"]},
        )
        s = result.summary()
        assert "3 threads" in s
        assert "1 cached" in s
        assert "1 lookups" in s

    def test_summary_plan_footer_no_lookups(self) -> None:
        result = self._make_plan_result(cache_targets=["a"])
        s = result.summary()
        assert "3 threads" in s
        assert "1 cached" in s
        assert "lookups" not in s

    def test_summary_plan_footer_with_lookups(self) -> None:
        result = self._make_plan_result(
            lookup_schedule={0: ["ext1", "ext2"]},
        )
        s = result.summary()
        assert "2 lookups" in s


class TestExplain:
    """Tests for the explain() method on RunResult."""

    def _make_plan(
        self,
        *,
        threads: list[str] | None = None,
        dependencies: dict[str, list[str]] | None = None,
        execution_order: list[list[str]] | None = None,
        cache_targets: list[str] | None = None,
        lookup_schedule: dict[int, list[str]] | None = None,
        inferred_dependencies: dict[str, list[str]] | None = None,
        explicit_dependencies: dict[str, list[str]] | None = None,
        weave_name: str = "dimensions",
    ) -> ExecutionPlan:
        t = threads or ["a", "b", "c"]
        deps = dependencies or {"a": [], "b": ["a"], "c": ["b"]}
        dependents: dict[str, list[str]] = {n: [] for n in t}
        for name, upstream in deps.items():
            for u in upstream:
                if name not in dependents.get(u, []):
                    dependents.setdefault(u, []).append(name)
        return ExecutionPlan(
            weave_name=weave_name,
            threads=t,
            dependencies=deps,
            dependents=dependents,
            execution_order=execution_order or [["a"], ["b"], ["c"]],
            cache_targets=cache_targets or [],
            inferred_dependencies=inferred_dependencies or {n: deps.get(n, []) for n in t},
            explicit_dependencies=explicit_dependencies or {n: [] for n in t},
            lookup_schedule=lookup_schedule,
        )

    def _make_result(
        self,
        plans: list[ExecutionPlan],
        *,
        config_type: str = "weave",
        config_name: str = "dimensions",
    ) -> RunResult:
        return RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type=config_type,
            config_name=config_name,
            execution_plan=plans,
        )

    def test_explain_non_plan_mode(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="test",
        )
        assert result.explain() == ""

    @pytest.mark.parametrize(
        ("write", "line"),
        [
            ({}, "write: update_when=columns_differ (default)"),
            ({"update_when": "always"}, "write: update_when=always (declared)"),
            (
                {"mode": "overwrite", "match_keys": None, "scope": {"where": "p = 1"}},
                "write: scope=where p = 1",
            ),
            (
                {"mode": "overwrite", "match_keys": None, "scope": {"columns": ["p", "q"]}},
                "write: scope=[p, q]",
            ),
            ({"on_match": "ignore"}, None),
        ],
    )
    def test_explain_says_when_a_merge_updates_a_row(
        self, write: dict[str, str], line: str | None
    ) -> None:
        thread = Thread.model_validate(
            {
                "name": "a",
                "config_version": "2.0",
                "sources": {"s": {"type": "delta", "alias": "x.y"}},
                "target": {"alias": "x.z"},
                "write": {"mode": "merge", "match_keys": ["id"], **write},
            }
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="thread",
            config_name="a",
            thread_models={"a": thread},
        )
        found = [text.strip() for text in result.explain().splitlines() if "write:" in text]
        assert found == ([line] if line else [])

    def test_explain_execution_order(self) -> None:
        plan = self._make_plan()
        result = self._make_result([plan])
        text = result.explain()
        assert "Execution order:" in text
        assert "1. [a]" in text
        assert "2. [b]" in text
        assert "3. [c]" in text

    def test_explain_dependencies_inferred(self) -> None:
        plan = self._make_plan()
        result = self._make_result([plan])
        text = result.explain()
        assert "b \u2190 a (inferred)" in text

    def test_explain_dependencies_explicit(self) -> None:
        plan = self._make_plan(
            inferred_dependencies={"a": [], "b": [], "c": []},
            explicit_dependencies={"a": [], "b": ["a"], "c": ["b"]},
        )
        result = self._make_result([plan])
        text = result.explain()
        assert "b \u2190 a (explicit)" in text

    def test_explain_dependencies_mixed(self) -> None:
        plan = self._make_plan(
            threads=["a", "b", "c"],
            dependencies={"a": [], "b": [], "c": ["a", "b"]},
            execution_order=[["a", "b"], ["c"]],
            inferred_dependencies={"a": [], "b": [], "c": ["a"]},
            explicit_dependencies={"a": [], "b": [], "c": ["b"]},
        )
        result = self._make_result([plan])
        text = result.explain()
        assert "a (inferred)" in text
        assert "b (explicit)" in text

    def test_explain_dependencies_none(self) -> None:
        plan = self._make_plan()
        result = self._make_result([plan])
        text = result.explain()
        assert "a  (none)" in text

    def test_explain_cache_targets(self) -> None:
        plan = self._make_plan(cache_targets=["a"])
        result = self._make_result([plan])
        text = result.explain()
        assert "Cache targets:" in text
        assert "a  1 consumer: b" in text

    def test_explain_cache_targets_omitted(self) -> None:
        plan = self._make_plan()
        result = self._make_result([plan])
        text = result.explain()
        assert "Cache targets:" not in text

    def test_explain_lookup_schedule(self) -> None:
        plan = self._make_plan(lookup_schedule={0: ["ext_ref"]})
        result = self._make_result([plan])
        text = result.explain()
        assert "Lookup schedule:" in text
        assert "before group 0: ext_ref" in text

    def test_explain_lookup_schedule_omitted(self) -> None:
        plan = self._make_plan()
        result = self._make_result([plan])
        text = result.explain()
        assert "Lookup schedule:" not in text

    def test_explain_thread_detail(self) -> None:
        plan = self._make_plan(threads=["a"], execution_order=[["a"]])

        class _FakeSource:
            type = "delta"
            alias = "raw/customers"
            path = None

        class _FakeTarget:
            alias = None
            path = "/data/curated/customers"

        class _FakeThread:
            sources = {"main": _FakeSource()}
            target = _FakeTarget()
            steps: list[Any] = []

        result = self._make_result([plan])
        result.thread_models = {"a": _FakeThread()}
        text = result.explain()
        assert "Thread detail:" in text
        assert "delta:raw/customers" in text
        assert "/data/curated/customers" in text
        assert "0 steps" in text

    def test_explain_thread_detail_with_joins(self) -> None:
        plan = self._make_plan(threads=["a"], execution_order=[["a"]])

        class _FakeJoinStep:
            join = True

        class _FakeOtherStep:
            rename = True

        class _FakeSource:
            type = "delta"
            alias = "raw/data"
            path = None

        class _FakeTarget:
            alias = "out/data"
            path = None

        class _FakeThread:
            sources = {"main": _FakeSource()}
            target = _FakeTarget()
            steps = [_FakeJoinStep(), _FakeOtherStep(), _FakeJoinStep()]

        result = self._make_result([plan])
        result.thread_models = {"a": _FakeThread()}
        text = result.explain()
        assert "3 steps" in text
        assert "2 joins" in text

    def test_explain_thread_detail_singular(self) -> None:
        """Verify singular 'step' and 'join' when count is 1."""
        plan = self._make_plan(threads=["a"], execution_order=[["a"]])

        class _FakeJoinStep:
            join = True

        class _FakeSource:
            type = "delta"
            alias = "raw/data"
            path = None

        class _FakeTarget:
            alias = "out/data"
            path = None

        class _FakeThread:
            sources = {"main": _FakeSource()}
            target = _FakeTarget()
            steps = [_FakeJoinStep()]

        result = self._make_result([plan])
        result.thread_models = {"a": _FakeThread()}
        text = result.explain()
        assert "1 step," in text
        assert "1 join" in text
        assert "1 steps" not in text
        assert "1 joins" not in text

    def test_explain_thread_detail_missing(self) -> None:
        plan = self._make_plan()
        result = self._make_result([plan])
        text = result.explain()
        assert "Thread detail:" not in text

    def test_explain_loom_header(self) -> None:
        plan = self._make_plan()
        result = self._make_result([plan], config_type="loom", config_name="nightly")
        text = result.explain()
        assert "Loom: nightly" in text
        assert "1 weaves" in text

    def test_explain_multi_weave(self) -> None:
        plan1 = self._make_plan(weave_name="dims")
        plan2 = self._make_plan(weave_name="facts")
        result = self._make_result([plan1, plan2], config_type="loom", config_name="nightly")
        text = result.explain()
        assert "Plan: dims" in text
        assert "Plan: facts" in text
        assert "2 weaves" in text

    def test_explain_thread_detail_with_sub_pipelines(self) -> None:
        """Thread with with_ block shows sub-pipelines section."""
        plan = self._make_plan(threads=["sales"], execution_order=[["sales"]])

        class _FakeFilterStep:
            pass

        _FakeFilterStep.__name__ = "FilterStep"

        class _FakeAggregateStep:
            pass

        _FakeAggregateStep.__name__ = "AggregateStep"

        class _FakeCTE:
            from_ = "bi"
            steps = [_FakeFilterStep(), _FakeAggregateStep()]

        class _FakeSource:
            type = "delta"
            alias = "raw/sales"
            path = None

        class _FakeTarget:
            alias = "out/sales"
            path = None

        class _FakeThread:
            sources = {"main": _FakeSource()}
            target = _FakeTarget()
            steps: list[Any] = []
            with_ = {"discounts": _FakeCTE()}

        result = self._make_result([plan])
        result.thread_models = {"sales": _FakeThread()}
        text = result.explain()
        assert "sub-pipelines:" in text
        assert "discounts \u2190 bi" in text
        assert "2 steps" in text
        assert "filter" in text
        assert "aggregate" in text

    def test_explain_thread_detail_sub_pipelines_singular_step(self) -> None:
        """CTE with a single step uses 'step' (singular)."""
        plan = self._make_plan(threads=["t"], execution_order=[["t"]])

        class _FakeJoinStep:
            pass

        _FakeJoinStep.__name__ = "JoinStep"

        class _FakeCTE:
            from_ = "pf"
            steps = [_FakeJoinStep()]

        class _FakeSource:
            type = "delta"
            alias = "raw/t"
            path = None

        class _FakeTarget:
            alias = "out/t"
            path = None

        class _FakeThread:
            sources = {"main": _FakeSource()}
            target = _FakeTarget()
            steps: list[Any] = []
            with_ = {"ranked": _FakeCTE()}

        result = self._make_result([plan])
        result.thread_models = {"t": _FakeThread()}
        text = result.explain()
        assert "1 step (join)" in text
        assert "1 steps" not in text

    def test_explain_thread_detail_multiple_ctes(self) -> None:
        """Multiple CTEs are each listed in the sub-pipelines section."""
        plan = self._make_plan(threads=["sales"], execution_order=[["sales"]])

        class _FakeFilterStep:
            pass

        _FakeFilterStep.__name__ = "FilterStep"

        class _FakeAggregateStep:
            pass

        _FakeAggregateStep.__name__ = "AggregateStep"

        class _FakeDeriveStep:
            pass

        _FakeDeriveStep.__name__ = "DeriveStep"

        class _FakeCTE1:
            from_ = "bi"
            steps = [_FakeFilterStep(), _FakeAggregateStep()]

        class _FakeCTE2:
            from_ = "pf"
            steps = [_FakeFilterStep(), _FakeDeriveStep()]

        class _FakeSource:
            type = "delta"
            alias = "raw/sales"
            path = None

        class _FakeTarget:
            alias = "out/sales"
            path = None

        class _FakeThread:
            sources = {"main": _FakeSource()}
            target = _FakeTarget()
            steps: list[Any] = []
            with_ = {"discounts": _FakeCTE1(), "taxes": _FakeCTE2()}

        result = self._make_result([plan])
        result.thread_models = {"sales": _FakeThread()}
        text = result.explain()
        assert "discounts \u2190 bi" in text
        assert "taxes \u2190 pf" in text

    def test_explain_names_steps_as_the_config_does(self) -> None:
        """A step type of several words keeps its underscores."""
        fields = {"a": {"path": "$.a", "type": "int"}}
        steps = [
            {"variant_extract": {"column": "body", "fields": fields}},
            {"fill_null": {"columns": {"a": 0}}},
        ]
        thread = Thread.model_validate(
            {
                "name": "sales",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": "raw.sales"}},
                "with": {"typed": {"from": "main", "steps": steps}},
                "target": {"alias": "out.sales"},
            }
        )
        plan = self._make_plan(threads=["sales"], execution_order=[["sales"]])
        result = self._make_result([plan])
        result.thread_models = {"sales": thread}
        assert "(variant_extract, fill_null)" in result.explain()

    def test_explain_thread_detail_no_sub_pipelines_omitted(self) -> None:
        """Thread without with_ block produces no sub-pipelines section."""
        plan = self._make_plan(threads=["a"], execution_order=[["a"]])

        class _FakeSource:
            type = "delta"
            alias = "raw/a"
            path = None

        class _FakeTarget:
            alias = "out/a"
            path = None

        class _FakeThread:
            sources = {"main": _FakeSource()}
            target = _FakeTarget()
            steps: list[Any] = []
            with_ = None

        result = self._make_result([plan])
        result.thread_models = {"a": _FakeThread()}
        text = result.explain()
        assert "sub-pipelines:" not in text


class TestReprHtml:
    """Tests for _repr_html_() on RunResult."""

    def test_repr_html_execute_mode(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="test",
            duration_ms=1200,
        )
        html_out = result._repr_html_()
        assert html_out is not None
        assert "Execution Summary" in html_out
        assert "success" in html_out
        assert "weave" in html_out
        assert "test" in html_out

    def test_repr_html_validate_mode(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.VALIDATE,
            config_type="weave",
            config_name="test",
        )
        html_out = result._repr_html_()
        assert html_out is not None
        assert "Validation Summary" in html_out
        assert "\u2713" in html_out  # checkmarks for passed

    def test_repr_html_validate_with_errors(self) -> None:
        result = RunResult(
            status="failure",
            mode=ExecutionMode.VALIDATE,
            config_type="weave",
            config_name="test",
            diagnostics=[diagnostic("S101", "Missing source: raw_customers")],
        )
        html_out = result._repr_html_()
        assert html_out is not None
        assert "failure" in html_out
        assert "Missing source: raw_customers" in html_out

    def test_repr_html_preview_mode(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.PREVIEW,
            config_type="weave",
            config_name="test",
        )
        html_out = result._repr_html_()
        assert html_out is not None
        assert "Preview Summary" in html_out

    def test_repr_html_execute_with_thread_results(self) -> None:
        tr1 = ThreadResult(
            status="success",
            thread_name="dim_customer",
            rows_written=1500,
            write_mode="overwrite",
            target_path="Tables/dim_customer",
        )
        tr2 = ThreadResult(
            status="failure",
            thread_name="fact_orders",
            rows_written=0,
            write_mode="append",
            target_path="Tables/fact_orders",
            error="Column 'order_id' not found in source",
        )
        detail = WeaveResult(
            status="partial",
            weave_name="pipeline",
            thread_results=[tr1, tr2],
            threads_skipped=[],
            duration_ms=3200,
        )
        result = RunResult(
            status="partial",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="pipeline",
            duration_ms=3200,
            detail=detail,
        )
        html_out = result._repr_html_()
        assert html_out is not None
        assert "Threads" in html_out
        assert "dim_customer" in html_out
        assert "fact_orders" in html_out
        assert "1,500" in html_out
        assert "overwrite" in html_out
        assert "Column &#x27;order_id&#x27; not found in source" in html_out
        assert "Errors" in html_out

    def test_repr_html_execute_escapes_html(self) -> None:
        tr = ThreadResult(
            status="failure",
            thread_name="<script>x</script>",
            rows_written=0,
            write_mode="overwrite",
            target_path="Tables/<b>bad</b>",
            error="<img onerror=alert(1)>",
        )
        result = RunResult(
            status="failure",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="test",
            duration_ms=100,
            detail=tr,
        )
        html_out = result._repr_html_()
        assert html_out is not None
        assert "<script>" not in html_out
        assert "<b>bad</b>" not in html_out
        assert "<img" not in html_out

    def test_repr_html_plan_mode(self) -> None:
        plan = ExecutionPlan(
            weave_name="dims",
            threads=["a", "b"],
            dependencies={"a": [], "b": ["a"]},
            dependents={"a": ["b"], "b": []},
            execution_order=[["a"], ["b"]],
            cache_targets=[],
            inferred_dependencies={"a": [], "b": ["a"]},
            explicit_dependencies={"a": [], "b": []},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="dims",
            execution_plan=[plan],
        )
        html_out = result._repr_html_()
        assert html_out is not None
        assert "<svg" in html_out
        assert "Plan Summary" in html_out

    def test_repr_html_plan_mode_summary_table(self) -> None:
        plan = ExecutionPlan(
            weave_name="dims",
            threads=["a"],
            dependencies={"a": []},
            dependents={"a": []},
            execution_order=[["a"]],
            cache_targets=[],
            inferred_dependencies={"a": []},
            explicit_dependencies={"a": []},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="dims",
            execution_plan=[plan],
        )
        html_out = result._repr_html_()
        assert html_out is not None
        assert "PLANNED" not in html_out  # status is "success"
        assert "success" in html_out
        assert "1 threads" in html_out

    def test_repr_html_escapes_user_strings(self) -> None:
        plan = ExecutionPlan(
            weave_name="<script>alert(1)</script>",
            threads=["<b>bold</b>"],
            dependencies={"<b>bold</b>": []},
            dependents={"<b>bold</b>": []},
            execution_order=[["<b>bold</b>"]],
            cache_targets=[],
            inferred_dependencies={"<b>bold</b>": []},
            explicit_dependencies={"<b>bold</b>": []},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="test",
            execution_plan=[plan],
        )
        html_out = result._repr_html_()
        assert html_out is not None
        assert "<script>" not in html_out
        assert "<b>bold</b>" not in html_out


class TestRunResultDag:
    """Tests for the RunResult.dag() method."""

    def test_dag_returns_none_for_non_plan(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="test",
        )
        assert result.dag() is None

    def test_dag_returns_none_without_plans(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="test",
            execution_plan=None,
        )
        assert result.dag() is None

    def test_dag_single_plan(self) -> None:
        from weevr.engine.display import DAGDiagram

        plan = ExecutionPlan(
            weave_name="dims",
            threads=["a", "b"],
            dependencies={"a": [], "b": ["a"]},
            dependents={"a": ["b"], "b": []},
            execution_order=[["a"], ["b"]],
            cache_targets=[],
            inferred_dependencies={"a": [], "b": ["a"]},
            explicit_dependencies={"a": [], "b": []},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="dims",
            execution_plan=[plan],
        )
        diagram = result.dag()
        assert isinstance(diagram, DAGDiagram)
        assert "<svg" in diagram.svg
        # Single plan — no swimlane rects
        assert 'class="dag-swimlane"' not in diagram.svg

    def test_dag_multi_plan_loom(self) -> None:
        from weevr.engine.display import DAGDiagram

        plan1 = ExecutionPlan(
            weave_name="dims",
            threads=["a"],
            dependencies={"a": []},
            dependents={"a": []},
            execution_order=[["a"]],
            cache_targets=[],
            inferred_dependencies={"a": []},
            explicit_dependencies={"a": []},
        )
        plan2 = ExecutionPlan(
            weave_name="facts",
            threads=["x"],
            dependencies={"x": []},
            dependents={"x": []},
            execution_order=[["x"]],
            cache_targets=[],
            inferred_dependencies={"x": []},
            explicit_dependencies={"x": []},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="loom",
            config_name="nightly",
            execution_plan=[plan1, plan2],
        )
        diagram = result.dag()
        assert isinstance(diagram, DAGDiagram)
        assert "dag-swimlane" in diagram.svg
        assert "Weave: dims" in diagram.svg
        assert "Weave: facts" in diagram.svg


class TestRunResultThreadModels:
    def test_thread_models_default_to_none(self) -> None:
        result = RunResult(
            status="success", mode=ExecutionMode.PLAN, config_type="weave", config_name="w"
        )
        assert result.thread_models is None
        assert result.preview_metadata is None

    def test_thread_models_are_read_only(self) -> None:
        thread = _plan_thread("a", "out.a")
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="w",
            thread_models={"a": thread},
        )
        assert result.thread_models is not None
        assert result.thread_models["a"] is thread
        with pytest.raises(TypeError):
            result.thread_models["b"] = thread  # type: ignore[index]


class TestLoadedConfig:
    @pytest.fixture()
    def sample_thread(self) -> Thread:
        return Thread(
            name="dim_customer",
            config_version="2.0",
            sources={"main": Source(type="delta", alias="raw_customers")},
            target=Target(path="/data/curated/dim_customer"),
        )

    @pytest.fixture()
    def sample_weave(self) -> Weave:
        return Weave(
            name="dimensions",
            config_version="2.0",
            threads=[ThreadEntry(name="dim_customer")],
        )

    @pytest.fixture()
    def sample_loom(self) -> Loom:
        return Loom.model_validate(
            {
                "name": "nightly",
                "config_version": "2.0",
                "weaves": ["dimensions"],
            }
        )

    def test_from_document_reads_everything_from_the_tree(self, sample_thread: Thread) -> None:
        from weevr.config import ResolvedDocument

        document = ResolvedDocument(model=sample_thread, kind="thread", name="dim_customer")
        from weevr.diagnostics import Severity, diagnostic

        warning = diagnostic("C491", "x", severity=Severity.WARNING)
        loaded = LoadedConfig.from_document(document, [warning])
        assert loaded.document is document
        assert loaded.model is sample_thread
        assert (loaded.config_type, loaded.config_name) == ("thread", "dim_customer")
        assert loaded.diagnostics == (warning,)

    def test_warnings_is_a_deprecated_string_view(self, sample_thread: Thread) -> None:
        from weevr.config import ResolvedDocument
        from weevr.diagnostics import Severity, diagnostic

        document = ResolvedDocument(model=sample_thread, kind="thread", name="t")
        loaded = LoadedConfig.from_document(
            document, [diagnostic("C491", "thread 't': x", severity=Severity.WARNING)]
        )
        with pytest.deprecated_call(match="diagnostics"):
            assert loaded.warnings == ("WARN: thread 't': x",)

    def test_parts_build_a_tree(
        self, sample_loom: Loom, sample_weave: Weave, sample_thread: Thread
    ) -> None:
        loaded = LoadedConfig(
            sample_loom,
            "loom",
            "nightly",
            threads={"dimensions": {"dim_customer": sample_thread, "unlisted": sample_thread}},
            weaves={"dimensions": sample_weave},
        )
        document = loaded.document
        assert (document.kind, document.name) == ("loom", "nightly")
        weave = document.children["dimensions"]
        assert weave.model is sample_weave
        # Children no entry lists are left out.
        assert list(weave.children) == ["dim_customer"]
        assert weave.children["dim_customer"].model is sample_thread

    def test_parts_accept_thread_dicts(self, sample_weave: Weave, sample_thread: Thread) -> None:
        loaded = LoadedConfig(
            sample_weave,
            "weave",
            "dimensions",
            threads={"dimensions": {"dim_customer": sample_thread.model_dump()}},
        )
        thread = loaded.document.children["dim_customer"].model
        assert isinstance(thread, Thread)
        assert thread == sample_thread

    def test_deprecated_views_warn(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        with pytest.warns(DeprecationWarning, match=r"3\.0.*document\.weave_threads\(\)"):
            assert loaded.resolved_threads == {}
        with pytest.warns(DeprecationWarning, match=r"3\.0.*document\.weaves\(\)"):
            assert loaded.resolved_weaves == {}

    def test_deprecated_view_docstrings(self) -> None:
        for name in ("resolved_threads", "resolved_weaves"):
            doc = getattr(LoadedConfig, name).__doc__
            assert doc.startswith("Deprecated"), name

    def test_model_property(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        assert loaded.model is sample_thread

    def test_unknown_project_root_is_none(self, sample_thread: Thread) -> None:
        """Assembled without a load, the root is unknown — None, as on RunResult."""
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        assert loaded.project_root is None
        assert loaded.document.project_root is None

    def test_config_type(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        assert loaded.config_type == "thread"

    def test_config_name(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        assert loaded.config_name == "dim_customer"

    def test_getattr_proxies_name(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        assert loaded.name == "dim_customer"

    def test_getattr_proxies_config_version(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        assert loaded.config_version == "2.0"

    def test_getattr_proxies_sources(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        assert "main" in loaded.sources

    def test_getattr_proxies_weaves(self, sample_loom: Loom) -> None:
        loaded = LoadedConfig(sample_loom, "loom", "nightly")
        assert loaded.weaves == [WeaveEntry(name="dimensions")]

    def test_getattr_proxies_threads(self, sample_weave: Weave) -> None:
        loaded = LoadedConfig(sample_weave, "weave", "dimensions")
        assert len(loaded.threads) == 1

    def test_getattr_unknown_raises(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        with pytest.raises(AttributeError, match="no attribute 'nonexistent'"):
            _ = loaded.nonexistent

    def test_getattr_error_message_includes_model_type(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        with pytest.raises(AttributeError, match="Thread"):
            _ = loaded.bogus

    def test_execution_plan_none_for_thread(self, sample_thread: Thread) -> None:
        loaded = LoadedConfig(sample_thread, "thread", "dim_customer")
        assert loaded.execution_plan is None

    def test_execution_plan_lazy(self, sample_weave: Weave) -> None:
        """Verify execution_plan is not built until accessed."""
        loaded = LoadedConfig(sample_weave, "weave", "dimensions")
        assert not loaded._plan_built  # noqa: SLF001
        # Access it — no threads provided so plan won't build
        _ = loaded.execution_plan
        assert loaded._plan_built  # noqa: SLF001


class TestPlanDisplayIntegration:
    """Integration tests verifying the full plan mode display workflow."""

    def _build_plan_result(self) -> RunResult:
        plan = ExecutionPlan(
            weave_name="dims",
            threads=["raw", "staging", "curated"],
            dependencies={"raw": [], "staging": ["raw"], "curated": ["staging"]},
            dependents={"raw": ["staging"], "staging": ["curated"], "curated": []},
            execution_order=[["raw"], ["staging"], ["curated"]],
            cache_targets=["raw"],
            inferred_dependencies={
                "raw": [],
                "staging": ["raw"],
                "curated": ["staging"],
            },
            explicit_dependencies={"raw": [], "staging": [], "curated": []},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="dims",
            execution_plan=[plan],
        )
        return result

    def test_plan_result_full_workflow(self) -> None:
        result = self._build_plan_result()
        # summary has cache markers and footer
        s = result.summary()
        assert "raw*" in s
        assert "3 threads" in s
        assert "1 cached" in s

        # explain has key sections
        e = result.explain()
        assert "Execution order:" in e
        assert "Dependencies:" in e
        assert "Cache targets:" in e
        assert "raw  1 consumer: staging" in e

        # _repr_html_ returns valid HTML with SVG
        h = result._repr_html_()
        assert h is not None
        assert "<svg" in h
        assert "Plan Summary" in h

    def test_plan_result_with_lookups(self) -> None:
        plan = ExecutionPlan(
            weave_name="facts",
            threads=["a", "b"],
            dependencies={"a": [], "b": ["a"]},
            dependents={"a": ["b"], "b": []},
            execution_order=[["a"], ["b"]],
            cache_targets=[],
            inferred_dependencies={"a": [], "b": ["a"]},
            explicit_dependencies={"a": [], "b": []},
            lookup_schedule={0: ["customer_dim"]},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="facts",
            execution_plan=[plan],
        )
        e = result.explain()
        assert "Lookup schedule:" in e
        assert "customer_dim" in e

    def test_loom_plan_result(self) -> None:
        plan1 = ExecutionPlan(
            weave_name="dims",
            threads=["a"],
            dependencies={"a": []},
            dependents={"a": []},
            execution_order=[["a"]],
            cache_targets=[],
            inferred_dependencies={"a": []},
            explicit_dependencies={"a": []},
        )
        plan2 = ExecutionPlan(
            weave_name="facts",
            threads=["x"],
            dependencies={"x": []},
            dependents={"x": []},
            execution_order=[["x"]],
            cache_targets=[],
            inferred_dependencies={"x": []},
            explicit_dependencies={"x": []},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="loom",
            config_name="nightly",
            execution_plan=[plan1, plan2],
        )
        e = result.explain()
        assert "Loom: nightly" in e
        assert "2 weaves" in e
        assert "Plan: dims" in e
        assert "Plan: facts" in e

        h = result._repr_html_()
        assert h is not None
        # Loom DAG + 2 per-weave SVGs = 3 total
        assert h.count("<svg") == 3

    def test_plan_result_no_resolved_threads(self) -> None:
        result = self._build_plan_result()
        e = result.explain()
        assert "Thread detail:" not in e

    def test_dag_export_roundtrip(self, tmp_path: Any) -> None:
        plan = ExecutionPlan(
            weave_name="test",
            threads=["a", "b"],
            dependencies={"a": [], "b": ["a"]},
            dependents={"a": ["b"], "b": []},
            execution_order=[["a"], ["b"]],
            cache_targets=[],
            inferred_dependencies={"a": [], "b": ["a"]},
            explicit_dependencies={"a": [], "b": []},
        )
        diagram = plan.dag()
        out_path = str(tmp_path / "test.svg")
        diagram.save(out_path)

        import xml.etree.ElementTree as ET
        from pathlib import Path

        content = Path(out_path).read_text(encoding="utf-8")
        assert "<svg" in content
        ET.fromstring(content)


class TestExplainExports:
    """Test explain() output includes export info."""

    def test_explain_shows_exports(self) -> None:
        """Exports are listed in thread detail section."""
        from weevr.engine.planner import ExecutionPlan
        from weevr.model.export import Export

        plan = ExecutionPlan(
            weave_name="staging",
            threads=["stg_orders"],
            dependencies={"stg_orders": []},
            dependents={"stg_orders": []},
            execution_order=[["stg_orders"]],
            cache_targets=[],
            inferred_dependencies={"stg_orders": []},
            explicit_dependencies={"stg_orders": []},
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="staging",
            execution_plan=[plan],
        )

        # Build a duck-typed thread with exports
        exports = [
            Export(name="archive", type="parquet", path="/archive/data"),
            Export(name="copy", type="delta", alias="db.copy"),
        ]
        thread_obj = type(
            "T",
            (),
            {
                "sources": {
                    "src": type("S", (), {"type": "delta", "alias": "db.src", "path": None})()
                },
                "target": type("T", (), {"alias": "db.target", "path": None})(),
                "steps": [],
                "exports": exports,
            },
        )()
        result.thread_models = {"stg_orders": thread_obj}

        text = result.explain()
        assert "exports:" in text
        assert "archive" in text
        assert "parquet" in text
        assert "copy" in text
        assert "delta" in text


class TestSummaryExports:
    """Test summary() output includes export results."""

    def test_summary_shows_export_results(self) -> None:
        """Export results appear in execute summary."""
        from weevr.telemetry.results import ExportResult
        from weevr.telemetry.span import ExecutionSpan, SpanStatus
        from weevr.telemetry.tree import RunTelemetry, ThreadNode

        span = ExecutionSpan(
            trace_id="a" * 32,
            span_id="b" * 16,
            name="thread",
            status=SpanStatus.OK,
            start_time=datetime.now(UTC),
            end_time=datetime.now(UTC),
        )
        er = ExportResult(
            name="archive",
            type="parquet",
            target="/data/archive",
            rows_written=500,
            duration_ms=100.0,
            status="success",
        )
        telem = ThreadNode(
            span=span,
            rows_read=500,
            rows_written=500,
            export_results=[er],
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="stg_orders",
            telemetry=RunTelemetry(trace_id=span.trace_id, root=telem),
        )
        text = result.summary()
        assert "Exports:" in text
        assert "archive" in text
        assert "parquet" in text
        assert "500" in text

    def test_summary_no_exports(self) -> None:
        """No exports section when no export results."""
        from weevr.telemetry.span import ExecutionSpan, SpanStatus
        from weevr.telemetry.tree import RunTelemetry, ThreadNode

        span = ExecutionSpan(
            trace_id="a" * 32,
            span_id="b" * 16,
            name="thread",
            status=SpanStatus.OK,
            start_time=datetime.now(UTC),
            end_time=datetime.now(UTC),
        )
        telem = ThreadNode(span=span, rows_read=10, rows_written=10)
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="test",
            telemetry=RunTelemetry(trace_id=span.trace_id, root=telem),
        )
        text = result.summary()
        assert "Exports:" not in text


class TestSummaryPreviewMetadata:
    """summary() on preview results is pure formatting over stored metadata."""

    # A bare object() stands in for the DataFrame: it has no DataFrame
    # surface at all, so any attribute access (df.count, df.columns)
    # raises AttributeError and errors the test.

    def test_summary_reads_metadata_not_dataframes(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.PREVIEW,
            config_type="thread",
            config_name="dim_customer",
            preview_data={"dim_customer": object()},
        )
        result.preview_metadata = {
            "dim_customer": {
                "output_schema": [("id", "bigint"), ("name", "string")],
                "row_count": 42,
            }
        }
        s = result.summary()
        assert "2 cols" in s
        assert "42 rows" in s

    def test_summary_missing_metadata_degrades(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.PREVIEW,
            config_type="thread",
            config_name="dim_customer",
            preview_data={"dim_customer": object()},
        )
        s = result.summary()
        assert "(unavailable)" in s

    def test_summary_zero_row_preview_renders_zero(self) -> None:
        """A 0-row preview is a real answer, not a degrade case."""
        result = RunResult(
            status="success",
            mode=ExecutionMode.PREVIEW,
            config_type="thread",
            config_name="dim_customer",
            preview_data={"dim_customer": object()},
        )
        result.preview_metadata = {
            "dim_customer": {"output_schema": [("id", "bigint")], "row_count": 0}
        }
        s = result.summary()
        assert "1 cols × 0 rows" in s
        assert "(unavailable)" not in s


def _span() -> Any:
    from weevr.telemetry.span import ExecutionSpan, SpanStatus

    return ExecutionSpan(
        trace_id="a" * 32,
        span_id="b" * 16,
        name="thread",
        status=SpanStatus.OK,
        start_time=datetime.now(UTC),
        end_time=datetime.now(UTC),
    )


class TestSummarySteps:
    """summary() lists each thread's pipeline steps with rows in and out."""

    def _steps(self) -> list[Any]:
        from weevr.telemetry.tree import StepRecord

        return [
            StepRecord(index=0, type="filter", label="amount > 0", rows_in=10, rows_out=8),
            StepRecord(index=1, type="derive", label="total", rows_in=8, rows_out=None),
        ]

    def test_thread_run_lists_steps(self) -> None:
        from weevr.telemetry.tree import RunTelemetry, ThreadNode

        node = ThreadNode(span=_span(), steps=self._steps())
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="orders",
            telemetry=RunTelemetry(trace_id="a" * 32, root=node),
        )
        text = result.summary()
        assert "Steps:" in text
        assert "  orders" in text
        assert "0  filter  amount > 0  10 \u2192 8 rows" in text
        assert "1  derive  total  8 \u2192 \u2014 rows" in text

    def test_weave_run_lists_steps_per_thread(self) -> None:
        from weevr.telemetry.tree import RunTelemetry, StepRecord, ThreadNode, WeaveNode

        cte = StepRecord(index=0, type="filter", label="x", scope="prepped", rows_in=1, rows_out=1)
        weave = WeaveNode(
            span=_span(),
            threads={
                "a": ThreadNode(span=_span(), steps=self._steps()),
                "b": ThreadNode(span=_span()),
                "c": ThreadNode(span=_span(), steps=[cte]),
            },
        )
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="weave",
            config_name="w",
            telemetry=RunTelemetry(trace_id="a" * 32, root=weave),
        )
        text = result.summary()
        assert "  a\n" in text
        assert "  b\n" not in text
        assert "prepped.0  filter  x  1 \u2192 1 rows" in text

    def test_uncounted_steps_omit_rows(self) -> None:
        from weevr.telemetry.tree import RunTelemetry, StepRecord, ThreadNode

        step = StepRecord(index=0, type="filter", label="amount > 0")
        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="orders",
            telemetry=RunTelemetry(trace_id="a" * 32, root=ThreadNode(span=_span(), steps=[step])),
        )
        text = result.summary()
        assert "    0  filter  amount > 0\n" in text + "\n"
        assert "rows" not in text.split("Steps:")[1]

    def test_no_steps_no_section(self) -> None:
        from weevr.telemetry.tree import RunTelemetry, ThreadNode

        result = RunResult(
            status="success",
            mode=ExecutionMode.EXECUTE,
            config_type="thread",
            config_name="orders",
            telemetry=RunTelemetry(trace_id="a" * 32, root=ThreadNode(span=_span())),
        )
        assert "Steps:" not in result.summary()

    def test_preview_lists_steps(self) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.PREVIEW,
            config_type="thread",
            config_name="orders",
            preview_data={"orders": object()},
        )
        result.preview_metadata = {"orders": {"steps": self._steps()}}
        text = result.summary()
        assert "Steps:" in text
        assert "0  filter  amount > 0  10 \u2192 8 rows" in text


def _plan_thread(name: str, target: str) -> Thread:
    return Thread(
        name=name,
        config_version="2.0",
        sources={"main": Source(type="delta", alias=f"raw.{name}")},
        target=Target(alias=target),
    )


def _cyclic_weave() -> tuple[Weave, dict[str, Thread]]:
    weave = Weave(
        name="cyc",
        config_version="2.0",
        threads=[
            ThreadEntry(name="a", dependencies=["b"]),
            ThreadEntry(name="b", dependencies=["a"]),
        ],
    )
    return weave, {"a": _plan_thread("a", "out.a"), "b": _plan_thread("b", "out.b")}


def _conflict_weave() -> tuple[Weave, dict[str, Thread]]:
    weave = Weave(
        name="dup",
        config_version="2.0",
        threads=[ThreadEntry(name="jan"), ThreadEntry(name="feb")],
    )
    return weave, {"jan": _plan_thread("jan", "out.same"), "feb": _plan_thread("feb", "out.same")}


class TestValidatePlans:
    """LoadedConfig.validate_plans reports every weave's plan failure."""

    @staticmethod
    def _loom(*names: str) -> Loom:
        return Loom.model_validate({"name": "l", "config_version": "2.0", "weaves": list(names)})

    def test_reports_every_failing_weave_in_loom_order(self) -> None:
        cyc, cyc_threads = _cyclic_weave()
        dup, dup_threads = _conflict_weave()
        loaded = LoadedConfig(
            model=self._loom("cyc", "dup"),
            config_type="loom",
            config_name="l",
            threads={"cyc": cyc_threads, "dup": dup_threads},
            weaves={"cyc": cyc, "dup": dup},
        )
        issues = loaded.validate_plans()
        assert [i.weave_name for i in issues] == ["cyc", "dup"]
        assert all(isinstance(i, PlanIssue) and i.error is not None for i in issues)
        assert "Circular dependency" in issues[0].message
        assert "jan" in issues[1].message and "feb" in issues[1].message

    def test_missing_weave_is_an_issue_without_error(self) -> None:
        loaded = LoadedConfig(
            model=self._loom("gone", "ok"),
            config_type="loom",
            config_name="l",
            threads={"ok": {"a": _plan_thread("a", "out.a")}},
            weaves={"ok": Weave(name="ok", config_version="2.0", threads=[ThreadEntry(name="a")])},
        )
        (issue,) = loaded.validate_plans()
        assert (issue.weave_name, issue.message, issue.error) == (
            "gone",
            "Weave 'gone' not found",
            None,
        )
        assert issue.diagnostic is not None
        assert issue.diagnostic.code == "D104"

    def test_clean_weave_has_no_issues(self) -> None:
        weave = Weave(name="w", config_version="2.0", threads=[ThreadEntry(name="a")])
        loaded = LoadedConfig(
            model=weave,
            config_type="weave",
            config_name="w",
            threads={"w": {"a": _plan_thread("a", "out.a")}},
        )
        assert loaded.validate_plans() == ()

    def test_thread_has_no_issues(self) -> None:
        loaded = LoadedConfig(
            model=_plan_thread("a", "out.a"), config_type="thread", config_name="a"
        )
        assert loaded.validate_plans() == ()

    def test_execution_plan_still_raises_on_first_failure(self) -> None:
        cyc, cyc_threads = _cyclic_weave()
        loaded = LoadedConfig(
            model=cyc, config_type="weave", config_name="cyc", threads={"cyc": cyc_threads}
        )
        with pytest.raises(ConfigError, match="Circular dependency"):
            _ = loaded.execution_plan

    def test_plan_issue_is_frozen(self) -> None:
        issue = PlanIssue(weave_name="w", message="m", error=None)
        with pytest.raises(AttributeError):
            issue.message = "x"  # type: ignore[misc]


class TestProjectIdentity:
    """Validate and plan output show the project root and identity a run used."""

    PROJECT_ID = "8f9d2c4e-1b3a-4c5d-9e6f-7a8b9c0d1e2f"

    def _result(self, mode: ExecutionMode, *, with_project: bool = True) -> RunResult:
        from weevr.model import Project

        project = (
            Project.model_validate(
                {"kind": "project", "config_version": "2.0", "id": self.PROJECT_ID, "name": "sales"}
            )
            if with_project
            else None
        )
        return RunResult(
            status="success",
            mode=mode,
            config_type="weave",
            config_name="w",
            project=project,
            project_root="/lake/Files/sales",
        )

    @pytest.mark.parametrize("mode", [ExecutionMode.VALIDATE, ExecutionMode.PLAN])
    def test_summary_shows_root_and_identity(self, mode: ExecutionMode) -> None:
        s = self._result(mode).summary()
        assert "/lake/Files/sales" in s
        assert "sales" in s
        assert self.PROJECT_ID in s

    @pytest.mark.parametrize("mode", [ExecutionMode.VALIDATE, ExecutionMode.PLAN])
    def test_html_shows_root_and_identity(self, mode: ExecutionMode) -> None:
        html_out = self._result(mode)._repr_html_()
        assert html_out is not None
        assert "/lake/Files/sales" in html_out
        assert self.PROJECT_ID in html_out

    def test_summary_without_project_shows_root(self) -> None:
        result = self._result(ExecutionMode.VALIDATE, with_project=False)
        assert result.project is None
        assert "/lake/Files/sales" in result.summary()

    def test_defaults_are_empty(self) -> None:
        result = RunResult(
            status="success", mode=ExecutionMode.PLAN, config_type="thread", config_name="t"
        )
        assert result.project is None
        assert result.project_root is None


def test_add_run_diagnostics_appends() -> None:
    first, later = diagnostic("E115", "none"), diagnostic("E120", "sink raised")
    result = RunResult(
        status="success",
        mode=ExecutionMode.EXECUTE,
        config_type="thread",
        config_name="t",
        run_diagnostics=[first],
    )
    result.add_run_diagnostics(later)
    assert result.run_level_diagnostics == (first, later)
