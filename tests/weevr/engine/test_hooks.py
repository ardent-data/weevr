"""Tests for hook step executor."""

import logging
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from weevr.diagnostics import Diagnostic, Severity
from weevr.engine.hooks import (
    _resolve_params,
    _resolve_text,
    run_hook_steps,
)
from weevr.engine.variables import VariableContext
from weevr.errors.exceptions import HookError, failure_diagnostics
from weevr.model.hooks import (
    ExpressionGate,
    LogMessageStep,
    RowCountDeltaGate,
    RowCountGate,
    SourceFreshnessGate,
    SqlStatementStep,
    TableExistsGate,
)
from weevr.model.variable import VariableSpec
from weevr.telemetry.collector import SpanCollector
from weevr.telemetry.payloads import HookResult
from weevr.telemetry.span import generate_trace_id


class TestHookResult:
    """Test HookResult model."""

    def test_defaults(self):
        """HookResult has sensible defaults."""
        r = HookResult(step_type="sql_statement")
        assert r.step_type == "sql_statement"
        assert r.status == "passed"
        assert r.duration_ms == 0.0
        assert r.gate_result is None
        assert r.error is None

    def test_with_gate_result(self):
        """HookResult can carry a gate result."""
        from weevr.telemetry.payloads import GateResult

        gate = GateResult(check="row_count", passed=True, measured_value=100)
        r = HookResult(step_type="quality_gate", gate_result=gate)
        assert r.gate_result is not None
        assert r.gate_result.passed is True


class TestResolveParams:
    """Test ${param.name} resolution."""

    def test_single_param(self):
        """Single param ref resolved."""
        result = _resolve_params("env is ${param.env}", {"env": "prod"})
        assert result == "env is prod"

    def test_unmatched_left_as_is(self):
        """Unmatched param ref left unchanged."""
        result = _resolve_params("${param.missing}", {})
        assert result == "${param.missing}"

    def test_multiple_params(self):
        """Multiple param refs resolved."""
        result = _resolve_params("${param.a} and ${param.b}", {"a": "x", "b": "y"})
        assert result == "x and y"

    def test_native_bool_renders_as_yaml_writes_it(self):
        """A native bool renders true/false, as an embedded load-time reference does."""
        result = _resolve_params("${param.a}/${param.b}", {"a": True, "b": False})
        assert result == "true/false"

    def test_supplied_text_is_kept(self):
        """A supplied string renders exactly as supplied."""
        result = _resolve_params("${param.a}/${param.b}", {"a": "TRUE", "b": "007"})
        assert result == "TRUE/007"


class TestResolveText:
    """Test combined var + param resolution."""

    def test_both_namespaces(self):
        """Both ${var.*} and ${param.*} resolved."""
        ctx = VariableContext({"env": VariableSpec(type="string")})
        ctx.set("env", "staging")
        result = _resolve_text("${var.env} in ${param.region}", ctx, {"region": "us-east"})
        assert result == "staging in us-east"


class TestRunHookStepsLogMessage:
    """Test log_message step execution."""

    def test_log_message_emitted(self, caplog):
        """Log message step emits a log entry."""
        spark = MagicMock()
        step = LogMessageStep(type="log_message", message="Hello world")
        ctx = VariableContext()

        with caplog.at_level(logging.INFO, logger="weevr.engine.hooks"):
            results = run_hook_steps(spark, [step], "pre", ctx)

        assert len(results) == 1
        assert results[0].status == "passed"
        assert results[0].step_type == "log_message"
        assert "Hello world" in caplog.text

    def test_log_message_interpolation(self, caplog):
        """Log message resolves variable references."""
        spark = MagicMock()
        specs = {"batch": VariableSpec(type="string")}
        ctx = VariableContext(specs)
        ctx.set("batch", "B001")
        step = LogMessageStep(type="log_message", message="Processing ${var.batch}")

        with caplog.at_level(logging.INFO, logger="weevr.engine.hooks"):
            run_hook_steps(spark, [step], "pre", ctx)

        assert "Processing B001" in caplog.text

    def test_log_warn_level(self, caplog):
        """Log message respects warn level."""
        spark = MagicMock()
        step = LogMessageStep(type="log_message", message="Caution", level="warn")
        ctx = VariableContext()

        with caplog.at_level(logging.WARNING, logger="weevr.engine.hooks"):
            results = run_hook_steps(spark, [step], "pre", ctx)

        assert results[0].status == "passed"
        assert "Caution" in caplog.text


class TestRunHookStepsSqlStatement:
    """Test sql_statement step execution."""

    def test_sql_executed(self):
        """SQL statement is dispatched to spark.sql."""
        spark = MagicMock()
        step = SqlStatementStep(type="sql_statement", sql="CREATE TABLE t (id INT)")
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "pre", ctx)

        assert len(results) == 1
        assert results[0].status == "passed"
        spark.sql.assert_called_once_with("CREATE TABLE t (id INT)")

    def test_sql_with_set_var(self):
        """SQL statement captures scalar result into variable."""
        spark = MagicMock()
        mock_row = MagicMock()
        mock_row.__getitem__ = MagicMock(return_value=42)
        spark.sql.return_value.first.return_value = mock_row

        specs = {"result": VariableSpec(type="int")}
        ctx = VariableContext(specs)
        step = SqlStatementStep(
            type="sql_statement", sql="SELECT COUNT(*) FROM t", set_var="result"
        )

        run_hook_steps(spark, [step], "pre", ctx)

        assert ctx.get("result") == 42

    def test_sql_set_var_empty_result(self):
        """SQL with set_var and empty result sets variable to None."""
        spark = MagicMock()
        spark.sql.return_value.first.return_value = None

        specs = {"val": VariableSpec(type="string")}
        ctx = VariableContext(specs)
        step = SqlStatementStep(type="sql_statement", sql="SELECT x FROM empty", set_var="val")

        run_hook_steps(spark, [step], "pre", ctx)

        assert ctx.get("val") is None

    @pytest.mark.spark
    def test_sql_set_var_multi_row_stores_bare_scalar(self, spark):
        """set_var takes the first row's first column as a plain value.

        A Row object stored here would corrupt ``${var.*}`` interpolation,
        so the extraction is asserted on a real multi-row result.
        """
        from pyspark.sql import Row

        specs = {"val": VariableSpec(type="int")}
        ctx = VariableContext(specs)
        step = SqlStatementStep(
            type="sql_statement",
            sql="SELECT id FROM VALUES (7), (8), (9) AS t(id) ORDER BY id",
            set_var="val",
        )

        run_hook_steps(spark, [step], "pre", ctx)

        value = ctx.get("val")
        assert value == 7
        assert not isinstance(value, Row)

    def test_sql_resolves_variables(self):
        """SQL statement text resolves ${var.name} refs."""
        spark = MagicMock()
        specs = {"table": VariableSpec(type="string")}
        ctx = VariableContext(specs)
        ctx.set("table", "my_table")
        step = SqlStatementStep(type="sql_statement", sql="SELECT * FROM ${var.table}")

        run_hook_steps(spark, [step], "pre", ctx)

        spark.sql.assert_called_once_with("SELECT * FROM my_table")


class TestRunHookStepsQualityGate:
    """Test quality_gate step execution."""

    def test_passing_gate(self):
        """Passing quality gate returns passed status."""
        spark = MagicMock()
        spark.catalog.tableExists.return_value = True
        step = TableExistsGate(type="quality_gate", check="table_exists", source="db.table")
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "pre", ctx)

        assert len(results) == 1
        assert results[0].status == "passed"
        assert results[0].gate_result is not None
        assert results[0].gate_result.passed is True

    def test_failing_gate_abort_pre(self):
        """Failing gate in pre phase aborts by default (R1)."""
        spark = MagicMock()
        spark.catalog.tableExists.return_value = False
        step = TableExistsGate(type="quality_gate", check="table_exists", source="db.missing")
        ctx = VariableContext()

        with pytest.raises(HookError, match="does not exist"):
            run_hook_steps(spark, [step], "pre", ctx)

    def test_failing_gate_warn_post(self):
        """Failing gate in post phase warns by default (R1)."""
        spark = MagicMock()
        spark.catalog.tableExists.return_value = False
        step = TableExistsGate(type="quality_gate", check="table_exists", source="db.missing")
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "post", ctx)

        assert len(results) == 1
        assert results[0].status == "warned"
        assert results[0].error is not None

    def test_explicit_on_failure_warn(self):
        """Explicit on_failure=warn overrides phase default."""
        spark = MagicMock()
        spark.catalog.tableExists.return_value = False
        step = TableExistsGate(
            type="quality_gate",
            check="table_exists",
            source="db.missing",
            on_failure="warn",
        )
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "pre", ctx)

        assert results[0].status == "warned"

    def test_explicit_on_failure_abort_in_post(self):
        """Explicit on_failure=abort in post phase raises."""
        spark = MagicMock()
        spark.catalog.tableExists.return_value = False
        step = TableExistsGate(
            type="quality_gate",
            check="table_exists",
            source="db.missing",
            on_failure="abort",
        )
        ctx = VariableContext()

        with pytest.raises(HookError):
            run_hook_steps(spark, [step], "post", ctx)


class TestRunHookStepsFailureHandling:
    """Test failure handling semantics."""

    def test_abort_on_exception(self):
        """Exception during step with abort raises HookError."""
        spark = MagicMock()
        spark.sql.side_effect = RuntimeError("Spark down")
        step = SqlStatementStep(type="sql_statement", sql="SELECT 1", on_failure="abort")
        ctx = VariableContext()

        with pytest.raises(HookError, match="Spark down"):
            run_hook_steps(spark, [step], "pre", ctx)

    def test_warn_on_exception_continues(self):
        """Exception during step with warn logs and continues."""
        spark = MagicMock()
        spark.sql.side_effect = RuntimeError("Temporary glitch")
        step = SqlStatementStep(type="sql_statement", sql="SELECT 1", on_failure="warn")
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "pre", ctx)

        assert len(results) == 1
        assert results[0].status == "warned"
        assert "Temporary glitch" in (results[0].error or "")


class TestRunHookStepsSequential:
    """Test sequential execution order."""

    def test_multiple_steps_in_order(self):
        """Steps execute in declared order."""
        spark = MagicMock()
        spark.catalog.tableExists.return_value = True
        call_order: list[str] = []

        original_sql = spark.sql

        def track_sql(sql_text):
            call_order.append(f"sql:{sql_text}")
            return original_sql(sql_text)

        spark.sql = track_sql

        steps: list = [
            SqlStatementStep(type="sql_statement", name="step1", sql="SQL1"),
            SqlStatementStep(type="sql_statement", name="step2", sql="SQL2"),
        ]
        ctx = VariableContext()

        results = run_hook_steps(spark, steps, "pre", ctx)

        assert len(results) == 2
        assert results[0].step_name == "step1"
        assert results[1].step_name == "step2"
        assert call_order == ["sql:SQL1", "sql:SQL2"]

    def test_abort_stops_remaining_steps(self):
        """Abort on first step prevents subsequent steps from running."""
        spark = MagicMock()
        spark.sql.side_effect = RuntimeError("fail")
        steps: list = [
            SqlStatementStep(type="sql_statement", sql="FAIL", on_failure="abort"),
            SqlStatementStep(type="sql_statement", sql="NEVER"),
        ]
        ctx = VariableContext()

        with pytest.raises(HookError):
            run_hook_steps(spark, steps, "pre", ctx)

        # Only the first SQL was attempted
        assert spark.sql.call_count == 1


class TestRunHookStepsTelemetry:
    """Test telemetry span creation."""

    def test_spans_created(self):
        """Each step produces a telemetry span."""
        spark = MagicMock()
        collector = SpanCollector(generate_trace_id())
        steps: list = [
            LogMessageStep(type="log_message", message="test1"),
            LogMessageStep(type="log_message", message="test2", name="named"),
        ]
        ctx = VariableContext()

        with patch("weevr.engine.hooks.logger"):
            run_hook_steps(
                spark,
                steps,
                "pre",
                ctx,
                collector=collector,
                parent_span_id="parent123",
            )

        spans = collector.get_spans()
        assert len(spans) == 2
        assert spans[0].name == "hook:pre:log_message"
        assert spans[1].name == "hook:pre:log_message:named"
        assert spans[0].parent_span_id == "parent123"

    def test_log_message_span_event(self):
        """Log message step emits a span event with message content."""
        spark = MagicMock()
        collector = SpanCollector(generate_trace_id())
        step = LogMessageStep(type="log_message", message="Pipeline done", level="info")
        ctx = VariableContext()

        with patch("weevr.engine.hooks.logger"):
            run_hook_steps(spark, [step], "post", ctx, collector=collector)

        spans = collector.get_spans()
        assert len(spans) == 1
        assert len(spans[0].events) == 1
        assert spans[0].events[0].name == "log"
        assert spans[0].events[0].attributes["weevr.event.message"] == "Pipeline done"
        assert spans[0].events[0].attributes["weevr.event.level"] == "info"

    def test_error_span_on_warn(self):
        """Warned step creates OK span with warning event."""
        spark = MagicMock()
        spark.catalog.tableExists.return_value = False
        collector = SpanCollector(generate_trace_id())
        step = TableExistsGate(
            type="quality_gate",
            check="table_exists",
            source="db.missing",
            on_failure="warn",
        )
        ctx = VariableContext()

        run_hook_steps(spark, [step], "post", ctx, collector=collector)

        spans = collector.get_spans()
        assert len(spans) == 1
        assert spans[0].status == "OK"
        assert len(spans[0].events) == 1
        assert spans[0].events[0].name == "warning"

    def test_error_span_on_abort(self):
        """Aborted step creates ERROR span."""
        spark = MagicMock()
        spark.catalog.tableExists.return_value = False
        collector = SpanCollector(generate_trace_id())
        step = TableExistsGate(
            type="quality_gate",
            check="table_exists",
            source="db.missing",
            on_failure="abort",
        )
        ctx = VariableContext()

        with pytest.raises(HookError):
            run_hook_steps(spark, [step], "pre", ctx, collector=collector)

        spans = collector.get_spans()
        assert len(spans) == 1
        assert spans[0].status == "ERROR"
        assert spans[0].status_message


class TestRunHookStepsGateDispatch:
    """Test quality gate dispatch for all check types through run_hook_steps."""

    def _mock_count(self, spark: MagicMock, count: int) -> None:
        """Configure spark.sql to return a specific count."""
        mock_row = MagicMock()
        mock_row.__getitem__ = MagicMock(return_value=count)
        spark.sql.return_value.collect.return_value = [mock_row]

    def test_row_count_passing(self):
        """row_count gate dispatches through hook executor."""
        spark = MagicMock()
        self._mock_count(spark, 50)
        step = RowCountGate(type="quality_gate", check="row_count", target="db.table", min_count=10)
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "pre", ctx)

        assert len(results) == 1
        assert results[0].status == "passed"
        assert results[0].gate_result is not None
        assert results[0].gate_result.passed is True

    def test_row_count_failing(self):
        """Failing row_count gate aborts in pre phase."""
        spark = MagicMock()
        self._mock_count(spark, 5)
        step = RowCountGate(type="quality_gate", check="row_count", target="db.table", min_count=10)
        ctx = VariableContext()

        with pytest.raises(HookError):
            run_hook_steps(spark, [step], "pre", ctx)

    def test_row_count_delta_passing(self):
        """row_count_delta gate dispatches with row_counts dict."""
        spark = MagicMock()
        self._mock_count(spark, 110)
        step = RowCountDeltaGate(
            type="quality_gate",
            check="row_count_delta",
            target="db.table",
            max_increase_pct=20.0,
        )
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "post", ctx, row_counts={"db.table": 100})

        assert len(results) == 1
        assert results[0].status == "passed"
        assert results[0].gate_result is not None
        assert results[0].gate_result.passed is True

    def test_row_count_delta_failing(self):
        """Failing row_count_delta gate warns in post phase."""
        spark = MagicMock()
        self._mock_count(spark, 200)
        step = RowCountDeltaGate(
            type="quality_gate",
            check="row_count_delta",
            target="db.table",
            max_increase_pct=10.0,
        )
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "post", ctx, row_counts={"db.table": 100})

        assert results[0].status == "warned"

    def test_row_count_delta_before_zero(self):
        """row_count_delta handles before_count=0 gracefully."""
        spark = MagicMock()
        self._mock_count(spark, 10)
        step = RowCountDeltaGate(
            type="quality_gate",
            check="row_count_delta",
            target="db.table",
            max_increase_pct=50.0,
        )
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "post", ctx, row_counts={"db.table": 0})

        # A zero baseline skips the percentage limits: 0→10 passes max_increase_pct
        assert results[0].status == "passed"
        assert results[0].gate_result is not None
        assert results[0].gate_result.passed is True
        assert "no baseline" in results[0].gate_result.message

    def test_row_count_delta_min_delta(self):
        """row_count_delta min_delta threshold works through dispatcher."""
        spark = MagicMock()
        self._mock_count(spark, 102)
        step = RowCountDeltaGate(
            type="quality_gate",
            check="row_count_delta",
            target="db.table",
            min_delta=10,
        )
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "post", ctx, row_counts={"db.table": 100})

        # delta=2 < min_delta=10
        assert results[0].status == "warned"
        assert results[0].gate_result is not None
        assert results[0].gate_result.passed is False

    def test_source_freshness_passing(self):
        """source_freshness gate dispatches through hook executor."""
        from datetime import UTC, datetime, timedelta

        recent = datetime.now(tz=UTC) - timedelta(hours=1)
        spark = MagicMock()
        mock_row = MagicMock()
        mock_row.__getitem__ = MagicMock(return_value=recent)
        spark.sql.return_value.collect.return_value = [mock_row]

        step = SourceFreshnessGate(
            type="quality_gate",
            check="source_freshness",
            source="db.table",
            max_age="24h",
        )
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "pre", ctx)

        assert len(results) == 1
        assert results[0].status == "passed"
        assert results[0].gate_result is not None
        assert results[0].gate_result.passed is True

    def test_source_freshness_failing(self):
        """Failing source_freshness gate aborts in pre phase."""
        from datetime import UTC, datetime, timedelta

        old = datetime.now(tz=UTC) - timedelta(days=3)
        spark = MagicMock()
        mock_row = MagicMock()
        mock_row.__getitem__ = MagicMock(return_value=old)
        spark.sql.return_value.collect.return_value = [mock_row]

        step = SourceFreshnessGate(
            type="quality_gate",
            check="source_freshness",
            source="db.table",
            max_age="24h",
        )
        ctx = VariableContext()

        with pytest.raises(HookError):
            run_hook_steps(spark, [step], "pre", ctx)

    def test_expression_passing(self):
        """expression gate dispatches through hook executor."""
        spark = MagicMock()
        mock_row = MagicMock()
        mock_row.__getitem__ = MagicMock(return_value=True)
        spark.sql.return_value.collect.return_value = [mock_row]

        step = ExpressionGate(type="quality_gate", check="expression", expr="1 = 1")
        ctx = VariableContext()

        results = run_hook_steps(spark, [step], "pre", ctx)

        assert len(results) == 1
        assert results[0].status == "passed"
        assert results[0].gate_result is not None
        assert results[0].gate_result.passed is True


class TestSnapshotRowCounts:
    """Pre-run snapshot for row_count_delta post-steps."""

    def _gate(
        self, target: str, check: str = "row_count_delta"
    ) -> RowCountDeltaGate | RowCountGate:
        if check == "row_count_delta":
            return RowCountDeltaGate(
                type="quality_gate", check="row_count_delta", target=target, max_decrease_pct=10.0
            )
        return RowCountGate(type="quality_gate", check="row_count", target=target, min_count=1)

    def test_counts_only_delta_targets_once(self, monkeypatch):
        from weevr.engine import hooks

        calls: list[str] = []

        def fake_count(spark, target):
            calls.append(target)
            return 7

        monkeypatch.setattr(hooks, "snapshot_row_count", fake_count)
        steps = [self._gate("a.t"), self._gate("a.t"), self._gate("b.t", check="row_count")]

        assert hooks.snapshot_row_counts(MagicMock(), steps) == {"a.t": 7}
        assert calls == ["a.t"]

    def test_no_delta_gates_means_no_count(self, monkeypatch):
        from weevr.engine import hooks

        monkeypatch.setattr(hooks, "snapshot_row_count", MagicMock(side_effect=AssertionError))
        assert hooks.snapshot_row_counts(MagicMock(), None) == {}
        assert hooks.snapshot_row_counts(MagicMock(), [self._gate("b.t", "row_count")]) == {}

    def test_failed_snapshot_is_recorded_and_fails_only_the_gate(self, monkeypatch):
        from weevr.engine import hooks

        monkeypatch.setattr(
            hooks, "snapshot_row_count", MagicMock(side_effect=RuntimeError("catalog down"))
        )
        spark = MagicMock()
        counts = hooks.snapshot_row_counts(spark, [self._gate("a.t")])
        assert counts == {"a.t": None}

        results = run_hook_steps(
            spark, [self._gate("a.t")], "post", VariableContext(), row_counts=counts
        )

        assert results[0].status == "warned"
        assert "a.t" in (results[0].error or "")
        assert "snapshot" in (results[0].error or "")

    def test_missing_table_snapshots_as_zero(self, monkeypatch):
        from weevr.operations import gates

        monkeypatch.setattr(gates, "probe_delta_table_exists", lambda spark, path: False)
        spark = MagicMock()
        assert gates.snapshot_row_count(spark, "a.t") == 0
        spark.sql.assert_not_called()

    def test_existing_table_snapshot_counts(self, monkeypatch):
        from weevr.operations import gates

        monkeypatch.setattr(gates, "probe_delta_table_exists", lambda spark, path: True)
        spark = MagicMock()
        row = MagicMock()
        row.__getitem__ = MagicMock(return_value=42)
        spark.sql.return_value.collect.return_value = [row]
        assert gates.snapshot_row_count(spark, "a.t") == 42
        assert "`a`.`t`" in spark.sql.call_args[0][0]


class TestHookFailureKeepsCause:
    """A failed step's exception survives as the HookError's cause."""

    def test_abort_chains_the_original_exception(self):
        """HookError.__cause__ is the step's exception on the abort path."""
        original = RuntimeError("Spark down")
        spark = MagicMock()
        spark.sql.side_effect = original
        step = SqlStatementStep(type="sql_statement", sql="SELECT 1", on_failure="abort")

        with pytest.raises(HookError) as info:
            run_hook_steps(spark, [step], "pre", VariableContext())

        assert info.value.__cause__ is original

    def test_warn_logs_the_exception(self, caplog):
        """The warn path logs the failure with its traceback."""
        original = RuntimeError("Temporary glitch")
        spark = MagicMock()
        spark.sql.side_effect = original
        step = SqlStatementStep(type="sql_statement", sql="SELECT 1", on_failure="warn")

        with caplog.at_level(logging.WARNING):
            run_hook_steps(spark, [step], "pre", VariableContext())

        records = [r for r in caplog.records if r.levelno == logging.WARNING and r.exc_info]
        assert records
        assert records[0].exc_info[1] is original


def _table_gate(**fields: Any) -> TableExistsGate:
    return TableExistsGate(type="quality_gate", check="table_exists", source="db.missing", **fields)


def _spark(exists: bool | Exception) -> MagicMock:
    spark = MagicMock()
    if isinstance(exists, Exception):
        spark.catalog.tableExists.side_effect = exists
    else:
        spark.catalog.tableExists.return_value = exists
    return spark


class TestGateSeverity:
    """A failed gate is reported at its severity; on_failure alone decides whether it stops."""

    @pytest.mark.parametrize("phase", ["pre", "post"])
    @pytest.mark.parametrize("on_failure", [None, "abort", "warn"])
    @pytest.mark.parametrize("severity", [None, "info", "warn", "error"])
    def test_matrix(self, severity: Any, on_failure: Any, phase: str) -> None:
        stops = (on_failure or {"pre": "abort", "post": "warn"}[phase]) == "abort"
        found: list[Diagnostic] = []
        step = _table_gate(severity=severity, on_failure=on_failure)
        if stops:
            with pytest.raises(HookError) as exc_info:
                run_hook_steps(_spark(False), [step], phase, VariableContext(), diagnostics=found)
            [diag] = exc_info.value.diagnostics
            assert (diag.code, diag.severity) == ("Q101", Severity.ERROR)
            assert found == []
            return
        [result] = run_hook_steps(
            _spark(False), [step], phase, VariableContext(), diagnostics=found
        )
        assert result.status == "warned"
        assert result.severity == (severity or "warn")
        [diag] = found
        expected = {"info": Severity.INFO, "error": Severity.ERROR}.get(severity, Severity.WARNING)
        assert (diag.code, diag.severity) == ("Q101", expected)

    @pytest.mark.parametrize(
        ("fields", "effective"),
        [({}, "error"), ({"on_failure": "warn"}, "warn"), ({"severity": "info"}, "info")],
    )
    def test_a_passing_gate_has_a_severity_and_no_diagnostic(
        self, fields: dict[str, Any], effective: str
    ) -> None:
        found: list[Diagnostic] = []
        [result] = run_hook_steps(
            _spark(True), [_table_gate(**fields)], "pre", VariableContext(), diagnostics=found
        )
        assert result.severity == effective
        assert found == []

    def test_other_steps_have_no_severity(self) -> None:
        steps = [LogMessageStep(type="log_message", message="hi")]
        [result] = run_hook_steps(MagicMock(), steps, "pre", VariableContext())
        assert result.severity is None

    def test_a_gate_that_cannot_be_evaluated(self) -> None:
        found: list[Diagnostic] = []
        run_hook_steps(
            _spark(RuntimeError("catalog down\n'Plan [x#42L]")),
            [_table_gate(severity="error")],
            "post",
            VariableContext(),
            diagnostics=found,
        )
        [diag] = found
        assert (diag.code, diag.severity) == ("Q102", Severity.ERROR)
        assert diag.expected == ("RuntimeError",)
        assert "#42L" not in diag.message
        with pytest.raises(HookError) as exc_info:
            run_hook_steps(
                _spark(RuntimeError("catalog down")), [_table_gate()], "pre", VariableContext()
            )
        assert [d.code for d in exc_info.value.diagnostics] == ["Q102"]

    def test_a_failing_sql_step_keeps_its_code(self) -> None:
        spark = MagicMock()
        spark.sql.side_effect = RuntimeError("bad sql")
        steps = [SqlStatementStep(type="sql_statement", sql="SELECT x")]
        with pytest.raises(HookError) as exc_info:
            run_hook_steps(spark, steps, "pre", VariableContext())
        assert [d.code for d in failure_diagnostics(exc_info.value)] == ["E103"]

    def test_the_collector_keeps_what_did_not_stop_the_scope(self) -> None:
        collector = SpanCollector(generate_trace_id())
        found: list[Diagnostic] = []
        run_hook_steps(
            _spark(False),
            [_table_gate()],
            "post",
            VariableContext(),
            collector=collector,
            parent_span_id="s1",
            diagnostics=found,
        )
        assert collector.diagnostics("s1") == found
        assert collector.diagnostics("other") == []
