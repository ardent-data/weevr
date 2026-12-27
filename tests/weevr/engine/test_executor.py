"""Tests for execute_thread() — thread executor orchestration."""

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from quarantine_store import local_store, quarantine_folders, quarantined
from spark_helpers import create_delta_table
from weevr.config.connection_registry import ConnectionRegistry
from weevr.engine.executor import execute_thread
from weevr.engine.result import ThreadResult
from weevr.errors.exceptions import (
    DataValidationError,
    ExecutionError,
    ExportError,
    LookupResolutionError,
)
from weevr.model.connection import OneLakeConnection
from weevr.model.export import Export
from weevr.model.keys import GeneratedKey, KeyConfig
from weevr.model.lookup import Lookup
from weevr.model.pipeline import FilterParams, FilterStep, Step
from weevr.model.source import Source
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.types import SparkExpr
from weevr.model.validation import Assertion, ValidationRule
from weevr.model.write import WriteConfig

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def one_row_src(spark: SparkSession, module_delta_path) -> str:
    """Read-only one-row Delta source shared across the module."""
    path = module_delta_path("one_row_src")
    create_delta_table(spark, path, [{"id": 1}])
    return path


@pytest.fixture(scope="module")
def two_row_src(spark: SparkSession, module_delta_path) -> str:
    """Read-only two-row Delta source shared across the module."""
    path = module_delta_path("two_row_src")
    create_delta_table(spark, path, [{"id": 1}, {"id": 2}])
    return path


def _make_thread(
    name: str,
    source_path: str,
    target_path: str,
    *,
    steps: list[Step] | None = None,
    write: WriteConfig | None = None,
    keys: KeyConfig | None = None,
    validations: list[ValidationRule] | None = None,
    assertions: list[Assertion] | None = None,
    exports: list[Export] | None = None,
) -> Thread:
    """Helper to construct a minimal Thread for testing."""
    return Thread(
        name=name,
        config_version="2.0",
        sources={"main": Source(type="delta", alias=source_path)},
        steps=steps or [],
        target=Target(path=target_path),
        write=write,
        keys=keys,
        validations=validations,
        assertions=assertions,
        exports=exports,
    )


class TestCommitStampIntegration:
    """The executor stamps engine commits and attributes them exactly."""

    def test_rows_written_exact_under_interleaved_commit(
        self, spark: SparkSession, tmp_delta_path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A foreign commit between pre-version capture and the engine write
        no longer degrades rows_written."""
        from weevr.operations.target_handle import TargetHandle

        src = tmp_delta_path("stampint_src")
        tgt = tmp_delta_path("stampint_tgt")
        create_delta_table(spark, src, [{"id": 1}, {"id": 2}, {"id": 3}])
        create_delta_table(spark, tgt, [{"id": 0}])

        original_cv = TargetHandle.current_version

        def _capture_then_foreign(handle_self):  # type: ignore[no-untyped-def]
            version = original_cv(handle_self)
            spark.createDataFrame([{"id": 100}]).write.format("delta").mode("append").save(tgt)
            return version

        monkeypatch.setattr(TargetHandle, "current_version", _capture_then_foreign)
        thread = _make_thread("stamp_thread", src, tgt, write=WriteConfig(mode="append"))
        result = execute_thread(spark, thread)
        monkeypatch.undo()

        assert result.status == "success"
        assert result.rows_written == 3

    def test_stamp_run_id_matches_audit_run_identity(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        """The stamp's run_id is the same run identity audit columns carry —
        the join key between table history and telemetry."""
        import json

        from weevr.delta import resolve_delta_table

        tgt = tmp_delta_path("stampid_tgt")

        thread = Thread(
            name="stamp_identity",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=one_row_src)},
            steps=[],
            target=Target(path=tgt, audit_columns={"_run_id": "'${run.id}'"}),
        )
        result = execute_thread(spark, thread)
        assert result.status == "success"

        audit_run_id = spark.read.format("delta").load(tgt).collect()[0]["_run_id"]
        raw = resolve_delta_table(spark, tgt).history(1).select("userMetadata").collect()[0][0]
        assert raw is not None
        stamp = json.loads(raw)
        assert stamp["engine"] == "weevr"
        assert stamp["run_id"] == audit_run_id
        assert stamp["thread"] == "stamp_identity"


class TestUnknownRowsWritten:
    """Attribution failure surfaces as an unknown count plus a warning."""

    def test_attribution_failure_surfaces_unknown_with_warning(
        self, spark: SparkSession, tmp_delta_path, two_row_src, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from weevr.operations.target_handle import TargetHandle

        tgt = tmp_delta_path("unknown_tgt")
        create_delta_table(spark, tgt, [{"id": 0}])
        monkeypatch.setattr(
            TargetHandle, "commit_metrics_after", lambda self, pre, stamp=None: None
        )

        thread = _make_thread("unknown_rows", two_row_src, tgt, write=WriteConfig(mode="append"))
        result = execute_thread(spark, thread)
        monkeypatch.undo()

        assert result.status == "success"
        assert result.rows_written is None
        assert result.telemetry is not None
        assert result.telemetry.rows_written is None
        assert [d.code for d in result.telemetry.diagnostics] == ["E119"]
        assert result.telemetry.diagnostics[0].node == "unknown_rows"

    def test_success_path_reports_exact_int_without_warning(
        self, spark: SparkSession, tmp_delta_path, two_row_src
    ) -> None:
        tgt = tmp_delta_path("known_tgt")

        thread = _make_thread("known_rows", two_row_src, tgt)
        result = execute_thread(spark, thread)

        assert result.rows_written == 2
        assert result.telemetry is not None
        assert result.telemetry.diagnostics == []


class TestExecuteThreadResult:
    """ThreadResult fields populated correctly by execute_thread."""

    def test_success_result_fields(self, spark: SparkSession, tmp_delta_path) -> None:
        """One plain run populates every ThreadResult field.

        The thread has no lookups, exports, resources, or connections, so this
        also covers the plain path those features must leave unchanged.
        """
        src = tmp_delta_path("rows_src")
        tgt = tmp_delta_path("rows_tgt")
        create_delta_table(spark, src, [{"id": i} for i in range(5)])

        thread = _make_thread("my_thread", src, tgt)  # no explicit write mode
        result = execute_thread(spark, thread)

        assert isinstance(result, ThreadResult)
        assert result.status == "success"
        assert result.thread_name == "my_thread"
        assert result.rows_written == 5
        assert result.write_mode == "overwrite"  # the default
        assert result.target_path == tgt
        assert result.telemetry is not None
        assert result.telemetry.export_results == []

    def test_result_write_mode_overwrite(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        tgt = tmp_delta_path("mode_tgt")

        thread = _make_thread("mode_thread", one_row_src, tgt, write=WriteConfig(mode="overwrite"))
        result = execute_thread(spark, thread)

        assert result.write_mode == "overwrite"


class TestExecuteThreadWrites:
    """execute_thread actually writes data to the target."""

    def test_data_written_to_target_delta_table(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("write_src")
        tgt = tmp_delta_path("write_tgt")
        create_delta_table(spark, src, [{"id": 1, "val": "a"}, {"id": 2, "val": "b"}])

        thread = _make_thread("write_thread", src, tgt)
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert written.count() == 2

    def test_pipeline_steps_applied_before_write(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("steps_src")
        tgt = tmp_delta_path("steps_tgt")
        create_delta_table(
            spark,
            src,
            [
                {"id": 1, "amount": 100},
                {"id": 2, "amount": 30},
            ],
        )

        steps: list[Step] = [FilterStep(filter=FilterParams(expr=SparkExpr("amount > 50")))]
        thread = _make_thread("steps_thread", src, tgt, steps=steps)
        result = execute_thread(spark, thread)

        assert result.rows_written == 1
        written = spark.read.format("delta").load(tgt)
        assert written.count() == 1

    def test_keys_computed_before_write(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("keys_src")
        tgt = tmp_delta_path("keys_tgt")
        create_delta_table(spark, src, [{"id": 1, "name": "alice"}])

        keys = KeyConfig(
            business_key=["id"],
            surrogate_key=GeneratedKey(name="sk"),
        )
        thread = _make_thread("keys_thread", src, tgt, keys=keys)
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert "sk" in written.columns

    def test_append_mode_accumulates_rows(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        tgt = tmp_delta_path("append_tgt")
        create_delta_table(spark, tgt, [{"id": 0}])

        thread = _make_thread("append_thread", one_row_src, tgt, write=WriteConfig(mode="append"))
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert written.count() == 2


class TestExecuteThreadErrors:
    """Error handling in execute_thread."""

    def test_missing_source_raises_execution_error(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("err_tgt")
        thread = _make_thread("err_thread", "/nonexistent/path", tgt)

        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread)

        assert exc_info.value.thread_name == "err_thread"


class TestExecuteThreadTelemetry:
    """Telemetry populated on ThreadResult."""

    def test_telemetry_populated_without_rules(
        self, spark: SparkSession, tmp_delta_path, two_row_src
    ) -> None:
        tgt = tmp_delta_path("tel_tgt")

        thread = _make_thread("tel_thread", two_row_src, tgt)
        result = execute_thread(spark, thread)

        assert result.telemetry is not None
        assert result.telemetry.validation_results == []
        assert result.telemetry.assertion_results == []
        assert result.telemetry.rows_read == 2
        assert result.telemetry.rows_written == 2
        assert result.telemetry.rows_quarantined == 0


class TestExecuteThreadValidation:
    """Validation integration in execute_thread."""

    def test_error_severity_quarantines_rows(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("val_src")
        tgt = tmp_delta_path("val_tgt")
        create_delta_table(spark, src, [{"id": 1, "amount": 100}, {"id": 2, "amount": -5}])

        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="positive")
        ]
        thread = _make_thread("val_thread", src, tgt, validations=rules)
        store = local_store(Path(tgt).parent)
        result = execute_thread(spark, thread, quarantine_store=store)

        assert result.status == "success"
        assert result.rows_written == 1  # Only clean row written
        assert result.telemetry is not None
        assert result.telemetry.rows_quarantined > 0
        assert len(result.telemetry.validation_results) == 1
        assert result.telemetry.validation_results[0].rows_failed == 1

        assert [row["id"] for row in quarantined(spark, store).collect()] == [2]

    def test_fatal_validation_raises(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("fatal_src")
        tgt = tmp_delta_path("fatal_tgt")
        create_delta_table(spark, src, [{"id": 1, "amount": -5}])

        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="abort", name="must_positive")
        ]
        thread = _make_thread("fatal_thread", src, tgt, validations=rules)

        with pytest.raises(DataValidationError):
            execute_thread(spark, thread)

    def test_unevaluable_error_rule_fails_before_writing(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src = tmp_delta_path("unevaluable_src")
        tgt = tmp_delta_path("unevaluable_tgt")
        create_delta_table(spark, src, [{"id": 1, "amount": 100}])

        rules = [
            ValidationRule(
                expr=SparkExpr("amount_usd > 0"), on_failure="quarantine", name="renamed_col"
            )
        ]
        thread = _make_thread("unevaluable_thread", src, tgt, validations=rules)

        with pytest.raises(DataValidationError) as exc:
            execute_thread(spark, thread)
        assert "renamed_col" in str(exc.value)
        assert not (Path(tgt) / "_delta_log").exists()

    def test_unevaluable_warn_rule_runs_and_warns(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src = tmp_delta_path("unevaluable_warn_src")
        tgt = tmp_delta_path("unevaluable_warn_tgt")
        create_delta_table(spark, src, [{"id": 1, "amount": 100}, {"id": 2, "amount": -5}])

        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="positive"),
            ValidationRule(expr=SparkExpr("amount_usd > 0"), on_failure="warn", name="renamed_col"),
        ]
        thread = _make_thread("unevaluable_warn_thread", src, tgt, validations=rules)
        result = execute_thread(spark, thread, quarantine_store=local_store(Path(tgt).parent))

        assert result.status == "success"
        assert result.rows_written == 1
        assert result.telemetry is not None
        assert [d.code for d in result.telemetry.diagnostics] == ["Q202"]
        assert result.telemetry.diagnostics[0].expected == ("renamed_col",)
        by_name = {r.rule_name: r for r in result.telemetry.validation_results}
        assert by_name["renamed_col"].applied is False

    def test_rows_quarantined_counts_source_rows(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("multi_rule_src")
        tgt = tmp_delta_path("multi_rule_tgt")
        create_delta_table(
            spark,
            src,
            [
                {"id": 1, "amount": -5},
                {"id": 2, "amount": 3},
                {"id": 3, "amount": -1},
            ],
        )
        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="amt_pos"),
            ValidationRule(expr=SparkExpr("id = 2"), on_failure="quarantine", name="only_two"),
        ]
        thread = _make_thread("multi_rule_thread", src, tgt, validations=rules)
        store = local_store(Path(tgt).parent)
        result = execute_thread(spark, thread, quarantine_store=store)

        assert result.telemetry is not None
        assert result.rows_written == 1
        assert result.telemetry.rows_quarantined == 2
        assert result.telemetry.rows_read == (
            result.rows_written + result.telemetry.rows_quarantined
        )
        assert quarantined(spark, store).count() == 2  # a row that fails both rules is kept once


class TestExecuteThreadAssertions:
    """Assertion integration in execute_thread."""

    def test_passing_assertions_recorded(
        self, spark: SparkSession, tmp_delta_path, two_row_src
    ) -> None:
        tgt = tmp_delta_path("assert_tgt")

        assertions = [Assertion(type="row_count", min=1, max=10)]
        thread = _make_thread("assert_thread", two_row_src, tgt, assertions=assertions)
        result = execute_thread(spark, thread)

        assert result.telemetry is not None
        assert len(result.telemetry.assertion_results) == 1
        assert result.telemetry.assertion_results[0].status == "passed"

    def test_failed_assertion_does_not_fail_thread(
        self, spark: SparkSession, tmp_delta_path, two_row_src
    ) -> None:
        # Assertions report; they never change the thread's status, even at
        # severity error. No diagnostic: the assertion was evaluated.
        tgt = tmp_delta_path("assert_fail_tgt")
        assertions = [Assertion(type="row_count", max=1, severity="error")]
        thread = _make_thread("assert_fail", two_row_src, tgt, assertions=assertions)
        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.assertion_results[0].status == "failed"
        assert result.telemetry.diagnostics == []

    def test_errored_assertion_records_e111_on_thread_node(
        self, spark: SparkSession, tmp_delta_path, two_row_src
    ) -> None:
        # An assertion that cannot be evaluated is errored, not failed, and is
        # recorded on the thread's node; like a failed one it leaves the
        # thread's status alone.
        tgt = tmp_delta_path("assert_err_tgt")
        assertions = [
            Assertion(type="expression", expr=SparkExpr("INVALID_SQL !!!"), severity="error"),
            Assertion(type="row_count", min=1),
        ]
        thread = _make_thread("assert_err", two_row_src, tgt, assertions=assertions)
        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.telemetry is not None
        statuses = [r.status for r in result.telemetry.assertion_results]
        assert statuses == ["errored", "passed"]
        e111 = [d for d in result.telemetry.diagnostics if d.code == "E111"]
        assert len(e111) == 1
        assert e111[0].node == "assert_err"
        assert e111[0].expected == ("ParseException",)

    def test_unreadable_target_errors_every_assertion(
        self, spark: SparkSession, tmp_delta_path, two_row_src, monkeypatch
    ) -> None:
        from weevr.operations import assertions as assertions_mod

        def _unreadable(spark_arg, path_arg):  # type: ignore[no-untyped-def]
            raise RuntimeError("target unreadable")

        monkeypatch.setattr(assertions_mod, "read_delta", _unreadable)
        tgt = tmp_delta_path("assert_unread_tgt")
        assertions = [Assertion(type="row_count", min=1), Assertion(type="unique", columns=["id"])]
        thread = _make_thread("assert_unread", two_row_src, tgt, assertions=assertions)
        result = execute_thread(spark, thread)

        assert result.telemetry is not None
        assert [r.status for r in result.telemetry.assertion_results] == ["errored", "errored"]
        e111 = [d for d in result.telemetry.diagnostics if d.code == "E111"]
        assert [(d.node, d.expected) for d in e111] == [("assert_unread", ("RuntimeError",))]


class TestExecuteThreadLookups:
    """Lookup source resolution in execute_thread."""

    def test_lookup_source_resolved_from_cached(self, spark: SparkSession, tmp_delta_path) -> None:
        """A lookup source is resolved from a pre-cached DataFrame."""
        tgt = tmp_delta_path("lkp_cached_tgt")
        lookup_src = tmp_delta_path("lkp_data")
        create_delta_table(spark, lookup_src, [{"id": 1, "val": "x"}, {"id": 2, "val": "y"}])

        # Thread with a single lookup-based source
        thread = Thread(
            name="lookup_thread",
            config_version="2.0",
            sources={"ref": Source(lookup="my_lookup")},
            steps=[],
            target=Target(path=tgt),
        )

        # Pre-cached DataFrame
        cached_df = spark.read.format("delta").load(lookup_src)
        cached_lookups = {"my_lookup": cached_df}

        # Lookup definition (not used since it's cached)
        weave_lookups = {
            "my_lookup": Lookup(source=Source(type="delta", alias=lookup_src)),
        }

        result = execute_thread(
            spark, thread, cached_lookups=cached_lookups, weave_lookups=weave_lookups
        )

        assert result.status == "success"
        assert result.rows_written == 2

    def test_lookup_source_read_on_demand(self, spark: SparkSession, tmp_delta_path) -> None:
        """A non-materialized lookup source is read on-demand from the definition."""
        tgt = tmp_delta_path("lkp_demand_tgt")
        lookup_src = tmp_delta_path("lkp_demand_data")
        create_delta_table(spark, lookup_src, [{"id": 10}])

        thread = Thread(
            name="demand_thread",
            config_version="2.0",
            sources={"ref": Source(lookup="demand_lookup")},
            steps=[],
            target=Target(path=tgt),
        )

        # No cached DataFrame — only the definition
        weave_lookups = {
            "demand_lookup": Lookup(source=Source(type="delta", alias=lookup_src)),
        }

        result = execute_thread(spark, thread, weave_lookups=weave_lookups)

        assert result.status == "success"
        assert result.rows_written == 1

    def test_mixed_lookup_and_normal_sources(
        self, spark: SparkSession, tmp_delta_path, two_row_src
    ) -> None:
        """Thread with both a normal source and a lookup source works correctly."""
        lookup_src = tmp_delta_path("lkp_mix_lookup")
        tgt = tmp_delta_path("lkp_mix_tgt")
        create_delta_table(spark, lookup_src, [{"id": 100}])

        thread = Thread(
            name="mixed_thread",
            config_version="2.0",
            sources={
                "main": Source(type="delta", alias=two_row_src),
                "ref": Source(lookup="ref_lookup"),
            },
            steps=[],
            target=Target(path=tgt),
        )

        cached_df = spark.read.format("delta").load(lookup_src)
        cached_lookups = {"ref_lookup": cached_df}
        weave_lookups = {
            "ref_lookup": Lookup(source=Source(type="delta", alias=lookup_src)),
        }

        result = execute_thread(
            spark, thread, cached_lookups=cached_lookups, weave_lookups=weave_lookups
        )

        # Primary source (main) drives the write — 2 rows
        assert result.status == "success"
        assert result.rows_written == 2

    def test_undefined_lookup_raises_error(self, spark: SparkSession, tmp_delta_path) -> None:
        """Referencing an undefined lookup raises ExecutionError wrapping the resolution error."""
        tgt = tmp_delta_path("lkp_undef_tgt")

        thread = Thread(
            name="undef_thread",
            config_version="2.0",
            sources={"ref": Source(lookup="nonexistent")},
            steps=[],
            target=Target(path=tgt),
        )

        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread, weave_lookups={})

        assert isinstance(exc_info.value.__cause__, LookupResolutionError)
        assert "nonexistent" in str(exc_info.value.__cause__)


class TestExecuteThreadExports:
    """Test export execution in execute_thread."""

    def test_exports_write_data(self, spark: SparkSession, tmp_delta_path, two_row_src) -> None:
        """Thread with exports writes to secondary destinations."""
        tgt = tmp_delta_path("exp_tgt")
        exp_path = tmp_delta_path("exp_parquet")

        exports = [Export(name="archive", type="parquet", path=exp_path)]
        thread = _make_thread("export_thread", two_row_src, tgt, exports=exports)
        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.rows_written == 2
        assert result.telemetry is not None
        assert len(result.telemetry.export_results) == 1
        assert result.telemetry.export_results[0].name == "archive"
        assert result.telemetry.export_results[0].status == "success"
        assert result.telemetry.export_results[0].rows_written == 2
        # Verify export data was written
        exported = spark.read.parquet(exp_path)
        assert exported.count() == 2

    def test_disabled_export_not_written(
        self, spark: SparkSession, tmp_delta_path, two_row_src
    ) -> None:
        """A disabled export on a thread is skipped; the enabled one is written."""
        tgt = tmp_delta_path("exp_disabled_tgt")
        on_path = tmp_delta_path("exp_disabled_on")
        off_path = tmp_delta_path("exp_disabled_off")

        exports = [
            Export(name="archive", type="parquet", path=on_path),
            Export(name="extract", type="parquet", path=off_path, enabled=False),
        ]
        thread = _make_thread("export_disabled", two_row_src, tgt, exports=exports)
        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.telemetry is not None
        assert [r.name for r in result.telemetry.export_results] == ["archive"]
        assert spark.read.parquet(on_path).count() == 2
        assert not any(Path(off_path).iterdir())

    def test_export_warn_continues(self, spark: SparkSession, tmp_delta_path, one_row_src) -> None:
        """Export with on_failure=warn logs error but thread succeeds."""
        tgt = tmp_delta_path("warn_tgt")

        exports = [
            Export(
                name="bad_export",
                type="parquet",
                path="/nonexistent/\x00invalid",
                on_failure="warn",
            )
        ]
        thread = _make_thread("warn_thread", one_row_src, tgt, exports=exports)
        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.telemetry is not None
        assert len(result.telemetry.export_results) == 1
        assert result.telemetry.export_results[0].status == "warned"
        assert result.telemetry.export_results[0].error is not None

    def test_export_abort_raises(self, spark: SparkSession, tmp_delta_path, one_row_src) -> None:
        """Export with on_failure=abort raises ExportError."""
        tgt = tmp_delta_path("abort_tgt")

        exports = [
            Export(
                name="critical",
                type="parquet",
                path="/nonexistent/\x00invalid",
                on_failure="abort",
            )
        ]
        thread = _make_thread("abort_thread", one_row_src, tgt, exports=exports)
        with pytest.raises(ExportError, match="critical"):
            execute_thread(spark, thread)

    def test_multiple_exports(self, spark: SparkSession, tmp_delta_path) -> None:
        """Thread with multiple exports writes all of them."""
        src = tmp_delta_path("multi_src")
        tgt = tmp_delta_path("multi_tgt")
        exp1 = tmp_delta_path("multi_exp1")
        exp2 = tmp_delta_path("multi_exp2")
        create_delta_table(spark, src, [{"id": 1}, {"id": 2}, {"id": 3}])

        exports = [
            Export(name="pq_archive", type="parquet", path=exp1),
            Export(name="json_feed", type="json", path=exp2),
        ]
        thread = _make_thread("multi_export_thread", src, tgt, exports=exports)
        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.telemetry is not None
        assert len(result.telemetry.export_results) == 2
        assert result.telemetry.export_results[0].name == "pq_archive"
        assert result.telemetry.export_results[1].name == "json_feed"
        assert spark.read.parquet(exp1).count() == 3
        assert spark.read.json(exp2).count() == 3


class TestThreadResourceLifecycle:
    """Thread-level resource lifecycle in execute_thread."""

    def test_cleanup_logs_failed_unpersist_and_releases_the_rest(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Release stays best-effort, but a failed unpersist leaves a trace.
        import logging

        from weevr.engine.executor import _ThreadCleanup

        released: list[str] = []

        class _Frame:
            def __init__(self, name: str, fails: bool) -> None:
                self.name, self.fails = name, fails

            def unpersist(self) -> None:
                if self.fails:
                    raise RuntimeError("unpersist failed")
                released.append(self.name)

        cleanup = _ThreadCleanup(
            cdc_window=_Frame("cdc", fails=True), working_frame=_Frame("working", fails=False)
        )
        with caplog.at_level(logging.DEBUG, logger="weevr.engine.executor"):
            cleanup.release()

        assert released == ["working"]
        failed = [r for r in caplog.records if r.levelno == logging.DEBUG and r.exc_info]
        assert len(failed) == 1

    def test_thread_pre_steps_run_before_execution(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        """Thread pre_steps execute before the core read/transform/write pipeline."""
        tgt = tmp_delta_path("pre_tgt")

        # Use a log_message pre_step; verify via mock logging
        from unittest.mock import patch

        from weevr.model.hooks import HookStep, LogMessageStep

        pre_steps: list[HookStep] = [
            LogMessageStep(type="log_message", message="thread-pre-fired", level="info"),
        ]
        thread = Thread(
            name="pre_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=one_row_src)},
            steps=[],
            target=Target(path=tgt),
            pre_steps=pre_steps,
        )

        with patch("weevr.engine.hooks.logger") as mock_logger:
            result = execute_thread(spark, thread)

        assert result.status == "success"
        # Verify the log message was emitted by the pre_step
        log_messages = [str(call) for call in mock_logger.log.call_args_list]
        assert any("thread-pre-fired" in msg for msg in log_messages)

    def test_thread_post_steps_run_after_execution(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        """Thread post_steps execute after the core pipeline completes."""
        tgt = tmp_delta_path("post_tgt")

        from unittest.mock import patch

        from weevr.model.hooks import HookStep, LogMessageStep

        post_steps: list[HookStep] = [
            LogMessageStep(type="log_message", message="thread-post-fired", level="info"),
        ]
        thread = Thread(
            name="post_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=one_row_src)},
            steps=[],
            target=Target(path=tgt),
            post_steps=post_steps,
        )

        with patch("weevr.engine.hooks.logger") as mock_logger:
            result = execute_thread(spark, thread)

        assert result.status == "success"
        log_messages = [str(call) for call in mock_logger.log.call_args_list]
        assert any("thread-post-fired" in msg for msg in log_messages)

    def test_thread_lookups_materialize_and_merge(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        """Thread-level lookups are materialized and merged with weave-level cached lookups."""
        tgt = tmp_delta_path("tlkp_tgt")
        thread_lookup_src = tmp_delta_path("tlkp_ref")
        create_delta_table(spark, thread_lookup_src, [{"ref_id": 10, "val": "x"}])

        # Thread with a source that references a thread-level lookup
        thread = Thread(
            name="tlkp_thread",
            config_version="2.0",
            sources={
                "main": Source(type="delta", alias=one_row_src),
                "ref": Source(lookup="thread_ref"),
            },
            steps=[],
            target=Target(path=tgt),
            lookups={
                "thread_ref": Lookup(
                    source=Source(type="delta", alias=thread_lookup_src),
                    materialize=True,
                ),
            },
        )

        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.rows_written == 1

    def test_thread_lookups_cleanup_on_failure(self, spark: SparkSession, tmp_delta_path) -> None:
        """Thread-level lookup cleanup runs even when execution fails."""
        from unittest.mock import patch

        thread_lookup_src = tmp_delta_path("tlkp_fail_ref")
        create_delta_table(spark, thread_lookup_src, [{"ref_id": 1}])

        # Thread with invalid source path but valid thread-level lookup
        thread = Thread(
            name="tlkp_fail_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias="/nonexistent/path")},
            steps=[],
            target=Target(path="/tmp/fail_tgt"),
            lookups={
                "fail_ref": Lookup(
                    source=Source(type="delta", alias=thread_lookup_src),
                    materialize=True,
                ),
            },
        )

        with patch("weevr.engine.executor.cleanup_lookups") as mock_cleanup:
            with pytest.raises(ExecutionError):
                execute_thread(spark, thread)
            # cleanup_lookups should have been called with the thread-level lookups
            mock_cleanup.assert_called_once()
            cleanup_arg = mock_cleanup.call_args[0][0]
            assert "fail_ref" in cleanup_arg

    def test_thread_column_sets_merged_with_weave(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Thread-level column_sets merge with weave-level, thread wins on conflict."""
        from weevr.model.column_set import ColumnSet
        from weevr.model.pipeline import RenameParams, RenameStep

        src = tmp_delta_path("tcs_src")
        tgt = tmp_delta_path("tcs_tgt")
        create_delta_table(spark, src, [{"old_name": 1, "other": 2}])

        # Thread-level column_set overrides weave-level
        thread = Thread(
            name="tcs_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=src)},
            steps=[
                RenameStep(rename=RenameParams(column_set="my_cs")),
            ],
            target=Target(path=tgt),
            column_sets={
                "my_cs": ColumnSet(
                    param="cs_param",
                ),
            },
        )

        # Weave-level column_sets passed to execute_thread (different mapping)
        weave_column_sets = {"old_name": "weave_renamed"}
        weave_column_set_defs = {
            "my_cs": ColumnSet(param="cs_param"),
        }

        # Thread-level should win — pass thread_cs via the thread model
        # The resolved_params provide the mapping for the param-based column set
        result = execute_thread(
            spark,
            thread,
            resolved_params={"cs_param": {"old_name": "new_name"}},
            column_sets={"my_cs": weave_column_sets},
            column_set_defs=weave_column_set_defs,
        )

        assert result.status == "success"
        written = spark.read.format("delta").load(tgt)
        # Thread-level column_set should be used (new_name, not weave_renamed)
        assert "new_name" in written.columns

    def test_thread_variables_merged_with_weave(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        """Thread-level variables create a VariableContext for hook step resolution."""
        tgt = tmp_delta_path("tvar_tgt")

        from unittest.mock import patch

        from weevr.model.hooks import LogMessageStep
        from weevr.model.variable import VariableSpec

        # Thread has a variable with a default, used in a pre_step log message
        thread = Thread(
            name="tvar_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=one_row_src)},
            steps=[],
            target=Target(path=tgt),
            variables={
                "my_var": VariableSpec(type="string", default="hello-from-thread"),
            },
            pre_steps=[
                LogMessageStep(
                    type="log_message",
                    message="var=${var.my_var}",
                    level="info",
                ),
            ],
        )

        with patch("weevr.engine.hooks.logger") as mock_logger:
            result = execute_thread(spark, thread)

        assert result.status == "success"
        # Check that the variable was resolved in the log message
        log_messages = [str(call) for call in mock_logger.log.call_args_list]
        assert any("var=hello-from-thread" in msg for msg in log_messages)


class TestExecuteThreadConnections:
    """Connection resolution integration in execute_thread."""

    def test_target_connection_undefined_raises_execution_error(
        self, spark: SparkSession, one_row_src
    ) -> None:
        """Target referencing an undefined connection raises ExecutionError."""

        thread = Thread(
            name="undef_conn_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=one_row_src)},
            steps=[],
            target=Target(connection="missing_conn", table="my_table"),
        )

        with pytest.raises(ExecutionError, match="missing_conn"):
            execute_thread(spark, thread)

    def test_target_connection_resolved_to_abfss_path(
        self, spark: SparkSession, two_row_src
    ) -> None:
        """Target with a connection resolves to an abfss:// path and writes there."""
        from unittest.mock import patch

        conn = OneLakeConnection(
            type="onelake",
            workspace="ws-guid-1234",
            lakehouse="lh-guid-5678",
        )
        connections = {"my_conn": conn}

        thread = Thread(
            name="conn_tgt_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=two_row_src)},
            steps=[],
            target=Target(connection="my_conn", table="sales"),
        )

        expected_path = "abfss://ws-guid-1234@onelake.dfs.fabric.microsoft.com/lh-guid-5678.Lakehouse/Tables/sales"

        captured_paths: list[str] = []

        def fake_write_target(spark_arg, df_arg, target_arg, write_arg, path_arg, **_kwargs):
            captured_paths.append(path_arg)
            return df_arg.count()

        with patch("weevr.engine.executor.write_target", side_effect=fake_write_target):
            execute_thread(spark, thread, registry=ConnectionRegistry(connections))

        assert len(captured_paths) == 1
        assert captured_paths[0] == expected_path

    def test_target_connection_with_schema_override(self, spark: SparkSession, one_row_src) -> None:
        """Target with connection and schema override includes schema in resolved path."""
        from unittest.mock import patch

        conn = OneLakeConnection(
            type="onelake",
            workspace="ws-abc",
            lakehouse="lh-def",
        )
        connections = {"silver_conn": conn}

        thread = Thread(
            name="schema_conn_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=one_row_src)},
            steps=[],
            target=Target(connection="silver_conn", schema_override="silver", table="customers"),  # type: ignore[call-arg]
        )

        expected_path = "abfss://ws-abc@onelake.dfs.fabric.microsoft.com/lh-def.Lakehouse/Tables/silver/customers"

        captured_paths: list[str] = []

        def fake_write_target(spark_arg, df_arg, target_arg, write_arg, path_arg, **_kwargs):
            captured_paths.append(path_arg)
            return df_arg.count()

        with patch("weevr.engine.executor.write_target", side_effect=fake_write_target):
            execute_thread(spark, thread, registry=ConnectionRegistry(connections))

        assert len(captured_paths) == 1
        assert captured_paths[0] == expected_path

    def test_export_connection_undefined_raises_export_error(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        """Export referencing an undefined connection raises ExportError."""
        tgt = tmp_delta_path("exp_conn_undef_tgt")

        exports = [
            Export(
                name="bad_export",
                type="delta",
                connection="nonexistent_conn",
                table="output",
                on_failure="abort",
            )
        ]
        thread = _make_thread("exp_conn_undef_thread", one_row_src, tgt, exports=exports)

        with pytest.raises(ExportError, match="nonexistent_conn"):
            execute_thread(spark, thread, registry=ConnectionRegistry({}))

    def test_export_connection_resolved_to_abfss_path(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        """Export with connection resolves to abfss:// path when writing."""
        from unittest.mock import patch

        tgt = tmp_delta_path("exp_conn_tgt")

        conn = OneLakeConnection(
            type="onelake",
            workspace="ws-exp",
            lakehouse="lh-exp",
        )
        connections = {"export_conn": conn}

        exports = [
            Export(
                name="conn_export",
                type="delta",
                connection="export_conn",
                table="archive",
                on_failure="abort",
            )
        ]
        thread = _make_thread("exp_conn_thread", one_row_src, tgt, exports=exports)

        expected_path = (
            "abfss://ws-exp@onelake.dfs.fabric.microsoft.com/lh-exp.Lakehouse/Tables/archive"
        )

        captured_export_paths: list[str] = []

        def fake_write_export(spark_arg, df_arg, export_arg, row_count=None):
            from weevr.telemetry.results import ExportResult

            captured_export_paths.append(export_arg.path or "")
            return ExportResult(
                name=export_arg.name,
                type=export_arg.type,
                target=export_arg.path or "",
                status="success",
                rows_written=df_arg.count(),
                duration_ms=0.0,
            )

        with patch("weevr.engine.executor.write_export", side_effect=fake_write_export):
            execute_thread(spark, thread, registry=ConnectionRegistry(connections))

        assert len(captured_export_paths) == 1
        assert captured_export_paths[0] == expected_path


class TestResolveWithBlock:
    """Unit tests for resolve_with_block — CTE resolution phase."""

    def test_single_cte_filter_registered_in_sources(self, spark: SparkSession) -> None:
        """A CTE with a filter step produces a filtered DataFrame in the enriched registry."""
        from weevr.engine.executor import resolve_with_block

        orders = spark.createDataFrame(
            [{"id": 1, "amount": 200}, {"id": 2, "amount": 30}, {"id": 3, "amount": 150}]
        )
        sources_map = {"orders": orders}

        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"orders": {"type": "delta", "alias": "/fake/path"}},
                "steps": [],
                "target": {"path": "/fake/target"},
                "with": {
                    "big_orders": {
                        "from": "orders",
                        "steps": [{"filter": {"expr": "amount > 100"}}],
                    }
                },
            }
        )

        result = resolve_with_block(thread, sources_map)

        assert "big_orders" in result
        assert result["big_orders"].count() == 2

    def test_original_sources_preserved(self, spark: SparkSession) -> None:
        """resolve_with_block does not mutate the original sources_map."""
        from weevr.engine.executor import resolve_with_block

        orders = spark.createDataFrame([{"id": 1, "amount": 50}])
        sources_map = {"orders": orders}

        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"orders": {"type": "delta", "alias": "/fake/path"}},
                "steps": [],
                "target": {"path": "/fake/target"},
                "with": {
                    "filtered": {"from": "orders", "steps": [{"filter": {"expr": "amount > 10"}}]}
                },
            }
        )

        resolve_with_block(thread, sources_map)

        assert set(sources_map.keys()) == {"orders"}

    def test_cte_result_joinable_in_main_pipeline(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """CTE registered by resolve_with_block can be joined in the main pipeline."""
        src = tmp_delta_path("cte_join_src")
        tgt = tmp_delta_path("cte_join_tgt")

        create_delta_table(
            spark,
            src,
            [
                {"id": 1, "amount": 200},
                {"id": 2, "amount": 30},
                {"id": 3, "amount": 150},
            ],
        )

        # CTE: filter to high-value rows, then keep only `id` to avoid join column ambiguity
        thread = Thread.model_validate(
            {
                "name": "cte_join",
                "config_version": "2.0",
                "sources": {"orders": {"type": "delta", "alias": src}},
                "steps": [{"join": {"source": "big_orders", "on": ["id"], "type": "inner"}}],
                "target": {"path": tgt},
                "with": {
                    "big_orders": {
                        "from": "orders",
                        "steps": [
                            {"filter": {"expr": "amount > 100"}},
                            {"select": {"columns": ["id"]}},
                        ],
                    }
                },
            }
        )

        result = execute_thread(spark, thread)

        assert result.rows_written == 2

    def test_cte_chaining_b_from_a(self, spark: SparkSession) -> None:
        """CTE B declared after CTE A can reference CTE A as its source."""
        from weevr.engine.executor import resolve_with_block

        data = spark.createDataFrame(
            [{"id": 1, "val": 10}, {"id": 2, "val": 20}, {"id": 3, "val": 30}]
        )
        sources_map = {"raw": data}

        thread = Thread.model_validate(
            {
                "name": "chain",
                "config_version": "2.0",
                "sources": {"raw": {"type": "delta", "alias": "/fake/path"}},
                "steps": [],
                "target": {"path": "/fake/target"},
                "with": {
                    "cte_a": {"from": "raw", "steps": [{"filter": {"expr": "val >= 20"}}]},
                    "cte_b": {"from": "cte_a", "steps": [{"filter": {"expr": "val >= 30"}}]},
                },
            }
        )

        result = resolve_with_block(thread, sources_map)

        assert result["cte_a"].count() == 2
        assert result["cte_b"].count() == 1

    def test_thread_without_with_block_unchanged(self, spark: SparkSession, tmp_delta_path) -> None:
        """Thread with no with: block executes without change — backward compatibility."""
        src = tmp_delta_path("no_cte_src")
        tgt = tmp_delta_path("no_cte_tgt")
        create_delta_table(spark, src, [{"id": 1}, {"id": 2}, {"id": 3}])

        thread = Thread(
            name="no_cte",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=src)},
            steps=[],
            target=Target(path=tgt),
        )

        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.rows_written == 3


class TestResolveWithBlockTelemetry:
    """CTE telemetry spans emitted by resolve_with_block."""

    def test_two_ctes_produce_two_child_spans(self, spark: SparkSession) -> None:
        """A thread with 2 CTEs produces 2 cte:* child spans in the collector."""
        from weevr.engine.executor import resolve_with_block
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        data = spark.createDataFrame(
            [{"id": 1, "val": 10}, {"id": 2, "val": 20}, {"id": 3, "val": 30}]
        )
        sources_map = {"raw": data}

        thread = Thread.model_validate(
            {
                "name": "multi_cte",
                "config_version": "2.0",
                "sources": {"raw": {"type": "delta", "alias": "/fake/path"}},
                "steps": [],
                "target": {"path": "/fake/target"},
                "with": {
                    "cte_low": {"from": "raw", "steps": [{"filter": {"expr": "val <= 20"}}]},
                    "cte_high": {"from": "raw", "steps": [{"filter": {"expr": "val >= 20"}}]},
                },
            }
        )

        collector = SpanCollector(generate_trace_id())
        resolve_with_block(thread, sources_map, collector=collector)

        spans = collector.get_spans()
        cte_spans = [s for s in spans if s.name.startswith("cte:")]
        assert len(cte_spans) == 2
        cte_names = {s.name for s in cte_spans}
        assert cte_names == {"cte:cte_low", "cte:cte_high"}

    def test_cte_span_has_duration(self, spark: SparkSession) -> None:
        """Each CTE span records a non-None end_time so duration can be derived."""
        from weevr.engine.executor import resolve_with_block
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        data = spark.createDataFrame([{"id": 1, "val": 5}, {"id": 2, "val": 15}])
        sources_map = {"raw": data}

        thread = Thread.model_validate(
            {
                "name": "dur_cte",
                "config_version": "2.0",
                "sources": {"raw": {"type": "delta", "alias": "/fake/path"}},
                "steps": [],
                "target": {"path": "/fake/target"},
                "with": {"filtered": {"from": "raw", "steps": [{"filter": {"expr": "val > 10"}}]}},
            }
        )

        collector = SpanCollector(generate_trace_id())
        resolve_with_block(thread, sources_map, collector=collector)

        spans = collector.get_spans()
        cte_spans = [s for s in spans if s.name.startswith("cte:")]
        assert len(cte_spans) == 1
        assert cte_spans[0].end_time is not None
        assert cte_spans[0].end_time >= cte_spans[0].start_time

    def test_cte_span_has_row_count_attribute(self, spark: SparkSession) -> None:
        """Each CTE span includes a row_count attribute matching the output row count."""
        from weevr.engine.executor import resolve_with_block
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        data = spark.createDataFrame(
            [{"id": 1, "val": 10}, {"id": 2, "val": 20}, {"id": 3, "val": 30}]
        )
        sources_map = {"raw": data}

        thread = Thread.model_validate(
            {
                "name": "rowcount_cte",
                "config_version": "2.0",
                "sources": {"raw": {"type": "delta", "alias": "/fake/path"}},
                "steps": [],
                "target": {"path": "/fake/target"},
                "with": {"big": {"from": "raw", "steps": [{"filter": {"expr": "val >= 20"}}]}},
            }
        )

        collector = SpanCollector(generate_trace_id())
        resolve_with_block(thread, sources_map, collector=collector)

        spans = collector.get_spans()
        cte_spans = [s for s in spans if s.name == "cte:big"]
        assert len(cte_spans) == 1
        assert cte_spans[0].attributes["weevr.cte.row_count"] == 2

    def test_cte_span_parented_to_thread_span(self, spark: SparkSession) -> None:
        """CTE spans use the supplied parent_span_id so they appear under the thread span."""
        from weevr.engine.executor import resolve_with_block
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_span_id, generate_trace_id

        data = spark.createDataFrame([{"id": 1}, {"id": 2}])
        sources_map = {"raw": data}

        thread = Thread.model_validate(
            {
                "name": "parented_cte",
                "config_version": "2.0",
                "sources": {"raw": {"type": "delta", "alias": "/fake/path"}},
                "steps": [],
                "target": {"path": "/fake/target"},
                "with": {"subset": {"from": "raw", "steps": [{"filter": {"expr": "id > 0"}}]}},
            }
        )

        collector = SpanCollector(generate_trace_id())
        thread_span_id = generate_span_id()
        resolve_with_block(thread, sources_map, collector=collector, parent_span_id=thread_span_id)

        spans = collector.get_spans()
        cte_spans = [s for s in spans if s.name.startswith("cte:")]
        assert len(cte_spans) == 1
        assert cte_spans[0].parent_span_id == thread_span_id

    def test_no_collector_no_spans_no_error(self, spark: SparkSession) -> None:
        """resolve_with_block works correctly when no collector is provided."""
        from weevr.engine.executor import resolve_with_block

        data = spark.createDataFrame([{"id": 1}, {"id": 2}])
        sources_map = {"raw": data}

        thread = Thread.model_validate(
            {
                "name": "no_collector",
                "config_version": "2.0",
                "sources": {"raw": {"type": "delta", "alias": "/fake/path"}},
                "steps": [],
                "target": {"path": "/fake/target"},
                "with": {"subset": {"from": "raw", "steps": [{"filter": {"expr": "id > 0"}}]}},
            }
        )

        result = resolve_with_block(thread, sources_map)
        assert "subset" in result

    def test_cte_spans_visible_in_execute_thread_collector(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """CTE spans appear in the collector when execute_thread is called with collector."""
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import generate_trace_id

        src = tmp_delta_path("cte_tel_src")
        tgt = tmp_delta_path("cte_tel_tgt")

        create_delta_table(
            spark,
            src,
            [{"id": 1, "val": 10}, {"id": 2, "val": 20}, {"id": 3, "val": 30}],
        )

        thread = Thread.model_validate(
            {
                "name": "cte_tel_thread",
                "config_version": "2.0",
                "sources": {"orders": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {"path": tgt},
                "with": {
                    "cte_a": {"from": "orders", "steps": [{"filter": {"expr": "val >= 20"}}]},
                    "cte_b": {"from": "cte_a", "steps": [{"filter": {"expr": "val >= 30"}}]},
                },
            }
        )

        collector = SpanCollector(generate_trace_id())
        execute_thread(spark, thread, collector=collector)

        spans = collector.get_spans()
        cte_spans = [s for s in spans if s.name.startswith("cte:")]
        assert len(cte_spans) == 2
        cte_names = {s.name for s in cte_spans}
        assert cte_names == {"cte:cte_a", "cte:cte_b"}

        # Each CTE span should have a row_count attribute
        for span in cte_spans:
            assert "weevr.cte.row_count" in span.attributes


class TestWithBlockIntegration:
    """End-to-end tests for the with: block — CTE + alias + filter patterns."""

    def test_sap_invoices_pattern(self, spark: SparkSession, tmp_delta_path) -> None:
        """Multi-CTE pipeline: aggregate CTEs and windowed CTE joined three times with alias+filter.

        Mirrors the SAP customer invoices pattern: high-value aggregation, category count,
        and ranked invoices per customer joined for top-3 positions.
        """
        customers_path = tmp_delta_path("sap_customers")
        invoices_path = tmp_delta_path("sap_invoices")
        products_path = tmp_delta_path("sap_products")
        regions_path = tmp_delta_path("sap_regions")
        tgt = tmp_delta_path("sap_tgt")

        # 3 customers
        create_delta_table(
            spark,
            customers_path,
            [
                {"id": 1, "name": "Alice"},
                {"id": 2, "name": "Bob"},
                {"id": 3, "name": "Carol"},
            ],
        )

        # 9 invoices total across 3 customers — mix of categories and amounts.
        # Customer 1: 3 premium invoices → ranked 1st=300, 2nd=200, 3rd=100
        # Customer 2: 2 premium invoices → ranked 1st=500, 2nd=150; 3rd rank absent
        # Customer 3: 1 premium invoice → ranked 1st=400; 2nd/3rd ranks absent
        #             2 category=A invoices for the product_count CTE
        create_delta_table(
            spark,
            invoices_path,
            [
                # customer 1 — three premium invoices
                {"id": 1, "customer_id": 1, "amount": 300, "category": "premium"},
                {"id": 2, "customer_id": 1, "amount": 200, "category": "premium"},
                {"id": 3, "customer_id": 1, "amount": 100, "category": "premium"},
                # customer 2 — two premium, one category=B (not picked up by any CTE filter)
                {"id": 4, "customer_id": 2, "amount": 500, "category": "premium"},
                {"id": 5, "customer_id": 2, "amount": 150, "category": "premium"},
                {"id": 6, "customer_id": 2, "amount": 50, "category": "B"},
                # customer 3 — one premium, two category=A
                {"id": 7, "customer_id": 3, "amount": 400, "category": "premium"},
                {"id": 8, "customer_id": 3, "amount": 250, "category": "A"},
                {"id": 9, "customer_id": 3, "amount": 120, "category": "A"},
            ],
        )

        # Products and regions are declared sources — used to demonstrate 4+ source support
        create_delta_table(
            spark,
            products_path,
            [{"id": 1, "name": "Widget"}, {"id": 2, "name": "Gadget"}],
        )
        create_delta_table(
            spark,
            regions_path,
            [{"id": 1, "name": "North"}, {"id": 2, "name": "South"}],
        )

        thread = Thread.model_validate(
            {
                "name": "sap_invoices",
                "config_version": "2.0",
                "sources": {
                    "customers": {"type": "delta", "alias": customers_path},
                    "invoices": {"type": "delta", "alias": invoices_path},
                    "products": {"type": "delta", "alias": products_path},
                    "regions": {"type": "delta", "alias": regions_path},
                },
                "target": {"path": tgt},
                "with": {
                    # CTE 1: filter amount > 100, aggregate total by customer_id
                    "high_value": {
                        "from": "invoices",
                        "steps": [
                            {"filter": {"expr": "amount > 100"}},
                            {
                                "aggregate": {
                                    "group_by": ["customer_id"],
                                    "measures": {"total_amount": "sum(amount)"},
                                }
                            },
                        ],
                    },
                    # CTE 2: filter category=A, count invoices per customer_id
                    "product_count": {
                        "from": "invoices",
                        "steps": [
                            {"filter": {"expr": "category = 'A'"}},
                            {
                                "aggregate": {
                                    "group_by": ["customer_id"],
                                    "measures": {"cat_a_count": "count(*)"},
                                }
                            },
                        ],
                    },
                    # CTE 3: filter premium, derive tier, window rank by amount desc per customer
                    "ranked": {
                        "from": "invoices",
                        "steps": [
                            {"filter": {"expr": "category = 'premium'"}},
                            {
                                "derive": {
                                    "columns": {
                                        "tier": (
                                            "CASE WHEN amount >= 300"
                                            " THEN 'high' ELSE 'standard' END"
                                        )
                                    }
                                }
                            },
                            {
                                "window": {
                                    "functions": {"inv_rank": "rank()"},
                                    "partition_by": ["customer_id"],
                                    "order_by": ["amount DESC"],
                                }
                            },
                            # Drop invoice id to avoid ambiguity with customers.id in joins
                            {"select": {"columns": ["customer_id", "amount", "tier", "inv_rank"]}},
                        ],
                    },
                },
                "steps": [
                    # Start from customers, join high_value (only bring total_amount)
                    {
                        "join": {
                            "source": "high_value",
                            "on": [{"left": "id", "right": "customer_id"}],
                            "type": "left",
                            "include": ["total_amount"],
                        }
                    },
                    # Join product_count (only bring cat_a_count)
                    {
                        "join": {
                            "source": "product_count",
                            "on": [{"left": "id", "right": "customer_id"}],
                            "type": "left",
                            "include": ["cat_a_count"],
                        }
                    },
                    # Join ranked three times: rank 1, rank 2, rank 3 — each with a unique alias
                    {
                        "join": {
                            "source": "ranked",
                            "on": [{"left": "id", "right": "customer_id"}],
                            "type": "left",
                            "filter": "inv_rank = 1",
                            "alias": "r1",
                            "include": ["amount"],
                            "prefix": "top1_",
                        }
                    },
                    {
                        "join": {
                            "source": "ranked",
                            "on": [{"left": "id", "right": "customer_id"}],
                            "type": "left",
                            "filter": "inv_rank = 2",
                            "alias": "r2",
                            "include": ["amount"],
                            "prefix": "top2_",
                        }
                    },
                    {
                        "join": {
                            "source": "ranked",
                            "on": [{"left": "id", "right": "customer_id"}],
                            "type": "left",
                            "filter": "inv_rank = 3",
                            "alias": "r3",
                            "include": ["amount"],
                            "prefix": "top3_",
                        }
                    },
                ],
            }
        )

        result = execute_thread(spark, thread)

        assert result.status == "success"
        # All 3 customers survive the left joins
        assert result.rows_written == 3

        written = spark.read.format("delta").load(tgt)

        # Schema: id, name, total_amount, cat_a_count, top1_amount, top2_amount, top3_amount
        col_names = set(written.columns)
        assert "id" in col_names
        assert "name" in col_names
        assert "total_amount" in col_names
        assert "cat_a_count" in col_names
        assert "top1_amount" in col_names
        assert "top2_amount" in col_names
        assert "top3_amount" in col_names

        rows = {r["id"]: r for r in written.collect()}

        # Customer 1: premium invoices — 300 and 200 are > 100 (100 is excluded)
        # Ranked (premium only): rank 1=300, rank 2=200, rank 3=100
        assert rows[1]["total_amount"] == 500
        assert rows[1]["cat_a_count"] is None  # no category=A invoices
        assert rows[1]["top1_amount"] == 300
        assert rows[1]["top2_amount"] == 200
        assert rows[1]["top3_amount"] == 100

        # Customer 2: 500 and 150 are > 100; category=B invoice (50) is excluded
        # Ranked (premium only): rank 1=500, rank 2=150; no rank 3
        assert rows[2]["total_amount"] == 650
        assert rows[2]["cat_a_count"] is None
        assert rows[2]["top1_amount"] == 500
        assert rows[2]["top2_amount"] == 150
        assert rows[2]["top3_amount"] is None  # only 2 premium invoices

        # Customer 3: 400 (premium), 250 and 120 (category=A) all > 100 → total 770
        # Ranked (premium only): rank 1=400; no rank 2 or 3
        assert rows[3]["total_amount"] == 770
        assert rows[3]["cat_a_count"] == 2
        assert rows[3]["top1_amount"] == 400
        assert rows[3]["top2_amount"] is None  # only 1 premium invoice
        assert rows[3]["top3_amount"] is None


class TestWithBlockColumnControlIntegration:
    """Integration tests for CTE + join column control (include/exclude/rename/prefix).

    Mirrors the SAP dimension notebook pattern where a self-join is used three
    times against a hierarchy table to pull in labelled description columns.
    """

    def test_sap_dimension_pattern_end_to_end(self, spark: SparkSession, tmp_delta_path) -> None:
        """Full SAP dimension pattern: hierarchy CTE + triple self-join with column control.

        Verifies:
        - derive step in a CTE produces a new column
        - include restricts which source columns come through each join
        - rename relabels the included column to its semantic name
        - prefix + rename works together (prefix applied first, rename refs post-prefix name)
        - excluded columns are absent from the result
        - the same source joined multiple times under different aliases works correctly
        """
        from weevr.engine.executor import resolve_with_block

        materials = spark.createDataFrame(
            [
                {"mat_id": 1, "mat_name": "Widget A", "group_code": "G1", "subgroup_code": "S1"},
                {"mat_id": 2, "mat_name": "Widget B", "group_code": "G2", "subgroup_code": "S2"},
                {"mat_id": 3, "mat_name": "Gadget X", "group_code": "G1", "subgroup_code": "S3"},
            ]
        )
        hierarchy = spark.createDataFrame(
            [
                {"code": "G1", "description": "Group One", "level": 1},
                {"code": "G2", "description": "Group Two", "level": 1},
                {"code": "S1", "description": "Subgroup One", "level": 2},
                {"code": "S2", "description": "Subgroup Two", "level": 2},
                {"code": "S3", "description": "Subgroup Three", "level": 2},
            ]
        )
        sources_map = {"materials": materials, "hierarchy": hierarchy}

        thread = Thread.model_validate(
            {
                "name": "sap_dim",
                "config_version": "2.0",
                "sources": {
                    "materials": {"type": "delta", "alias": "/fake/materials"},
                    "hierarchy": {"type": "delta", "alias": "/fake/hierarchy"},
                },
                "steps": [],
                "target": {"path": "/fake/target"},
                "with": {
                    # CTE 1: enrich hierarchy with a concatenated label column
                    "hierarchy_enriched": {
                        "from": "hierarchy",
                        "steps": [
                            {
                                "derive": {
                                    "columns": {
                                        "enriched_label": "concat(code, ' - ', description)"
                                    }
                                }
                            }
                        ],
                    },
                    # CTE 2: build the product dimension via triple self-join
                    "product_dim": {
                        "from": "materials",
                        "steps": [
                            # Join 1: pull group description, rename to group_desc
                            {
                                "join": {
                                    "source": "hierarchy_enriched",
                                    "on": [{"left": "group_code", "right": "code"}],
                                    "type": "left",
                                    "alias": "grp",
                                    "include": ["description"],
                                    "rename": {"description": "group_desc"},
                                }
                            },
                            # Join 2: pull subgroup description, rename to subgroup_desc
                            {
                                "join": {
                                    "source": "hierarchy_enriched",
                                    "on": [{"left": "subgroup_code", "right": "code"}],
                                    "type": "left",
                                    "alias": "sub",
                                    "include": ["description"],
                                    "rename": {"description": "subgroup_desc"},
                                }
                            },
                            # Join 3: pull enriched label with prefix + rename
                            {
                                "join": {
                                    "source": "hierarchy_enriched",
                                    "on": [{"left": "group_code", "right": "code"}],
                                    "type": "left",
                                    "alias": "lbl",
                                    "include": ["enriched_label"],
                                    "prefix": "h_",
                                    "rename": {"h_enriched_label": "group_label"},
                                }
                            },
                        ],
                    },
                },
            }
        )

        enriched = resolve_with_block(thread, sources_map)

        # hierarchy_enriched CTE should have the derived column
        assert "enriched_label" in enriched["hierarchy_enriched"].columns
        sample = enriched["hierarchy_enriched"].filter("code = 'G1'").collect()
        assert sample[0]["enriched_label"] == "G1 - Group One"

        # product_dim CTE should have all three renamed columns
        product_dim_df = enriched["product_dim"]
        cols = set(product_dim_df.columns)

        assert "group_desc" in cols, "group_desc missing — join 1 rename failed"
        assert "subgroup_desc" in cols, "subgroup_desc missing — join 2 rename failed"
        assert "group_label" in cols, "group_label missing — join 3 prefix+rename failed"

        # raw hierarchy columns must not bleed through
        assert "description" not in cols, "description should have been excluded via include"
        assert "level" not in cols, "level was never included, must be absent"
        assert "h_enriched_label" not in cols, "intermediate prefix name must be renamed away"
        assert "enriched_label" not in cols, "enriched_label must not appear (prefix + rename)"

        # verify row count and spot-check values for a known material
        assert product_dim_df.count() == 3
        row = product_dim_df.filter("mat_id = 1").collect()[0]
        assert row["group_desc"] == "Group One"
        assert row["subgroup_desc"] == "Subgroup One"
        assert row["group_label"] == "G1 - Group One"

    def test_sap_dimension_full_pipeline_with_two_ctes(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Full end-to-end: 2 CTEs + main pipeline via execute_thread.

        CTE 1 (hierarchy_enriched): enriches hierarchy with a derived label.
        CTE 2 (product_dim): triple self-join with include+rename+prefix.
        Main pipeline: joins product_dim CTE into materials.

        Verifies column control flows through to the written Delta output
        and that excluded/raw columns are absent.
        """
        src_materials = tmp_delta_path("sap_mat_src")
        src_hierarchy = tmp_delta_path("sap_hier_src")
        tgt = tmp_delta_path("sap_dim_tgt")

        create_delta_table(
            spark,
            src_materials,
            [
                {
                    "mat_id": 10,
                    "mat_name": "Part A",
                    "group_code": "GX",
                    "subgroup_code": "SX",
                },
            ],
        )
        create_delta_table(
            spark,
            src_hierarchy,
            [
                {"code": "GX", "description": "Group X", "level": 5},
                {"code": "SX", "description": "Subgroup X", "level": 6},
            ],
        )

        thread = Thread.model_validate(
            {
                "name": "sap_dim_full",
                "config_version": "2.0",
                "sources": {
                    "materials": {"type": "delta", "alias": src_materials},
                    "hierarchy": {"type": "delta", "alias": src_hierarchy},
                },
                "steps": [
                    {
                        "join": {
                            "source": "product_dim",
                            "on": [{"left": "mat_id", "right": "mat_id"}],
                            "type": "inner",
                            "include": [
                                "group_desc",
                                "subgroup_desc",
                                "group_label",
                            ],
                        }
                    },
                ],
                "target": {"path": tgt},
                "with": {
                    # CTE 1: enrich hierarchy with derived label
                    "hierarchy_enriched": {
                        "from": "hierarchy",
                        "steps": [
                            {
                                "derive": {
                                    "columns": {
                                        "enriched_label": ("concat(code, ' - ', description)")
                                    }
                                }
                            }
                        ],
                    },
                    # CTE 2: triple self-join with column control
                    "product_dim": {
                        "from": "materials",
                        "steps": [
                            {
                                "join": {
                                    "source": "hierarchy_enriched",
                                    "on": [
                                        {
                                            "left": "group_code",
                                            "right": "code",
                                        }
                                    ],
                                    "type": "left",
                                    "alias": "grp",
                                    "include": ["description"],
                                    "rename": {"description": "group_desc"},
                                }
                            },
                            {
                                "join": {
                                    "source": "hierarchy_enriched",
                                    "on": [
                                        {
                                            "left": "subgroup_code",
                                            "right": "code",
                                        }
                                    ],
                                    "type": "left",
                                    "alias": "sub",
                                    "include": ["description"],
                                    "rename": {"description": "subgroup_desc"},
                                }
                            },
                            {
                                "join": {
                                    "source": "hierarchy_enriched",
                                    "on": [
                                        {
                                            "left": "group_code",
                                            "right": "code",
                                        }
                                    ],
                                    "type": "left",
                                    "alias": "lbl",
                                    "include": ["enriched_label"],
                                    "prefix": "h_",
                                    "rename": {"h_enriched_label": "group_label"},
                                }
                            },
                            {
                                "select": {
                                    "columns": [
                                        "mat_id",
                                        "group_desc",
                                        "subgroup_desc",
                                        "group_label",
                                    ]
                                }
                            },
                        ],
                    },
                },
            }
        )

        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.rows_written == 1

        written = spark.read.format("delta").load(tgt)
        cols = set(written.columns)
        assert "group_desc" in cols
        assert "subgroup_desc" in cols
        assert "group_label" in cols
        assert "description" not in cols
        assert "level" not in cols
        assert "h_enriched_label" not in cols

        row = written.collect()[0]
        assert row["group_desc"] == "Group X"
        assert row["subgroup_desc"] == "Subgroup X"
        assert row["group_label"] == "GX - Group X"

        written = spark.read.format("delta").load(tgt)
        cols = set(written.columns)
        assert "group_desc" in cols
        assert "subgroup_desc" in cols
        assert "description" not in cols
        assert "level" not in cols


class TestCteObservationScoping:
    """CTE observations merge into the thread registry under unique scopes."""

    def test_same_named_map_steps_in_cte_and_main_never_collide(self, spark: SparkSession) -> None:
        from weevr.engine.executor import resolve_with_block
        from weevr.operations.pipeline import ObservationRegistry, run_pipeline

        orders = spark.createDataFrame(
            [{"id": 1, "code": "A"}, {"id": 2, "code": "X"}, {"id": 3, "code": "A"}]
        )
        sources_map = {"orders": orders}
        map_step = {"map": {"column": "code", "values": {"A": "alpha"}, "on_unmapped": "warn"}}

        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"orders": {"type": "delta", "alias": "/fake/path"}},
                "steps": [map_step],
                "target": {"path": "/fake/target"},
                "with": {"prepped": {"from": "orders", "steps": [map_step]}},
            }
        )

        registry = ObservationRegistry(scope="main")
        enriched = resolve_with_block(thread, sources_map, observations=registry)

        df = run_pipeline(
            enriched["prepped"],
            thread.steps,
            enriched,
            observations=registry,
        )
        df.collect()

        stats = registry.harvest()
        # One key per scope: the CTE's map and the main pipeline's map both
        # observe a column named 'code' without colliding
        assert set(stats) == {"prepped.map.code", "main.map.code"}
        assert stats["prepped.map.code"]["unmapped_count"] == 1  # 'X'
        # The CTE already rewrote A→alpha, so every row ('alpha','X','alpha')
        # is unmapped for the main step's A→alpha mapping
        assert stats["main.map.code"]["unmapped_count"] == 3


@pytest.mark.spark
class TestCaptureSamplesGate:
    """Samples are opt-in: off fires no sampling, on attempts it."""

    @staticmethod
    def _thread(src: str, tgt: str) -> Thread:
        return Thread.model_validate(
            {
                "name": "sample_t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {"path": tgt},
                "write": {"mode": "overwrite"},
            }
        )

    @pytest.fixture()
    def topandas_spy(self, monkeypatch: pytest.MonkeyPatch) -> list[int]:
        from spark_helpers import dataframe_class

        DataFrame = dataframe_class()

        calls: list[int] = []
        original = DataFrame.toPandas

        def _spy(self):  # type: ignore[no-untyped-def]
            calls.append(1)
            return original(self)

        monkeypatch.setattr(DataFrame, "toPandas", _spy)
        return calls

    def test_off_by_default_no_sampling(
        self, spark: SparkSession, tmp_delta_path, topandas_spy: list[int]
    ) -> None:
        src = tmp_delta_path("cs_src_off")
        tgt = tmp_delta_path("cs_tgt_off")
        spark.createDataFrame([{"id": 1}]).write.format("delta").save(src)

        result = execute_thread(spark, self._thread(src, tgt))

        assert result.status == "success"
        assert topandas_spy == []  # zero sampling attempts
        assert result.samples is None or "output" not in (result.samples or {})

    def test_on_attempts_sampling(
        self, spark: SparkSession, tmp_delta_path, topandas_spy: list[int]
    ) -> None:
        src = tmp_delta_path("cs_src_on")
        tgt = tmp_delta_path("cs_tgt_on")
        spark.createDataFrame([{"id": 1}]).write.format("delta").save(src)

        result = execute_thread(spark, self._thread(src, tgt), capture_samples=True)

        assert result.status == "success"
        # The attempt is what the flag governs; content requires pandas
        # (present on Fabric, optional in dev) and stays suppressed-on-error
        assert len(topandas_spy) >= 1

    @staticmethod
    def _sampling_fails(monkeypatch: pytest.MonkeyPatch) -> None:
        from spark_helpers import dataframe_class

        def _boom(self):  # type: ignore[no-untyped-def]
            raise RuntimeError("sampling unavailable")

        monkeypatch.setattr(dataframe_class(), "toPandas", _boom)

    def test_output_sample_failure_records_e112(
        self, spark: SparkSession, tmp_delta_path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A failed sample degrades to no sample, recorded on the thread's node.
        self._sampling_fails(monkeypatch)
        src = tmp_delta_path("cs_src_e112")
        tgt = tmp_delta_path("cs_tgt_e112")
        spark.createDataFrame([{"id": 1}]).write.format("delta").save(src)

        result = execute_thread(spark, self._thread(src, tgt), capture_samples=True)

        assert result.status == "success"
        assert result.samples is None or "output" not in result.samples
        assert result.telemetry is not None
        assert [(d.code, d.node, d.expected) for d in result.telemetry.diagnostics] == [
            ("E112", "sample_t", ("RuntimeError",))
        ]

    def test_quarantine_sample_failure_records_e112(
        self, spark: SparkSession, tmp_delta_path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._sampling_fails(monkeypatch)
        src = tmp_delta_path("cs_src_q112")
        tgt = tmp_delta_path("cs_tgt_q112")
        spark.createDataFrame([{"id": 1}, {"id": -1}]).write.format("delta").save(src)
        thread = Thread.model_validate(
            {
                "name": "sample_q",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "validations": [{"expr": "id > 0", "on_failure": "quarantine", "name": "pos"}],
                "target": {"path": tgt},
                "write": {"mode": "overwrite"},
            }
        )

        result = execute_thread(
            spark, thread, capture_samples=True, quarantine_store=local_store(Path(tgt).parent)
        )

        assert result.status == "success"
        assert result.telemetry is not None
        codes = [(d.code, d.node) for d in result.telemetry.diagnostics]
        # One for the quarantine sample, one for the output sample.
        assert codes == [("E112", "sample_q"), ("E112", "sample_q")]

    def test_display_hint_when_samples_absent(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("cs_src_hint")
        tgt = tmp_delta_path("cs_tgt_hint")
        spark.createDataFrame([{"id": 1}]).write.format("delta").save(src)

        from weevr.engine.display import _render_execute_thread_detail

        result = execute_thread(spark, self._thread(src, tgt))
        html_out = _render_execute_thread_detail(result, result.telemetry, None)
        assert "capture_samples" in html_out  # the hint names the switch


@pytest.mark.spark
class TestTargetHandle:
    """One existence resolution per thread; refresh after own commits."""

    @pytest.fixture()
    def probe_spy(self, monkeypatch: pytest.MonkeyPatch) -> list[str]:
        """Count real existence probes across every consuming module.

        Every probe funnels through ``probe_delta_table_exists`` — the
        handle calls it directly, and ``delta_table_exists`` (the
        failure-folding wrapper used by other consumers) delegates to
        it — so one patch point sees them all.
        """
        from weevr import delta as delta_mod

        calls: list[str] = []
        original = delta_mod.probe_delta_table_exists

        def _spy(spark, path):  # type: ignore[no-untyped-def]
            calls.append(path)
            return original(spark, path)

        monkeypatch.setattr(delta_mod, "probe_delta_table_exists", _spy)
        return calls

    def test_standard_path_probes_once(
        self, spark: SparkSession, tmp_delta_path, probe_spy: list[str]
    ) -> None:
        src = tmp_delta_path("th_src")
        tgt = tmp_delta_path("th_tgt")
        spark.createDataFrame([{"id": 1}]).write.format("delta").save(src)

        thread = Thread.model_validate(
            {
                "name": "handle_t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {"path": tgt},
                "write": {"mode": "overwrite"},
            }
        )
        result = execute_thread(spark, thread)

        assert result.status == "success"
        target_probes = [p for p in probe_spy if p == tgt]
        assert len(target_probes) == 1  # one resolution, cached thereafter

    def test_seed_commit_refreshes_existence(
        self, spark: SparkSession, tmp_delta_path, probe_spy: list[str]
    ) -> None:
        # first_write seeds fire on a fresh table (probe: absent), then the
        # seed commit refreshes the handle so the write path re-observes
        # (probe: present) — exactly today's two independent-probe outcomes,
        # through one mechanism
        src = tmp_delta_path("th_seed_src")
        tgt = tmp_delta_path("th_seed_tgt")
        spark.createDataFrame([{"id": 1, "name": "x"}]).write.format("delta").save(src)

        thread = Thread.model_validate(
            {
                "name": "handle_seed_t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {
                    "path": tgt,
                    "seed": {"on": "first_write", "rows": [{"id": -1, "name": "seed"}]},
                },
                "write": {"mode": "append"},
            }
        )
        result = execute_thread(spark, thread)

        assert result.status == "success", result.error
        target = spark.read.format("delta").load(tgt)
        assert target.count() == 2  # seed row + data row (append saw table exists)
        target_probes = [p for p in probe_spy if p == tgt]
        assert len(target_probes) == 2  # pre-seed probe + post-refresh probe


@pytest.mark.spark
class TestLazyExecutorCounts:
    """rows_read/rows_after_transforms via observations on single-pass paths."""

    def test_overwrite_path_counts_parity_zero_actions(
        self, spark: SparkSession, tmp_delta_path, spark_action_counter
    ) -> None:
        src = tmp_delta_path("lc_src")
        tgt = tmp_delta_path("lc_tgt")
        spark.createDataFrame([{"id": i} for i in range(7)]).write.format("delta").save(src)

        thread = Thread.model_validate(
            {
                "name": "lazy_t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [{"filter": {"expr": "id < 5"}}],
                "target": {"path": tgt},
                "write": {"mode": "overwrite"},
            }
        )
        start = spark_action_counter["total"]
        result = execute_thread(spark, thread)
        actions = spark_action_counter["total"] - start

        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.rows_read == 7
        assert result.telemetry.rows_after_transforms == 5
        assert result.rows_written == 5
        # No count()/collect() actions beyond write_target's remaining
        # eager rows count (removed by the commit-metrics task)
        assert actions == 1

    def test_merge_path_keeps_eager_counts(self, spark: SparkSession, tmp_delta_path) -> None:
        # Merge-terminal threads keep true values — the eager count is the
        # observation-fixing action, never the merge's zero-fire
        src = tmp_delta_path("lc_m_src")
        tgt = tmp_delta_path("lc_m_tgt")
        spark.createDataFrame([{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]).write.format(
            "delta"
        ).save(src)

        thread = Thread.model_validate(
            {
                "name": "lazy_m_t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {"path": tgt},
                "write": {"mode": "merge", "match_keys": ["id"]},
            }
        )
        result = execute_thread(spark, thread)
        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.rows_read == 2
        assert result.telemetry.rows_after_transforms == 2


@pytest.mark.spark
class TestPersistBoundaries:
    """Exports and quarantine reuse one compute; unpersist always runs."""

    @pytest.fixture()
    def unpersist_spy(self, monkeypatch: pytest.MonkeyPatch) -> list[int]:
        """Count DataFrame.unpersist calls (Delta internals cache RDDs of
        their own, so asserting on the global persistent-RDD registry is
        noise — the release INVOCATION is the engine's contract)."""
        from spark_helpers import dataframe_class

        DataFrame = dataframe_class()

        calls: list[int] = []
        original = DataFrame.unpersist

        def _spy(inner_self, blocking=False):  # type: ignore[no-untyped-def]
            calls.append(1)
            return original(inner_self, blocking)

        monkeypatch.setattr(DataFrame, "unpersist", _spy)
        return calls

    def test_exports_share_one_compute_and_unpersist(
        self, spark: SparkSession, tmp_delta_path, unpersist_spy: list[int]
    ) -> None:
        src = tmp_delta_path("pb_src")
        tgt = tmp_delta_path("pb_tgt")
        exp1 = tmp_delta_path("pb_exp1")
        exp2 = tmp_delta_path("pb_exp2")
        spark.createDataFrame([{"id": i} for i in range(4)]).write.format("delta").save(src)

        thread = Thread.model_validate(
            {
                "name": "pb_t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {"path": tgt},
                "write": {"mode": "overwrite"},
                "exports": [
                    {"name": "e1", "type": "delta", "path": exp1},
                    {"name": "e2", "type": "delta", "path": exp2},
                ],
            }
        )
        result = execute_thread(spark, thread)
        assert result.status == "success", result.error

        # Both exports carry this run's output
        assert spark.read.format("delta").load(exp1).count() == 4
        assert spark.read.format("delta").load(exp2).count() == 4
        assert len(unpersist_spy) >= 1  # working-df persist released in finally

    def test_all_clean_run_leaves_quarantine_untouched(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src = tmp_delta_path("pb_q_src")
        tgt = tmp_delta_path("pb_q_tgt")
        spark.createDataFrame([{"id": 1, "v": 5}, {"id": 2, "v": -1}]).write.format("delta").save(
            src
        )

        cfg = {
            "name": "pb_q_t",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": src}},
            "steps": [],
            "target": {"path": tgt},
            "write": {"mode": "overwrite"},
            "validations": [{"expr": "v >= 0", "on_failure": "quarantine", "name": "v_nonneg"}],
        }
        store = local_store(Path(tgt).parent)
        result = execute_thread(spark, Thread.model_validate(cfg), quarantine_store=store)
        assert result.status == "success", result.error
        assert result.telemetry is not None and result.telemetry.rows_quarantined == 1
        assert quarantined(spark, store).count() == 1

        # An all-clean second run adds nothing and leaves the first set alone
        src2 = tmp_delta_path("pb_q_src2")
        spark.createDataFrame([{"id": 3, "v": 7}]).write.format("delta").save(src2)
        cfg2 = dict(cfg)
        cfg2["sources"] = {"main": {"type": "delta", "alias": src2}}
        result2 = execute_thread(spark, Thread.model_validate(cfg2), quarantine_store=store)
        assert result2.status == "success"
        assert quarantined(spark, store).count() == 1
        assert len(quarantine_folders(store)) == 1


@pytest.mark.spark
class TestFindingsRegression:
    """Locks for the review-round fixes."""

    def test_dimension_rows_written_with_multi_rule_quarantine(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        # One row fails TWO error rules → rows_quarantined counts the
        # 1 source row, and rows_written must still count write-input rows (2)
        src = tmp_delta_path("fr_dim_src")
        tgt = tmp_delta_path("fr_dim_tgt")
        spark.createDataFrame(
            [
                {"customer_id": "C1", "v": 5, "w": 5},
                {"customer_id": "C2", "v": 5, "w": 5},
                {"customer_id": "C3", "v": -1, "w": -1},
            ]
        ).write.format("delta").save(src)

        thread = Thread.model_validate(
            {
                "name": "fr_dim_t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {
                    "path": tgt,
                    "dimension": {
                        "business_key": ["customer_id"],
                        "surrogate_key": {"name": "_sk", "columns": ["customer_id"]},
                    },
                },
                "validations": [
                    {"expr": "v >= 0", "on_failure": "quarantine", "name": "v_ok"},
                    {"expr": "w >= 0", "on_failure": "quarantine", "name": "w_ok"},
                ],
            }
        )
        store = local_store(Path(tgt).parent)
        # First run creates the table; second run exercises the merge path
        result = execute_thread(spark, thread, quarantine_store=store)
        assert result.status == "success", result.error
        result2 = execute_thread(spark, thread, quarantine_store=store)
        assert result2.status == "success", result2.error

        telem = result2.telemetry
        assert telem is not None
        assert telem.rows_quarantined == 1  # C3, counted once though it fails both rules
        assert result2.rows_written == 2  # C1, C2 — never 1

    @pytest.mark.parametrize("explicit_group", [True, False], ids=["attrs_group", "unassigned"])
    def test_scd2_overwrite_updates_every_version(
        self, spark: SparkSession, tmp_delta_path, explicit_group: bool
    ) -> None:
        # A change confined to overwrite columns updates every version of
        # the key in place; a run-varying audit column is never treated as
        # an unassigned overwrite column
        src = tmp_delta_path(f"fr_scd2_ow_src_{explicit_group}")
        tgt = tmp_delta_path(f"fr_scd2_ow_tgt_{explicit_group}")
        change_detection: dict = {"tracked": {"columns": ["email", "tier"], "on_change": "version"}}
        if explicit_group:
            change_detection["attrs"] = {"columns": ["name"], "on_change": "overwrite"}
        thread = Thread.model_validate(
            {
                "name": "fr_scd2_ow",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {
                    "path": tgt,
                    "audit_columns": {"_loaded_at": "current_timestamp()"},
                    "dimension": {
                        "business_key": ["customer_id"],
                        "surrogate_key": {"name": "_sk", "columns": ["customer_id"]},
                        "track_history": True,
                        "change_detection": change_detection,
                    },
                },
            }
        )

        def run(name: str, email: str) -> None:
            spark.createDataFrame(
                [{"customer_id": "C1", "name": name, "email": email, "tier": "gold"}]
            ).write.format("delta").mode("overwrite").save(src)
            result = execute_thread(spark, thread)
            assert result.status == "success", result.error

        run("Bob", "b@x.com")
        run("Bob", "c@x.com")  # version change
        run("Bobby", "c@x.com")  # overwrite-only change

        rows = spark.read.format("delta").load(tgt).orderBy("_valid_from").collect()
        assert [r["name"] for r in rows] == ["Bobby", "Bobby"]
        assert [r["email"] for r in rows] == ["b@x.com", "c@x.com"]
        assert [r["_is_current"] for r in rows] == [False, True]

        run("Bobby", "c@x.com")  # unchanged rerun: nothing updated
        last = spark.sql(f"DESCRIBE HISTORY delta.`{tgt}` LIMIT 1").collect()[0]
        assert last["operationMetrics"]["numTargetRowsUpdated"] == "0"

    def test_failing_write_still_unpersists(
        self, spark: SparkSession, tmp_delta_path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The B-007 lesson: a failure mid-write must not leak the export
        # persist — the finally block releases every boundary
        from spark_helpers import dataframe_class

        DataFrame = dataframe_class()

        from weevr.engine import executor as executor_mod

        unpersists: list[int] = []
        original_unpersist = DataFrame.unpersist

        def _unpersist_spy(inner_self, blocking=False):  # type: ignore[no-untyped-def]
            unpersists.append(1)
            return original_unpersist(inner_self, blocking)

        def _boom(*args, **kwargs):  # type: ignore[no-untyped-def]
            raise RuntimeError("write exploded")

        monkeypatch.setattr(DataFrame, "unpersist", _unpersist_spy)
        monkeypatch.setattr(executor_mod, "write_target", _boom)

        src = tmp_delta_path("fr_fail_src")
        tgt = tmp_delta_path("fr_fail_tgt")
        exp = tmp_delta_path("fr_fail_exp")
        spark.createDataFrame([{"id": 1}]).write.format("delta").save(src)

        thread = Thread.model_validate(
            {
                "name": "fr_fail_t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {"path": tgt},
                "write": {"mode": "overwrite"},
                "exports": [{"name": "e1", "type": "delta", "path": exp}],
            }
        )
        from weevr.errors.exceptions import ExecutionError

        with pytest.raises(ExecutionError, match="write exploded"):
            execute_thread(spark, thread)
        assert len(unpersists) >= 1  # the export persist was released


def _warp_error() -> Exception:
    """A WarpEnforcementError without thread context."""
    from weevr.errors.exceptions import WarpEnforcementError

    return WarpEnforcementError("warp violated")


def _drift_error() -> Exception:
    """A SchemaDriftError without thread context."""
    from weevr.errors.exceptions import SchemaDriftError

    return SchemaDriftError("drift detected")


class TestThreadPhaseContract:
    """Characterization of execute_thread's observable phase contract.

    Pins the order of a thread's side effects, the release of persisted
    frames when a later phase fails, and how each error class surfaces —
    the behavior any restructuring of the executor must preserve.
    """

    @pytest.fixture()
    def unpersist_spy(self, monkeypatch: pytest.MonkeyPatch) -> list[int]:
        """Count DataFrame.unpersist invocations (the engine's release contract)."""
        from spark_helpers import dataframe_class

        DataFrame = dataframe_class()
        calls: list[int] = []
        original = DataFrame.unpersist

        def _spy(inner_self, blocking=False):  # type: ignore[no-untyped-def]
            calls.append(1)
            return original(inner_self, blocking)

        monkeypatch.setattr(DataFrame, "unpersist", _spy)
        return calls

    def test_side_effect_order_incremental_thread(
        self, spark: SparkSession, tmp_delta_path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """pre_steps → read → write → watermark persist → assertions → exports → post_steps."""
        from weevr.engine import executor as executor_mod
        from weevr.model.hooks import LogMessageStep
        from weevr.model.load import LoadConfig, WatermarkStoreConfig

        events: list[str] = []

        def _record(label: str, fn):  # type: ignore[no-untyped-def]
            def _wrapped(*args, **kwargs):  # type: ignore[no-untyped-def]
                events.append(label)
                return fn(*args, **kwargs)

            return _wrapped

        from weevr.engine.hooks import run_hook_steps as original_hooks

        def _hooks(spark_, steps, phase, *args, **kwargs):  # type: ignore[no-untyped-def]
            events.append(f"hook:{phase}")
            return original_hooks(spark_, steps, phase, *args, **kwargs)

        class _StoreProxy:
            def __init__(self, inner: object) -> None:
                self._inner = inner

            def write(self, spark_, state):  # type: ignore[no-untyped-def]
                events.append("watermark")
                return self._inner.write(spark_, state)  # type: ignore[attr-defined]

            def __getattr__(self, name: str):  # type: ignore[no-untyped-def]
                return getattr(self._inner, name)

        from weevr.state import resolve_store as original_resolve_store

        monkeypatch.setattr(executor_mod, "run_hook_steps", _hooks)
        monkeypatch.setattr(
            executor_mod,
            "resolve_store",
            lambda load, path: _StoreProxy(original_resolve_store(load, path)),
        )
        for name, label in [
            ("read_source_incremental", "read"),
            ("write_target", "write"),
            ("evaluate_assertions", "assertions"),
            ("write_export", "export"),
        ]:
            monkeypatch.setattr(executor_mod, name, _record(label, getattr(executor_mod, name)))

        src = tmp_delta_path("order_src")
        tgt = tmp_delta_path("order_tgt")
        wm = tmp_delta_path("order_wm")
        exp = tmp_delta_path("order_exp")
        create_delta_table(spark, src, [{"id": 1, "ts": 1}, {"id": 2, "ts": 2}])

        thread = Thread(
            name="order_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=src)},
            steps=[],
            target=Target(path=tgt),
            write=WriteConfig(mode="append"),
            load=LoadConfig(
                mode="incremental_watermark",
                watermark_column="ts",
                watermark_type="int",
                watermark_store=WatermarkStoreConfig(type="metadata_table", table_path=wm),
            ),
            assertions=[Assertion(type="row_count", min=1, max=10)],
            exports=[Export(name="e1", type="delta", path=exp)],
            pre_steps=[LogMessageStep(type="log_message", message="pre", level="info")],
            post_steps=[LogMessageStep(type="log_message", message="post", level="info")],
        )

        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert events == [
            "hook:pre",
            "read",
            "write",
            "watermark",
            "assertions",
            "export",
            "hook:post",
        ]

    def test_cdc_merge_failure_releases_change_window(
        self,
        spark: SparkSession,
        tmp_delta_path,
        monkeypatch: pytest.MonkeyPatch,
        unpersist_spy: list[int],
    ) -> None:
        """A merge failing after the CDC window is persisted still releases it."""
        from weevr.engine import executor as executor_mod
        from weevr.model.load import CdcConfig, LoadConfig, WatermarkStoreConfig

        def _boom(*args, **kwargs):  # type: ignore[no-untyped-def]
            raise RuntimeError("merge exploded")

        monkeypatch.setattr(executor_mod, "execute_cdc_merge", _boom)

        src = tmp_delta_path("cdc_fail_src")
        tgt = tmp_delta_path("cdc_fail_tgt")
        wm = tmp_delta_path("cdc_fail_wm")
        create_delta_table(spark, src, [{"id": 1, "OPFLAG": "I", "AEDATTM": 1}])

        thread = Thread(
            name="cdc_fail_thread",
            config_version="2.0",
            sources={"main": Source(type="delta", alias=src)},
            steps=[],
            target=Target(path=tgt),
            write=WriteConfig(mode="merge", match_keys=["id"]),
            load=LoadConfig(
                mode="cdc",
                cdc=CdcConfig(
                    operation_column="OPFLAG",
                    insert_value="I",
                    update_value="U",
                    delete_value="D",
                ),
                watermark_column="AEDATTM",
                watermark_type="int",
                watermark_store=WatermarkStoreConfig(type="metadata_table", table_path=wm),
            ),
        )

        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread)
        assert [d.code for d in exc_info.value.diagnostics] == ["E103"]
        assert exc_info.value.diagnostics[0].expected == ("RuntimeError",)
        assert exc_info.value.thread_name == "cdc_fail_thread"
        assert str(exc_info.value.cause) == "merge exploded"  # failed at the merge
        assert len(unpersist_spy) >= 1  # the persisted change window was released

    def test_export_abort_releases_working_frame(
        self, spark: SparkSession, tmp_delta_path, one_row_src, unpersist_spy: list[int]
    ) -> None:
        """An aborting export after the exports persist still releases the frame."""
        tgt = tmp_delta_path("abort_rel_tgt")
        exports = [
            Export(
                name="critical",
                type="parquet",
                path="/nonexistent/\x00invalid",
                on_failure="abort",
            )
        ]
        thread = _make_thread("abort_rel_thread", one_row_src, tgt, exports=exports)

        with pytest.raises(ExportError, match="critical"):
            execute_thread(spark, thread)
        assert len(unpersist_spy) >= 1

    @pytest.mark.parametrize(
        "make_error",
        [
            pytest.param(lambda: DataValidationError("bad data"), id="data-validation"),
            pytest.param(_warp_error, id="warp-enforcement"),
            pytest.param(_drift_error, id="schema-drift"),
        ],
    )
    def test_domain_errors_reraise_same_object_with_error_span(
        self,
        spark: SparkSession,
        tmp_delta_path,
        one_row_src,
        monkeypatch: pytest.MonkeyPatch,
        make_error,  # type: ignore[no-untyped-def]
    ) -> None:
        """Validation, warp, and drift errors surface unchanged; the span ends ERROR."""
        from weevr.engine import executor as executor_mod
        from weevr.errors.exceptions import SchemaDriftError, WarpEnforcementError
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import SpanStatus, generate_trace_id

        error = make_error()

        def _raise(*args, **kwargs):  # type: ignore[no-untyped-def]
            raise error

        monkeypatch.setattr(executor_mod, "run_pipeline", _raise)
        collector = SpanCollector(generate_trace_id())
        thread = _make_thread("domain_err", one_row_src, tmp_delta_path("domain_err_tgt"))

        with pytest.raises(type(error)) as exc_info:
            execute_thread(spark, thread, collector=collector)

        assert exc_info.value is error
        if isinstance(error, WarpEnforcementError | SchemaDriftError):
            assert error.thread_name == "domain_err"
        spans = [s for s in collector.get_spans() if s.name == "thread:domain_err"]
        assert len(spans) == 1
        assert spans[0].status == SpanStatus.ERROR

    def test_execution_error_without_thread_name_is_rewrapped(
        self,
        spark: SparkSession,
        tmp_delta_path,
        one_row_src,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An ExecutionError lacking thread_name is re-raised with it, details kept."""
        from weevr.engine import executor as executor_mod

        original = ExecutionError("step broke", step_index=2, step_type="filter")

        def _raise(*args, **kwargs):  # type: ignore[no-untyped-def]
            raise original

        monkeypatch.setattr(executor_mod, "run_pipeline", _raise)
        thread = _make_thread("rewrap", one_row_src, tmp_delta_path("rewrap_tgt"))

        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread)

        raised = exc_info.value
        assert raised is not original
        assert raised.message == "step broke"
        assert raised.thread_name == "rewrap"
        assert raised.step_index == 2
        assert raised.step_type == "filter"
        assert raised.__cause__ is original

    def test_execution_error_with_thread_name_passes_through(
        self,
        spark: SparkSession,
        tmp_delta_path,
        one_row_src,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An ExecutionError already naming a thread surfaces as the same object."""
        from weevr.engine import executor as executor_mod

        original = ExecutionError("named", thread_name="other_thread")

        def _raise(*args, **kwargs):  # type: ignore[no-untyped-def]
            raise original

        monkeypatch.setattr(executor_mod, "run_pipeline", _raise)
        thread = _make_thread("passthru", one_row_src, tmp_delta_path("passthru_tgt"))

        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread)
        assert exc_info.value is original
        assert exc_info.value.thread_name == "other_thread"

    def test_unexpected_error_wrapped_as_execution_error(
        self,
        spark: SparkSession,
        tmp_delta_path,
        one_row_src,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Any other exception becomes ExecutionError naming the thread, cause kept."""
        from weevr.engine import executor as executor_mod
        from weevr.telemetry.collector import SpanCollector
        from weevr.telemetry.span import SpanStatus, generate_trace_id

        original = RuntimeError("kaboom")

        def _raise(*args, **kwargs):  # type: ignore[no-untyped-def]
            raise original

        monkeypatch.setattr(executor_mod, "run_pipeline", _raise)
        collector = SpanCollector(generate_trace_id())
        thread = _make_thread("unexpected", one_row_src, tmp_delta_path("unexpected_tgt"))

        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread, collector=collector)

        raised = exc_info.value
        assert raised.message == "Thread 'unexpected' failed unexpectedly"
        assert raised.thread_name == "unexpected"
        assert raised.cause is original
        spans = [s for s in collector.get_spans() if s.name == "thread:unexpected"]
        assert len(spans) == 1
        assert spans[0].status == SpanStatus.ERROR


@pytest.mark.spark
class TestExistingSurrogateKey:
    """A badly named key column is renamed, then declared with algorithm none."""

    def test_rename_then_none_keeps_the_existing_key(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src = tmp_delta_path("none_sk_src")
        tgt = tmp_delta_path("none_sk_tgt")
        spark.createDataFrame(
            [
                {"cust": "C1", "CUSTKEY_X": 11, "name": "Alice"},
                {"cust": "C2", "CUSTKEY_X": 22, "name": "Bob"},
            ]
        ).write.format("delta").save(src)
        thread = Thread.model_validate(
            {
                "name": "none_sk",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [{"rename": {"columns": {"CUSTKEY_X": "customer_key"}}}],
                "target": {
                    "path": tgt,
                    "dimension": {
                        "business_key": ["cust"],
                        "surrogate_key": {"name": "customer_key", "algorithm": "none"},
                    },
                },
            }
        )
        assert execute_thread(spark, thread).status == "success"
        second = execute_thread(spark, thread)
        assert second.status == "success", second.error

        rows = spark.read.format("delta").load(tgt).orderBy("cust").collect()
        assert [(r["cust"], r["customer_key"]) for r in rows] == [("C1", 11), ("C2", 22)]
        assert "CUSTKEY_X" not in rows[0].asDict()


@pytest.mark.spark
class TestKeyStrategyTelemetry:
    """The thread node records how its key columns were derived and the hash encoding."""

    def test_fact_thread_records_key_strategies(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("ks_src")
        tgt = tmp_delta_path("ks_tgt")
        spark.createDataFrame([{"order_id": 1, "org": "o", "nbr": 7}]).write.format("delta").save(
            src
        )
        thread = Thread.model_validate(
            {
                "name": "ks",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {"path": tgt},
                "keys": {
                    "hash_encoding": "legacy",
                    "business_key": ["order_id"],
                    "surrogate_key": {"name": "order_sk"},
                    "additional_keys": {
                        "code": {"columns": ["org", "nbr"], "algorithm": "concat", "separator": "-"}
                    },
                },
            }
        )
        result = execute_thread(spark, thread)
        assert result.status == "success", result.error
        assert result.telemetry is not None
        assert result.telemetry.key_strategies == {"order_sk": "sha256", "code": "concat"}
        assert result.telemetry.hash_encoding == "legacy"

    def test_dimension_target_records_its_key_strategies(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src = tmp_delta_path("ksd_src")
        tgt = tmp_delta_path("ksd_tgt")
        spark.createDataFrame([{"date_id": 20240229, "label": "Leap"}]).write.format("delta").save(
            src
        )
        thread = Thread.model_validate(
            {
                "name": "ksd",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {
                    "path": tgt,
                    "dimension": {
                        "business_key": ["date_id"],
                        "surrogate_key": {"name": "date_sk", "algorithm": "copy"},
                        "additional_keys": {"date_hash": {"algorithm": "xxhash64"}},
                    },
                },
            }
        )
        result = execute_thread(spark, thread)
        assert result.status == "success", result.error
        assert result.telemetry is not None
        assert result.telemetry.key_strategies == {"date_sk": "copy", "date_hash": "xxhash64"}
        assert result.telemetry.hash_encoding == "canonical"

    def test_thread_without_keys_records_nothing(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("ks0_src")
        tgt = tmp_delta_path("ks0_tgt")
        spark.createDataFrame([{"id": 1}]).write.format("delta").save(src)
        thread = Thread.model_validate(
            {
                "name": "ks0",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "steps": [],
                "target": {"path": tgt},
            }
        )
        result = execute_thread(spark, thread)
        assert result.telemetry is not None
        assert result.telemetry.key_strategies is None
        assert result.telemetry.hash_encoding is None
