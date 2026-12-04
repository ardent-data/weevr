"""Tests for exception hierarchy."""

import pytest

from weevr.errors import (
    ConfigError,
    ConfigParseError,
    ConfigSchemaError,
    ConfigVersionError,
    DataValidationError,
    ExecutionError,
    ExportError,
    HookError,
    InheritanceError,
    LookupResolutionError,
    ModelValidationError,
    ReferenceResolutionError,
    SparkError,
    VariableResolutionError,
    WeevError,
)


class TestExceptionHierarchy:
    """Test exception inheritance structure."""

    def test_weev_error_is_base(self):
        """WeevError should be the base of all weevr exceptions."""
        assert issubclass(ConfigError, WeevError)
        assert issubclass(ExecutionError, WeevError)
        assert issubclass(DataValidationError, WeevError)

    def test_config_error_hierarchy(self):
        """All config errors should inherit from ConfigError."""
        assert issubclass(ConfigParseError, ConfigError)
        assert issubclass(ConfigSchemaError, ConfigError)
        assert issubclass(ConfigVersionError, ConfigError)
        assert issubclass(VariableResolutionError, ConfigError)
        assert issubclass(ReferenceResolutionError, ConfigError)
        assert issubclass(InheritanceError, ConfigError)
        assert issubclass(ModelValidationError, ConfigError)

    def test_execution_error_hierarchy(self):
        """Execution error subclasses should inherit from ExecutionError."""
        assert issubclass(SparkError, ExecutionError)
        assert issubclass(HookError, ExecutionError)
        assert issubclass(ExportError, ExecutionError)

    def test_lookup_resolution_error_hierarchy(self):
        """LookupResolutionError should inherit from ConfigError."""
        assert issubclass(LookupResolutionError, ConfigError)

    def test_catchable_via_base(self):
        """All errors should be catchable via WeevError."""
        exceptions = [
            ConfigParseError("test"),
            ConfigSchemaError("test"),
            ExecutionError("test"),
            DataValidationError("test"),
        ]
        for exc in exceptions:
            assert isinstance(exc, WeevError)


class TestWeevError:
    """Test base WeevError functionality."""

    def test_message_accessible(self):
        """Error message should be accessible."""
        error = WeevError("test message")
        assert error.message == "test message"

    def test_cause_chaining(self):
        """Cause should chain correctly."""
        original = ValueError("original error")
        error = WeevError("wrapped error", cause=original)
        assert error.cause is original

    def test_str_without_cause(self):
        """String representation without cause."""
        error = WeevError("test message")
        assert str(error) == "test message"

    def test_str_with_cause(self):
        """String representation with cause."""
        original = ValueError("original")
        error = WeevError("wrapped", cause=original)
        assert "wrapped" in str(error)
        assert "original" in str(error)
        assert "caused by" in str(error)


class TestConfigError:
    """Test ConfigError context fields."""

    def test_file_path_context(self):
        """File path should be accessible."""
        error = ConfigParseError("test", file_path="/path/to/config.yaml")
        assert error.file_path == "/path/to/config.yaml"

    def test_config_key_context(self):
        """Config key should be accessible."""
        error = ConfigSchemaError("test", config_key="sources")
        assert error.config_key == "sources"

    def test_str_with_file_path(self):
        """String representation should include file path."""
        error = ConfigParseError("invalid YAML", file_path="/path/to/config.yaml")
        result = str(error)
        assert "invalid YAML" in result
        assert "/path/to/config.yaml" in result

    def test_str_with_config_key(self):
        """String representation should include config key."""
        error = ConfigSchemaError("missing field", config_key="sources")
        result = str(error)
        assert "missing field" in result
        assert "sources" in result

    def test_str_with_all_context(self):
        """String representation with all context fields."""
        original = ValueError("original")
        error = ConfigParseError(
            "parse error",
            cause=original,
            file_path="/path/config.yaml",
            config_key="threads",
        )
        result = str(error)
        assert "parse error" in result
        assert "/path/config.yaml" in result
        assert "threads" in result
        assert "caused by" in result
        assert "original" in result


class TestSpecificExceptions:
    """Test specific exception types can be raised and caught."""

    def test_config_parse_error(self):
        """ConfigParseError can be raised and caught."""
        with pytest.raises(ConfigParseError, match="YAML syntax error"):
            raise ConfigParseError("YAML syntax error")

    def test_config_schema_error(self):
        """ConfigSchemaError can be raised and caught."""
        with pytest.raises(ConfigSchemaError, match="Schema validation failed"):
            raise ConfigSchemaError("Schema validation failed")

    def test_config_version_error(self):
        """ConfigVersionError can be raised and caught."""
        with pytest.raises(ConfigVersionError, match="Unsupported version"):
            raise ConfigVersionError("Unsupported version")

    def test_variable_resolution_error(self):
        """VariableResolutionError can be raised and caught."""
        with pytest.raises(VariableResolutionError, match="Unresolved variable"):
            raise VariableResolutionError("Unresolved variable")

    def test_reference_resolution_error(self):
        """ReferenceResolutionError can be raised and caught."""
        with pytest.raises(ReferenceResolutionError, match="Circular reference"):
            raise ReferenceResolutionError("Circular reference")

    def test_inheritance_error(self):
        """InheritanceError can be raised and caught."""
        with pytest.raises(InheritanceError, match="Cascade failed"):
            raise InheritanceError("Cascade failed")

    def test_model_validation_error(self):
        """ModelValidationError can be raised and caught."""
        with pytest.raises(ModelValidationError, match="Hydration failed for thread"):
            raise ModelValidationError("Hydration failed for thread")

    def test_catch_config_error_via_base(self):
        """ConfigParseError catchable via ConfigError."""
        with pytest.raises(ConfigError):
            raise ConfigParseError("test")

    def test_catch_config_error_via_weev_error(self):
        """ConfigSchemaError catchable via WeevError."""
        with pytest.raises(WeevError):
            raise ConfigSchemaError("test")


class TestExecutionError:
    """Test ExecutionError context fields."""

    def test_minimal_construction(self):
        """ExecutionError constructs with message only."""
        err = ExecutionError("execution failed")
        assert str(err) == "execution failed"
        assert err.thread_name is None
        assert err.step_index is None
        assert err.step_type is None
        assert err.source_name is None

    def test_with_thread_name(self):
        """thread_name appears in string representation."""
        err = ExecutionError("failed", thread_name="dimensions.dim_customer")
        assert "dimensions.dim_customer" in str(err)
        assert err.thread_name == "dimensions.dim_customer"

    def test_with_step_context(self):
        """step_index and step_type appear in string representation."""
        err = ExecutionError("bad step", step_index=2, step_type="filter")
        result = str(err)
        assert "step 2" in result
        assert "filter" in result
        assert err.step_index == 2
        assert err.step_type == "filter"

    def test_with_step_index_only(self):
        """step_index without step_type still appears."""
        err = ExecutionError("bad step", step_index=0)
        assert "step 0" in str(err)

    def test_with_source_name(self):
        """source_name appears in string representation."""
        err = ExecutionError("read failed", source_name="customers")
        assert "customers" in str(err)
        assert err.source_name == "customers"

    def test_with_all_context(self):
        """All context fields appear in string representation."""
        cause = ValueError("underlying error")
        err = ExecutionError(
            "pipeline failed",
            cause=cause,
            thread_name="facts.fact_order",
            step_index=3,
            step_type="join",
            source_name="orders",
        )
        result = str(err)
        assert "pipeline failed" in result
        assert "facts.fact_order" in result
        assert "step 3" in result
        assert "join" in result
        assert "orders" in result
        assert "caused by" in result
        assert "underlying error" in result

    def test_spark_error_inherits_context(self):
        """SparkError inherits ExecutionError context fields."""
        err = SparkError("spark failed", thread_name="t1", step_index=1)
        assert isinstance(err, ExecutionError)
        assert err.thread_name == "t1"
        assert "t1" in str(err)

    def test_catchable_as_execution_error(self):
        """SparkError is catchable as ExecutionError."""
        with pytest.raises(ExecutionError):
            raise SparkError("spark failure")

    def test_catchable_as_weev_error(self):
        """SparkError is catchable as WeevError."""
        with pytest.raises(WeevError):
            raise SparkError("spark failure")


class TestModelValidationError:
    """Test ModelValidationError specific behaviour."""

    def test_is_config_error(self):
        """ModelValidationError is a ConfigError and WeevError."""
        err = ModelValidationError("semantic failure")
        assert isinstance(err, ConfigError)
        assert isinstance(err, WeevError)

    def test_file_path_context(self):
        """ModelValidationError accepts file_path context."""
        err = ModelValidationError("bad model", file_path="/configs/thread.yaml")
        assert err.file_path == "/configs/thread.yaml"
        assert "/configs/thread.yaml" in str(err)

    def test_cause_chaining(self):
        """ModelValidationError wraps a cause exception."""
        original = ValueError("pydantic detail")
        err = ModelValidationError("hydration failed", cause=original)
        assert err.cause is original
        assert "caused by" in str(err)
        assert "pydantic detail" in str(err)

    def test_str_with_all_context(self):
        """String representation includes message, file path, and cause."""
        original = ValueError("nested detail")
        err = ModelValidationError(
            "model hydration failed",
            cause=original,
            file_path="/path/to/thread.yaml",
        )
        result = str(err)
        assert "model hydration failed" in result
        assert "/path/to/thread.yaml" in result
        assert "nested detail" in result


class TestHookError:
    """Test HookError context fields."""

    def test_minimal_construction(self):
        """HookError constructs with message only."""
        err = HookError("gate failed")
        assert str(err) == "gate failed"
        assert err.hook_name is None
        assert err.hook_type is None
        assert err.phase is None

    def test_with_phase(self):
        """Phase appears in string representation."""
        err = HookError("gate failed", phase="pre")
        assert "pre phase" in str(err)

    def test_with_hook_type_and_name(self):
        """Hook type and name appear in string representation."""
        err = HookError("check failed", hook_type="quality_gate", hook_name="freshness")
        result = str(err)
        assert "quality_gate" in result
        assert "freshness" in result

    def test_with_all_context(self):
        """All context fields appear in string representation."""
        cause = RuntimeError("spark error")
        err = HookError(
            "gate failed",
            cause=cause,
            hook_name="row_check",
            hook_type="quality_gate",
            phase="post",
        )
        result = str(err)
        assert "gate failed" in result
        assert "post phase" in result
        assert "quality_gate" in result
        assert "row_check" in result
        assert "caused by" in result

    def test_catchable_as_execution_error(self):
        """HookError is catchable as ExecutionError."""
        with pytest.raises(ExecutionError):
            raise HookError("hook failed")

    def test_catchable_as_weev_error(self):
        """HookError is catchable as WeevError."""
        with pytest.raises(WeevError):
            raise HookError("hook failed")


class TestExportError:
    """Test ExportError context fields."""

    def test_minimal_construction(self):
        """ExportError constructs with message only."""
        err = ExportError("export failed")
        assert str(err) == "export failed"
        assert err.export_name is None
        assert err.export_type is None

    def test_with_export_name(self):
        """Export name appears in string representation."""
        err = ExportError("write failed", export_name="archive")
        assert "archive" in str(err)

    def test_with_export_name_and_type(self):
        """Export name and type appear in string representation."""
        err = ExportError("write failed", export_name="archive", export_type="parquet")
        result = str(err)
        assert "archive" in result
        assert "parquet" in result

    def test_with_all_context(self):
        """All context fields appear in string representation."""
        cause = OSError("disk full")
        err = ExportError(
            "export write failed",
            cause=cause,
            thread_name="stg_orders",
            export_name="daily_archive",
            export_type="csv",
        )
        result = str(err)
        assert "export write failed" in result
        assert "stg_orders" in result
        assert "daily_archive" in result
        assert "csv" in result
        assert "caused by" in result
        assert "disk full" in result

    def test_catchable_as_execution_error(self):
        """ExportError is catchable as ExecutionError."""
        with pytest.raises(ExecutionError):
            raise ExportError("export failed")

    def test_catchable_as_weev_error(self):
        """ExportError is catchable as WeevError."""
        with pytest.raises(WeevError):
            raise ExportError("export failed")


class TestLookupResolutionError:
    """Test LookupResolutionError."""

    def test_is_config_error(self):
        """LookupResolutionError is a ConfigError."""
        err = LookupResolutionError("lookup 'categories' not found")
        assert isinstance(err, ConfigError)
        assert isinstance(err, WeevError)

    def test_file_path_context(self):
        """LookupResolutionError accepts file_path context."""
        err = LookupResolutionError(
            "lookup 'categories' not found",
            file_path="/configs/weave.yaml",
        )
        assert err.file_path == "/configs/weave.yaml"
        assert "/configs/weave.yaml" in str(err)

    def test_catchable_as_config_error(self):
        """LookupResolutionError is catchable as ConfigError."""
        with pytest.raises(ConfigError):
            raise LookupResolutionError("missing lookup")


class TestDiagnostics:
    """Exceptions carry a list of coded diagnostics beside the message."""

    def test_empty_by_default(self):
        assert WeevError("boom").diagnostics == []
        assert ConfigError("boom").diagnostics == []

    def test_message_unchanged_and_str_lists_diagnostics(self):
        from weevr.diagnostics import diagnostic

        exc = ConfigError(
            "boom", file_path="a.thread", diagnostics=[diagnostic("C001", "x", file="a.thread")]
        )
        assert exc.message == "boom"
        assert str(exc) == "C001 config-file-not-found: x (a.thread)"

    def test_str_lists_every_diagnostic_on_its_own_line(self):
        from weevr.diagnostics import diagnostic

        exc = ConfigError(
            "boom",
            diagnostics=[
                diagnostic("C101", "a", file="t.thread", line=3, column=1),
                diagnostic("D101", "b"),
            ],
        )
        assert str(exc).splitlines() == [
            "2 config problems:",
            "  - C101 missing-field: a (t.thread:3:1)",
            "  - D101 circular-dependency: b",
        ]

    def test_str_without_diagnostics_is_unchanged(self):
        assert str(ConfigError("boom", file_path="a.thread")) == "boom in a.thread"

    def test_from_diagnostic(self):
        from weevr.diagnostics import diagnostic

        cause = ValueError("inner")
        exc = ConfigParseError.from_diagnostic(
            diagnostic("C004", "Config file is empty", file="a.thread"), cause=cause
        )
        assert isinstance(exc, ConfigParseError)
        assert exc.message == "Config file is empty"
        assert exc.file_path == "a.thread"
        assert exc.cause is cause
        assert [d.code for d in exc.diagnostics] == ["C004"]

    def test_locate_fills_missing_files(self):
        from weevr.diagnostics import diagnostic

        exc = ConfigError(
            "boom",
            diagnostics=[diagnostic("C201", "x"), diagnostic("C001", "y", file="b.thread")],
        )
        exc.locate("a.thread")
        assert exc.file_path == "a.thread"
        assert [d.file for d in exc.diagnostics] == ["a.thread", "b.thread"]

    def test_locate_keeps_an_existing_file_path(self):
        exc = ConfigError("boom", file_path="inner.thread")
        exc.locate("outer.weave")
        assert exc.file_path == "inner.thread"


class TestFailureDiagnostics:
    """The coded diagnostics of an exception that failed a thread or a run."""

    def test_coded_error_keeps_its_diagnostics(self):
        from weevr.diagnostics import diagnostic
        from weevr.errors import failure_diagnostics

        coded = diagnostic("E101", "duplicate keys")
        assert failure_diagnostics(ExecutionError("merge failed", diagnostics=[coded])) == [coded]

    def test_uncoded_weevr_error_becomes_e103_naming_its_class(self):
        from weevr.errors import failure_diagnostics

        found = failure_diagnostics(DataValidationError("Fatal validation failure"))
        assert [d.code for d in found] == ["E103"]
        assert found[0].is_error
        assert found[0].expected == ("DataValidationError",)
        assert "Fatal validation failure" in found[0].message

    def test_foreign_exception_becomes_e103(self):
        from weevr.errors import failure_diagnostics

        found = failure_diagnostics(RuntimeError())
        assert [d.code for d in found] == ["E103"]
        assert found[0].message == "RuntimeError"

    def test_failure_reason_is_the_first_line_else_the_class(self):
        from weevr.errors import failure_reason

        assert failure_reason(ValueError("first\nsecond")) == "first"
        assert failure_reason(KeyboardInterrupt()) == "KeyboardInterrupt"
        assert failure_reason(ValueError("\n  spark summary\ndetail")) == "spark summary"
        assert failure_reason(ValueError("  \n")) == "ValueError"
