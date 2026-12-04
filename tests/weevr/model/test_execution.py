"""Tests for ExecutionConfig, LogLevel, and effective-config resolution."""

import pytest
from pydantic import ValidationError

from weevr.model.execution import ExecutionConfig, LogLevel, resolve_effective_execution


class TestLogLevel:
    def test_values(self) -> None:
        assert LogLevel.MINIMAL == "minimal"
        assert LogLevel.STANDARD == "standard"
        assert LogLevel.VERBOSE == "verbose"
        assert LogLevel.DEBUG == "debug"

    def test_is_str_enum(self) -> None:
        assert isinstance(LogLevel.STANDARD, str)

    def test_all_members(self) -> None:
        assert set(LogLevel) == {
            LogLevel.MINIMAL,
            LogLevel.STANDARD,
            LogLevel.VERBOSE,
            LogLevel.DEBUG,
        }


class TestExecutionConfig:
    def test_defaults(self) -> None:
        ec = ExecutionConfig()
        assert ec.max_parallel_threads is None
        assert ec.capture_samples is False

    def test_frozen(self) -> None:
        ec = ExecutionConfig()
        with pytest.raises(ValidationError):
            ec.capture_samples = True  # type: ignore[misc]

    def test_round_trip(self) -> None:
        ec = ExecutionConfig(max_parallel_threads=2, capture_samples=True)
        assert ExecutionConfig.model_validate(ec.model_dump()) == ec

    def test_max_parallel_threads_default_none(self) -> None:
        assert ExecutionConfig().max_parallel_threads is None

    def test_max_parallel_threads_valid(self) -> None:
        assert ExecutionConfig(max_parallel_threads=1).max_parallel_threads == 1
        assert ExecutionConfig(max_parallel_threads=8).max_parallel_threads == 8

    def test_max_parallel_threads_zero_rejected(self) -> None:
        with pytest.raises(ValidationError):
            ExecutionConfig(max_parallel_threads=0)

    def test_max_parallel_threads_negative_rejected(self) -> None:
        with pytest.raises(ValidationError):
            ExecutionConfig(max_parallel_threads=-2)


class TestResolveEffectiveExecution:
    """Field-level merge: child-explicitly-set > parent-set > default."""

    def test_both_absent_gives_defaults(self) -> None:
        eff = resolve_effective_execution(None, None)
        assert eff.max_parallel_threads is None
        assert eff.capture_samples is False

    def test_parent_only(self) -> None:
        parent = ExecutionConfig(max_parallel_threads=3)
        eff = resolve_effective_execution(parent, None)
        assert eff.max_parallel_threads == 3

    def test_child_only(self) -> None:
        child = ExecutionConfig(capture_samples=True)
        eff = resolve_effective_execution(None, child)
        assert eff.capture_samples is True
        assert eff.max_parallel_threads is None

    def test_child_overrides_parent_field(self) -> None:
        parent = ExecutionConfig(max_parallel_threads=2)
        child = ExecutionConfig(max_parallel_threads=5)
        eff = resolve_effective_execution(parent, child)
        assert eff.max_parallel_threads == 5

    def test_partial_child_block_keeps_parent_cap(self) -> None:
        """A child block setting another field must not drop the parent's cap."""
        parent = ExecutionConfig(max_parallel_threads=3)
        child = ExecutionConfig(capture_samples=True)
        eff = resolve_effective_execution(parent, child)
        assert eff.max_parallel_threads == 3
        assert eff.capture_samples is True

    def test_child_default_valued_field_not_treated_as_explicit(self) -> None:
        """A child block that leaves capture_samples unset keeps the parent's value."""
        parent = ExecutionConfig(capture_samples=True)
        child = ExecutionConfig(max_parallel_threads=2)
        eff = resolve_effective_execution(parent, child)
        assert eff.capture_samples is True

    def test_child_explicit_default_value_wins(self) -> None:
        """Explicitly setting a field to its default still counts as set."""
        parent = ExecutionConfig(capture_samples=True)
        child = ExecutionConfig(capture_samples=False)
        eff = resolve_effective_execution(parent, child)
        assert eff.capture_samples is False

    def test_returns_execution_config_instance(self) -> None:
        eff = resolve_effective_execution(ExecutionConfig(), ExecutionConfig())
        assert isinstance(eff, ExecutionConfig)

    def test_hydrated_from_yaml_dict_partial(self) -> None:
        """Model_validate'd partial dicts behave like authored YAML."""
        parent = ExecutionConfig.model_validate({"max_parallel_threads": 2})
        child = ExecutionConfig.model_validate({"capture_samples": True})
        eff = resolve_effective_execution(parent, child)
        assert eff.max_parallel_threads == 2
        assert eff.capture_samples is True


class TestCaptureSamples:
    """capture_samples participates in the field-level effective merge."""

    def test_default_is_off(self):
        assert ExecutionConfig().capture_samples is False

    def test_loom_setting_inherited_by_weave(self):
        loom = ExecutionConfig(capture_samples=True)
        eff = resolve_effective_execution(loom, ExecutionConfig())
        assert eff.capture_samples is True

    def test_weave_override_wins(self):
        loom = ExecutionConfig(capture_samples=True)
        weave = ExecutionConfig(capture_samples=False)
        eff = resolve_effective_execution(loom, weave)
        assert eff.capture_samples is False
