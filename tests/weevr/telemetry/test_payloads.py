"""Tests for the core hook, lookup and gate result models."""

import pytest
from pydantic import ValidationError

from weevr.telemetry.payloads import GateResult, HookResult, HookStatus, LookupResult


def test_gate_result_round_trip() -> None:
    gate = GateResult(
        check="row_count_delta",
        passed=False,
        measured_value={"before": 10, "after": 4, "delta": -6},
        threshold={"max_decrease_pct": 10.0, "max_delta": None},
        message="failed",
    )
    assert GateResult.model_validate_json(gate.model_dump_json()) == gate


@pytest.mark.parametrize("value", [None, "5h", 3, 2.5, True, {"a": 1}])
def test_gate_result_scalar_values_round_trip(value: object) -> None:
    gate = GateResult.model_validate({"check": "x", "passed": True, "measured_value": value})
    assert GateResult.model_validate_json(gate.model_dump_json()) == gate


def test_hook_result_round_trip_with_gate() -> None:
    hook = HookResult(
        step_type="quality_gate",
        step_name="check",
        phase="pre",
        status=HookStatus.WARNED,
        duration_ms=12.5,
        gate_result=GateResult(check="expression", passed=True, measured_value=True),
        error=None,
    )
    restored = HookResult.model_validate_json(hook.model_dump_json())
    assert restored == hook
    assert restored.status is HookStatus.WARNED


def test_hook_status_values_match_serialized_strings() -> None:
    assert [s.value for s in HookStatus] == ["passed", "warned", "aborted", "error"]
    assert HookResult(step_type="log_message").status == "passed"


def test_hook_status_is_closed() -> None:
    with pytest.raises(ValidationError):
        HookResult(step_type="log_message", status="bogus")  # type: ignore[arg-type]


def test_lookup_result_round_trip() -> None:
    lookup = LookupResult(
        name="dim",
        materialized=True,
        strategy="broadcast",
        row_count=5,
        duration_ms=3.0,
        key_columns=["id"],
        value_columns=["v"],
        filter_applied=True,
        unique_key_checked=True,
        unique_key_passed=True,
        source_size_bytes=100,
    )
    assert LookupResult.model_validate_json(lookup.model_dump_json()) == lookup


def test_reexported_from_telemetry_package() -> None:
    import weevr.telemetry as t

    assert t.HookResult is HookResult
    assert t.LookupResult is LookupResult
    assert t.GateResult is GateResult
