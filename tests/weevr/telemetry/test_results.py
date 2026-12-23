"""Tests for telemetry result models."""

import pytest
from pydantic import ValidationError

from weevr.telemetry.results import (
    AssertionResult,
    AssertionStatus,
    ExportResult,
    ValidationResult,
)


class TestValidationResult:
    def test_create(self) -> None:
        vr = ValidationResult(
            rule_name="null_email",
            expression="email IS NOT NULL",
            on_failure="quarantine",
            severity="error",
            rows_passed=95,
            rows_failed=5,
        )
        assert vr.rule_name == "null_email"
        assert vr.rows_failed == 5
        assert vr.applied is True

    def test_unapplied_rule(self) -> None:
        vr = ValidationResult(
            rule_name="bad_expr",
            expression="INVALID SQL",
            on_failure="quarantine",
            severity="error",
            rows_passed=0,
            rows_failed=0,
            applied=False,
        )
        assert vr.applied is False

    def test_immutable(self) -> None:
        vr = ValidationResult(
            rule_name="test",
            expression="x > 0",
            on_failure="warn",
            severity="warn",
            rows_passed=10,
            rows_failed=0,
        )
        with pytest.raises(ValidationError):
            vr.rows_failed = 5  # type: ignore[misc]


class TestAssertionResult:
    def test_create(self) -> None:
        ar = AssertionResult(
            assertion_type="row_count",
            severity="warn",
            status=AssertionStatus.PASSED,
            details="Row count 1000 within bounds [100, 10000]",
        )
        assert ar.status is AssertionStatus.PASSED
        assert ar.columns is None

    def test_with_columns(self) -> None:
        ar = AssertionResult(
            assertion_type="column_not_null",
            severity="error",
            status="failed",
            details="Column 'email' has 3 nulls",
            columns=["email"],
        )
        assert ar.columns == ["email"]
        assert ar.severity == "error"
        assert ar.status is AssertionStatus.FAILED

    def test_status_values(self) -> None:
        # Errored (could not evaluate) is distinct from failed (evaluated, false).
        assert [s.value for s in AssertionStatus] == ["passed", "failed", "errored"]

    def test_status_round_trips_as_string(self) -> None:
        ar = AssertionResult(
            assertion_type="row_count", severity="warn", status="errored", details="x"
        )
        assert ar.model_dump(mode="json")["status"] == "errored"
        assert AssertionResult.model_validate_json(ar.model_dump_json()) == ar

    def test_status_is_required(self) -> None:
        # The v1 ``passed`` boolean is gone; an outcome must name its status.
        with pytest.raises(ValidationError):
            AssertionResult(assertion_type="row_count", severity="warn", details="x")  # type: ignore[call-arg]


class TestExportResult:
    def test_create_success(self) -> None:
        er = ExportResult(
            name="archive",
            type="parquet",
            target="/data/archive/2026-03-15",
            rows_written=1000,
            duration_ms=1234.5,
            status="success",
        )
        assert er.name == "archive"
        assert er.type == "parquet"
        assert er.rows_written == 1000
        assert er.status == "success"
        assert er.error is None

    def test_create_warned(self) -> None:
        er = ExportResult(
            name="csv_out",
            type="csv",
            target="/exports/csv",
            rows_written=0,
            duration_ms=50.0,
            status="warned",
            error="Complex type not supported by CSV",
        )
        assert er.status == "warned"
        assert er.error is not None

    def test_create_aborted(self) -> None:
        er = ExportResult(
            name="critical",
            type="delta",
            target="db.critical",
            rows_written=0,
            duration_ms=10.0,
            status="aborted",
            error="Permission denied",
        )
        assert er.status == "aborted"

    def test_immutable(self) -> None:
        er = ExportResult(
            name="frozen",
            type="parquet",
            target="/data",
            rows_written=100,
            duration_ms=500.0,
            status="success",
        )
        with pytest.raises(ValidationError):
            er.rows_written = 200  # type: ignore[misc]
