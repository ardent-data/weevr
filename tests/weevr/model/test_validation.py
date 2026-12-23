"""Tests for ValidationRule and Assertion models."""

import pytest
from pydantic import ValidationError

from weevr.diagnostics.pydantic import from_validation_error
from weevr.model.types import SparkExpr
from weevr.model.validation import Assertion, ValidationRule


class TestValidationRule:
    """Test ValidationRule model."""

    def test_minimal_rule(self):
        """ValidationRule with expr and name."""
        vr = ValidationRule(expr=SparkExpr("id IS NOT NULL"), name="id_not_null")
        assert vr.expr == "id IS NOT NULL"
        assert vr.name == "id_not_null"
        assert vr.on_failure == "quarantine"
        assert vr.severity is None
        assert vr.effective_severity() == "error"

    def test_all_severities(self):
        """ValidationRule accepts every severity."""
        for severity in ("info", "warn", "error"):
            vr = ValidationRule(
                expr=SparkExpr("x > 0"),
                name="test",
                severity=severity,  # type: ignore[arg-type]
            )
            assert vr.severity == severity

    def test_invalid_severity_raises(self):
        """Unknown severity raises ValidationError."""
        with pytest.raises(ValidationError):
            ValidationRule(
                expr=SparkExpr("x > 0"),
                name="test",
                severity="critical",  # type: ignore[arg-type]
            )

    def test_expr_is_sparkexpr(self):
        """expr is typed as SparkExpr (str)."""
        vr = ValidationRule(expr=SparkExpr("amount > 0"), name="positive_amount")
        assert isinstance(vr.expr, str)

    def test_frozen(self):
        """ValidationRule is immutable."""
        vr = ValidationRule(expr=SparkExpr("x > 0"), name="r")
        with pytest.raises(ValidationError):
            vr.name = "other"  # type: ignore[misc]

    def test_round_trip(self):
        """ValidationRule round-trips."""
        vr = ValidationRule(expr=SparkExpr("col IS NOT NULL"), name="not_null", on_failure="warn")
        assert ValidationRule.model_validate(vr.model_dump()) == vr


class TestValidationRuleActions:
    """``on_failure`` is the action; ``severity`` is a label that follows it."""

    @pytest.mark.parametrize(
        ("on_failure", "expected"),
        [("warn", "warn"), ("quarantine", "error"), ("abort", "error")],
    )
    def test_unset_severity_follows_on_failure(self, on_failure, expected):
        vr = ValidationRule(expr=SparkExpr("x > 0"), name="r", on_failure=on_failure)
        assert vr.effective_severity() == expected

    @pytest.mark.parametrize("on_failure", ["warn", "quarantine", "abort"])
    def test_a_declared_severity_wins(self, on_failure):
        vr = ValidationRule(
            expr=SparkExpr("x > 0"), name="r", on_failure=on_failure, severity="info"
        )
        assert vr.effective_severity() == "info"


class TestAssertion:
    """Test Assertion model."""

    def test_row_count_assertion(self):
        """row_count assertion with min/max."""
        a = Assertion(type="row_count", min=1, max=1000)
        assert a.type == "row_count"
        assert a.min == 1
        assert a.max == 1000

    def test_column_not_null_assertion(self):
        """column_not_null assertion with columns."""
        a = Assertion(type="column_not_null", columns=["id", "name"])
        assert a.columns == ["id", "name"]

    def test_unique_assertion(self):
        """unique assertion with columns."""
        a = Assertion(type="unique", columns=["email"])
        assert a.type == "unique"

    def test_all_types_valid(self):
        """All four assertion types are accepted."""
        for t in ("row_count", "column_not_null", "unique", "expression"):
            a = Assertion(type=t)  # type: ignore[arg-type]
            assert a.type == t

    def test_invalid_type_raises(self):
        """Unknown assertion type raises ValidationError."""
        with pytest.raises(ValidationError):
            Assertion(type="schema_match")  # type: ignore[arg-type]

    def test_severity_default_warn(self):
        """Assertion severity defaults to warn."""
        a = Assertion(type="row_count")
        assert a.severity == "warn"

    def test_severity_all_levels(self):
        """Assertion accepts every severity."""
        for sev in ("info", "warn", "error"):
            a = Assertion(type="row_count", severity=sev)  # type: ignore[arg-type]
            assert a.severity == sev

    def test_fatal_is_rejected_with_a_way_to_stop(self):
        """An assertion only reports, so the hint names what can stop a run."""
        data = {"type": "row_count", "severity": "fatal"}
        with pytest.raises(ValidationError) as caught:
            Assertion.model_validate(data)
        [diag] = from_validation_error(caught.value, data)
        assert (diag.code, diag.expected) == ("C103", ("info", "warn", "error"))
        assert diag.hint is not None and "on_failure: abort" in diag.hint

    def test_expression_assertion(self):
        """Expression assertion with custom Spark SQL expression."""
        a = Assertion(
            type="expression",
            expr=SparkExpr("COUNT(*) > 0"),
            severity="error",
        )
        assert a.type == "expression"
        assert a.expr == "COUNT(*) > 0"

    def test_optional_fields_default_none(self):
        """columns, min, max, expr default to None."""
        a = Assertion(type="row_count")
        assert a.columns is None
        assert a.min is None
        assert a.max is None
        assert a.expr is None

    def test_frozen(self):
        """Assertion is immutable."""
        a = Assertion(type="unique", columns=["id"])
        with pytest.raises(ValidationError):
            a.type = "row_count"  # type: ignore[misc]

    def test_round_trip(self):
        """Assertion round-trips."""
        a = Assertion(type="row_count", min=0, max=500)
        assert Assertion.model_validate(a.model_dump()) == a


# ---------------------------------------------------------------------------
# fk_sentinel_rate assertion model
# ---------------------------------------------------------------------------


class TestSentinelGroup:
    """Test SentinelGroup model."""

    def test_basic(self):
        """SentinelGroup with value and no per-group rate."""
        from weevr.model.validation import SentinelGroup

        sg = SentinelGroup(value=-4)
        assert sg.value == -4
        assert sg.max_rate is None

    def test_with_max_rate(self):
        """SentinelGroup with per-group max_rate."""
        from weevr.model.validation import SentinelGroup

        sg = SentinelGroup(value=-1, max_rate=0.10)
        assert sg.max_rate == 0.10

    def test_string_code_value(self):
        """SentinelGroup supports string system member code."""
        from weevr.model.validation import SentinelGroup

        sg = SentinelGroup(value="invalid")
        assert sg.value == "invalid"


class TestFkSentinelRateAssertion:
    """Test fk_sentinel_rate assertion fields and validation."""

    def test_single_column_single_sentinel(self):
        """Single column with single sentinel int."""
        a = Assertion(
            type="fk_sentinel_rate",
            column="plant_id",
            sentinel=-4,
            max_rate=0.05,
            message="plant FK invalid rate exceeded",
        )
        assert a.type == "fk_sentinel_rate"
        assert a.column == "plant_id"
        assert a.sentinel == -4
        assert a.max_rate == 0.05

    def test_columns_list(self):
        """Multiple columns with shared config."""
        a = Assertion(
            type="fk_sentinel_rate",
            columns=["plant_id", "company_id"],
            sentinel=-4,
            max_rate=0.05,
        )
        assert a.columns == ["plant_id", "company_id"]

    def test_named_sentinel_groups_dict_of_int(self):
        """Named sentinel groups as dict-of-int (shared max_rate)."""
        a = Assertion(
            type="fk_sentinel_rate",
            column="plant_id",
            sentinels={"invalid": -4, "unknown": -1},  # type: ignore[arg-type]
            max_rate=0.10,
        )
        assert a.sentinels is not None
        assert a.sentinels["invalid"].value == -4  # type: ignore[union-attr]
        assert a.sentinels["unknown"].value == -1  # type: ignore[union-attr]

    def test_named_sentinel_groups_dict_of_dict(self):
        """Named sentinel groups with per-group max_rate."""
        a = Assertion(
            type="fk_sentinel_rate",
            column="plant_id",
            sentinels={  # type: ignore[arg-type]
                "invalid": {"value": -4, "max_rate": 0.02},
                "unknown": {"value": -1, "max_rate": 0.10},
            },
        )
        assert a.sentinels is not None
        assert a.sentinels["invalid"].value == -4  # type: ignore[union-attr]
        assert a.sentinels["invalid"].max_rate == 0.02  # type: ignore[union-attr]
        assert a.sentinels["unknown"].max_rate == 0.10  # type: ignore[union-attr]

    def test_column_columns_mutual_exclusion(self):
        """column and columns are mutually exclusive."""
        with pytest.raises(ValidationError, match="mutually exclusive"):
            Assertion(
                type="fk_sentinel_rate",
                column="plant_id",
                columns=["plant_id"],
                sentinel=-4,
                max_rate=0.05,
            )

    def test_sentinel_sentinels_mutual_exclusion(self):
        """sentinel and sentinels are mutually exclusive."""
        with pytest.raises(ValidationError, match="mutually exclusive"):
            Assertion(
                type="fk_sentinel_rate",
                column="plant_id",
                sentinel=-4,
                sentinels={"invalid": -4},  # type: ignore[arg-type]
                max_rate=0.05,
            )

    def test_system_member_code_as_sentinel(self):
        """String system member code as sentinel value."""
        a = Assertion(
            type="fk_sentinel_rate",
            column="plant_id",
            sentinel="invalid",
            max_rate=0.05,
        )
        assert a.sentinel == "invalid"

    def test_round_trip(self):
        """fk_sentinel_rate assertion round-trips."""
        a = Assertion(
            type="fk_sentinel_rate",
            column="plant_id",
            sentinel=-4,
            max_rate=0.05,
            message="test",
        )
        restored = Assertion.model_validate(a.model_dump())
        assert restored.type == "fk_sentinel_rate"
        assert restored.sentinel == -4

    def test_fk_sentinel_rate_missing_column_raises(self):
        """fk_sentinel_rate without column or columns raises ValidationError."""
        with pytest.raises(ValidationError, match="requires 'column' or 'columns'"):
            Assertion(
                type="fk_sentinel_rate",
                sentinel=-4,
                max_rate=0.05,
            )

    def test_fk_sentinel_rate_missing_sentinel_raises(self):
        """fk_sentinel_rate without sentinel or sentinels raises ValidationError."""
        with pytest.raises(ValidationError, match="requires 'sentinel' or 'sentinels'"):
            Assertion(
                type="fk_sentinel_rate",
                column="plant_id",
                max_rate=0.05,
            )
