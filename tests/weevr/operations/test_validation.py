"""Tests for single-pass DataFrame validation routed by each rule's action."""

from typing import Any

import pytest
from pyspark.sql import SparkSession

from weevr.errors import DataValidationError
from weevr.model.types import SparkExpr
from weevr.model.validation import ValidationRule
from weevr.operations.validation import ValidationOutcome, validate_dataframe
from weevr.telemetry.checks import CheckResult


@pytest.fixture()
def sample_df(spark: SparkSession):
    """Sample DataFrame with id and amount columns."""
    return spark.createDataFrame(
        [
            {"id": 1, "amount": 100},
            {"id": 2, "amount": -5},
            {"id": 3, "amount": 50},
            {"id": 4, "amount": -10},
        ]
    )


@pytest.mark.spark
class TestValidateDataframeNoRules:
    def test_no_rules_returns_original(self, sample_df):
        outcome = validate_dataframe(sample_df, [])
        assert outcome.clean_df.count() == 4
        assert outcome.quarantine_df is None
        assert outcome.validation_results == []
        assert outcome.must_abort is False


@pytest.mark.spark
class TestValidateDataframeSingleRule:
    def test_all_pass(self, spark: SparkSession):
        df = spark.createDataFrame([{"id": 1}, {"id": 2}])
        rules = [
            ValidationRule(
                expr=SparkExpr("id IS NOT NULL"), on_failure="quarantine", name="not_null"
            )
        ]
        outcome = validate_dataframe(df, rules)
        assert outcome.clean_df.count() == 2
        assert outcome.must_abort is False
        # Quarantine exists but is empty when error rules are present but no rows fail
        if outcome.quarantine_df is not None:
            assert outcome.quarantine_df.count() == 0
        assert len(outcome.validation_results) == 1
        assert outcome.validation_results[0].rows_passed == 2
        assert outcome.validation_results[0].rows_failed == 0

    @pytest.mark.guarantee(
        "validation.error-rows-quarantined",
        control="keep failing rows in the clean output",
    )
    def test_some_fail_quarantine(self, sample_df):
        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="positive")
        ]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.must_abort is False
        assert outcome.clean_df.count() == 2
        assert outcome.quarantine_df is not None
        assert outcome.quarantine_df.count() == 2
        # A quarantined row keeps its own columns and gets its reasons
        assert outcome.quarantine_df.columns == [*sample_df.columns, "__reasons"]
        reasons = [row["__reasons"] for row in outcome.quarantine_df.collect()]
        assert reasons == [[("positive", "amount > 0")]] * 2

    def test_validation_result_counts(self, sample_df):
        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="positive")
        ]
        outcome = validate_dataframe(sample_df, rules)
        vr = outcome.validation_results[0]
        assert vr.rule_name == "positive"
        assert vr.rows_passed == 2
        assert vr.rows_failed == 2
        assert vr.applied is True


@pytest.mark.spark
class TestValidateDataframeFatal:
    def test_failing_rule_aborts(self, sample_df):
        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="abort", name="must_positive")
        ]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.must_abort is True
        assert outcome.quarantine_df is None
        # clean_df is the original (no split performed)
        assert outcome.clean_df.count() == 4
        assert outcome.validation_results[0].rows_failed == 2

    def test_passing_abort_rule_loads(self, spark: SparkSession):
        df = spark.createDataFrame([{"x": 1}, {"x": 2}])
        rules = [ValidationRule(expr=SparkExpr("x > 0"), on_failure="abort", name="positive")]
        outcome = validate_dataframe(df, rules)
        assert outcome.must_abort is False


@pytest.mark.spark
class TestValidateDataframeMixedSeverities:
    def test_warn_rows_stay_in_clean(self, sample_df):
        """Warn rules report but don't quarantine."""
        rules = [
            ValidationRule(
                expr=SparkExpr("amount > 0"), on_failure="warn", severity="info", name="info_rule"
            ),
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="warn", name="warn_rule"),
        ]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.must_abort is False
        assert outcome.quarantine_df is None
        # All rows in clean (info/warn don't quarantine)
        assert outcome.clean_df.count() == 4

    def test_quarantine_beside_warn(self, sample_df):
        """Quarantine rules set rows aside; warn rules don't affect the split."""
        rules = [
            ValidationRule(
                expr=SparkExpr("amount > 0"), on_failure="warn", severity="info", name="info_rule"
            ),
            ValidationRule(
                expr=SparkExpr("amount > 0"), on_failure="quarantine", name="quarantine_rule"
            ),
        ]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.must_abort is False
        assert outcome.clean_df.count() == 2
        assert outcome.quarantine_df is not None
        assert outcome.quarantine_df.count() == 2

    def test_abort_beside_quarantine(self, sample_df):
        """Abort takes precedence — no split even with quarantine rules."""
        rules = [
            ValidationRule(
                expr=SparkExpr("amount > 0"), on_failure="quarantine", name="quarantine_rule"
            ),
            ValidationRule(expr=SparkExpr("id < 5"), on_failure="abort", name="abort_rule"),
        ]
        # id < 5 passes for all rows, amount > 0 fails for 2
        # But since the aborting rule passes, no must_abort
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.must_abort is False
        assert outcome.clean_df.count() == 2
        assert outcome.quarantine_df is not None


@pytest.mark.spark
class TestValidateDataframeMultipleErrors:
    def test_row_fails_two_rules(self, spark: SparkSession):
        """A row failing two error rules is quarantined once, with both reasons."""
        df = spark.createDataFrame(
            [
                {"id": 1, "a": 10, "b": 20},
                {"id": 2, "a": -1, "b": -1},
            ]
        )
        rules = [
            ValidationRule(expr=SparkExpr("a > 0"), on_failure="quarantine", name="a_positive"),
            ValidationRule(expr=SparkExpr("b > 0"), on_failure="quarantine", name="b_positive"),
        ]
        outcome = validate_dataframe(df, rules)
        assert outcome.clean_df.count() == 1
        assert outcome.quarantine_df is not None
        (row,) = outcome.quarantine_df.collect()
        assert [reason["name"] for reason in row["__reasons"]] == ["a_positive", "b_positive"]

    @pytest.mark.guarantee(
        "validation.error-rows-quarantined",
        control="keep rows that pass any one error rule",
    )
    def test_row_failing_one_of_two_rules_is_quarantined(self, spark: SparkSession):
        """A row is clean only when it passes every error rule."""
        df = spark.createDataFrame(
            [
                {"id": 1, "a": 10, "b": 20},
                {"id": 2, "a": -1, "b": 20},
                {"id": 3, "a": 10, "b": -1},
            ]
        )
        rules = [
            ValidationRule(expr=SparkExpr("a > 0"), on_failure="quarantine", name="a_positive"),
            ValidationRule(expr=SparkExpr("b > 0"), on_failure="quarantine", name="b_positive"),
        ]
        outcome = validate_dataframe(df, rules)
        assert [row["id"] for row in outcome.clean_df.collect()] == [1]
        assert outcome.quarantine_df is not None
        quarantined = {
            (row["id"], *(reason["name"] for reason in row["__reasons"]))
            for row in outcome.quarantine_df.collect()
        }
        assert quarantined == {(2, "a_positive"), (3, "b_positive")}


@pytest.mark.spark
class TestUnevaluableRules:
    """A rule Spark can't evaluate fails when it quarantines or aborts, and warns under warn."""

    @pytest.mark.parametrize("on_failure", ["quarantine", "abort"])
    @pytest.mark.parametrize(
        "expression", ["NONEXISTENT_COLUMN > 0", "nonsense_fn(amount)", "amount >"]
    )
    @pytest.mark.parametrize("compute_results", [True, False])
    def test_quarantine_and_abort_raise(self, sample_df, on_failure, expression, compute_results):
        """The error names the rule; preview (compute_results=False) raises too."""
        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="ok"),
            ValidationRule(expr=SparkExpr(expression), on_failure=on_failure, name="bad_rule"),
        ]
        with pytest.raises(DataValidationError) as exc:
            validate_dataframe(sample_df, rules, compute_results=compute_results)
        assert [d.code for d in exc.value.diagnostics] == ["Q201"]
        assert exc.value.diagnostics[0].expected == ("bad_rule",)
        assert [(r.rule_name, r.on_failure, r.applied) for r in exc.value.results] == [
            ("bad_rule", on_failure, False)
        ]

    def test_raise_launches_no_job(self, sample_df, job_counter):
        """The broken rule is found by analysis alone, before any Spark job."""
        rules = [ValidationRule(expr=SparkExpr("missing_col > 0"), on_failure="abort", name="bad")]
        with job_counter() as jc, pytest.raises(DataValidationError):
            validate_dataframe(sample_df, rules)
        assert jc.jobs == 0

    @pytest.mark.parametrize("severity", [None, "info", "error"])
    @pytest.mark.parametrize("expression", ["NONEXISTENT_COLUMN > 0", "amount >"])
    def test_warn_warns_whatever_the_severity(self, sample_df, severity, expression, caplog):
        """The rule is reported unapplied, as a Q202 diagnostic and in the log."""
        caplog.set_level("WARNING", logger="weevr.operations.validation")
        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="positive"),
            ValidationRule(
                expr=SparkExpr(expression), on_failure="warn", severity=severity, name="bad_rule"
            ),
        ]
        outcome = validate_dataframe(sample_df, rules)
        by_name = {r.rule_name: r for r in outcome.validation_results}
        assert by_name["bad_rule"].applied is False
        assert by_name["bad_rule"].rows_passed == 0
        assert by_name["bad_rule"].rows_failed == 0
        assert not hasattr(outcome, "warnings")
        assert [d.code for d in outcome.diagnostics] == ["Q202"]
        assert outcome.diagnostics[0].expected == ("bad_rule",)
        assert any(r.name == "weevr.operations.validation" for r in caplog.records)
        # Valid rules still split rows
        assert outcome.clean_df.count() == 2
        assert outcome.quarantine_df is not None

    def test_warn_rule_in_preview_warns_and_keeps_rows(self, sample_df, caplog):
        """Preview (compute_results=False) warns for the rule and still splits rows."""
        caplog.set_level("WARNING", logger="weevr.operations.validation")
        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="positive"),
            ValidationRule(expr=SparkExpr("missing_col > 0"), on_failure="warn", name="bad_rule"),
        ]
        outcome = validate_dataframe(sample_df, rules, compute_results=False)
        assert not hasattr(outcome, "warnings")
        assert [d.code for d in outcome.diagnostics] == ["Q202"]
        assert any(r.name == "weevr.operations.validation" for r in caplog.records)
        assert outcome.clean_df.count() == 2

    def test_all_rules_evaluable_has_no_warnings(self, sample_df):
        rules = [ValidationRule(expr=SparkExpr("amount > 0"), on_failure="warn", name="positive")]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.diagnostics == []


@pytest.mark.spark
class TestQuarantinedSourceRows:
    """rows_quarantined counts source rows, and the quarantine frame holds each once."""

    def test_row_failing_two_rules_counts_once(self, spark: SparkSession):
        df = spark.createDataFrame([(1, None, -5), (2, "b", 3)], "id int, name string, amount int")
        rules = [
            ValidationRule(
                expr=SparkExpr("name IS NOT NULL"), on_failure="quarantine", name="name_nn"
            ),
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="amt_pos"),
        ]
        outcome = validate_dataframe(df, rules)
        assert outcome.rows_quarantined == 1
        assert outcome.clean_df.count() == 1
        assert outcome.quarantine_df is not None
        assert outcome.quarantine_df.count() == 1

    def test_all_clean_counts_zero(self, sample_df):
        rules = [ValidationRule(expr=SparkExpr("id > 0"), on_failure="quarantine", name="id_pos")]
        assert validate_dataframe(sample_df, rules).rows_quarantined == 0

    def test_no_quarantine_rules_counts_zero(self, sample_df):
        rules = [ValidationRule(expr=SparkExpr("amount > 0"), on_failure="warn", name="amt_pos")]
        assert validate_dataframe(sample_df, rules).rows_quarantined == 0

    def test_count_adds_no_job(self, spark: SparkSession, job_counter):
        """The count rides on the per-rule results aggregation: same jobs as without it."""
        df = spark.createDataFrame([(1, -5), (2, 3)], "id int, amount int")

        def rules(on_failure: Any) -> list[ValidationRule]:
            return [
                ValidationRule(expr=SparkExpr("amount > 0"), on_failure=on_failure, name="amt_pos"),
                ValidationRule(expr=SparkExpr("id > 1"), on_failure=on_failure, name="id_gt"),
            ]

        with job_counter() as without_count:
            plain = validate_dataframe(df, rules("warn"))
        with job_counter() as with_count:
            outcome = validate_dataframe(df, rules("quarantine"))
        assert (plain.rows_quarantined, outcome.rows_quarantined) == (0, 1)
        assert with_count.jobs == without_count.jobs


class TestValidationOutcome:
    def test_slots(self):
        """ValidationOutcome uses __slots__ for memory efficiency."""
        assert hasattr(ValidationOutcome, "__slots__")


@pytest.mark.spark
class TestTagBatching:
    """Rule tags apply in one mutation; per-rule failure granularity kept."""

    def test_invalid_rule_isolated_and_valid_rules_batched(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"v": 5}, {"v": -1}])
        rules = [
            ValidationRule(name="ok1", expr="v >= 0", on_failure="quarantine"),
            ValidationRule(name="broken", expr="nonsense_fn(v)", on_failure="warn"),
            ValidationRule(name="ok2", expr="v < 100", on_failure="quarantine"),
        ]
        outcome = validate_dataframe(df, rules)
        by_name = {r.rule_name: r for r in outcome.validation_results}
        assert by_name["broken"].applied is False
        assert by_name["ok1"].applied is not False
        assert by_name["ok2"].applied is not False

    def test_rule_probes_launch_zero_jobs(
        self, spark: SparkSession, job_counter, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Isolate the probe phase: skip the (pre-existing) results
        # aggregation so any JVM job inside the with-block can only come
        # from the per-rule analysis probes — which must be analysis-only
        from weevr.operations import validation as validation_mod

        monkeypatch.setattr(validation_mod, "_compute_results", lambda *a, **k: ([], 0))
        df = spark.createDataFrame([{"v": 5}])
        rules = [
            ValidationRule(name="ok1", expr="v >= 0", on_failure="quarantine"),
            ValidationRule(name="broken", expr="nonsense_fn(v)", on_failure="warn"),
        ]
        with job_counter() as jc:
            validate_dataframe(df, rules)
        assert jc.jobs == 0  # probing is catalyst analysis, never a job


@pytest.mark.spark
class TestComputeResultsFlag:
    """compute_results=False skips the aggregation preview discards."""

    def test_false_skips_results_and_always_splits(self, spark) -> None:
        """The quarantine split happens even alongside a failing aborting rule.

        Without computed results nothing aborts, so the
        split path always runs — the chosen preview behavior.
        """
        df = spark.createDataFrame([(1, 100), (2, -5), (None, 50)], "id INT, amount INT")
        rules = [
            ValidationRule(expr=SparkExpr("amount > 0"), on_failure="quarantine", name="positive"),
            ValidationRule(expr=SparkExpr("id IS NOT NULL"), on_failure="abort", name="id_abort"),
        ]
        outcome = validate_dataframe(df, rules, compute_results=False)

        assert outcome.validation_results == []
        assert outcome.must_abort is False
        clean_rows = {r["amount"] for r in outcome.clean_df.collect()}
        assert clean_rows == {100, 50}
        assert outcome.quarantine_df is not None
        assert outcome.quarantine_df.count() == 1

    def test_false_launches_no_results_aggregation(self, spark, monkeypatch) -> None:
        from weevr.operations import validation as validation_mod

        def refuse(*args, **kwargs):
            raise AssertionError("results aggregation must be skipped")

        monkeypatch.setattr(validation_mod, "_compute_results", refuse)
        df = spark.createDataFrame([(1,), (2,)], "id INT")
        rules = [
            ValidationRule(expr=SparkExpr("id IS NOT NULL"), on_failure="quarantine", name="nn")
        ]
        outcome = validate_dataframe(df, rules, compute_results=False)
        assert outcome.clean_df.count() == 2

    def test_default_still_computes_and_short_circuits_abort(self, spark) -> None:
        df = spark.createDataFrame([(1,), (None,)], "id INT")
        rules = [ValidationRule(expr=SparkExpr("id IS NOT NULL"), on_failure="abort", name="f")]
        outcome = validate_dataframe(df, rules)
        assert outcome.must_abort is True
        assert outcome.validation_results
        assert outcome.clean_df is df


@pytest.mark.spark
class TestOnFailureDecidesTheOutcome:
    """Every action by every severity: only the action changes what happens to the rows."""

    @pytest.mark.parametrize("severity", [None, "info", "warn", "error"])
    @pytest.mark.parametrize(
        ("on_failure", "aborts", "loaded", "quarantined"),
        [("warn", False, 4, 0), ("quarantine", False, 2, 2), ("abort", True, None, 0)],
    )
    def test_matrix(self, sample_df, severity, on_failure, aborts, loaded, quarantined) -> None:
        rule = ValidationRule(
            expr=SparkExpr("amount > 0"), on_failure=on_failure, severity=severity, name="r"
        )
        outcome = validate_dataframe(sample_df, [rule])

        assert outcome.must_abort is aborts
        assert outcome.rows_quarantined == quarantined
        if loaded is not None:
            assert outcome.clean_df.count() == loaded
        rows = outcome.quarantine_df.collect() if outcome.quarantine_df is not None else []
        assert len(rows) == quarantined
        (result,) = outcome.validation_results
        assert result.severity == (severity or ("warn" if on_failure == "warn" else "error"))

        [result] = outcome.validation_results
        implied = "warn" if on_failure == "warn" else "error"
        assert (result.on_failure, result.severity) == (on_failure, severity or implied)
        assert result.rows_failed == 2
        assert CheckResult.from_validation(result).blocking is (on_failure == "abort")
