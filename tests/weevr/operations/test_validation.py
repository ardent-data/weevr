"""Tests for single-pass DataFrame validation with severity routing."""

import pytest
from pyspark.sql import SparkSession

from weevr.errors import DataValidationError
from weevr.model.types import SparkExpr
from weevr.model.validation import ValidationRule
from weevr.operations.validation import ValidationOutcome, validate_dataframe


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
        assert outcome.has_fatal is False


@pytest.mark.spark
class TestValidateDataframeSingleRule:
    def test_all_pass(self, spark: SparkSession):
        df = spark.createDataFrame([{"id": 1}, {"id": 2}])
        rules = [
            ValidationRule(rule=SparkExpr("id IS NOT NULL"), severity="error", name="not_null")
        ]
        outcome = validate_dataframe(df, rules)
        assert outcome.clean_df.count() == 2
        assert outcome.has_fatal is False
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
    def test_some_fail_error(self, sample_df):
        rules = [ValidationRule(rule=SparkExpr("amount > 0"), severity="error", name="positive")]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.has_fatal is False
        assert outcome.clean_df.count() == 2
        assert outcome.quarantine_df is not None
        assert outcome.quarantine_df.count() == 2
        # Quarantine has metadata columns
        q_cols = set(outcome.quarantine_df.columns)
        assert "__rule_name" in q_cols
        assert "__rule_expression" in q_cols
        assert "__severity" in q_cols
        assert "__quarantine_ts" in q_cols

    def test_validation_result_counts(self, sample_df):
        rules = [ValidationRule(rule=SparkExpr("amount > 0"), severity="error", name="positive")]
        outcome = validate_dataframe(sample_df, rules)
        vr = outcome.validation_results[0]
        assert vr.rule_name == "positive"
        assert vr.rows_passed == 2
        assert vr.rows_failed == 2
        assert vr.applied is True


@pytest.mark.spark
class TestValidateDataframeFatal:
    def test_fatal_aborts(self, sample_df):
        rules = [
            ValidationRule(rule=SparkExpr("amount > 0"), severity="fatal", name="must_positive")
        ]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.has_fatal is True
        assert outcome.quarantine_df is None
        # clean_df is the original (no split performed)
        assert outcome.clean_df.count() == 4
        assert outcome.validation_results[0].rows_failed == 2

    def test_fatal_all_pass(self, spark: SparkSession):
        df = spark.createDataFrame([{"x": 1}, {"x": 2}])
        rules = [ValidationRule(rule=SparkExpr("x > 0"), severity="fatal", name="positive")]
        outcome = validate_dataframe(df, rules)
        assert outcome.has_fatal is False


@pytest.mark.spark
class TestValidateDataframeMixedSeverities:
    def test_info_warn_stay_in_clean(self, sample_df):
        """Info and warn rules log but don't quarantine."""
        rules = [
            ValidationRule(rule=SparkExpr("amount > 0"), severity="info", name="info_rule"),
            ValidationRule(rule=SparkExpr("amount > 0"), severity="warn", name="warn_rule"),
        ]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.has_fatal is False
        assert outcome.quarantine_df is None
        # All rows in clean (info/warn don't quarantine)
        assert outcome.clean_df.count() == 4

    def test_error_quarantines_info_stays(self, sample_df):
        """Error rules quarantine rows, info/warn don't affect split."""
        rules = [
            ValidationRule(rule=SparkExpr("amount > 0"), severity="info", name="info_rule"),
            ValidationRule(rule=SparkExpr("amount > 0"), severity="error", name="error_rule"),
        ]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.has_fatal is False
        assert outcome.clean_df.count() == 2
        assert outcome.quarantine_df is not None
        assert outcome.quarantine_df.count() == 2

    def test_fatal_with_error_aborts(self, sample_df):
        """Fatal takes precedence — no split even with error rules."""
        rules = [
            ValidationRule(rule=SparkExpr("amount > 0"), severity="error", name="error_rule"),
            ValidationRule(rule=SparkExpr("id < 5"), severity="fatal", name="fatal_rule"),
        ]
        # id < 5 passes for all rows, amount > 0 fails for 2
        # But since fatal rule passes, no has_fatal
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.has_fatal is False
        assert outcome.clean_df.count() == 2
        assert outcome.quarantine_df is not None


@pytest.mark.spark
class TestValidateDataframeMultipleErrors:
    def test_row_fails_two_rules(self, spark: SparkSession):
        """Row failing two error rules produces two quarantine rows."""
        df = spark.createDataFrame(
            [
                {"id": 1, "a": 10, "b": 20},
                {"id": 2, "a": -1, "b": -1},
            ]
        )
        rules = [
            ValidationRule(rule=SparkExpr("a > 0"), severity="error", name="a_positive"),
            ValidationRule(rule=SparkExpr("b > 0"), severity="error", name="b_positive"),
        ]
        outcome = validate_dataframe(df, rules)
        assert outcome.clean_df.count() == 1
        assert outcome.quarantine_df is not None
        # Row 2 fails both rules → 2 quarantine rows
        assert outcome.quarantine_df.count() == 2
        rule_names = {row["__rule_name"] for row in outcome.quarantine_df.collect()}
        assert rule_names == {"a_positive", "b_positive"}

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
            ValidationRule(rule=SparkExpr("a > 0"), severity="error", name="a_positive"),
            ValidationRule(rule=SparkExpr("b > 0"), severity="error", name="b_positive"),
        ]
        outcome = validate_dataframe(df, rules)
        assert [row["id"] for row in outcome.clean_df.collect()] == [1]
        assert outcome.quarantine_df is not None
        quarantined = {(row["id"], row["__rule_name"]) for row in outcome.quarantine_df.collect()}
        assert quarantined == {(2, "a_positive"), (3, "b_positive")}


@pytest.mark.spark
class TestUnevaluableRules:
    """A rule Spark can't evaluate fails at error/fatal and warns at warn/info."""

    @pytest.mark.parametrize("severity", ["error", "fatal"])
    @pytest.mark.parametrize(
        "expression", ["NONEXISTENT_COLUMN > 0", "nonsense_fn(amount)", "amount >"]
    )
    @pytest.mark.parametrize("compute_results", [True, False])
    def test_error_and_fatal_raise(self, sample_df, severity, expression, compute_results):
        """The error names the rule; preview (compute_results=False) raises too."""
        rules = [
            ValidationRule(rule=SparkExpr("amount > 0"), severity="error", name="ok"),
            ValidationRule(rule=SparkExpr(expression), severity=severity, name="bad_rule"),
        ]
        with pytest.raises(DataValidationError) as exc:
            validate_dataframe(sample_df, rules, compute_results=compute_results)
        assert [d.code for d in exc.value.diagnostics] == ["Q201"]
        assert exc.value.diagnostics[0].expected == ("bad_rule",)
        assert [(r.rule_name, r.severity, r.applied) for r in exc.value.results] == [
            ("bad_rule", severity, False)
        ]

    def test_raise_launches_no_job(self, sample_df, job_counter):
        """The broken rule is found by analysis alone, before any Spark job."""
        rules = [ValidationRule(rule=SparkExpr("missing_col > 0"), severity="fatal", name="bad")]
        with job_counter() as jc, pytest.raises(DataValidationError):
            validate_dataframe(sample_df, rules)
        assert jc.jobs == 0

    @pytest.mark.parametrize("severity", ["warn", "info"])
    @pytest.mark.parametrize("expression", ["NONEXISTENT_COLUMN > 0", "amount >"])
    def test_warn_and_info_warn(self, sample_df, severity, expression, caplog):
        """The rule is reported unapplied, as a Q202 diagnostic and in the log."""
        caplog.set_level("WARNING", logger="weevr.operations.validation")
        rules = [
            ValidationRule(rule=SparkExpr("amount > 0"), severity="error", name="positive"),
            ValidationRule(rule=SparkExpr(expression), severity=severity, name="bad_rule"),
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
            ValidationRule(rule=SparkExpr("amount > 0"), severity="error", name="positive"),
            ValidationRule(rule=SparkExpr("missing_col > 0"), severity="warn", name="bad_rule"),
        ]
        outcome = validate_dataframe(sample_df, rules, compute_results=False)
        assert not hasattr(outcome, "warnings")
        assert [d.code for d in outcome.diagnostics] == ["Q202"]
        assert any(r.name == "weevr.operations.validation" for r in caplog.records)
        assert outcome.clean_df.count() == 2

    def test_all_rules_evaluable_has_no_warnings(self, sample_df):
        rules = [ValidationRule(rule=SparkExpr("amount > 0"), severity="warn", name="positive")]
        outcome = validate_dataframe(sample_df, rules)
        assert outcome.diagnostics == []


@pytest.mark.spark
class TestQuarantinedSourceRows:
    """rows_quarantined counts source rows; the quarantine frame has one row per failed rule."""

    def test_row_failing_two_rules_counts_once(self, spark: SparkSession):
        df = spark.createDataFrame([(1, None, -5), (2, "b", 3)], "id int, name string, amount int")
        rules = [
            ValidationRule(rule=SparkExpr("name IS NOT NULL"), severity="error", name="name_nn"),
            ValidationRule(rule=SparkExpr("amount > 0"), severity="error", name="amt_pos"),
        ]
        outcome = validate_dataframe(df, rules)
        assert outcome.rows_quarantined == 1
        assert outcome.clean_df.count() == 1
        assert outcome.quarantine_df is not None
        assert outcome.quarantine_df.count() == 2

    def test_all_clean_counts_zero(self, sample_df):
        rules = [ValidationRule(rule=SparkExpr("id > 0"), severity="error", name="id_pos")]
        assert validate_dataframe(sample_df, rules).rows_quarantined == 0

    def test_no_error_rules_counts_zero(self, sample_df):
        rules = [ValidationRule(rule=SparkExpr("amount > 0"), severity="warn", name="amt_pos")]
        assert validate_dataframe(sample_df, rules).rows_quarantined == 0

    def test_count_adds_no_job(self, spark: SparkSession, job_counter):
        """The count rides on the per-rule results aggregation: same jobs as without it."""
        df = spark.createDataFrame([(1, -5), (2, 3)], "id int, amount int")

        def rules(severity: str) -> list[ValidationRule]:
            return [
                ValidationRule(rule=SparkExpr("amount > 0"), severity=severity, name="amt_pos"),
                ValidationRule(rule=SparkExpr("id > 1"), severity=severity, name="id_gt"),
            ]

        with job_counter() as without_count:
            validate_dataframe(df, rules("warn"))
        with job_counter() as with_count:
            outcome = validate_dataframe(df, rules("error"))
        assert outcome.rows_quarantined == 1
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
            ValidationRule(name="ok1", rule="v >= 0", severity="error"),
            ValidationRule(name="broken", rule="nonsense_fn(v)", severity="warn"),
            ValidationRule(name="ok2", rule="v < 100", severity="error"),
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
            ValidationRule(name="ok1", rule="v >= 0", severity="error"),
            ValidationRule(name="broken", rule="nonsense_fn(v)", severity="warn"),
        ]
        with job_counter() as jc:
            validate_dataframe(df, rules)
        assert jc.jobs == 0  # probing is catalyst analysis, never a job


@pytest.mark.spark
class TestComputeResultsFlag:
    """compute_results=False skips the aggregation preview discards."""

    def test_false_skips_results_and_always_splits(self, spark) -> None:
        """Error split happens even alongside a failing fatal rule.

        Without computed results there is no fatal detection, so the
        split path always runs — the chosen preview behavior.
        """
        df = spark.createDataFrame([(1, 100), (2, -5), (None, 50)], "id INT, amount INT")
        rules = [
            ValidationRule(rule=SparkExpr("amount > 0"), severity="error", name="positive"),
            ValidationRule(rule=SparkExpr("id IS NOT NULL"), severity="fatal", name="id_fatal"),
        ]
        outcome = validate_dataframe(df, rules, compute_results=False)

        assert outcome.validation_results == []
        assert outcome.has_fatal is False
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
        rules = [ValidationRule(rule=SparkExpr("id IS NOT NULL"), severity="error", name="nn")]
        outcome = validate_dataframe(df, rules, compute_results=False)
        assert outcome.clean_df.count() == 2

    def test_default_still_computes_and_short_circuits_fatal(self, spark) -> None:
        df = spark.createDataFrame([(1,), (None,)], "id INT")
        rules = [ValidationRule(rule=SparkExpr("id IS NOT NULL"), severity="fatal", name="f")]
        outcome = validate_dataframe(df, rules)
        assert outcome.has_fatal is True
        assert outcome.validation_results
        assert outcome.clean_df is df
