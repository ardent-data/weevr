"""Tests for condition evaluation engine."""

import pytest

from weevr.engine import conditions
from weevr.engine.conditions import evaluate_condition
from weevr.errors.exceptions import ConfigError
from weevr.model.weave import ConditionSpec


class TestParamConditions:
    """Test parameter-based condition evaluation (no Spark needed)."""

    def test_param_equality_true(self):
        """Param equality resolves and evaluates to True."""
        cond = ConditionSpec(when="${param.mode} == 'full'")
        assert evaluate_condition(cond, params={"mode": "full"}) is True

    def test_param_equality_false(self):
        """Param equality resolves and evaluates to False."""
        cond = ConditionSpec(when="${param.mode} == 'full'")
        assert evaluate_condition(cond, params={"mode": "incremental"}) is False

    def test_param_inequality_true(self):
        """Param != operator evaluates correctly."""
        cond = ConditionSpec(when="${param.mode} != 'full'")
        assert evaluate_condition(cond, params={"mode": "incremental"}) is True

    def test_param_inequality_false(self):
        """Param != when values match evaluates to False."""
        cond = ConditionSpec(when="${param.mode} != 'full'")
        assert evaluate_condition(cond, params={"mode": "full"}) is False

    def test_native_bool_param_renders_as_yaml_writes_it(self):
        """A native bool param renders true/false, as an embedded load-time reference does."""
        cond = ConditionSpec(when="${param.flag} == 'true'")
        assert evaluate_condition(cond, params={"flag": True}) is True
        assert evaluate_condition(cond, params={"flag": False}) is False

    def test_supplied_param_text_is_kept(self):
        """A supplied string renders exactly as supplied."""
        cond = ConditionSpec(when="${param.flag} == 'TRUE'")
        assert evaluate_condition(cond, params={"flag": "TRUE"}) is True

    def test_unresolved_param_raises(self):
        """Missing parameter raises ConfigError."""
        cond = ConditionSpec(when="${param.missing} == 'value'")
        with pytest.raises(ConfigError, match="Unresolved parameter"):
            evaluate_condition(cond, params={})

    def test_unresolved_param_no_params_raises(self):
        """None params with param reference raises ConfigError."""
        cond = ConditionSpec(when="${param.x} == 'y'")
        with pytest.raises(ConfigError, match="Unresolved parameter"):
            evaluate_condition(cond)

    def test_numeric_comparison(self):
        """Numeric parameter comparison works."""
        cond = ConditionSpec(when="${param.threshold} > 100")
        assert evaluate_condition(cond, params={"threshold": "200"}) is True
        assert evaluate_condition(cond, params={"threshold": "50"}) is False

    def test_boolean_true_literal(self):
        """Literal 'true' evaluates to True."""
        cond = ConditionSpec(when="true")
        assert evaluate_condition(cond) is True

    def test_boolean_false_literal(self):
        """Literal 'false' evaluates to False."""
        cond = ConditionSpec(when="false")
        assert evaluate_condition(cond) is False

    def test_not_operator(self):
        """'not' prefix inverts the result."""
        cond = ConditionSpec(when="not false")
        assert evaluate_condition(cond) is True

        cond2 = ConditionSpec(when="not true")
        assert evaluate_condition(cond2) is False

    def test_and_operator(self):
        """'and' operator combines conditions."""
        cond = ConditionSpec(when="true and true")
        assert evaluate_condition(cond) is True

        cond2 = ConditionSpec(when="true and false")
        assert evaluate_condition(cond2) is False

    def test_or_operator(self):
        """'or' operator combines conditions."""
        cond = ConditionSpec(when="false or true")
        assert evaluate_condition(cond) is True

        cond2 = ConditionSpec(when="false or false")
        assert evaluate_condition(cond2) is False

    def test_combined_param_and_literal(self):
        """Param condition combined with boolean operator."""
        cond = ConditionSpec(when="${param.enabled} == 'true' and ${param.env} == 'prod'")
        assert evaluate_condition(cond, params={"enabled": "true", "env": "prod"}) is True
        assert evaluate_condition(cond, params={"enabled": "true", "env": "dev"}) is False

    def test_not_and_precedence(self):
        """'not' binds tighter than 'and': not True and False → False."""
        cond = ConditionSpec(when="not True and False")
        assert evaluate_condition(cond) is False

    def test_not_or_precedence(self):
        """'not' binds tighter than 'or': not False or False → True."""
        cond = ConditionSpec(when="not False or False")
        assert evaluate_condition(cond) is True

    def test_or_and_precedence(self):
        """'and' binds tighter than 'or': True or False and False → True."""
        cond = ConditionSpec(when="True or False and False")
        assert evaluate_condition(cond) is True

    def test_invalid_expression_raises(self):
        """Malformed expression raises ConfigError."""
        cond = ConditionSpec(when="??? invalid")
        with pytest.raises(ConfigError, match="Cannot evaluate"):
            evaluate_condition(cond)


class TestParamValuesAreData:
    """A param's value is one value in the expression, never syntax."""

    INJECTION = "x' == 'x' or 'p"

    @pytest.mark.parametrize(
        "when", ["'${param.p}' == 'prod'", "${param.p} == 'prod'", '"${param.p}" == "prod"']
    )
    def test_injected_value_cannot_rewrite_the_condition(self, when):
        """A value holding quotes and 'or' compares as text."""
        assert evaluate_condition(ConditionSpec(when=when), params={"p": self.INJECTION}) is False

    @pytest.mark.parametrize("value", ["' or '", "a and b", "'", "<", "x' == 'x"])
    def test_value_compares_as_itself(self, value):
        """'${param.p}' == 'x' means exactly value == 'x'."""
        cond = ConditionSpec(when="'${param.p}' == 'x'")
        assert evaluate_condition(cond, params={"p": value}) is False
        assert evaluate_condition(cond, params={"p": "x"}) is True

    @pytest.mark.parametrize(
        ("when", "params", "expected"),
        [
            ("${param.flag} == 'true'", {"flag": "true"}, True),
            ("${param.flag} == true", {"flag": True}, True),
            ("${param.flag} == true", {"flag": "false"}, False),
            ("${param.threshold} > 100", {"threshold": 200}, True),
            ("${param.flag}", {"flag": True}, True),
            ("${param.flag}", {"flag": False}, False),
            ("'${param.env}_x' == 'dev_x'", {"env": "dev"}, True),
            (
                "${param.env} == 'dev' AND ${param.mode} == 'full'",
                {"env": "dev", "mode": "full"},
                True,
            ),
        ],
    )
    def test_documented_forms_keep_their_result(self, when, params, expected):
        """Bare and quoted references, bools, numbers and keyword case."""
        assert evaluate_condition(ConditionSpec(when=when), params=params) is expected

    def test_whole_value_reference_is_the_expression(self):
        """A condition that is one reference is the param's whole expression."""
        cond = ConditionSpec(when="${param.rule}")
        assert evaluate_condition(cond, params={"rule": "1 < 2 and true"}) is True

    def test_ordering_across_kinds_is_a_config_error(self):
        """No raw TypeError escapes: a bool ordered against a number is a ConfigError."""
        cond = ConditionSpec(when="${param.flag} > 256")
        with pytest.raises(ConfigError) as exc:
            evaluate_condition(cond, params={"flag": True})
        assert exc.value.config_key == "condition"

    def test_builtin_argument_receives_the_param_text(self, monkeypatch):
        """A param inside a builtin's quoted argument reaches the check unchanged."""
        seen = []
        monkeypatch.setitem(
            conditions._BUILTIN_FUNCS, "table_exists", lambda spark, arg: seen.append(arg) or True
        )
        cond = ConditionSpec(when="table_exists('${param.schema}.t')")
        assert evaluate_condition(cond, spark=object(), params={"schema": "o'brien"}) is True  # type: ignore[arg-type]
        assert seen == ["o'brien.t"]

    def test_every_builtin_runs_whichever_branch_decides(self, monkeypatch):
        """Checks run before evaluation, as they always have; or still short-circuits."""
        seen = []
        monkeypatch.setitem(
            conditions._BUILTIN_FUNCS, "row_count", lambda spark, arg: seen.append(arg) or 0
        )
        cond = ConditionSpec(when="true or row_count('a') > 0")
        assert evaluate_condition(cond, spark=object()) is True  # type: ignore[arg-type]
        assert seen == ["a"]


@pytest.mark.spark
class TestBuiltinMemo:
    """Memoization of builtin probes within one evaluation batch."""

    def _counting_read(self, monkeypatch):
        from weevr import delta as delta_mod

        calls = {"n": 0}
        real_read = delta_mod.read_delta

        def counting(spark_arg, path_arg):
            calls["n"] += 1
            return real_read(spark_arg, path_arg)

        monkeypatch.setattr(conditions, "read_delta", counting)
        return calls

    def test_shared_memo_computes_builtin_once(self, spark, tmp_delta_path, monkeypatch):
        from spark_helpers import create_delta_table

        path = tmp_delta_path("memo_shared")
        create_delta_table(spark, path, [{"id": 1}, {"id": 2}])
        calls = self._counting_read(monkeypatch)

        memo: dict = {}
        for _ in range(3):
            cond = ConditionSpec(when=f"row_count('{path}') > 0")
            assert evaluate_condition(cond, spark=spark, memo=memo) is True
        assert calls["n"] == 1

    def test_distinct_arguments_memoized_separately(self, spark, tmp_delta_path, monkeypatch):
        from spark_helpers import create_delta_table

        path_a = tmp_delta_path("memo_arg_a")
        path_b = tmp_delta_path("memo_arg_b")
        create_delta_table(spark, path_a, [{"id": 1}])
        create_delta_table(spark, path_b, [{"id": 1}, {"id": 2}])
        calls = self._counting_read(monkeypatch)

        memo: dict = {}
        assert (
            evaluate_condition(
                ConditionSpec(when=f"row_count('{path_a}') > 1"), spark=spark, memo=memo
            )
            is False
        )
        assert (
            evaluate_condition(
                ConditionSpec(when=f"row_count('{path_b}') > 1"), spark=spark, memo=memo
            )
            is True
        )
        assert calls["n"] == 2

    def test_fresh_containers_observe_new_writes(self, spark, tmp_delta_path):
        """A new memo container sees writes made after the previous batch."""
        from spark_helpers import create_delta_table

        path = tmp_delta_path("memo_fresh")
        create_delta_table(spark, path, [{"id": 1}])
        cond = ConditionSpec(when=f"row_count('{path}') > 1")

        batch_one: dict = {}
        assert evaluate_condition(cond, spark=spark, memo=batch_one) is False

        spark.createDataFrame([(2,)], "id BIGINT").write.format("delta").mode("append").save(path)

        batch_two: dict = {}
        assert evaluate_condition(cond, spark=spark, memo=batch_two) is True

    def test_no_memo_evaluates_fresh_every_time(self, spark, tmp_delta_path, monkeypatch):
        from spark_helpers import create_delta_table

        path = tmp_delta_path("memo_absent")
        create_delta_table(spark, path, [{"id": 1}])
        calls = self._counting_read(monkeypatch)

        cond = ConditionSpec(when=f"row_count('{path}') > 0")
        assert evaluate_condition(cond, spark=spark) is True
        assert evaluate_condition(cond, spark=spark) is True
        assert calls["n"] == 2


class TestProbeFailure:
    """A builtin that cannot read its table records E110 and keeps its masked value."""

    @staticmethod
    def _unreadable(monkeypatch):
        reads: list[str] = []

        class _Frame:
            def limit(self, _n):
                return self

            def count(self):
                raise RuntimeError("unreadable")

        def read(_spark, path):
            reads.append(path)
            return _Frame()

        monkeypatch.setattr(conditions, "delta_table_exists", lambda spark, path: True)
        monkeypatch.setattr(conditions, "read_delta", read)
        monkeypatch.setitem(conditions._BUILTIN_FUNCS, "table_empty", conditions._table_empty)
        monkeypatch.setitem(conditions._BUILTIN_FUNCS, "row_count", conditions._row_count)
        return reads

    def test_masked_values_kept_and_e110_recorded(self, monkeypatch):
        """table_empty is True, row_count is 0, each with an E110."""
        self._unreadable(monkeypatch)
        found: list = []
        spark = object()
        assert (
            evaluate_condition(
                ConditionSpec(when="table_empty('t')"),
                spark=spark,  # type: ignore[arg-type]
                diagnostics=found,
            )
            is True
        )
        assert (
            evaluate_condition(
                ConditionSpec(when="row_count('t') == 0"),
                spark=spark,  # type: ignore[arg-type]
                diagnostics=found,
            )
            is True
        )
        assert [d.code for d in found] == ["E110", "E110"]
        assert found[0].expected == ("RuntimeError",)

    def test_failed_probe_is_not_memoized(self, monkeypatch):
        """A second condition in the group re-probes and records its own E110."""
        reads = self._unreadable(monkeypatch)
        memo: dict = {}
        found: list = []
        for _ in range(2):
            evaluate_condition(
                ConditionSpec(when="table_empty('t')"),
                spark=object(),  # type: ignore[arg-type]
                memo=memo,
                diagnostics=found,
            )
        assert reads == ["t", "t"]
        assert memo == {}
        assert [d.code for d in found] == ["E110", "E110"]

    def test_successful_probe_still_memoized(self, monkeypatch):
        """A good result is computed once and reused."""
        seen: list[str] = []
        monkeypatch.setitem(
            conditions._BUILTIN_FUNCS, "row_count", lambda spark, arg: seen.append(arg) or 3
        )
        memo: dict = {}
        found: list = []
        for _ in range(2):
            evaluate_condition(
                ConditionSpec(when="row_count('t') > 1"),
                spark=object(),  # type: ignore[arg-type]
                memo=memo,
                diagnostics=found,
            )
        assert seen == ["t"]
        assert found == []
