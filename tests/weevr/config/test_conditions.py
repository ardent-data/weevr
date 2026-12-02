"""Tests for the condition expression language (parse, evaluate, render)."""

from __future__ import annotations

import itertools
import re
from typing import Any

import pytest

from weevr.config.conditions import (
    Call,
    calls,
    evaluate_parsed,
    literal,
    parse_condition,
    render_references,
)
from weevr.errors.exceptions import ConfigError

OPS = ["==", "!=", "<=", ">=", "<", ">"]
REF = re.compile(r"\$\{([^}:]+?)(?::-(.*?))?\}")


def evaluate(expr: str, results: dict[Call, Any] | None = None) -> bool:
    return evaluate_parsed(parse_condition(expr), expr, results)


def outcome(expr: str) -> tuple[str, Any]:
    """``("ok", value)`` or ``("error", None)``; any other exception propagates."""
    try:
        return ("ok", evaluate(expr))
    except ConfigError as exc:
        assert exc.config_key == "condition"
        return ("error", None)


# ----------------------------------------------------------------------------- reference


def _kind(v: Any) -> str:
    return "bool" if isinstance(v, bool) else "number" if isinstance(v, (int, float)) else "str"


def ref_compare(op: str, a: Any, b: Any) -> tuple[str, Any]:
    """The documented comparison rules, written independently of the module."""
    if op in ("==", "!="):
        if _kind(a) == _kind(b):
            same = a == b
        elif {_kind(a), _kind(b)} == {"bool", "str"}:
            flag, text = (a, b) if isinstance(a, bool) else (b, a)
            same = text.lower() == ("true" if flag else "false")
        else:
            same = False
        return ("ok", same if op == "==" else not same)
    if _kind(a) != _kind(b):
        return ("error", None)
    return ("ok", {"<": a < b, ">": a > b, "<=": a <= b, ">=": a >= b}[op])


def render_literal(v: Any, quote: str = "'") -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, str):
        return quote + v.replace(quote, quote * 2) + quote
    return repr(v)


ATOMS: list[Any] = [
    True,
    False,
    0,
    1,
    256,
    -2,
    1.5,
    "",
    "a",
    "<",
    "==",
    "a or b",
    " and ",
    "not x",
    "it's",
    'say "hi"',
    "true",
    "TRUE",
    "false",
    "=",
    "!",
]


# ----------------------------------------------------------------------------- grammar


class TestQuotedOperatorText:
    """Operator words and symbols inside a quoted literal are text."""

    @pytest.mark.parametrize(
        ("expr", "expected"),
        [
            ("'<' < ''", False),
            ("'' <= '=='", True),
            ("'a or b' == 'a or b'", True),
            ("\"x and y\" != 'x'", True),
            ("'not true' == 'not true'", True),
            ("\"<=\" == '<='", True),
        ],
    )
    def test_quoted_operator_text(self, expr: str, expected: bool) -> None:
        assert evaluate(expr) is expected


class TestKeywordsAndBools:
    """Keywords and bool literals are case-insensitive; bools are bools everywhere."""

    @pytest.mark.parametrize(
        ("expr", "expected"),
        [
            ("True AND False", False),
            ("false OR true", True),
            ("NOT false", True),
            ("TRUE", True),
            ("True == true", True),
            ("1 == True", False),
            ("true == 'TRUE'", True),
            ("'false' == false", True),
            ("true == 'yes'", False),
            ("true != 'true'", False),
            ("False < True", True),
        ],
    )
    def test_keyword_and_bool_literal(self, expr: str, expected: bool) -> None:
        assert evaluate(expr) is expected

    @pytest.mark.parametrize(
        ("expr", "expected"),
        [
            ("not True and False", False),
            ("not False or False", True),
            ("True or False and False", True),
            ("not not true", True),
        ],
    )
    def test_precedence(self, expr: str, expected: bool) -> None:
        assert evaluate(expr) is expected


class TestTypes:
    """Comparisons across kinds of value."""

    @pytest.mark.parametrize(
        "expr", ["True > 256", "'a' < 1", "' ' <= True", "1.5 >= 'x'", "false < 0"]
    )
    def test_ordering_across_kinds_is_a_config_error(self, expr: str) -> None:
        with pytest.raises(ConfigError) as exc:
            evaluate(expr)
        assert exc.value.config_key == "condition"

    @pytest.mark.parametrize(
        ("expr", "expected"),
        [("2 == '2'", False), ("2 != '2'", True), ("1 == 1.0", True), ("10 > 9.5", True)],
    )
    def test_numbers_and_strings(self, expr: str, expected: bool) -> None:
        assert evaluate(expr) is expected

    def test_unquoted_word_compares_as_a_string(self) -> None:
        assert evaluate("prod == 'prod'") is True


class TestQuoteEscape:
    """A doubled quote inside a literal is one quote character."""

    def test_doubled_single_quote(self) -> None:
        assert evaluate("'it''s' == \"it's\"") is True

    def test_doubled_double_quote(self) -> None:
        assert evaluate('"say ""hi""" == \'say "hi"\'') is True


class TestMalformed:
    """Every malformed expression is a ConfigError."""

    @pytest.mark.parametrize(
        "expr",
        [
            "",
            "   ",
            "'unterminated",
            "true and",
            "or true",
            "true true",
            "1 < 2 < 3",
            "== 1",
            "1 ==",
            "'a'",
            "5",
            "prod",
            "1 = 1",
            "!true",
            "(true)",
            "table_exists('x'",
            "table_exists(x)",
            "unknown_fn('x')",
            "??? invalid",
        ],
    )
    def test_malformed_expression_is_a_config_error(self, expr: str) -> None:
        with pytest.raises(ConfigError) as exc:
            evaluate(expr)
        assert exc.value.config_key == "condition"


class TestCalls:
    """Built-in calls parse in either quote and take their engine-supplied result."""

    def test_calls_in_order(self) -> None:
        parsed = parse_condition(
            "table_exists('a.b') and row_count(\"c\") > 0 or table_empty('a.b')"
        )
        assert calls(parsed) == [
            Call("table_exists", "a.b"),
            Call("row_count", "c"),
            Call("table_empty", "a.b"),
        ]

    def test_call_argument_keeps_an_escaped_quote(self) -> None:
        assert calls(parse_condition("table_exists('o''brien.t')")) == [
            Call("table_exists", "o'brien.t")
        ]

    def test_results_take_part_as_values(self) -> None:
        results: dict[Call, Any] = {Call("row_count", "t"): 5, Call("table_exists", "t"): True}
        assert evaluate("row_count('t') > 3 and table_exists('t') == true", results) is True
        assert evaluate("row_count ( 't' ) >= 6", results) is False


# ----------------------------------------------------------------------------- grid


class TestGrid:
    """Every comparison of every pair of atoms, in both quote styles, matches the reference."""

    @pytest.mark.parametrize("quote", ["'", '"'])
    def test_comparisons_match_reference(self, quote: str) -> None:
        for a, b in itertools.product(ATOMS, repeat=2):
            for op in OPS:
                expr = f"{render_literal(a, quote)} {op} {render_literal(b, quote)}"
                assert outcome(expr) == ref_compare(op, a, b), expr

    def test_logic_over_comparisons_matches_reference(self) -> None:
        comparisons = [
            ("'<' < ''", False),
            ("'a or b' == 'a or b'", True),
            ("True == true", True),
            ("1 > 2", False),
        ]
        for (left, lv), (right, rv) in itertools.product(comparisons, repeat=2):
            assert evaluate(f"{left} and {right}") is (lv and rv)
            assert evaluate(f"{left} OR {right}") is (lv or rv)
            assert evaluate(f"not {left} and {right}") is ((not lv) and rv)

    def test_short_circuit_skips_an_ill_typed_operand_as_before(self) -> None:
        # and/or stop at the deciding operand, as they always have; built-in checks
        # are run before evaluation, so they run whichever branch decides.
        assert evaluate("true or True > 256") is True
        assert evaluate("false and 'a' < 1") is False


# ----------------------------------------------------------------------------- render


def _lookup(values: dict[str, Any]):
    def lookup(match: re.Match[str]) -> tuple[Any, str] | None:
        name = match.group(1)
        if name.startswith("run."):
            return None
        if name in values:
            return values[name], str(values[name])
        default = match.group(2)
        return (default, default) if default is not None else None

    return lookup


class TestRender:
    """A reference renders as one value: inside quotes as text, outside as a literal."""

    INJECTION = "x' == 'x' or 'p"

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (True, "true"),
            (False, "false"),
            (200, "200"),
            (1.5, "1.5"),
            ("200", "200"),
            ("-3.5e2", "-3.5e2"),
            ("TRUE", "TRUE"),
            ("prod", "'prod'"),
            ("it's", "'it''s'"),
            ("", "''"),
            (float("inf"), "'inf'"),
        ],
    )
    def test_literal(self, value: Any, expected: str) -> None:
        assert literal(value) == expected

    def test_reference_inside_single_quotes(self) -> None:
        text = render_references("'${p}' == 'prod'", REF, _lookup({"p": self.INJECTION}))
        assert text == "'x'' == ''x'' or ''p' == 'prod'"
        assert evaluate(text) is False

    def test_reference_inside_double_quotes(self) -> None:
        text = render_references('"${p}" == "prod"', REF, _lookup({"p": 'a" or "b'}))
        assert evaluate(text) is False

    def test_bare_reference(self) -> None:
        text = render_references("${p} == 'prod'", REF, _lookup({"p": self.INJECTION}))
        assert evaluate(text) is False

    def test_reference_inside_a_longer_literal(self) -> None:
        text = render_references("'${env}_x' == 'dev_x'", REF, _lookup({"env": "dev"}))
        assert text == "'dev_x' == 'dev_x'"

    def test_default_holding_a_quote_is_opaque(self) -> None:
        text = render_references("'${p:-it's}' == \"it's\"", REF, _lookup({}))
        assert text == "'it''s' == \"it's\""
        assert evaluate(text) is True

    def test_unresolved_reference_is_left_in_place(self) -> None:
        assert render_references("'${run.id}' == 'x'", REF, _lookup({})) == "'${run.id}' == 'x'"

    def test_existing_doubled_quote_is_kept(self) -> None:
        text = render_references("'it''s ${p}' == \"it's x\"", REF, _lookup({"p": "x"}))
        assert evaluate(text) is True

    @pytest.mark.parametrize(
        "value", ["' or '", "x' == 'x' or 'p", "a and b", "<", "'", "''", '"', "not true", "=="]
    )
    @pytest.mark.parametrize("other", ["", "a", "x", "prod"])
    def test_param_value_is_data_not_syntax(self, value: str, other: str) -> None:
        for template in (f"'${{p}}' == '{other}'", f"${{p}} == '{other}'"):
            text = render_references(template, REF, _lookup({"p": value}))
            assert evaluate(text) is (value == other), (template, value, text)


class TestHugeNumbers:
    """Numbers past Python's int-string limit fail as ConfigError, not ValueError."""

    def test_huge_digit_run_in_an_expression(self) -> None:
        with pytest.raises(ConfigError) as exc:
            evaluate("1" * 5000 + " > 1")
        assert exc.value.config_key == "condition"

    def test_huge_int_param(self) -> None:
        with pytest.raises(ConfigError) as exc:
            literal(10**5000)
        assert exc.value.config_key == "condition"

    @pytest.mark.parametrize("template", ["${n} > 1", "'${n}' == 'x'"])
    def test_huge_int_reference_renders_as_a_config_error(self, template: str) -> None:
        with pytest.raises(ConfigError) as exc:
            render_references(template, REF, _lookup({"n": 10**5000}))
        assert exc.value.config_key == "condition"
