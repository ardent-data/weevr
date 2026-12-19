"""Conditions against a model of the documented grammar, over generated expressions."""

from __future__ import annotations

import functools
from collections.abc import Callable
from dataclasses import replace

import pytest
from hypothesis import given
from hypothesis import strategies as st

from assurance.core import condition_model as model
from assurance.core.condition_model import Compare, Lit, Logic, Node, Not
from assurance.vacuity import hit, requires_cases
from weevr.engine.conditions import evaluate_condition
from weevr.errors.exceptions import ConfigError
from weevr.model.weave import ConditionSpec

Outcome = tuple[str, bool | None]


def outcome(run: Callable[[], bool]) -> Outcome:
    """``("ok", value)``, or ``("error", None)`` for the documented ``ConfigError``."""
    try:
        return "ok", run()
    except (ConfigError, model.ModelError):
        return "error", None


def engine(text: str, params: dict[str, model.Value] | None = None) -> Outcome:
    return outcome(lambda: evaluate_condition(ConditionSpec(when=text), params=params or {}))


def readings(node: Node, params: dict[str, model.Value] | None = None) -> set[Outcome]:
    """The documented outcomes: evaluating every operand, or stopping at the deciding one."""
    return {
        outcome(functools.partial(model.evaluate, node, params, short_circuit=lazy))
        for lazy in (False, True)
    }


# --- the model, on worked examples ---------------------------------------------------------


@pytest.mark.parametrize(
    ("node", "expected"),
    [
        (Compare("==", Lit("a or b"), Lit("a or b")), True),
        (Compare("==", Lit(True), Lit("TRUE")), True),
        (Compare("==", Lit(1), Lit("1")), False),
        (Compare("<", Lit(2), Lit(10)), True),
        (Logic("or", (Lit(True), Logic("and", (Lit(False), Lit(False))))), True),
        (Not(Not(Lit(False))), False),
    ],
)
def test_the_model_on_documented_examples(node: Node, expected: bool) -> None:
    assert model.evaluate(node) is expected


def test_the_model_says_ordering_two_kinds_is_an_error() -> None:
    with pytest.raises(model.ModelError):
        model.evaluate(Compare(">", Lit(True), Lit(5)))


@pytest.mark.parametrize("text", ["", "'a' ==", "true and", "not"])
def test_the_model_rejects_a_truncated_condition(text: str) -> None:
    with pytest.raises(model.ModelError):
        model.parse(text)


def test_the_model_renders_doubled_quotes_and_references() -> None:
    assert model.render(Compare("==", Lit("it's"), Lit('a "b"', quote='"'))) == (
        '\'it\'\'s\' == "a ""b"""'
    )
    quoted = Lit("", param="env", around=("", "_sales"))
    assert model.render(quoted) == "'${param.env}_sales'"
    assert model.value_of(quoted, {"env": "prod"}) == "prod_sales"


@pytest.mark.parametrize(
    ("text", "params", "expected"),
    [
        ("${param.threshold} > 100", {"threshold": "150"}, True),
        ("${param.threshold} > 100", {"threshold": 150}, True),
        ("${param.run_curated} == 'true'", {"run_curated": "true"}, True),
        ("${param.run_curated} == 'true'", {"run_curated": True}, True),
        ("'${param.env}_sales' == 'prod_sales'", {"env": "prod"}, True),
        ("${param.p} == 'prod'", {"p": "x' == 'x' or 'p"}, False),
    ],
)
def test_the_documented_reference_examples(text: str, params: dict, expected: bool) -> None:
    assert engine(text, params) == ("ok", expected)


# --- generated conditions ------------------------------------------------------------------

# Strings full of the language's own syntax: quotes, operators, keywords and spaces.
TEXT = st.one_of(
    st.text(alphabet=" 'a\"bo=<>!ndrTU1-.", max_size=8),
    st.sampled_from(["and", "OR", "not", "true", "False", "' or 'x' == 'x", "1", "a or b"]),
)
NUMBERS = st.one_of(st.integers(-1000, 1000), st.sampled_from([1.5, -3.25, 0.5, 2.0]))
ORDERED = {
    ("number", "number"),
    ("string", "string"),
    ("number", "string"),
    ("string", "number"),
    ("number", "boolean"),
    ("boolean", "number"),
}


@st.composite
def literals(draw: st.DrawFn) -> Lit:
    value = draw(st.one_of(st.booleans(), NUMBERS, TEXT))
    return Lit(value, quote=draw(st.sampled_from(["'", '"'])))


@st.composite
def comparisons(draw: st.DrawFn) -> Compare:
    left, right = draw(literals()), draw(literals())
    if draw(st.integers(0, 3)) == 0:
        # A boolean against a word that spells a boolean, in any case.
        word = draw(st.sampled_from(["true", "TRUE", "False", "false", "tRuE"]))
        left, right = Lit(draw(st.booleans())), Lit(word, quote=draw(st.sampled_from("'\"")))
    pair = (model.kind(left.value), model.kind(right.value))
    ops = ["==", "!="] + (["<", ">", "<=", ">="] if pair in ORDERED else [])
    return Compare(draw(st.sampled_from(ops)), left, right)


@st.composite
def terms(draw: st.DrawFn) -> Node:
    """A comparison or a boolean, behind any number of ``not``s on a boolean."""
    if draw(st.booleans()):
        return draw(comparisons())
    node: Node = Lit(draw(st.booleans()))
    for _ in range(draw(st.integers(0, 2))):
        node = Not(node)
    return node


@st.composite
def conditions(draw: st.DrawFn) -> Node:
    """``or`` over ``and`` over terms: the only shapes the grammar writes without parentheses."""
    ands = []
    for _ in range(draw(st.integers(1, 3))):
        parts = tuple(draw(terms()) for _ in range(draw(st.integers(1, 3))))
        ands.append(parts[0] if len(parts) == 1 else Logic("and", parts))
    return ands[0] if len(ands) == 1 else Logic("or", tuple(ands))


SPELLINGS = st.sampled_from([str.lower, str.upper, str.title])


def _lits(node: Node) -> list[Lit]:
    if isinstance(node, Lit):
        return [node]
    if isinstance(node, Compare):
        return [node.left, node.right]
    if isinstance(node, Not):
        return _lits(node.operand)
    return [lit for operand in node.operands for lit in _lits(operand)]


def _note(node: Node, text: str) -> None:
    strings = [lit.value for lit in _lits(node) if isinstance(lit.value, str)]
    if any(token in s for s in strings for token in ("=", "<", ">", "or", "and")):
        hit("syntax_in_string")
    if any("'" in s or '"' in s for s in strings):
        hit("quote_in_string")
    if text != text.lower():
        hit("keyword_case")
    if (
        isinstance(node, Logic)
        and node.op == "or"
        and any(isinstance(operand, Logic) for operand in node.operands)
    ):
        hit("and_under_or")


def _compares(node: Node) -> list[Compare]:
    if isinstance(node, Compare):
        return [node]
    if isinstance(node, Logic):
        return [c for operand in node.operands for c in _compares(operand)]
    return []


@requires_cases(
    syntax_in_string=9,
    quote_in_string=6,
    keyword_case=10,
    and_under_or=7,
    error=2,
    cross_kind=9,
    boolean_against_its_word=3,
)
@given(conditions(), SPELLINGS)
def test_a_condition_evaluates_as_the_grammar_says(node: Node, spelling: Callable) -> None:
    text = model.render(node, spelling)
    _note(node, text)
    expected = readings(node)
    if ("error", None) in expected:
        hit("error")
    if any(model.kind(c.left.value) != model.kind(c.right.value) for c in _compares(node)):
        hit("cross_kind")
    if any(
        {model.kind(c.left.value), model.kind(c.right.value)} == {"boolean", "string"}
        and c.op in ("==", "!=")
        and str(c.left.value if isinstance(c.right.value, bool) else c.right.value).lower()
        in ("true", "false")
        for c in _compares(node)
    ):
        hit("boolean_against_its_word")
    assert engine(text) in expected, text


def _plain(node: Node) -> Node:
    """``node`` with the quote character kept only where it means something: on strings."""
    if isinstance(node, Lit):
        return node if isinstance(node.value, str) else replace(node, quote="'")
    if isinstance(node, Compare):
        return replace(node, left=_plain(node.left), right=_plain(node.right))
    if isinstance(node, Not):
        return Not(_plain(node.operand))
    return replace(node, operands=tuple(_plain(o) for o in node.operands))


@given(conditions(), SPELLINGS)
def test_the_models_text_reads_back_as_the_same_tree(node: Node, spelling: Callable) -> None:
    assert model.parse(model.render(node, spelling)) == _plain(node)


# --- params are values ---------------------------------------------------------------------


@st.composite
def with_a_reference(draw: st.DrawFn) -> tuple[Node, Node, dict[str, model.Value]]:
    """A condition, the same condition with one literal written as a reference, and its param.

    A string literal becomes a reference inside quotes, splitting the string around the
    param's text; any literal can instead become an unquoted reference holding its value.
    """
    node = draw(conditions().filter(lambda n: bool(_compares(n))))
    candidates = [lit for c in _compares(node) for lit in (c.left, c.right)]
    hostile = [lit for lit in candidates if isinstance(lit.value, str) and "'" in lit.value]
    target = draw(st.sampled_from(hostile if hostile and draw(st.booleans()) else candidates))
    # Outside quotes, text that spells a number or boolean is that value, so a string literal
    # becomes an unquoted reference only when it is plainly text.
    if isinstance(target.value, str) and (
        not model.plainly_text(target.value) or draw(st.booleans())
    ):
        text = target.value
        # Often the whole string, so a hostile value reaches the param intact.
        whole = draw(st.booleans())
        start = 0 if whole else draw(st.integers(0, len(text)))
        end = len(text) if whole else draw(st.integers(start, len(text)))
        reference = replace(target, param="p", around=(text[:start], text[end:]))
        value: model.Value = text[start:end]
    else:
        reference = replace(target, param="p")
        value = target.value
    return node, _swap(node, target, reference), {"p": value}


def _swap(node: Node, old: Lit, new: Lit) -> Node:
    if isinstance(node, Compare):
        if node.left is old:
            return replace(node, left=new)
        if node.right is old:
            return replace(node, right=new)
        return node
    if isinstance(node, Logic):
        return replace(node, operands=tuple(_swap(o, old, new) for o in node.operands))
    return node


@pytest.mark.guarantee(
    "condition.params-are-values", control="write the param's text into the expression unquoted"
)
@requires_cases(quoted_reference=9, unquoted_reference=7, hostile_value=2, hostile_unquoted=1)
@given(with_a_reference(), SPELLINGS)
def test_a_reference_is_one_value_whatever_the_param_holds(
    case: tuple[Node, Node, dict[str, model.Value]], spelling: Callable
) -> None:
    plain, referenced, params = case
    reference = next(lit for lit in _lits(referenced) if lit.param)
    hit("quoted_reference" if reference.around is not None else "unquoted_reference")
    value = params["p"]
    if isinstance(value, str) and any(t in value for t in ("'", '"', "or", "=", "and")):
        hit("hostile_value")
        if reference.around is None:
            hit("hostile_unquoted")
    expected = readings(plain)
    assert readings(referenced, params) == expected
    assert engine(model.render(referenced, spelling), params) in expected
