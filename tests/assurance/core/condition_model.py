"""What the docs say a condition means, written without the condition code.

``docs/reference/yaml-schema/weave.md`` § Condition expressions:

- Parts: strings ``'text'`` or ``"text"`` ("Write a quote inside a string twice"), numbers
  (``100``, ``-3``, ``1.5``), booleans ``true``/``false`` "(any case)", comparisons
  ``== != < > <= >=``, logic ``not and or`` "(any case). ``not`` binds tightest, then ``and``,
  then ``or``. There are no parentheses."
- "Text inside quotes is always text, even when it looks like an operator."
- "Values compare by kind. Numbers compare with numbers and strings with strings. A boolean
  equals a string that spells it in any case [...]. Values of two other kinds are never equal,
  and ordering them (``true > 5``) is an error."
- "A ``${param.x}`` reference is always one value and never part of the expression's syntax":
  inside quotes its text becomes part of that string; outside quotes "a boolean stays a
  boolean, a number stays a number, and other text becomes a string. So
  ``${param.run_curated} == 'true'`` and ``${param.threshold} > 100`` both work." The second
  example works for a threshold passed as text only if text spelling a number is that number,
  so that is the reading here (and text spelling ``true``/``false`` is that boolean). Text that
  only some readings call a number (``1.``, ``.5``, ``+3``, ``1e5``) isn't generated.

What the docs leave open is not generated: ordering two booleans or a boolean and a string, a
value that isn't boolean as a whole condition or as an operand of ``not``/``and``/``or``, and
``not`` in front of a comparison (whether ``not`` binds tighter than a comparison isn't said).
Whether ``and``/``or`` stop at the first deciding operand isn't said either, so
:func:`evaluate` takes ``short_circuit`` and a check accepts either reading.
"""

from __future__ import annotations

import operator
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

Value = bool | int | float | str


class ModelError(Exception):
    """The docs say this condition is an error."""


@dataclass(frozen=True)
class Lit:
    """A literal value, or a ``${param.x}`` reference (``param``) standing for one."""

    value: Value
    quote: str = "'"
    param: str | None = None
    # For a reference inside a string: the text around it.
    around: tuple[str, str] | None = None


@dataclass(frozen=True)
class Compare:
    """``left op right``."""

    op: str
    left: Lit
    right: Lit


@dataclass(frozen=True)
class Not:
    """``not operand``."""

    operand: Node


@dataclass(frozen=True)
class Logic:
    """``a and b and …`` or ``a or b or …``."""

    op: str
    operands: tuple[Node, ...]


Node = Lit | Compare | Not | Logic

# The documented number forms: 100, -3, 1.5.
NUMBER = re.compile(r"-?[0-9]+(\.[0-9]+)?")
NUMBER_LIKE = re.compile(r"[+-]?[0-9.]*[0-9][0-9.eE+-]*|[+-]?\.[0-9].*")

ORDER: dict[str, Callable[[Any, Any], bool]] = {
    "<": operator.lt,
    ">": operator.gt,
    "<=": operator.le,
    ">=": operator.ge,
}


def kind(value: Value) -> str:
    """``boolean``, ``number`` or ``string``."""
    if isinstance(value, bool):
        return "boolean"
    return "number" if isinstance(value, int | float) else "string"


def equal(left: Value, right: Value) -> bool:
    """Equality by kind; a boolean equals a string that spells it in any case."""
    kinds = {kind(left), kind(right)}
    if len(kinds) == 1:
        return left == right
    if kinds == {"boolean", "string"}:
        flag, text = (left, right) if isinstance(left, bool) else (right, left)
        return str(text).lower() == ("true" if flag else "false")
    return False


def evaluate(
    node: Node, params: dict[str, Value] | None = None, *, short_circuit: bool = False
) -> bool:
    """The condition's value, or :class:`ModelError` where the docs say it fails."""
    if isinstance(node, Lit):
        value = value_of(node, params or {})
        if not isinstance(value, bool):
            raise AssertionError("the generator gives logic only boolean operands")
        return value
    if isinstance(node, Compare):
        left, right = value_of(node.left, params or {}), value_of(node.right, params or {})
        if node.op == "==":
            return equal(left, right)
        if node.op == "!=":
            return not equal(left, right)
        if kind(left) != kind(right):
            raise ModelError(f"ordering {kind(left)} and {kind(right)}")
        return ORDER[node.op](left, right)
    if isinstance(node, Not):
        return not evaluate(node.operand, params, short_circuit=short_circuit)
    deciding = node.op == "or"  # the value that settles an or (True) or an and (False)
    results = []
    for operand in node.operands:
        result = evaluate(operand, params, short_circuit=short_circuit)
        results.append(result)
        if short_circuit and result is deciding:
            return deciding
    return all(results) if node.op == "and" else any(results)


def value_of(lit: Lit, params: dict[str, Value]) -> Value:
    """A literal's value; a reference takes its param's value as one value."""
    if lit.param is None:
        return lit.value
    value = params[lit.param]
    if lit.around is not None:
        before, after = lit.around
        return f"{before}{_text(value)}{after}"
    return unquoted(value)


def unquoted(value: Value) -> Value:
    """A param's value outside quotes: text spelling a number or boolean is that value."""
    if not isinstance(value, str):
        return value
    if NUMBER.fullmatch(value):
        return float(value) if "." in value else int(value)
    if value.lower() in ("true", "false"):
        return value.lower() == "true"
    return value


def plainly_text(value: Value) -> bool:
    """Text every reading calls a string: nothing number-like, not true or false."""
    return (
        isinstance(value, str)
        and not NUMBER_LIKE.fullmatch(value)
        and value.lower() not in ("true", "false")
    )


def _text(value: Value) -> str:
    """A param's text when written into a string."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def render(node: Node, spelling: Callable[[str], str] = str) -> str:
    """The condition's text. ``spelling`` chooses the case of each keyword."""
    if isinstance(node, Lit):
        return _render_lit(node, spelling)
    if isinstance(node, Compare):
        left, right = _render_lit(node.left, spelling), _render_lit(node.right, spelling)
        return f"{left} {node.op} {right}"
    if isinstance(node, Not):
        return f"{spelling('not')} {render(node.operand, spelling)}"
    joiner = f" {spelling(node.op)} "
    return joiner.join(render(operand, spelling) for operand in node.operands)


def _render_lit(lit: Lit, spelling: Callable[[str], str]) -> str:
    if lit.param is not None:
        reference = "${param." + lit.param + "}"
        if lit.around is None:
            return reference
        before, after = lit.around
        q = lit.quote
        return q + (before + reference + after).replace(q, q + q) + q
    if isinstance(lit.value, bool):
        return spelling("true" if lit.value else "false")
    if isinstance(lit.value, int | float):
        return repr(lit.value)
    q = lit.quote
    return q + lit.value.replace(q, q + q) + q


_OPS = ("==", "!=", "<=", ">=", "<", ">")


def _tokens(text: str) -> list[tuple[str, Any]]:
    """Strings, numbers, words and comparison operators, per the documented parts."""
    out: list[tuple[str, Any]] = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch.isspace():
            i += 1
        elif ch in "'\"":
            chars, i = [], i + 1
            while True:
                if i >= len(text):
                    raise ModelError("unterminated string")
                if text[i] == ch:
                    if text.startswith(ch, i + 1):  # a doubled quote is one quote
                        chars.append(ch)
                        i += 2
                        continue
                    i += 1
                    break
                chars.append(text[i])
                i += 1
            out.append(("string", ("".join(chars), ch)))
        elif op := next((op for op in _OPS if text.startswith(op, i)), None):
            out.append(("op", op))
            i += len(op)
        elif number := NUMBER.match(text, i):
            word = number.group()
            out.append(("number", float(word) if "." in word else int(word)))
            i = number.end()
        else:
            end = i
            while end < len(text) and not text[end].isspace():
                end += 1
            out.append(("word", text[i:end].lower()))
            i = end
    return out


def parse(text: str) -> Node:
    """A condition's tree: ``or`` over ``and`` over ``not`` over a comparison or a value."""
    tokens = _tokens(text)
    pos = 0

    def peek_word() -> str | None:
        return tokens[pos][1] if pos < len(tokens) and tokens[pos][0] == "word" else None

    def atom() -> Lit:
        nonlocal pos
        if pos >= len(tokens):
            raise ModelError("unexpected end of condition")
        kind_, value = tokens[pos]
        pos += 1
        if kind_ == "string":
            content, quote = value
            return Lit(content, quote=quote)
        if kind_ == "number":
            return Lit(value)
        if kind_ == "word" and value in ("true", "false"):
            return Lit(value == "true")
        raise ModelError(f"unexpected {value!r}")

    def comparison() -> Node:
        nonlocal pos
        left = atom()
        if pos < len(tokens) and tokens[pos][0] == "op":
            op = str(tokens[pos][1])
            pos += 1
            return Compare(op, left, atom())
        return left

    def negation() -> Node:
        nonlocal pos
        if peek_word() == "not":
            pos += 1
            return Not(negation())
        return comparison()

    def chain(op: str, part: Callable[[], Node]) -> Node:
        nonlocal pos
        parts = [part()]
        while peek_word() == op:
            pos += 1
            parts.append(part())
        return parts[0] if len(parts) == 1 else Logic(op, tuple(parts))

    tree = chain("or", lambda: chain("and", negation))
    if pos != len(tokens):
        raise ModelError("text after the condition")
    return tree
