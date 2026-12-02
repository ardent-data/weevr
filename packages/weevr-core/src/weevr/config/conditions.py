"""The condition expression language: parsing, typed evaluation, and reference rendering.

A condition (``ConditionSpec.when``) is a small boolean language::

    expr    := or
    or      := and ( OR and )*
    and     := not ( AND not )*
    not     := NOT not | compare
    compare := atom ( OP atom )?          OP in == != <= >= < >
    atom    := 'string' | "string" | number | true | false | word | call
    call    := table_exists | table_empty | row_count  ( 'string' )

Keywords and bool literals are case-insensitive. A quote inside a string is
written twice (``'it''s'``). There are no parentheses. An unquoted word that is
not a keyword or number compares as a string.

A ``${...}`` reference in a condition is a value, never syntax:
:func:`render_references` writes each one into the text as a single literal,
so a param's value cannot change the expression's structure.

This module is Spark-free; the engine supplies the built-in checks.
"""

from __future__ import annotations

import math
import operator
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from weevr.errors.exceptions import ConfigError

BUILTINS = frozenset({"table_exists", "table_empty", "row_count"})
"""The built-in check names a condition may call."""

_COMPARISONS = ("==", "!=", "<=", ">=", "<", ">")
_ORDERINGS: dict[str, Callable[[Any, Any], bool]] = {
    "<": operator.lt,
    ">": operator.gt,
    "<=": operator.le,
    ">=": operator.ge,
}
_NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_WORD_STOP = frozenset(" \t\r\n'\"=!<>()")

Value = bool | int | float | str


def _error(message: str) -> ConfigError:
    """A ConfigError for the condition key."""
    return ConfigError(message, config_key="condition")


# ----------------------------------------------------------------------------- tokens


@dataclass(frozen=True)
class _Token:
    """One token of a condition: its kind, value and source text."""

    kind: str  # "str", "num", "bool", "word", "op", "and", "or", "not", "(", ")"
    value: Any
    text: str


def _read_quoted(expr: str, start: int) -> tuple[str, int]:
    """Read a quoted string at ``start``; a doubled quote is one quote character.

    Returns:
        The string's content and the index just past its closing quote.
    """
    quote = expr[start]
    out: list[str] = []
    i = start + 1
    while i < len(expr):
        ch = expr[i]
        if ch == quote:
            if expr.startswith(quote, i + 1):
                out.append(quote)
                i += 2
                continue
            return "".join(out), i + 1
        out.append(ch)
        i += 1
    raise _error(f"Unterminated string in condition expression: '{expr}'")


def _word_token(word: str) -> _Token:
    """Classify an unquoted word: keyword, bool, number or bare string."""
    lower = word.lower()
    if lower in ("and", "or", "not"):
        return _Token(lower, None, word)
    if lower in ("true", "false"):
        return _Token("bool", lower == "true", word)
    if _NUMBER.fullmatch(word):
        number: int | float
        try:
            number = float(word) if any(c in word for c in ".eE") else int(word)
        except ValueError as exc:  # more digits than int() converts
            raise _error(f"Number too long in condition expression: '{word[:20]}...'") from exc
        return _Token("num", number, word)
    return _Token("word", word, word)


def _tokenize(expr: str) -> list[_Token]:
    """Split a condition into tokens; quoted strings are read whole."""
    tokens: list[_Token] = []
    i = 0
    while i < len(expr):
        ch = expr[i]
        if ch.isspace():
            i += 1
        elif ch in "'\"":
            content, end = _read_quoted(expr, i)
            tokens.append(_Token("str", content, expr[i:end]))
            i = end
        elif ch in "()":
            tokens.append(_Token(ch, None, ch))
            i += 1
        elif ch in "=!<>":
            op = next((op for op in _COMPARISONS if expr.startswith(op, i)), None)
            if op is None:
                raise _error(f"Unknown operator in condition expression: '{expr}'")
            tokens.append(_Token("op", op, op))
            i += len(op)
        else:
            end = i
            while end < len(expr) and expr[end] not in _WORD_STOP:
                end += 1
            tokens.append(_word_token(expr[i:end]))
            i = end
    return tokens


# ----------------------------------------------------------------------------- parse


@dataclass(frozen=True)
class Call:
    """A built-in check call: its name and its string argument."""

    name: str
    arg: str


@dataclass(frozen=True)
class _Literal:
    """A literal value in a parsed condition."""

    value: Value


@dataclass(frozen=True)
class _Compare:
    """A comparison of two atoms."""

    op: str
    left: _Literal | Call
    right: _Literal | Call


@dataclass(frozen=True)
class _Not:
    """A negation."""

    operand: Any


@dataclass(frozen=True)
class _Logic:
    """An ``and`` or ``or`` of two or more operands."""

    kind: str  # "and" | "or"
    operands: tuple[Any, ...]


class _Parser:
    """Recursive-descent parser over a condition's tokens."""

    def __init__(self, expr: str) -> None:
        """Tokenize ``expr`` for parsing."""
        self.expr = expr
        self.tokens = _tokenize(expr)
        self.pos = 0

    def fail(self) -> ConfigError:
        """The error for an expression that doesn't parse."""
        return _error(f"Cannot evaluate condition expression: '{self.expr}'")

    def peek(self) -> _Token | None:
        """The next token, or ``None`` at the end."""
        return self.tokens[self.pos] if self.pos < len(self.tokens) else None

    def take(self) -> _Token:
        """Consume and return the next token; fail at the end."""
        token = self.peek()
        if token is None:
            raise self.fail()
        self.pos += 1
        return token

    def parse(self) -> Any:
        """Parse the whole expression; fail on leftover tokens."""
        if not self.tokens:
            raise self.fail()
        node = self.logic("or", lambda: self.logic("and", self.negation))
        if self.peek() is not None:
            raise self.fail()
        return node

    def logic(self, kind: str, operand: Callable[[], Any]) -> Any:
        """Parse operands joined by one keyword (``and`` or ``or``)."""
        operands = [operand()]
        while (token := self.peek()) is not None and token.kind == kind:
            self.take()
            operands.append(operand())
        return operands[0] if len(operands) == 1 else _Logic(kind, tuple(operands))

    def negation(self) -> Any:
        """Parse ``not`` prefixes, then a comparison."""
        token = self.peek()
        if token is not None and token.kind == "not":
            self.take()
            return _Not(self.negation())
        return self.compare()

    def compare(self) -> Any:
        """Parse an atom and an optional comparison."""
        left = self.atom()
        token = self.peek()
        if token is not None and token.kind == "op":
            self.take()
            return _Compare(token.value, left, self.atom())
        return left

    def atom(self) -> _Literal | Call:
        """Parse a literal, a bare word or a built-in call."""
        token = self.take()
        if token.kind in ("str", "num", "bool"):
            return _Literal(token.value)
        if token.kind == "word":
            following = self.peek()
            if following is not None and following.kind == "(":
                return self.call(token)
            return _Literal(token.value)
        raise self.fail()

    def call(self, name: _Token) -> Call:
        """Parse a built-in call's parenthesised string argument."""
        if name.value not in BUILTINS:
            raise _error(f"Unknown function '{name.value}' in condition expression: '{self.expr}'")
        self.take()  # "("
        arg = self.take()
        close = self.take()
        if arg.kind != "str" or close.kind != ")":
            raise self.fail()
        return Call(name.value, arg.value)


def parse_condition(expr: str) -> Any:
    """Parse a condition expression.

    Args:
        expr: The expression, references already rendered.

    Returns:
        An opaque parsed expression for :func:`evaluate_parsed` and :func:`calls`.

    Raises:
        ConfigError: The expression is malformed.
    """
    return _Parser(expr).parse()


def calls(node: Any) -> list[Call]:
    """The built-in calls in a parsed expression, in order of appearance."""
    if isinstance(node, Call):
        return [node]
    if isinstance(node, _Compare):
        return calls(node.left) + calls(node.right)
    if isinstance(node, _Not):
        return calls(node.operand)
    if isinstance(node, _Logic):
        return [c for operand in node.operands for c in calls(operand)]
    return []


# ----------------------------------------------------------------------------- evaluate


def _kind(value: Value) -> str:
    """The kind of a value for comparison: bool, number or string."""
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, (int, float)):
        return "number"
    return "string"


def _equal(left: Value, right: Value) -> bool:
    """Equality across kinds: same kind by value, bool against its spelled word."""
    lk, rk = _kind(left), _kind(right)
    if lk == rk:
        return left == right
    if {lk, rk} == {"bool", "string"}:
        flag, text = (left, right) if lk == "bool" else (right, left)
        return str(text).lower() == ("true" if flag else "false")
    return False


def _compare(op: str, left: Value, right: Value, expr: str) -> bool:
    """Apply a comparison operator; ordering needs two values of one kind."""
    if op == "==":
        return _equal(left, right)
    if op == "!=":
        return not _equal(left, right)
    if _kind(left) != _kind(right):
        raise _error(
            f"Cannot order {_kind(left)} against {_kind(right)} in condition expression: '{expr}'"
        )
    return _ORDERINGS[op](left, right)


def evaluate_parsed(node: Any, expr: str, results: dict[Call, Value] | None = None) -> bool:
    """Evaluate a parsed expression.

    ``and`` and ``or`` stop at the first operand that decides the result.

    Args:
        node: The parsed expression (:func:`parse_condition`).
        expr: The expression text, for error messages.
        results: Each built-in call's result, as the engine computed it.

    Returns:
        The expression's value.

    Raises:
        ConfigError: An operand is not a bool, or an ordering compares two kinds of value.
    """
    results = results or {}

    def value(atom: _Literal | Call) -> Value:
        """An atom's value: a literal's, or a built-in call's result."""
        if isinstance(atom, Call):
            if atom not in results:
                raise _error(f"Built-in check '{atom.name}' has no result: '{expr}'")
            return results[atom]
        return atom.value

    def truth(n: Any) -> bool:
        """The truth of a node; ``and``/``or`` stop at the deciding operand."""
        if isinstance(n, _Logic):
            if n.kind == "or":
                return any(truth(o) for o in n.operands)
            return all(truth(o) for o in n.operands)
        if isinstance(n, _Not):
            return not truth(n.operand)
        if isinstance(n, _Compare):
            return _compare(n.op, value(n.left), value(n.right), expr)
        result = value(n)
        if isinstance(result, bool):
            return result
        raise _error(f"Cannot evaluate condition expression: '{expr}'")

    return truth(node)


# ----------------------------------------------------------------------------- render


def literal(value: Any) -> str:
    """The condition literal a reference standing outside quotes renders for ``value``.

    A bool renders ``true`` or ``false``; a number, or a string that reads as one,
    as the number; a string reading ``true`` or ``false`` (any case) as that bool;
    anything else as a single-quoted string.

    Args:
        value: The reference's value.

    Returns:
        One literal token of the condition language.

    Raises:
        ConfigError: An int has more digits than Python renders.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int) or (isinstance(value, float) and math.isfinite(value)):
        try:
            return repr(value)
        except ValueError as exc:  # more digits than an int renders
            raise _error("A number in a condition has too many digits to render") from exc
    text = str(value)
    if _NUMBER.fullmatch(text) or text.lower() in ("true", "false"):
        return text
    return "'" + text.replace("'", "''") + "'"


Lookup = Callable[["re.Match[str]"], "tuple[Any, str] | None"]
"""Resolves one reference: ``(value, text)``, or ``None`` to leave it in place."""


def render_references(expr: str, pattern: re.Pattern[str], lookup: Lookup) -> str:
    """Write each ``${...}`` reference in a condition as one value.

    A reference inside a quoted string adds its text to that string, its
    quote characters doubled; a reference outside quotes becomes one
    :func:`literal`. References are found first and read as opaque spans, so
    their own text (a default holding a quote) never affects the quoting.

    Args:
        expr: The condition text.
        pattern: The pattern that finds a reference.
        lookup: Resolves a reference match to its value and the text it
            renders inside a string; ``None`` leaves the reference as written.

    Returns:
        The condition with its references rendered.
    """
    out: list[str] = []
    quote: str | None = None
    i = 0
    while i < len(expr):
        match = pattern.match(expr, i) if expr.startswith("${", i) else None
        if match is not None:
            try:
                resolved = lookup(match)
            except ValueError as exc:  # a value with more digits than renders as text
                raise _error(f"Cannot render '{match.group(0)}' in a condition: {exc}") from exc
            if resolved is None:
                out.append(match.group(0))
            elif quote is not None:
                out.append(resolved[1].replace(quote, quote * 2))
            else:
                out.append(literal(resolved[0]))
            i = match.end()
            continue
        ch = expr[i]
        if quote is None and ch in "'\"":
            quote = ch
        elif quote is not None and ch == quote:
            if expr.startswith(quote, i + 1):
                out.append(quote * 2)
                i += 2
                continue
            quote = None
        out.append(ch)
        i += 1
    return "".join(out)
