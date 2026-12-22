"""A Python model of the canonical key encoding that hash keys are computed over.

A key's input values are rendered to text first (``render`` below, which the engine's
per-type rendering matches). The rendered tuple is then encoded segment by segment:

- a NULL value is the segment ``~``;
- any other value is ``<length>:<text>``, where ``<length>`` is the text's length in
  characters.

Segments are concatenated with no separator. ``decode`` reads an encoding back into its
tuple, which is what makes the encoding injective: two tuples with the same encoding
would decode to the same tuple. A length segment always starts with a digit, so it can
never be mistaken for the NULL segment, and its length fixes where the next segment
starts, whatever characters the text holds.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime
from decimal import Decimal

NULL_SEGMENT = "~"
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def render(value: object) -> str | None:
    """The text a key value is encoded as, independent of any session setting.

    Timestamps (time-zone aware) are microseconds since the epoch; decimals drop
    trailing fractional zeros, so their declared scale doesn't matter; bytes are
    upper-case hex; booleans are ``true``/``false``; dates are ISO dates.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        delta = value - _EPOCH
        return str((delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        text = format(value, "f")
        if "." in text:
            text = text.rstrip("0").rstrip(".")
        return text
    if isinstance(value, bytes):
        return value.hex().upper()
    return str(value)


def segment(value: str | None) -> str:
    """The encoded segment of one rendered value."""
    if value is None:
        return NULL_SEGMENT
    return f"{len(value)}:{value}"


def encode(values: Sequence[str | None]) -> str:
    """The canonical pre-image of a tuple of rendered values."""
    return "".join(segment(value) for value in values)


def decode(text: str) -> tuple[str | None, ...]:
    """Read an encoding back into the tuple it was built from.

    Raises:
        ValueError: If ``text`` is not an encoding.
    """
    values: list[str | None] = []
    at = 0
    while at < len(text):
        if text[at] == NULL_SEGMENT:
            values.append(None)
            at += 1
            continue
        colon = text.find(":", at)
        digits = text[at:colon] if colon >= 0 else ""
        if not (digits.isascii() and digits.isdigit()) or (len(digits) > 1 and digits[0] == "0"):
            raise ValueError(f"no length at {at}: {text!r}")
        start = colon + 1
        end = start + int(digits)
        if end > len(text):
            raise ValueError(f"segment at {at} runs past the end: {text!r}")
        values.append(text[start:end])
        at = end
    return tuple(values)
