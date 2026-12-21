"""A Python model of the canonical key encoding that hash keys are computed over.

A key's input values are rendered to text first (``render`` below; the engine renders
each Spark type the same way). The rendered tuple is then encoded segment by segment:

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

NULL_SEGMENT = "~"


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
        colon = text.index(":", at)
        digits = text[at:colon]
        if not digits.isdigit():
            raise ValueError(f"no length at {at}: {text!r}")
        start = colon + 1
        end = start + int(digits)
        if end > len(text):
            raise ValueError(f"segment at {at} runs past the end: {text!r}")
        values.append(text[start:end])
        at = end
    return tuple(values)
