"""The canonical key encoding is injective: distinct key tuples never share a pre-image.

The property runs on the Python model of the encoding; a Spark test
(``tests/weevr/operations/test_hashing.py``) checks the engine's expression builds the
same text as the model, value for value.
"""

from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from assurance.core import key_encoding_model as model

# Collision-friendly values: a tiny alphabet holding the separator, the length marker,
# the NULL segment and digits, plus the v1 NULL sentinel text. A wide alphabet rarely
# produces two tuples whose joined text agrees; this one does it constantly.
_TEXT = st.one_of(
    st.text(alphabet="a|:~1", max_size=4),
    st.just("__NULL__"),
    st.text(max_size=3),
)
_VALUE = st.one_of(st.none(), _TEXT)
_TUPLE = st.lists(_VALUE, min_size=1, max_size=4).map(tuple)


@pytest.mark.guarantee(
    "keys.encoding-injective", control="join the rendered values with '|', no length prefix"
)
@given(_TUPLE, _TUPLE)
def test_distinct_tuples_have_distinct_encodings(
    first: tuple[str | None, ...], second: tuple[str | None, ...]
) -> None:
    if first != second:
        assert model.encode(first) != model.encode(second)


@given(_TUPLE)
def test_an_encoding_decodes_to_its_tuple(values: tuple[str | None, ...]) -> None:
    assert model.decode(model.encode(values)) == values


@given(st.lists(_TEXT, min_size=1, max_size=4).map(tuple), st.data())
def test_nulls_never_encode_like_any_text(values: tuple[str, ...], data: st.DataObject) -> None:
    """Replacing any value with NULL changes the encoding."""
    at = data.draw(st.integers(0, len(values) - 1))
    nulled = values[:at] + (None,) + values[at + 1 :]
    assert model.encode(nulled) != model.encode(values)


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (("a|b", "c"), ("a", "b|c")),  # the v1 separator collision
        ((None,), ("__NULL__",)),  # the v1 NULL sentinel collision
        (("1:a",), ("a",)),  # text that looks like a segment
        (("~",), (None,)),  # text equal to the NULL segment
        (("", ""), ("",)),  # empty values still count
        (("ab",), ("a", "b")),  # arity is part of the key
    ],
)
def test_known_collisions_are_distinct(
    first: tuple[str | None, ...], second: tuple[str | None, ...]
) -> None:
    assert model.encode(first) != model.encode(second)


def test_segments_by_example() -> None:
    assert model.encode(("a|b", None, "")) == "3:a|b~0:"


@pytest.mark.parametrize("text", ["03:abc", "1:", ":", "5:ab", "x", "1a", "١:a"])
def test_text_no_encoding_produces_is_rejected(text: str) -> None:
    with pytest.raises(ValueError, match="no length|past the end"):
        model.decode(text)
