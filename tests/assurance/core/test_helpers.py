"""Duration, pointer and table-name helpers over generated inputs, against their docstrings."""

from __future__ import annotations

from datetime import timedelta

import pytest
from hypothesis import given
from hypothesis import strategies as st

from assurance.vacuity import hit, requires_cases
from weevr.diagnostics.positions import json_pointer, parse_pointer
from weevr.duration import parse_duration
from weevr.operations.gates import _quote_table_ref, _split_table_ref

# --- durations: "<number>d", "<number>h", "<number>m", combined in that order ---------------

DURATION_TEXT = st.one_of(
    st.text(alphabet="0123456789dhm \t-+.²٣", max_size=12),
    st.from_regex(r"\A(\d{1,12}d)?(\d{1,12}h)?(\d{1,12}m)?\Z"),
)


@requires_cases(valid=11, invalid=3, too_large=1)
@given(DURATION_TEXT)
def test_a_duration_string_parses_or_raises_value_error(text: str) -> None:
    try:
        parsed = parse_duration(text)
    except ValueError as error:
        hit("too_large" if "too large" in str(error) else "invalid")
        return
    hit("valid")
    assert parsed >= timedelta(0)


@given(st.integers(0, 10_000), st.integers(0, 10_000), st.integers(0, 10_000), st.data())
def test_a_duration_reads_back_its_parts(
    days: int, hours: int, minutes: int, data: st.DataObject
) -> None:
    used = data.draw(st.sets(st.sampled_from("dhm"), min_size=1))
    parts = {"d": days, "h": hours, "m": minutes}
    text = "".join(f"{parts[unit]}{unit}" for unit in "dhm" if unit in used)
    expected = timedelta(
        days=parts["d"] if "d" in used else 0,
        hours=parts["h"] if "h" in used else 0,
        minutes=parts["m"] if "m" in used else 0,
    )
    assert parse_duration(text) == expected


# --- JSON pointers: keys and list indexes, "~" and "/" escaped -----------------------------

# A key made only of ASCII digits reads back as a list index: the domain's stated limit.
KEYS = st.one_of(
    st.text(alphabet="ab/~01²٣ ", max_size=5),
    # Escapes written literally: unescaping in the wrong order turns "~1" into "/".
    st.sampled_from(["~1", "a~1b", "~0", "~01", "/~"]),
).filter(lambda key: not (key.isascii() and key.isdigit()))


@requires_cases(escaped=9, literal_escape=9, unicode_digit=4, index=10)
@given(st.lists(st.one_of(KEYS, st.integers(0, 50)), max_size=4))
def test_a_pointer_reads_back_its_segments(segments: list[str | int]) -> None:
    for segment in segments:
        if isinstance(segment, int):
            hit("index")
        elif "~1" in segment:
            hit("literal_escape")
        elif "~" in segment or "/" in segment:
            hit("escaped")
        elif any(ch in segment for ch in "²٣"):
            hit("unicode_digit")
    assert parse_pointer(json_pointer(segments)) == tuple(segments)


def _segments(pointer: str) -> tuple[str | int, ...]:
    """A pointer's segments as the pointer standard reads them: split on "/", "~1" then "~0"
    unescaped, and (the docstring's rule) an ASCII-digit segment as an index."""
    if pointer == "":
        return ()
    out: list[str | int] = []
    for part in pointer[1:].split("/"):
        text = part.replace("~1", "/").replace("~0", "~")
        out.append(int(text) if text and all("0" <= ch <= "9" for ch in text) else text)
    return tuple(out)


@given(st.one_of(st.just(""), st.text(alphabet="ab/~01²٣ ", max_size=12).map("/".__add__)))
def test_any_pointer_text_splits_into_its_segments(pointer: str) -> None:
    assert parse_pointer(pointer) == _segments(pointer)


# --- table names: dot-separated parts, each backtick-quoted -------------------------------

PARTS = st.lists(st.text(alphabet="ab.` ", min_size=1, max_size=4), min_size=1, max_size=3)


@requires_cases(dotted_part=8, backtick_in_part=8)
@given(PARTS)
def test_a_quoted_table_name_splits_back_into_its_parts(parts: list[str]) -> None:
    if any("." in part for part in parts):
        hit("dotted_part")
    if any("`" in part for part in parts):
        hit("backtick_in_part")
    quoted = ".".join("`" + part.replace("`", "``") + "`" for part in parts)
    assert _split_table_ref(quoted) == parts


# Any non-empty name; the empty name is outside the domain (it names no table).
NAMES = st.text(alphabet="ab.` ", min_size=1, max_size=8)


@requires_cases(splittable=5, unsplittable=11)
@given(NAMES)
def test_quoting_a_table_name_keeps_its_parts_or_quotes_it_whole(name: str) -> None:
    parts = _split_table_ref(name)
    quoted = _quote_table_ref(name)
    if parts is None:
        hit("unsplittable")
        assert quoted == "`" + name.replace("`", "``") + "`"
    else:
        hit("splittable")
        assert _split_table_ref(quoted) == parts


@pytest.mark.parametrize("name", ["", "a..b", "`a", "`a`b"])
def test_a_name_that_cant_be_split_is_quoted_whole(name: str) -> None:
    assert _split_table_ref(name) is None
    assert _quote_table_ref(name) == "`" + name.replace("`", "``") + "`"
