"""Position maps place config diagnostics at the line the author wrote."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from documents import write_document
from weevr.config import load_config
from weevr.diagnostics import diagnostic
from weevr.diagnostics.positions import (
    PositionMap,
    _PositionLoader,
    build_position_map,
    fill_lines,
    parse_pointer,
    place,
    pointed,
    read_position_map,
)
from weevr.errors import ModelValidationError

FIXTURES = Path(__file__).parent / "fixtures" / "positions"


def _map(name: str) -> PositionMap:
    return build_position_map((FIXTURES / name).read_text())


GOLDEN: dict[str, dict[str, tuple[int, int]]] = {
    "block.yaml": {
        "": (1, 1),
        "/kind": (1, 1),
        "/config_version": (2, 1),
        "/sources": (3, 1),
        "/sources/orders": (4, 3),
        "/sources/orders/alias": (6, 5),
        "/steps": (7, 1),
        "/steps/0": (8, 5),
        "/steps/0/filter/expr": (9, 7),
        "/steps/1": (10, 5),
        "/steps/1/derive/columns/total": (12, 9),
    },
    "flow.yaml": {
        "/sources": (3, 1),
        "/sources/orders": (3, 11),
        "/sources/orders/type": (3, 20),
        "/sources/orders/alias": (3, 33),
        "/steps/0": (4, 9),
        "/steps/0/filter/expr": (4, 19),
        "/steps/1": (4, 41),
        "/steps/1/drop/columns/1": (4, 62),
    },
    "anchors.yaml": {
        "/defaults/type": (4, 3),
        # An alias is placed where it is written ...
        "/sources/orders": (7, 3),
        # ... and what it holds, at the anchor that defines it.
        "/sources/orders/type": (4, 3),
        # A merged key is placed at the anchor; an explicit one overrides it.
        "/sources/returns/type": (4, 3),
        "/sources/returns/alias": (10, 5),
        "/tags/0": (12, 5),
        "/tags/1": (13, 5),
    },
    "scalars.yaml": {
        "/quoted key": (3, 1),
        "/single~1quoted": (4, 1),
        "/description": (5, 1),
        "/next": (8, 1),
        "/folded": (9, 1),
        "/last": (12, 1),
    },
}


@pytest.mark.parametrize(
    ("name", "pointer", "position"),
    [(name, ptr, pos) for name, golden in GOLDEN.items() for ptr, pos in golden.items()],
)
def test_golden_positions(name: str, pointer: str, position: tuple[int, int]) -> None:
    assert _map(name).positions[pointer] == position


@pytest.mark.parametrize("name", list(GOLDEN))
def test_position_loader_constructs_what_safe_load_does(name: str) -> None:
    """Giving aliases their own nodes does not change the loaded values."""
    text = (FIXTURES / name).read_text()
    assert yaml.load(text, Loader=_PositionLoader) == yaml.safe_load(text)  # noqa: S506


def test_list_lengths_and_substitutions() -> None:
    assert _map("block.yaml").lengths["/steps"] == 2
    assert _map("scalars.yaml").substituted == frozenset({"/last"})


def test_empty_document() -> None:
    assert build_position_map("") == PositionMap()


def test_unreadable_file_has_no_map(tmp_path: Path) -> None:
    assert read_position_map(str(tmp_path / "missing.yaml")) is None
    assert read_position_map("abfss://ws@onelake/x.thread") is None
    bad = tmp_path / "bad.yaml"
    bad.write_text("a: [1\n")
    assert read_position_map(str(bad)) is None


def test_parse_pointer() -> None:
    assert parse_pointer("") == ()
    assert parse_pointer("/steps/0/a~1b/c~0d") == ("steps", 0, "a/b", "c~d")


@pytest.mark.parametrize(
    ("pointer", "expected"),
    [("/\u00b2", ("\u00b2",)), ("/\u0663", ("\u0663",)), ("/12", (12,)), ("/a/0", ("a", 0))],
)
def test_parse_pointer_reads_only_ascii_digits_as_indexes(
    pointer: str, expected: tuple[Any, ...]
) -> None:
    assert parse_pointer(pointer) == expected


def test_diagnostic_under_a_non_ascii_digit_key_is_placed(tmp_path: Path) -> None:
    body = {
        "config_version": "2.0",
        "sources": {"\u00b2": {"type": "delta"}},
        "target": {"alias": "out.t"},
    }
    path = write_document(tmp_path / "t.thread", body)
    with pytest.raises(ModelValidationError) as exc:
        load_config(path, project_root=tmp_path)
    (diag,) = exc.value.diagnostics
    assert (diag.code, diag.pointer, diag.line, diag.column) == ("C403", "/sources/\u00b2", 4, 3)


class TestPlace:
    """``place`` maps a resolved path to the authored pointer, line and column."""

    def test_value_written_in_the_file(self) -> None:
        diag = place(
            diagnostic("C102", "x", resolved_path="/sources/orders/alias"), _map("block.yaml")
        )
        assert (diag.pointer, diag.line, diag.column) == ("/sources/orders/alias", 6, 5)
        assert not diag.location_fallback

    def test_missing_key_points_at_its_mapping(self) -> None:
        diag = place(
            diagnostic("C101", "x", resolved_path="/sources/orders/key"), _map("block.yaml")
        )
        assert (diag.pointer, diag.line) == ("/sources/orders/key", 4)
        assert not diag.location_fallback

    def test_value_from_elsewhere_keeps_pointer_without_line(self) -> None:
        diag = place(diagnostic("C103", "x", resolved_path="/write/mode"), _map("block.yaml"))
        assert (diag.pointer, diag.line, diag.column) == ("/write/mode", None, None)
        assert diag.location_fallback

    def test_substituted_value_is_placed_and_flagged(self) -> None:
        diag = place(diagnostic("C103", "x", resolved_path="/last"), _map("scalars.yaml"))
        assert (diag.line, diag.location_fallback) == (12, True)

    def test_expanded_list_is_placed_at_the_list(self) -> None:
        resolved: dict[str, Any] = {"steps": [{}, {}, {}, {"derive": {"columns": 1}}]}
        diag = place(
            diagnostic("C102", "x", resolved_path="/steps/3/derive/columns"),
            _map("block.yaml"),
            resolved,
        )
        assert (diag.pointer, diag.line, diag.location_fallback) == ("/steps", 7, True)

    def test_inline_document_is_placed_below_its_entry(self) -> None:
        text = "threads:\n  - name: a\n    sources: 5\n"
        diag = place(
            diagnostic("C102", "x", resolved_path="/sources"),
            build_position_map(text),
            {"name": "a", "sources": 5},
            at=("threads", 0),
        )
        assert (diag.pointer, diag.line, diag.column) == ("/threads/0/sources", 3, 5)

    def test_without_a_map_only_the_pointer_is_set(self) -> None:
        diag = place(diagnostic("C102", "x", resolved_path="/a"), None, at=("threads", 1))
        assert (diag.pointer, diag.line) == ("/threads/1/a", None)

    def test_existing_pointer_is_kept(self) -> None:
        diag = place(diagnostic("C202", "x", pointer="/config_version"), _map("block.yaml"))
        assert (diag.pointer, diag.line) == ("/config_version", 2)


def test_pointed_sets_pointer_below_at() -> None:
    [diag] = pointed([diagnostic("C102", "x", resolved_path="/a")], ("weaves", 2))
    assert diag.pointer == "/weaves/2/a"


def test_fill_lines_only_touches_its_file() -> None:
    file = str(FIXTURES / "block.yaml")
    mine = diagnostic("C202", "x", file=file, pointer="/config_version")
    other = diagnostic("C202", "x", file="other.yaml", pointer="/config_version")
    assert [d.line for d in fill_lines([mine, other], file)] == [2, None]


class TestLoad:
    """Loading a broken project names the authored file and line."""

    def _write(self, path: Path, data: dict[str, Any]) -> Path:
        write_document(path, yaml.safe_dump(data, sort_keys=False))
        return path

    def _thread(self, **extra: Any) -> dict[str, Any]:
        return {
            "config_version": "2.0",
            "sources": {"a": {"type": "delta", "alias": "x.y"}},
            "target": {"alias": "x.z"},
            **extra,
        }

    def test_value_in_the_thread_file(self, tmp_path: Path) -> None:
        thread = self._write(tmp_path / "t.thread", self._thread(write={"mode": "bogus"}))
        with pytest.raises(ModelValidationError) as exc_info:
            load_config(thread)
        [diag] = exc_info.value.diagnostics
        assert (diag.file, diag.pointer, diag.line, diag.column) == (
            str(thread),
            "/write/mode",
            10,
            3,
        )
        assert not diag.location_fallback

    def test_value_inherited_from_the_weave(self, tmp_path: Path) -> None:
        self._write(tmp_path / "t.thread", self._thread())
        weave = self._write(
            tmp_path / "w.weave",
            {
                "config_version": "2.0",
                "name": "w",
                "defaults": {"write": {"mode": "bogus"}},
                "threads": [{"ref": "t.thread"}],
            },
        )
        with pytest.raises(ModelValidationError) as exc_info:
            load_config(weave)
        [diag] = exc_info.value.diagnostics
        # Reported where the weave's defaults: wrote the value, not in the thread.
        line = weave.read_text().splitlines().index("    mode: bogus") + 1
        assert (diag.file, diag.pointer, diag.line) == (str(weave), "/defaults/write/mode", line)
        assert not diag.location_fallback
        assert diag.resolved_path == "/write/mode"

    def test_foreach_steps_fall_back_to_the_list(self, tmp_path: Path) -> None:
        steps = [
            {
                "foreach": {
                    "values": ["a", "b"],
                    "as": "c",
                    "steps": [{"drop": {"columns": ["{c}"]}}],
                }
            },
            {"derive": {"columns": 5}},
        ]
        thread = self._write(tmp_path / "t.thread", self._thread(steps=steps))
        with pytest.raises(ModelValidationError) as exc_info:
            load_config(thread)
        [diag] = exc_info.value.diagnostics
        assert diag.resolved_path == "/steps/2/derive/columns"
        assert (diag.pointer, diag.location_fallback) == ("/steps", True)
        assert diag.line is not None

    def test_version_error_gets_a_line(self, tmp_path: Path) -> None:
        thread = tmp_path / "t.thread"
        write_document(thread, "sources: {}\nconfig_version: '9.0'\n")
        with pytest.raises(Exception) as exc_info:
            load_config(thread)
        [diag] = exc_info.value.diagnostics  # type: ignore[attr-defined]
        assert (diag.code, diag.line) == ("C203", 3)


def test_inline_thread_foreach_error_points_into_the_weave(tmp_path: Path) -> None:
    from weevr.errors import ConfigError

    weave = tmp_path / "w.weave"
    write_document(
        weave,
        yaml.safe_dump(
            {
                "config_version": "2.0",
                "name": "w",
                "threads": [
                    {
                        "name": "inline",
                        "sources": {"a": {"type": "delta", "alias": "x.y"}},
                        "target": {"alias": "x.z"},
                        "steps": [{"foreach": {"values": [], "as": "c", "steps": []}}],
                    }
                ],
            },
            sort_keys=False,
        ),
    )
    with pytest.raises(ConfigError) as exc_info:
        load_config(weave)
    [diag] = exc_info.value.diagnostics
    assert diag.code == "C308"
    assert diag.file == str(weave)
    assert diag.pointer is not None
    assert diag.pointer.startswith("/threads/0/steps/0")
    assert diag.line is not None
