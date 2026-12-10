"""Tests for scripts/assurance/guarantee_index.py, the guarantee index renderer."""

from __future__ import annotations

import runpy
from pathlib import Path
from typing import Any

SCRIPT = Path(__file__).parents[1] / "scripts" / "assurance" / "guarantee_index.py"
render_markdown = runpy.run_path(str(SCRIPT))["render_markdown"]


def _index() -> dict[str, Any]:
    return {
        "version": 1,
        "guarantees": [
            {
                "name": "area.done",
                "mechanisms": [{"nodeid": "tests/t.py::test_a", "controlled": True}],
                "complete": True,
            },
            {"name": "area.open", "mechanisms": [], "complete": False},
        ],
        "assumptions": [
            {
                "name": "runtime.doc",
                "trust_basis": {"class": "documented", "evidence": "x"},
                "relied_on_by": ["area.done"],
            },
            {
                "name": "runtime.unknown",
                "trust_basis": {"class": "unverified", "evidence": "x"},
                "relied_on_by": [],
            },
        ],
    }


def test_incomplete_guarantees_come_first() -> None:
    text = render_markdown(_index())
    assert "## Guarantees (1 of 2 complete)" in text
    assert text.index("`area.open` — **incomplete**") < text.index("`area.done` — complete")
    assert "`tests/t.py::test_a` (controlled)" in text


def test_unverified_assumptions_come_first() -> None:
    text = render_markdown(_index())
    assert text.index("`runtime.unknown` — unverified") < text.index("`runtime.doc` — documented")
    assert "relied on by `area.done`" in text


def test_collection_failure_exits_2(capsys) -> None:
    namespace = runpy.run_path(str(SCRIPT))

    def failing() -> dict[str, Any]:
        raise RuntimeError("bad registry")

    namespace["collect_index"] = failing
    namespace["main"].__globals__["collect_index"] = failing
    assert namespace["main"]([]) == 2
    assert "bad registry" in capsys.readouterr().err
