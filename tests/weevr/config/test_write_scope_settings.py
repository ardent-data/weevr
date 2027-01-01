"""``write.scope`` is checked when the config loads: losing it would replace the whole table."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from documents import loom_body, thread_body, weave_body, write_named, write_project
from resolving import load_failure
from weevr.config import load_config
from weevr.config.validation import write_scope_diagnostics, write_scope_thread_diagnostics
from weevr.model.thread import Thread

WHERE = {"where": "period = '2027-01'"}
COLUMNS = {"columns": ["period"]}
WATERMARK = {
    "mode": "incremental_watermark",
    "watermark_column": "ts",
    "watermark_type": "timestamp",
}


def _thread(root: Path, write: Any, **blocks: Any) -> Path:
    return write_named(root, "t.thread", {**thread_body("out.a"), "write": write, **blocks})


def _found(path: Path) -> list[tuple[str, str | None]]:
    found = load_failure(path).diagnostics
    assert all(problem.line is not None for problem in found)
    return [(problem.code, problem.pointer) for problem in found]


@pytest.mark.parametrize("scope", [WHERE, COLUMNS], ids=["where", "columns"])
@pytest.mark.parametrize("mode", [{}, {"mode": "overwrite"}], ids=["default", "overwrite"])
def test_an_overwrite_takes_a_scope(tmp_path: Path, mode: dict, scope: dict) -> None:
    load_config(_thread(tmp_path, {**mode, "scope": scope}))


@pytest.mark.parametrize(
    ("scope", "expected"),
    [
        (None, ("C403", "/write/scope")),
        ({}, ("C403", "/write/scope")),
        ({**WHERE, **COLUMNS}, ("C402", "/write/scope")),
        ({"where": "  "}, ("C401", "/write/scope/where")),
        ({"columns": []}, ("C401", "/write/scope/columns")),
        ({"columns": ["a", "B", "b"]}, ("C444", "/write/scope/columns")),
        ({"wher": "a = 1"}, ("C110", "/write/scope/wher")),
    ],
    ids=["null", "no form", "both forms", "blank where", "no columns", "repeated", "misspelled"],
)
def test_a_scope_that_says_nothing_clear_fails(
    tmp_path: Path, scope: Any, expected: tuple[str, str]
) -> None:
    assert expected in _found(_thread(tmp_path, {"mode": "overwrite", "scope": scope}))


def test_an_append_takes_no_scope(tmp_path: Path) -> None:
    assert _found(_thread(tmp_path, {"mode": "append", "scope": WHERE})) == [
        ("C404", "/write/scope")
    ]


def test_a_scope_beside_write_is_not_ignored(tmp_path: Path) -> None:
    path = _thread(tmp_path, {"mode": "overwrite"}, scope=WHERE)
    assert _found(path) == [("C110", "/scope")]


@pytest.mark.parametrize("tier", ["project", "loom", "weave"])
@pytest.mark.parametrize("own", [{}, {"write": {"mode": "overwrite"}}], ids=["inherits", "own"])
@pytest.mark.parametrize("scope", [WHERE, None], ids=["scope", "null"])
def test_a_scope_can_not_be_inherited(
    tmp_path: Path, tier: str, own: dict[str, Any], scope: Any
) -> None:
    def defaults(name: str) -> dict[str, Any]:
        return {"defaults": {"write": {"scope": scope}}} if name == tier else {}

    write_project(tmp_path, **defaults("project"))
    write_named(tmp_path, "t.thread", {**thread_body("out.a"), **own})
    write_named(tmp_path, "w.weave", weave_body([{"ref": "t.thread"}], **defaults("weave")))
    loom = write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}], **defaults("loom")))
    assert ("C404", "/defaults/write/scope") in _found(loom)


def test_a_watermark_load_takes_no_scope(tmp_path: Path) -> None:
    [found] = load_failure(_thread(tmp_path, {"scope": WHERE}, load=WATERMARK)).diagnostics
    assert found.code == "C482"
    assert "scope" in found.message


def test_a_param_in_where_resolves(tmp_path: Path) -> None:
    path = _thread(
        tmp_path,
        {"scope": {"where": "period = '${param.period}'"}},
        params={"period": {"name": "period", "type": "string"}},
    )
    loaded = load_config(path, runtime_params={"period": "2027-02"})
    assert "period = '2027-02'" in repr(loaded)


def _built(write: dict[str, Any]) -> Thread:
    return Thread.model_validate({**thread_body("out.a"), "name": "t", "write": write})


def test_a_thread_built_in_code_gets_the_same_checks() -> None:
    assert write_scope_thread_diagnostics(_built({"scope": WHERE})) == []
    assert write_scope_thread_diagnostics(_built({"mode": "overwrite"})) == []
    for write, code in (({"scope": None}, "C403"), ({"mode": "append", "scope": WHERE}, "C404")):
        [found] = write_scope_thread_diagnostics(_built(write))
        assert (found.code, found.resolved_path) == (code, "/write/scope")


def test_a_thread_without_a_scope_has_nothing_to_report() -> None:
    assert write_scope_diagnostics({"write": None}) == []
    assert write_scope_diagnostics({}) == []
