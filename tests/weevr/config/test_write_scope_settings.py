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


MERGE = {"mode": "merge", "match_keys": ["id"]}
DIMENSION = {"business_key": ["id"], "surrogate_key": {"name": "sk", "columns": ["id"]}}
DELETES = [
    {"on_no_match_source": "hard_delete"},
    {"on_no_match_source": "soft_delete", "soft_delete_column": "gone"},
]
PARAMETER = {"mode": "incremental_parameter"}
READS_A_PARAM = {
    "params": {"day": {"name": "day", "type": "string", "default": "2027-01-01"}},
    "steps": [{"filter": {"expr": "day = '${param.day}'"}}],
}


def _target(dimension: bool) -> dict[str, Any]:
    target = {"alias": "out.a", **({"dimension": DIMENSION} if dimension else {})}
    return {"target": target}


@pytest.mark.parametrize("dimension", [False, True], ids=["merge", "dimension"])
@pytest.mark.parametrize("delete", DELETES, ids=["hard", "soft"])
@pytest.mark.parametrize("load", [{}, {"load": PARAMETER}], ids=["full", "parameter"])
def test_a_delete_takes_a_scope(
    tmp_path: Path, dimension: bool, delete: dict[str, Any], load: dict[str, Any]
) -> None:
    write = {**({} if dimension else MERGE), **delete, "scope": COLUMNS}
    load_config(_thread(tmp_path, write, **_target(dimension), **READS_A_PARAM, **load))


@pytest.mark.parametrize("dimension", [False, True], ids=["merge", "dimension"])
def test_a_merge_that_deletes_nothing_takes_no_scope(tmp_path: Path, dimension: bool) -> None:
    write = {**({} if dimension else MERGE), "scope": WHERE}
    assert _found(_thread(tmp_path, write, **_target(dimension))) == [("C404", "/write/scope")]


@pytest.mark.parametrize("dimension", [False, True], ids=["merge", "dimension"])
@pytest.mark.parametrize("delete", [{}, DELETES[0]], ids=["no delete", "delete"])
def test_an_empty_scope_fails_wherever_it_is(
    tmp_path: Path, dimension: bool, delete: dict[str, Any]
) -> None:
    write = {**({} if dimension else MERGE), **delete, "scope": None}
    path = _thread(tmp_path, write, **_target(dimension))
    assert _found(path) == [("C403", "/write/scope")]


CDC = {
    "mode": "cdc",
    "cdc": {"operation_column": "op", "insert_value": "I"},
}


@pytest.mark.parametrize(
    ("load", "scope"),
    [(PARAMETER, None), (WATERMARK, None), (WATERMARK, WHERE), (CDC, None), (CDC, WHERE)],
    ids=["parameter", "watermark", "watermark scoped", "cdc", "cdc scoped"],
)
def test_other_loads_take_no_delete(
    tmp_path: Path, load: dict[str, Any], scope: dict[str, Any] | None
) -> None:
    write = {**MERGE, **DELETES[0], **({"scope": scope} if scope else {})}
    found = load_failure(_thread(tmp_path, write, load=load, **READS_A_PARAM)).diagnostics
    assert [d.code for d in found] == ["C488"]
    assert ("write.scope doesn't change that" in found[0].message) == (scope is not None)


def test_a_quarantining_rule_takes_no_scoped_delete(tmp_path: Path) -> None:
    rules = [{"name": "r", "expr": "v > 0"}]
    write = {**MERGE, **DELETES[0], "scope": WHERE}
    found = _found(_thread(tmp_path, write, validations=rules))
    assert {code for code, _ in found} == {"C402"}


def _built(write: dict[str, Any]) -> Thread:
    return Thread.model_validate({**thread_body("out.a"), "name": "t", "write": write})


def test_a_thread_built_in_code_gets_the_same_checks() -> None:
    assert write_scope_thread_diagnostics(_built({"scope": WHERE})) == []
    assert write_scope_thread_diagnostics(_built({"mode": "overwrite"})) == []
    [found] = write_scope_thread_diagnostics(_built({"mode": "append", "scope": WHERE}))
    assert (found.code, found.resolved_path) == ("C404", "/write/scope")


@pytest.mark.parametrize("scope", [None, WHERE])
def test_a_thread_rebuilt_from_its_dump_is_the_same(scope: dict[str, Any] | None) -> None:
    thread = _built({"mode": "overwrite", **({"scope": scope} if scope else {})})
    rebuilt = Thread.model_validate(thread.model_dump())
    assert rebuilt == thread
    assert write_scope_thread_diagnostics(rebuilt) == []


def test_a_thread_without_a_scope_has_nothing_to_report() -> None:
    assert write_scope_diagnostics({"write": None}) == []
    assert write_scope_diagnostics({}) == []
