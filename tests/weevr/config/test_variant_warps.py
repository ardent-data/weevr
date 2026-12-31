"""A warp that declares a variant column warns at load: Direct Lake can't load its table."""

import logging
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from documents import write_document
from weevr.config import load_config, load_resolved
from weevr.config.warp import is_variant_type
from weevr.context import Context
from weevr.diagnostics import Diagnostic

from .conftest import MakeProject

THREAD: dict[str, Any] = {
    "config_version": "2.0",
    "sources": {"main": {"type": "delta", "alias": "raw.sales"}},
    "target": {"alias": "gold.sales"},
}
COLUMNS = [
    {"name": "id", "type": "int"},
    {"name": "doc", "type": "variant"},
    {"name": "docs", "type": "array<VARIANT>"},
]


def _project(
    make_project: MakeProject,
    columns: list[dict[str, Any]] = COLUMNS,
    defaults: dict[str, Any] | None = None,
    **target: Any,
) -> Path:
    thread = {**THREAD, "target": {**THREAD["target"], **target}}
    weave = {"threads": [{"ref": "sales.thread"}], "defaults": defaults or {}}
    project = make_project(thread, thread_file="sales.thread", weave=weave)
    write_document(project / "sales.warp", {"config_version": "2.0", "columns": columns})
    return project


def _found(project: Path, root: str = "sales.thread") -> list[Diagnostic]:
    loaded = load_resolved(project / root, project_root=project)
    return [d for d in loaded.diagnostics if d.code == "C495"]


@pytest.mark.parametrize("root", ["sales.thread", "w.weave"])
def test_the_thread_the_warp_and_the_columns_are_named(
    make_project: MakeProject, root: str
) -> None:
    project = _project(make_project)
    (problem,) = _found(project, root)
    assert not problem.is_error
    assert (problem.node, problem.expected) == ("sales", ("doc", "docs"))
    assert problem.file == str(project / "sales.warp")
    assert (problem.pointer, problem.line) == ("/columns/1/type", 7)
    assert "Direct Lake can't load the target" in problem.message
    assert "the SQL analytics endpoint leaves the column out" in problem.message
    assert "when no Direct Lake model reads the table" in (problem.hint or "")


@pytest.mark.parametrize("target", [{"allow_variant": True}, {"warp": False}])
def test_the_target_can_silence_it(make_project: MakeProject, target: dict[str, Any]) -> None:
    assert _found(_project(make_project, **target)) == []


def test_a_weave_can_allow_it_for_its_threads(make_project: MakeProject) -> None:
    project = _project(make_project, defaults={"target": {"allow_variant": True}})
    assert _found(project, "w.weave") == []


def test_a_warp_without_one_says_nothing(make_project: MakeProject) -> None:
    assert _found(_project(make_project, columns=COLUMNS[:1])) == []


def test_load_config_logs_it_once(
    make_project: MakeProject, caplog: pytest.LogCaptureFixture
) -> None:
    project = _project(make_project)
    with caplog.at_level(logging.WARNING, logger="weevr"):
        load_config(project / "sales.thread", project_root=project)
    assert sum("declares variant columns" in record.getMessage() for record in caplog.records) == 1


@pytest.mark.parametrize("mode", ["validate", "plan"])
def test_a_context_reports_it_once(make_project: MakeProject, mode: str) -> None:
    project = _project(make_project)
    context = Context(MagicMock(spec=SparkSession), project=str(project))
    result = context.run("w.weave", mode=mode)
    assert [d.code for d in result.diagnostics].count("C495") == 1


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("variant", True),
        (" Variant ", True),
        ("array<variant>", True),
        ("map<string, variant>", True),
        ("struct<a:int,b:variant>", True),
        ("struct<a: variant, b: int>", True),
        ("struct<a variant>", True),
        ("struct<a:variant NOT NULL,b:int>", True),
        ("struct<variant:int>", False),
        ("struct<variant int>", False),
        ("struct<`variant`:int>", False),
        ("struct<my_variant:int>", False),
        ("string", False),
    ],
)
def test_which_types_hold_a_variant(kind: str, expected: bool) -> None:
    assert is_variant_type(kind) is expected
