"""An unknown key under ``target`` stops the load instead of being ignored."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from documents import loom_body, thread_body, weave_body, write_named, write_project
from resolving import load_failure
from weevr.config import load_config

FILES = {"project": "weevr.yaml", "loom": "l.loom", "weave": "w.weave", "thread": "t.thread"}


def _project(root: Path, tier: str, block: dict[str, Any]) -> Path:
    """One thread under a loom and a weave, with ``block`` in the ``target`` of ``tier``."""

    def defaults(name: str) -> dict[str, Any]:
        return {"defaults": {"target": block}} if name == tier else {}

    write_project(root, **defaults("project"))
    body = thread_body("out.a")
    if tier == "thread":
        body["target"] |= block
    write_named(root, "t.thread", body)
    write_named(root, "w.weave", weave_body([{"ref": "t.thread"}], **defaults("weave")))
    return write_named(root, "l.loom", loom_body([{"ref": "w.weave"}], **defaults("loom")))


@pytest.mark.parametrize("tier", list(FILES))
@pytest.mark.parametrize(
    ("block", "path"),
    [
        ({"schema_drift": "strict"}, "schema_drift"),
        ({"on_drift": "error"}, "on_drift"),
        ({"drift": {"colums": "abort"}}, "drift/colums"),
    ],
)
def test_it_is_reported_where_it_is_written(
    tmp_path: Path, tier: str, block: dict[str, Any], path: str
) -> None:
    [found] = load_failure(_project(tmp_path, tier, block)).diagnostics
    prefix = "/target" if tier == "thread" else "/defaults/target"
    assert (found.code, found.pointer) == ("C110", f"{prefix}/{path}")
    assert found.file == str(tmp_path / FILES[tier])
    assert found.line is not None


def test_every_unknown_default_is_reported(tmp_path: Path) -> None:
    block = {"schema_drift": "strict", "on_drift": "error"}
    found = load_failure(_project(tmp_path, "weave", block)).diagnostics
    assert [d.pointer for d in found] == [
        "/defaults/target/schema_drift",
        "/defaults/target/on_drift",
    ]


def test_a_standalone_thread_reads_the_projects_defaults(tmp_path: Path) -> None:
    _project(tmp_path, "project", {"schema_drift": "strict"})
    [found] = load_failure(tmp_path / "t.thread").diagnostics
    assert (found.code, found.file) == ("C110", str(tmp_path / "weevr.yaml"))


def test_known_target_keys_load_in_defaults(tmp_path: Path) -> None:
    load_config(_project(tmp_path, "project", {"schema": "dbo", "drift": {"columns": "add"}}))
