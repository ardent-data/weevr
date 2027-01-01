"""An unknown key under ``write`` stops the load instead of being ignored."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from documents import loom_body, thread_body, weave_body, write_named, write_project
from resolving import load_failure
from weevr.config import load_config

FILES = {"project": "weevr.yaml", "loom": "l.loom", "weave": "w.weave", "thread": "t.thread"}


def _project(root: Path, tier: str, block: dict[str, Any]) -> Path:
    """One thread with its own ``write``, with ``block`` in the ``write`` of ``tier``."""

    def defaults(name: str) -> dict[str, Any]:
        return {"defaults": {"write": block}} if name == tier else {}

    write_project(root, **defaults("project"))
    body = thread_body("out.a")
    body["write"] = {"mode": "overwrite", **(block if tier == "thread" else {})}
    write_named(root, "t.thread", body)
    write_named(root, "w.weave", weave_body([{"ref": "t.thread"}], **defaults("weave")))
    return write_named(root, "l.loom", loom_body([{"ref": "w.weave"}], **defaults("loom")))


@pytest.mark.parametrize("tier", list(FILES))
def test_it_is_reported_where_it_is_written(tmp_path: Path, tier: str) -> None:
    [found] = load_failure(_project(tmp_path, tier, {"match_key": ["id"]})).diagnostics
    prefix = "/write" if tier == "thread" else "/defaults/write"
    assert (found.code, found.pointer) == ("C110", f"{prefix}/match_key")
    assert found.file == str(tmp_path / FILES[tier])
    assert found.line is not None


def test_every_unknown_default_is_reported(tmp_path: Path) -> None:
    block = {"match_key": ["id"], "mod": "merge"}
    found = load_failure(_project(tmp_path, "weave", block)).diagnostics
    assert [d.pointer for d in found] == ["/defaults/write/match_key", "/defaults/write/mod"]


def test_a_default_write_has_to_be_a_mapping(tmp_path: Path) -> None:
    write_project(tmp_path)
    write_named(tmp_path, "t.thread", thread_body("out.a"))
    body = weave_body([{"ref": "t.thread"}], defaults={"write": "merge"})
    [found] = load_failure(write_named(tmp_path, "w.weave", body)).diagnostics
    assert (found.code, found.pointer) == ("C102", "/defaults/write")


def test_every_write_setting_loads_in_defaults(tmp_path: Path) -> None:
    block = {
        "mode": "merge",
        "match_keys": ["id"],
        "on_match": "update",
        "update_when": "always",
        "update_rules": {"never": ["v"]},
        "on_no_match_target": "insert",
        "on_no_match_source": "soft_delete",
        "soft_delete_column": "gone",
        "soft_delete_value": True,
        "soft_delete_active_value": False,
    }
    load_config(_project(tmp_path, "loom", block))
