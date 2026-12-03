"""Validate and plan show where each connection's values come from."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from documents import write_document, write_project
from weevr.config import load_resolved
from weevr.config.connection_binding_types import ConnectionBinding
from weevr.config.connection_bindings import describe, with_seed
from weevr.config.connection_registry import SessionSeed
from weevr.engine.display import render_plan_html
from weevr.result import ExecutionMode, RunResult

WS_PARAM = {"ws": {"name": "ws", "type": "string", "required": False, "default": "dflt"}}


def _load(tmp_path: Path, **runtime: Any) -> tuple[ConnectionBinding, ...]:
    write_project(
        tmp_path,
        params=WS_PARAM,
        connections={
            "lake": {"type": "onelake", "workspace": "${param.ws}", "lakehouse": "lh"},
            "unused": {"type": "onelake", "workspace": "w", "lakehouse": "l"},
        },
    )
    weave = {
        "config_version": "2.0",
        "connections": {
            "wl": {
                "type": "onelake",
                "workspace": "Sales-Prod",
                "lakehouse": "${param.lh:-Fallback}",
                "default_schema": "${fabric.workspace_id}",
            }
        },
        "threads": [
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"a": {"connection": "lake", "table": "t"}, "b": {"table": "x"}},
                "target": {"connection": "wl", "table": "o"},
            }
        ],
    }
    path = write_document(tmp_path / "w.weave", weave)
    loaded = load_resolved(
        path,
        project_root=tmp_path,
        runtime_params=runtime or None,
        fabric_context={"fabric.workspace_id": "WSID"},
    )
    return loaded.document.connection_bindings


def _by_name(bindings: tuple[ConnectionBinding, ...]) -> dict[str, ConnectionBinding]:
    return {b.name: b for b in bindings}


class TestBindingKinds:
    def test_only_referenced_connections(self, tmp_path: Path) -> None:
        assert [b.name for b in _load(tmp_path)] == ["lake", "wl", "default"]

    def test_declaring_tier_and_file(self, tmp_path: Path) -> None:
        found = _by_name(_load(tmp_path))
        assert (found["lake"].tier, found["lake"].file) == ("project", str(tmp_path / "weevr.yaml"))
        assert (found["wl"].tier, found["wl"].file) == ("weave", str(tmp_path / "w.weave"))
        assert (found["default"].tier, found["default"].file) == ("session", None)

    def test_param_names_its_value_source(self, tmp_path: Path) -> None:
        workspace = _by_name(_load(tmp_path, ws="prod"))["lake"].fields["workspace"]
        assert (workspace.kind, workspace.params, workspace.value) == (
            "param",
            ("ws (runtime)",),
            "prod",
        )
        default = _by_name(_load(tmp_path))["lake"].fields["workspace"]
        assert default.params == ("ws (default)",)

    def test_literal_fallback_fabric_and_session(self, tmp_path: Path) -> None:
        found = _by_name(_load(tmp_path))
        assert found["lake"].fields["lakehouse"].kind == "literal"
        wl = found["wl"].fields
        assert (wl["lakehouse"].kind, wl["lakehouse"].value) == ("param", "Fallback")
        assert (wl["default_schema"].kind, wl["default_schema"].value) == ("fabric", "WSID")
        assert (wl["workspace"].kind, wl["workspace"].value) == ("literal", "Sales-Prod")
        assert "default_schema" not in found["lake"].fields

    def test_seeded_default_is_all_session(self, tmp_path: Path) -> None:
        default = _by_name(_load(tmp_path))["default"]
        assert {f: b.kind for f, b in default.fields.items()} == {
            "workspace": "session",
            "lakehouse": "session",
        }

    def test_with_seed_shows_session_values(self, tmp_path: Path) -> None:
        seeded = _by_name(with_seed(_load(tmp_path), SessionSeed("ws-id", "lh-id")))
        assert seeded["default"].fields["lakehouse"].value == "lh-id"
        assert seeded["lake"].fields["workspace"].value == "dflt"


class TestRendering:
    def test_summary_lists_connections(self, tmp_path: Path) -> None:
        bindings = _load(tmp_path)
        result = RunResult(
            status="success",
            mode=ExecutionMode.VALIDATE,
            config_type="weave",
            config_name="w",
            connection_bindings=bindings,
        )
        text = result.summary()
        assert "Connections:" in text
        assert describe(_by_name(bindings)["lake"]) in text

    def test_plan_html_has_a_connections_table(self, tmp_path: Path) -> None:
        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type="weave",
            config_name="w",
            connection_bindings=_load(tmp_path),
        )
        page = render_plan_html(result)
        assert "Connections" in page
        assert "(from the session)" in page

    def test_execute_summary_has_no_connections(self) -> None:
        result = RunResult(
            status="success", mode=ExecutionMode.EXECUTE, config_type="weave", config_name="w"
        )
        assert "Connections:" not in result.summary()
