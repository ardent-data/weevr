"""The substitution contract for connection fields: environment portability rests on it.

Every connection field (``workspace``, ``lakehouse``, ``default_schema``) accepts
a literal, ``${param.x}``, ``${fabric.*}`` and ``${param.x:-fallback}``. Values
resolve at the tier that declares the connection, with that scope's bindings,
in the params binding order (runtime over a declared default; a fallback only
when nothing binds the param). A pin below the declaring tier never retargets
it; shadowing the declaration lower down does.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from documents import write_document, write_project
from resolving import load_at, load_failure, with_code
from weevr.config.connection_registry import ConnectionRegistry

FIELDS = ("workspace", "lakehouse", "default_schema")
PARAM = {"x": {"name": "x", "type": "string", "required": False, "default": "declared"}}
FABRIC = {"fabric.workspace_id": "fabric-ws", "fabric.lakehouse_id": "fabric-lh"}


def _connection(field: str, value: str) -> dict[str, Any]:
    body = {"type": "onelake", "workspace": "ws", "lakehouse": "lh"}
    body[field] = value
    return body


def _weave(root: Path, **thread: Any) -> Path:
    body = {
        "config_version": "2.0",
        "threads": [
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"s": {"connection": "lake", "table": "t"}},
                "target": {"alias": "out.t"},
                **thread,
            }
        ],
    }
    return write_document(root / "w.weave", body)


def _resolved(root: Path, field: str, value: str, runtime: dict[str, Any] | None = None) -> str:
    """The value ``field`` of a weevr.yaml connection resolves to, as the thread sees it."""
    write_project(root, params=PARAM, connections={"lake": _connection(field, value)})
    loaded = load_at(_weave(root), runtime, fabric_context=FABRIC)
    thread = loaded.document.children["t"].model
    return getattr(thread.connections["lake"], field)


@pytest.mark.parametrize("field", FIELDS)
class TestEachFieldEachBinding:
    def test_literal(self, tmp_path: Path, field: str) -> None:
        assert _resolved(tmp_path, field, "Literal") == "Literal"

    def test_declared_default(self, tmp_path: Path, field: str) -> None:
        assert _resolved(tmp_path, field, "${param.x}") == "declared"

    def test_runtime_beats_the_declared_default(self, tmp_path: Path, field: str) -> None:
        assert _resolved(tmp_path, field, "${param.x}", {"x": "runtime"}) == "runtime"

    def test_fallback_when_nothing_binds(self, tmp_path: Path, field: str) -> None:
        assert _resolved(tmp_path, field, "${param.y:-fallback}") == "fallback"

    def test_runtime_beats_the_fallback(self, tmp_path: Path, field: str) -> None:
        assert _resolved(tmp_path, field, "${param.y:-fallback}", {"y": "runtime"}) == "runtime"

    def test_fabric_context(self, tmp_path: Path, field: str) -> None:
        assert _resolved(tmp_path, field, "${fabric.workspace_id}") == "fabric-ws"

    def test_unresolved_param_is_coded(self, tmp_path: Path, field: str) -> None:
        write_project(tmp_path, connections={"lake": _connection(field, "${param.missing}")})
        error = load_failure(_weave(tmp_path))
        assert with_code(error.diagnostics, "P110")


class TestDeclarationSite:
    def test_a_pin_below_does_not_retarget_a_project_connection(self, tmp_path: Path) -> None:
        write_project(
            tmp_path, params=PARAM, connections={"lake": _connection("lakehouse", "${param.x}")}
        )
        write_document(
            tmp_path / "t.thread",
            {
                "config_version": "2.0",
                "sources": {"s": {"connection": "lake", "table": "t"}},
                "target": {"alias": "out.t"},
            },
        )
        weave = {"config_version": "2.0", "threads": [{"ref": "t.thread", "params": {"x": "pin"}}]}
        loaded = load_at(write_document(tmp_path / "w.weave", weave))
        assert loaded.document.children["t"].model.connections["lake"].lakehouse == "declared"
        assert with_code(loaded.diagnostics, "P122")

    def test_shadowing_the_declaration_retargets(self, tmp_path: Path) -> None:
        write_project(
            tmp_path, params=PARAM, connections={"lake": _connection("lakehouse", "${param.x}")}
        )
        loaded = load_at(_weave(tmp_path, connections={"lake": _connection("lakehouse", "Shadow")}))
        assert loaded.document.children["t"].model.connections["lake"].lakehouse == "Shadow"


class TestNamesThroughParams:
    def test_a_name_from_a_param_normalizes_like_a_literal(self, tmp_path: Path) -> None:
        write_project(
            tmp_path,
            params={"lh": {"name": "lh", "type": "string", "required": True}},
            connections={
                "lake": {"type": "onelake", "workspace": "Contoso", "lakehouse": "${param.lh}"}
            },
        )
        loaded = load_at(_weave(tmp_path), {"lh": "SalesLake"})
        thread = loaded.document.children["t"].model
        path = ConnectionRegistry(thread.connections).location("lake", None, "t")
        assert (
            path == "abfss://Contoso@onelake.dfs.fabric.microsoft.com/SalesLake.Lakehouse/Tables/t"
        )
