"""Physical locations of every connection-bearing node, pinned before the registry.

The fixture project ``fixtures/connections.weevr`` declares connections at the
project, loom, weave and thread tiers, with shadowing at each, and references them
from thread sources, targets, exports, loom and weave lookups, a loom column set and
the run store. The golden maps each node to the physical location it resolves to:
an ``abfss://`` path for a connection form, the alias or path as given otherwise.

Each scope resolves with the connections it sees: a thread its own merged view, a
loom or weave its own declarations over the enclosing tiers' and the project's, the
run store the project's. These goldens are the "byte-identical" contract for the
connection registry: the walker may change how it resolves, the golden may not.

Set ``WEEVR_UPDATE_GOLDENS=1`` to rewrite the golden after an intended change.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from weevr.config import load_resolved
from weevr.config.connection_registry import ConnectionRegistry
from weevr.config.document import ResolvedDocument
from weevr.config.inheritance import merge_connections
from weevr.config.run_store import resolve_run_store
from weevr.config.sources import LocalSource
from weevr.engine.planner import build_producer_map
from weevr.model import Thread
from weevr.model.connection import OneLakeConnection

PROJECT = Path(__file__).parent / "fixtures" / "connections.weevr"
GOLDEN = Path(__file__).parent / "goldens" / "connection_paths" / "connections.weevr.json"

Connections = Mapping[str, OneLakeConnection] | None


def _location(node: Any, connections: Connections) -> str | None:
    """The physical location a source-, target- or export-like node resolves to."""
    connection = getattr(node, "connection", None)
    if connection:
        return ConnectionRegistry(connections).location(
            connection, node.schema_override, node.table
        )
    return getattr(node, "alias", None) or getattr(node, "path", None)


def _registry_locations(
    prefix: str, model: Any, connections: Connections, found: dict[str, str | None]
) -> None:
    """Locations of a loom's or weave's own lookups and column sets."""
    for name, lookup in sorted((model.lookups or {}).items()):
        found[f"{prefix}/lookups/{name}"] = _location(lookup.source, connections)
    for name, column_set in sorted((model.column_sets or {}).items()):
        found[f"{prefix}/column_sets/{name}"] = _location(column_set.source, connections)


def _thread_locations(prefix: str, thread: Thread, found: dict[str, str | None]) -> None:
    """Locations of a thread's sources, target and exports, with its own view."""
    for alias, source in sorted(thread.sources.items()):
        found[f"{prefix}/sources/{alias}"] = _location(source, thread.connections)
    found[f"{prefix}/target"] = _location(thread.target, thread.connections)
    for export in thread.exports or []:
        found[f"{prefix}/exports/{export.name}"] = _location(export, thread.connections)


def _walk(document: ResolvedDocument) -> dict[str, str | None]:
    """Every connection-bearing node of a loom tree and the location it resolves to."""
    found: dict[str, str | None] = {}
    project = document.project_connections
    loom = document.model
    loom_view = merge_connections(project, loom.connections)
    _registry_locations(f"loom:{document.name}", loom, loom_view, found)
    for weave_name, weave_doc in document.children.items():
        weave = weave_doc.model
        weave_view = merge_connections(project, loom.connections, weave.connections)
        _registry_locations(f"weave:{weave_name}", weave, weave_view, found)
        for thread_name, thread_doc in weave_doc.children.items():
            assert isinstance(thread_doc.model, Thread)
            _thread_locations(f"thread:{thread_name}", thread_doc.model, found)
    assert document.project is not None
    store = resolve_run_store(document.project, LocalSource(PROJECT), connections=project)
    found["run_store/base"] = store.base if store is not None else None
    return found


def _masked(found: dict[str, str | None]) -> dict[str, str | None]:
    """Mask the checkout-specific project root."""
    root = str(PROJECT)
    return {k: v.replace(root, "<root>") if v else v for k, v in found.items()}


def test_connection_paths_match_golden() -> None:
    loaded = load_resolved(PROJECT / "nightly.loom", project_root=PROJECT)
    actual = _masked(_walk(loaded.document))
    if os.environ.get("WEEVR_UPDATE_GOLDENS") == "1":
        GOLDEN.parent.mkdir(parents=True, exist_ok=True)
        GOLDEN.write_text(json.dumps(actual, indent=2, sort_keys=True) + "\n")
    assert GOLDEN.exists(), f"missing golden {GOLDEN.name}; set WEEVR_UPDATE_GOLDENS=1"
    assert actual == json.loads(GOLDEN.read_text())


def _thread(target: dict[str, Any], connections: dict[str, Any] | None = None) -> Thread:
    """A minimal thread writing ``target``."""
    body: dict[str, Any] = {
        "name": "t",
        "config_version": "2.0",
        "sources": {"s": {"type": "delta", "alias": "ref.src"}},
        "target": target,
    }
    if connections is not None:
        body["connections"] = connections
    return Thread.model_validate(body)


class TestEdgeOutputs:
    """How callers react when a connection can't be resolved, pinned consumer-side."""

    def test_planner_leaves_an_unresolvable_target_out(self) -> None:
        # No edge and no error: the writer simply drops out of dependency inference.
        thread = _thread({"connection": "missing", "table": "out"})
        assert build_producer_map({"t": thread}) == {}

    def test_planner_maps_a_resolvable_connection_target(self) -> None:
        ws, lh = "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"
        lake = {"type": "onelake", "workspace": ws, "lakehouse": lh}
        thread = _thread({"connection": "lake", "table": "out"}, {"lake": lake})
        assert build_producer_map({"t": thread}) == {
            f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Tables/out": ["t"]
        }

    def test_undefined_connection_is_r201(self) -> None:
        with pytest.raises(ValueError) as exc_info:
            ConnectionRegistry().location("missing", None, "t")
        assert exc_info.value.diagnostics[0].code == "R201"  # type: ignore[attr-defined]
