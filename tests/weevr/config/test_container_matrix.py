"""Container matrix: one project resolves identically from every container.

The same documents loaded from a folder tree, a part map and a decoded Fabric
item definition must give the same hydrated models, diagnostics, param
manifest and discovered documents. A difference means some code branches on
where a document came from.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from documents import (
    item_definition,
    lake_connection,
    loom_body,
    parts_from_tree,
    string_spec,
    thread_body,
    weave_body,
    write_document,
    write_project,
)
from weevr.config import (
    ConfigSource,
    InMemorySource,
    LocalSource,
    discover_documents,
    load_resolved,
    param_manifest,
)

_WARP = 'kind: warp\nconfig_version: "2.0"\ncolumns:\n  - name: id\n    type: string\n'


def _project(tmp_path: Path) -> Path:
    root = write_project(
        tmp_path / "proj",
        params={"region": string_spec("region", required=False, default="emea")},
        connections={"lake": lake_connection("ws-1")},
    )
    (root / "threads").mkdir()
    (root / "weaves").mkdir()
    write_document(
        root / "threads" / "orders.thread",
        thread_body(alias="gold.orders_${param.region}"),
    )
    write_document(
        root / "threads" / "customers.thread",
        thread_body(target={"connection": "lake", "table": "customers"}),
    )
    write_document(root / "threads" / "customers.warp", _WARP)
    write_document(
        root / "weaves" / "sales.weave",
        weave_body([{"ref": "threads/orders.thread"}, {"ref": "threads/customers.thread"}]),
    )
    write_document(root / "main.loom", loom_body([{"ref": "weaves/sales.weave"}]))
    return root


def _containers(root: Path) -> dict[str, ConfigSource]:
    parts = parts_from_tree(root)
    return {
        "folder": LocalSource(root),
        "parts": InMemorySource(parts),
        "item_definition": InMemorySource.from_item_definition(item_definition(parts)),
    }


def _normalize(value: Any, root: ConfigSource) -> Any:
    """Strip the container's root from every string, so paths compare root-relative."""
    prefix = str(root).rstrip("/") + "/"
    if isinstance(value, str):
        return value.replace(prefix, "")
    if isinstance(value, dict):
        return {k: _normalize(v, root) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_normalize(v, root) for v in value]
    return value


def _thread(thread: Any) -> dict[str, Any]:
    """A thread's model plus its warp binding, which the model dump leaves out.

    ``writable`` is left out on purpose: it differs by container (only local
    trees are writable).
    """
    binding = thread.warp_binding
    return {
        "model": thread.model_dump(mode="json"),
        "warp": None
        if binding is None
        else {
            "warp": None if binding.warp is None else binding.warp.model_dump(mode="json"),
            "warp_file": binding.warp_file,
            "thread_dir": binding.thread_dir,
        },
    }


def _snapshot(root: ConfigSource) -> dict[str, Any]:
    loaded = load_resolved(root.join("main.loom"), project_root=root, runtime_params={})
    threads = {
        weave: {name: _thread(t) for name, t in ts.items()}
        for weave, ts in loaded.document.weave_threads().items()
    }
    manifest = param_manifest(root.join("main.loom"), project_root=root)
    return _normalize(
        {
            "model": loaded.model.model_dump(mode="json"),
            "threads": threads,
            "diagnostics": sorted(d.code for d in loaded.diagnostics),
            "manifest": [(p.name, p.type, p.required, p.default) for p in manifest.declared],
            "documents": list(discover_documents(root)),
        },
        root,
    )


@pytest.fixture
def snapshots(tmp_path: Path) -> dict[str, dict[str, Any]]:
    return {name: _snapshot(src) for name, src in _containers(_project(tmp_path)).items()}


@pytest.mark.parametrize("container", ["parts", "item_definition"])
def test_container_matches_folder(snapshots: dict[str, dict[str, Any]], container: str) -> None:
    assert snapshots[container] == snapshots["folder"]


def test_matrix_project_exercises_the_features(snapshots: dict[str, dict[str, Any]]) -> None:
    """Guard against a fixture that silently stops covering what the matrix is for."""
    folder = snapshots["folder"]
    threads = folder["threads"]["sales"]
    assert threads["orders"]["model"]["target"]["alias"] == "gold.orders_emea"
    assert threads["customers"]["model"]["target"]["connection"] == "lake"
    assert threads["customers"]["warp"]["warp_file"] == "threads/customers.warp"
    assert threads["orders"]["warp"]["warp"] is None
    assert [p[0] for p in folder["manifest"]] == ["region"]
    assert {d.path for d in folder["documents"]} >= {"threads/customers.warp", "weevr.yaml"}
