"""Warps over every source kind, and the read-only rule for auto-generated warps."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from documents import parts_from_tree, thread_body, weave_body, write_document, write_project
from weevr.config import ConfigSource, InMemorySource, LocalSource, load_config
from weevr.errors import ConfigError
from weevr.model import Thread, Weave

_WARP = 'kind: warp\nconfig_version: "2.0"\ncolumns:\n  - name: {col}\n    type: string\n'


def _tree(tmp_path: Path, target: dict[str, Any]) -> Path:
    root = write_project(tmp_path / "p")
    (root / "threads").mkdir()
    write_document(root / "threads" / "a.thread", thread_body(target=target))
    write_document(root / "threads" / "dim_customer.warp", _WARP.format(col="in_thread_dir"))
    write_document(root / "named.warp", _WARP.format(col="named_at_root"))
    write_document(root / "main.weave", weave_body([{"ref": "threads/a.thread"}]))
    return root


def _thread(src: ConfigSource) -> Thread:
    thread = load_config(src.join("threads/a.thread"), project_root=src)
    assert isinstance(thread, Thread)
    return thread


def _codes(exc: ConfigError) -> list[str]:
    return [d.code for d in exc.diagnostics]


class TestResolutionAcrossSources:
    """Named and auto-discovered warps resolve the same from local and in-memory sources."""

    @pytest.mark.parametrize(
        ("target", "column", "file"),
        [
            ({"alias": "gold.dim_customer"}, "in_thread_dir", "threads/dim_customer.warp"),
            ({"alias": "gold.other", "warp": "named"}, "named_at_root", "named.warp"),
        ],
    )
    def test_same_warp_from_folder_and_parts(
        self, tmp_path: Path, target: dict[str, Any], column: str, file: str
    ) -> None:
        root = _tree(tmp_path, target)
        local = _thread(LocalSource(root)).warp_binding
        memory = _thread(InMemorySource(parts_from_tree(root))).warp_binding
        assert local is not None and memory is not None
        assert local.warp == memory.warp
        assert local.warp is not None and local.warp.columns[0].name == column
        assert local.warp_file == str(root / file)
        assert memory.warp_file == f"memory:/{file}"


class TestAutoWarpOnReadOnlySources:
    """warp_mode: auto needs a writable tree; anywhere else it fails at load (C493)."""

    def test_in_memory_auto_warp_is_c493(self, tmp_path: Path) -> None:
        root = _tree(tmp_path, {"alias": "gold.dim_customer", "warp_mode": "auto"})
        src = InMemorySource(parts_from_tree(root))
        with pytest.raises(ConfigError) as exc_info:
            load_config(src.join("threads/a.thread"), project_root=src)
        assert "C493" in _codes(exc_info.value)

    def test_local_auto_warp_loads(self, tmp_path: Path) -> None:
        root = _tree(tmp_path, {"alias": "gold.dim_customer", "warp_mode": "auto"})
        binding = _thread(LocalSource(root)).warp_binding
        assert binding is not None and binding.writable is True

    def test_adding_columns_without_auto_warp_loads_from_memory(self, tmp_path: Path) -> None:
        root = _tree(tmp_path, {"alias": "gold.dim_customer", "drift": {"columns": "add"}})
        src = InMemorySource(parts_from_tree(root))
        weave = load_config(src.join("main.weave"), project_root=src)
        assert isinstance(weave, Weave)


class TestOrphanWarps:
    """``find_orphan_warps`` lists .warp files no thread in the project can use."""

    def _project(self, tmp_path: Path) -> Path:
        root = write_project(tmp_path / "p")
        (root / "threads").mkdir()
        (root / ".weevr").mkdir()
        write_document(root / "threads" / "a.thread", thread_body(alias="gold.dim_customer"))
        write_document(
            root / "threads" / "b.thread", thread_body(target={"alias": "gold.b", "warp": "named"})
        )
        write_document(
            root / "inline.weave",
            weave_body([{"name": "c", **thread_body(alias="gold.inline_t")}]),
        )
        for name in ("threads/dim_customer.warp", "named.warp", "inline_t.warp", "stray.warp"):
            write_document(root / name, _WARP.format(col="x"))
        write_document(root / ".weevr" / "hidden.warp", _WARP.format(col="x"))
        return root

    @pytest.mark.parametrize("container", ["folder", "parts"])
    def test_only_unmatched_warps_are_orphans(self, tmp_path: Path, container: str) -> None:
        from weevr.config.warp import find_orphan_warps

        root = self._project(tmp_path)
        src = LocalSource(root) if container == "folder" else InMemorySource(parts_from_tree(root))
        assert find_orphan_warps(src) == ["stray.warp"]

    def test_unreadable_thread_is_skipped(self, tmp_path: Path) -> None:
        from weevr.config.warp import find_orphan_warps

        root = self._project(tmp_path)
        (root / "threads" / "broken.thread").write_text("kind: thread\nsources: [\n")
        assert find_orphan_warps(LocalSource(root)) == ["stray.warp"]
