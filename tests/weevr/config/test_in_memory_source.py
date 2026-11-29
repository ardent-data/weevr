"""In-memory sources: load a project from a part map or a Fabric item definition."""

from __future__ import annotations

import base64
from pathlib import Path

import pytest

from documents import (
    item_definition,
    parts_from_tree,
    thread_body,
    weave_body,
    write_document,
    write_project,
)
from weevr.config import (
    InMemorySource,
    discover_documents,
    load_config,
    load_resolved,
    param_manifest,
    resolve_run_store,
)
from weevr.config.root import read_project
from weevr.errors import ConfigError, ConfigLocationError
from weevr.model import Thread, Weave


def _codes(exc: ConfigError) -> list[str]:
    return [d.code for d in exc.diagnostics]


def _tree(tmp_path: Path) -> Path:
    root = write_project(tmp_path / "p")
    (root / "threads").mkdir()
    write_document(root / "threads" / "a.thread", thread_body())
    write_document(root / "main.weave", weave_body([{"ref": "threads/a.thread"}]))
    return root


class TestSource:
    """The source addresses and reads parts like files."""

    def test_kind_and_writable(self) -> None:
        src = InMemorySource({"a.thread": b"x"})
        assert src.kind == "in_memory"
        assert src.writable is False

    def test_join_read_and_missing(self) -> None:
        src = InMemorySource({"threads/a.thread": b"hello"})
        leaf = src.join("threads/./sub/../a.thread")
        assert leaf.read_text() == "hello"
        assert leaf.exists()
        assert leaf.name == "a.thread" and leaf.stem == "a" and leaf.suffix == ".thread"
        assert leaf.parent.join("a.thread").read_text() == "hello"
        assert src.join("threads").exists()
        assert not src.join("nope.thread").exists()
        with pytest.raises(FileNotFoundError):
            src.join("nope.thread").read_text()

    def test_join_escaping_root_is_c303(self) -> None:
        with pytest.raises(ConfigLocationError) as exc_info:
            InMemorySource({"a.thread": b"x"}).join("../a.thread")
        assert _codes(exc_info.value) == ["C303"]

    def test_absolute_join_is_c311(self) -> None:
        with pytest.raises(ConfigLocationError) as exc_info:
            InMemorySource({"a.thread": b"x"}).join("/a.thread")
        assert _codes(exc_info.value) == ["C311"]

    def test_list_files_skips_dot_dirs(self) -> None:
        src = InMemorySource(
            {"a.thread": b"", ".weevr/x": b"", "t/b.thread": b"", ".platform": b""}
        )
        assert sorted(src.list_files()) == [".platform", "a.thread", "t/b.thread"]
        assert sorted(src.join("t").list_files()) == ["b.thread"]

    def test_containment_and_sibling(self) -> None:
        src = InMemorySource({"t/a.thread": b""})
        leaf = src.join("t/a.thread")
        assert leaf.is_relative_to(src)
        assert not leaf.is_relative_to(InMemorySource({"t/a.thread": b""}))
        assert src.sibling(str(leaf)) == leaf

    def test_parts_are_copied(self) -> None:
        parts = {"a.thread": b"one"}
        src = InMemorySource(parts)
        parts["a.thread"] = b"two"
        assert src.join("a.thread").read_text() == "one"


class TestItemDefinition:
    """``from_item_definition`` decodes Fabric's documented part shape."""

    def test_decodes_parts(self) -> None:
        src = InMemorySource.from_item_definition(item_definition({"a/b.thread": b"x: 1"}))
        assert src.join("a/b.thread").read_text() == "x: 1"

    @pytest.mark.parametrize(
        "part",
        [
            {"payload": "eA==", "payloadType": "InlineBase64"},
            {"path": "a.thread", "payloadType": "InlineBase64"},
            {"path": "a.thread", "payload": "not base64!", "payloadType": "InlineBase64"},
            {"path": "a.thread", "payload": "eA==", "payloadType": "SomethingElse"},
            {"path": "a.thread", "payload": "eA=="},
            {"path": "/a.thread", "payload": "eA==", "payloadType": "InlineBase64"},
            {"path": "../a.thread", "payload": "eA==", "payloadType": "InlineBase64"},
            "not a mapping",
        ],
    )
    def test_malformed_part_is_c008(self, part: object) -> None:
        with pytest.raises(ConfigError) as exc_info:
            InMemorySource.from_item_definition([part])  # type: ignore[list-item]
        assert _codes(exc_info.value) == ["C008"]

    def test_duplicate_path_is_c008(self) -> None:
        payload = base64.b64encode(b"x").decode()
        part = {"path": "a.thread", "payload": payload, "payloadType": "InlineBase64"}
        with pytest.raises(ConfigError) as exc_info:
            InMemorySource.from_item_definition([part, dict(part)])
        assert _codes(exc_info.value) == ["C008"]


class TestLoading:
    """The core load APIs work from a part map with no files on disk."""

    def test_load_config_from_parts(self, tmp_path: Path) -> None:
        src = InMemorySource(parts_from_tree(_tree(tmp_path)))
        weave = load_config(src.join("main.weave"), project_root=src)
        assert isinstance(weave, Weave)
        thread = load_config(src.join("threads/a.thread"), project_root=src)
        assert isinstance(thread, Thread)

    def test_load_resolved_and_manifest_from_parts(self, tmp_path: Path) -> None:
        src = InMemorySource(parts_from_tree(_tree(tmp_path)))
        loaded = load_resolved(src.join("main.weave"), project_root=src)
        assert loaded.config_type == "weave"
        assert param_manifest(src.join("main.weave"), project_root=src).kind == "weave"

    def test_missing_reference_names_the_part(self, tmp_path: Path) -> None:
        root = write_project(tmp_path / "p")
        write_document(root / "main.weave", weave_body([{"ref": "threads/gone.thread"}]))
        src = InMemorySource(parts_from_tree(root))
        with pytest.raises(ConfigError) as exc_info:
            load_config(src.join("main.weave"), project_root=src)
        assert "threads/gone.thread" in str(exc_info.value)

    @pytest.mark.parametrize(
        "extra",
        [
            {"sources": {"s": {"type": "csv", "path": "data/in.csv"}}},
            {"lookups": {"l": {"source": {"type": "csv", "path": "data/l.csv"}}}},
        ],
    )
    def test_relative_data_path_is_c314(self, tmp_path: Path, extra: dict) -> None:
        root = write_project(tmp_path / "p")
        write_document(root / "a.thread", thread_body(**extra))
        src = InMemorySource(parts_from_tree(root))
        with pytest.raises(ConfigError) as exc_info:
            load_config(src.join("a.thread"), project_root=src)
        assert "C314" in _codes(exc_info.value)

    @pytest.mark.parametrize("path", ["/abs/in.csv", "abfss://ws@host/lh/Files/in.csv"])
    def test_absolute_data_paths_load(self, tmp_path: Path, path: str) -> None:
        root = write_project(tmp_path / "p")
        body = thread_body(sources={"s": {"type": "csv", "path": path}})
        write_document(root / "a.thread", body)
        src = InMemorySource(parts_from_tree(root))
        thread = load_config(src.join("a.thread"), project_root=src)
        assert isinstance(thread, Thread)
        assert thread.sources["s"].path == path

    def test_project_discovery_and_run_store(self, tmp_path: Path) -> None:
        root = _tree(tmp_path)
        src = InMemorySource(parts_from_tree(root))
        assert discover_documents(src) == discover_documents(root)
        project = read_project(src)
        assert project is not None
        assert resolve_run_store(project, src) is None

    def test_loading_writes_nothing(self, tmp_path: Path, monkeypatch) -> None:
        src = InMemorySource(parts_from_tree(_tree(tmp_path)))

        def _no_write(*_a, **_k):
            raise AssertionError("in-memory load wrote to disk")

        import tempfile

        for name in ("mkstemp", "mkdtemp", "NamedTemporaryFile", "TemporaryDirectory"):
            monkeypatch.setattr(tempfile, name, _no_write)
        monkeypatch.setattr(Path, "write_text", _no_write)
        monkeypatch.setattr(Path, "write_bytes", _no_write)
        load_resolved(src.join("main.weave"), project_root=src)
