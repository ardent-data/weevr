"""Local Spark integration tests for RemoteSource.

These tests exercise the real Hadoop FileSystem JVM bridge against a
``file://`` URI under ``tmp_path``. They are gated behind the ``spark``
pytest marker (deselected by default — see pyproject.toml addopts).
"""

from pathlib import Path

import pytest

from weevr.config.remote import RemoteSource, make_source

pytestmark = pytest.mark.spark


def _file_uri(path: Path) -> str:
    """Convert a local path to a ``file://`` URI string."""
    return "file://" + str(path)


class TestRemoteConfigLocationFileUri:
    def test_exists_true_against_real_file(self, spark, tmp_path: Path) -> None:
        f = tmp_path / "silver.loom"
        f.write_text("config_version: '2.0'\nname: silver\n", encoding="utf-8")
        loc = RemoteSource(_file_uri(f), spark)
        assert loc.exists() is True

    def test_exists_false_against_missing_file(self, spark, tmp_path: Path) -> None:
        loc = RemoteSource(_file_uri(tmp_path / "missing.loom"), spark)
        assert loc.exists() is False

    def test_read_text_roundtrip(self, spark, tmp_path: Path) -> None:
        content = "config_version: '2.0'\nname: silver\nweaves: []\n"
        f = tmp_path / "silver.loom"
        f.write_text(content, encoding="utf-8")
        loc = RemoteSource(_file_uri(f), spark)
        assert loc.read_text() == content

    def test_read_text_missing_raises_filenotfound(self, spark, tmp_path: Path) -> None:
        loc = RemoteSource(_file_uri(tmp_path / "absent.loom"), spark)
        with pytest.raises(FileNotFoundError):
            loc.read_text()

    def test_join_then_read(self, spark, tmp_path: Path) -> None:
        sub = tmp_path / "dimensions"
        sub.mkdir()
        f = sub / "dim_customer.thread"
        f.write_text("config_version: '2.0'\n", encoding="utf-8")

        root = RemoteSource(_file_uri(tmp_path), spark)
        leaf = root.join("dimensions/dim_customer.thread")
        assert isinstance(leaf, RemoteSource)
        assert leaf.exists() is True
        assert leaf.read_text() == "config_version: '2.0'\n"

    def test_dot_dot_normalization_against_real_file(self, spark, tmp_path: Path) -> None:
        f = tmp_path / "silver.loom"
        f.write_text("name: silver\n", encoding="utf-8")
        sub = RemoteSource(_file_uri(tmp_path / "sub"), spark)
        # Normalized join walks back up to silver.loom.
        leaf = sub.join("../silver.loom")
        assert leaf.exists() is True
        assert leaf.read_text() == "name: silver\n"

    def test_make_location_with_file_uri(self, spark, tmp_path: Path) -> None:
        f = tmp_path / "x.thread"
        f.write_text("hello: world\n", encoding="utf-8")
        loc = make_source(_file_uri(f), spark)
        assert isinstance(loc, RemoteSource)
        assert loc.read_text() == "hello: world\n"


class TestRemoteListing:
    """Remote sources list their files through Hadoop, like a local tree."""

    def _tree(self, root: Path) -> Path:
        (root / "threads").mkdir(parents=True)
        (root / ".weevr").mkdir()
        (root / "threads" / "a.thread").write_text("x", encoding="utf-8")
        (root / ".weevr" / "skip.thread").write_text("x", encoding="utf-8")
        (root / "weevr.yaml").write_text("x", encoding="utf-8")
        return root

    def test_list_files_matches_local(self, spark, tmp_path: Path) -> None:
        from weevr.config.sources import LocalSource

        root = self._tree(tmp_path / "p")
        remote = RemoteSource(_file_uri(root), spark)
        assert sorted(remote.list_files()) == sorted(LocalSource(root).list_files())
        assert sorted(remote.list_files()) == ["threads/a.thread", "weevr.yaml"]

    def test_discovery_matches_local(self, spark, tmp_path: Path) -> None:
        from documents import write_document, write_project
        from weevr.config import discover_documents

        root = write_project(tmp_path / "p")
        write_document(root / "main.loom", 'config_version: "2.0"\n')
        remote = RemoteSource(_file_uri(root), spark)
        assert discover_documents(remote) == discover_documents(root)


class TestRemoteWarps:
    """Warps resolve from a remote project, and auto warps there fail at load (C493)."""

    def _tree(self, root: Path, target: dict[str, str]) -> Path:
        from documents import thread_body, write_document, write_project

        write_project(root)
        (root / "threads").mkdir()
        write_document(root / "threads" / "a.thread", thread_body(target=target))
        write_document(
            root / "threads" / "dim_customer.warp",
            'kind: warp\nconfig_version: "2.0"\ncolumns:\n  - name: remote\n    type: string\n',
        )
        return root

    def test_discovered_warp_from_remote(self, spark, tmp_path: Path) -> None:
        from weevr.config import load_config

        root = self._tree(tmp_path / "p", {"alias": "gold.dim_customer"})
        src = RemoteSource(_file_uri(root), spark)
        thread = load_config(src.join("threads/a.thread"), project_root=src)
        binding = thread.warp_binding  # type: ignore[union-attr]
        assert binding is not None and binding.warp is not None
        assert binding.warp.columns[0].name == "remote"
        assert binding.warp_file == _file_uri(root / "threads" / "dim_customer.warp")

    def test_auto_warp_on_remote_is_c493(self, spark, tmp_path: Path) -> None:
        from weevr.config import load_config
        from weevr.errors import ConfigError

        root = self._tree(tmp_path / "p", {"alias": "gold.dim_customer", "warp_mode": "auto"})
        src = RemoteSource(_file_uri(root), spark)
        with pytest.raises(ConfigError) as exc_info:
            load_config(src.join("threads/a.thread"), project_root=src)
        assert "C493" in [d.code for d in exc_info.value.diagnostics]
