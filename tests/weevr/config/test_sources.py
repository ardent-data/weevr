"""Unit tests for the ConfigSource abstraction."""

from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from weevr.config.remote import RemoteSource
from weevr.config.remote import make_source as make_engine_source
from weevr.config.sources import (
    ConfigSource,
    LocalSource,
    UriSource,
    _normalize_uri_path,
    _split_scheme,
    make_source,
)

# ---------------------------------------------------------------------------
# LocalSource
# ---------------------------------------------------------------------------


class TestLocalSource:
    def test_join_relative(self, tmp_path: Path) -> None:
        loc = LocalSource(tmp_path)
        joined = loc.join("foo/bar.thread")
        assert isinstance(joined, LocalSource)
        assert joined.path == tmp_path / "foo" / "bar.thread"

    def test_join_rejects_absolute(self, tmp_path: Path) -> None:
        loc = LocalSource(tmp_path)
        with pytest.raises(ValueError, match="absolute"):
            loc.join("/etc/passwd")

    def test_exists_true(self, tmp_path: Path) -> None:
        f = tmp_path / "x.yaml"
        f.write_text("a: 1")
        assert LocalSource(f).exists() is True

    def test_exists_false(self, tmp_path: Path) -> None:
        assert LocalSource(tmp_path / "missing").exists() is False

    def test_read_text_roundtrip(self, tmp_path: Path) -> None:
        f = tmp_path / "x.yaml"
        f.write_text("hello: world\n", encoding="utf-8")
        assert LocalSource(f).read_text() == "hello: world\n"

    def test_read_text_missing_raises_filenotfound(self, tmp_path: Path) -> None:
        with pytest.raises(FileNotFoundError):
            LocalSource(tmp_path / "missing.yaml").read_text()

    def test_is_relative_to_positive(self, tmp_path: Path) -> None:
        child = tmp_path / "sub" / "leaf.thread"
        child.parent.mkdir(parents=True)
        child.write_text("x: 1")
        assert LocalSource(child).is_relative_to(LocalSource(tmp_path)) is True

    def test_is_relative_to_negative(self, tmp_path: Path) -> None:
        other = tmp_path / "other"
        other.mkdir()
        leaf = tmp_path / "leaf.thread"
        leaf.write_text("x: 1")
        assert LocalSource(leaf).is_relative_to(LocalSource(other)) is False

    def test_is_relative_to_traversal_escape(self, tmp_path: Path) -> None:
        # ../ that walks outside tmp_path resolves to a path that is not
        # relative to tmp_path.
        outside = tmp_path / "sub" / ".." / ".." / "outside.thread"
        # Note: don't need to actually create the file; resolve() works
        # symbolically.
        loc = LocalSource(outside)
        assert loc.is_relative_to(LocalSource(tmp_path)) is False

    def test_is_relative_to_cross_type(self, tmp_path: Path) -> None:
        # Mixing local and remote always returns False.
        local = LocalSource(tmp_path)
        remote = RemoteSource("abfss://w@h/lh/Files/proj", spark=MagicMock())
        assert local.is_relative_to(remote) is False

    def test_name_stem_suffix_parent(self, tmp_path: Path) -> None:
        loc = LocalSource(tmp_path / "sub" / "silver.loom")
        assert loc.name == "silver.loom"
        assert loc.stem == "silver"
        assert loc.suffix == ".loom"
        parent = loc.parent
        assert isinstance(parent, LocalSource)
        assert parent.path == tmp_path / "sub"

    def test_str_and_fspath(self, tmp_path: Path) -> None:
        loc = LocalSource(tmp_path / "x.thread")
        assert str(loc) == str(tmp_path / "x.thread")
        # __fspath__ works with os.fspath
        import os

        assert os.fspath(loc) == str(loc)

    def test_equality_and_hash(self, tmp_path: Path) -> None:
        a = LocalSource(tmp_path / "x")
        b = LocalSource(tmp_path / "x")
        c = LocalSource(tmp_path / "y")
        assert a == b
        assert a != c
        assert hash(a) == hash(b)


# ---------------------------------------------------------------------------
# URI normalization helpers
# ---------------------------------------------------------------------------


class TestSplitScheme:
    def test_simple(self) -> None:
        assert _split_scheme("abfss://workspace@host/lh/Files") == (
            "abfss://",
            "workspace@host/lh/Files",
        )

    def test_file_uri(self) -> None:
        assert _split_scheme("file:///tmp/x.thread") == ("file://", "/tmp/x.thread")

    def test_no_scheme_raises(self) -> None:
        with pytest.raises(ValueError, match="Not a URI"):
            _split_scheme("/tmp/x.thread")


class TestNormalizeUriPath:
    def test_simple_path(self) -> None:
        assert _normalize_uri_path("workspace@host/lh/Files/proj") == (
            "workspace@host/lh/Files/proj"
        )

    def test_dot_segments_removed(self) -> None:
        assert _normalize_uri_path("workspace@host/lh/./Files/./proj") == (
            "workspace@host/lh/Files/proj"
        )

    def test_double_dot_segments_resolved(self) -> None:
        assert _normalize_uri_path("workspace@host/lh/Files/sub/../proj") == (
            "workspace@host/lh/Files/proj"
        )

    def test_double_dot_above_authority_raises(self) -> None:
        with pytest.raises(ValueError, match="escapes"):
            _normalize_uri_path("workspace@host/../escape")

    def test_authority_preserved(self) -> None:
        # First segment must never be normalized — it's container@host.
        out = _normalize_uri_path("ws@host/x/../y")
        assert out.startswith("ws@host/")

    def test_trailing_slash_preserved(self) -> None:
        assert _normalize_uri_path("ws@host/lh/").endswith("/")

    def test_trailing_slash_dropped_at_authority_root(self) -> None:
        # Normalization that collapses the path back to the bare authority
        # discards the trailing slash — at the authority root the slash
        # carries no information.
        assert _normalize_uri_path("ws@host/lh/../") == "ws@host"

    def test_empty_segments_collapsed(self) -> None:
        assert _normalize_uri_path("ws@host/lh//Files") == "ws@host/lh/Files"


# ---------------------------------------------------------------------------
# RemoteSource — name/stem/suffix/parent (no JVM needed)
# ---------------------------------------------------------------------------


class TestRemoteSourcePureString:
    URI = "abfss://workspace@onelake.dfs.fabric.microsoft.com/lh/Files/proj.weevr/silver.loom"

    def test_str_preserves_double_slash(self) -> None:
        # Regression for the original bug: str() must contain abfss:// not abfss:/.
        loc = RemoteSource(self.URI, spark=MagicMock())
        assert "abfss://" in str(loc)
        assert "abfss:/w" not in str(loc)

    def test_name(self) -> None:
        loc = RemoteSource(self.URI, spark=MagicMock())
        assert loc.name == "silver.loom"

    def test_stem(self) -> None:
        loc = RemoteSource(self.URI, spark=MagicMock())
        assert loc.stem == "silver"

    def test_suffix(self) -> None:
        loc = RemoteSource(self.URI, spark=MagicMock())
        assert loc.suffix == ".loom"

    def test_parent(self) -> None:
        loc = RemoteSource(self.URI, spark=MagicMock())
        parent = loc.parent
        assert isinstance(parent, RemoteSource)
        assert str(parent).endswith("/proj.weevr")
        assert "abfss://" in str(parent)

    def test_parent_at_authority_root(self) -> None:
        loc = RemoteSource("abfss://ws@host", spark=MagicMock())
        parent = loc.parent
        assert str(parent) == "abfss://ws@host"

    def test_constructor_rejects_non_uri(self) -> None:
        with pytest.raises(ValueError, match="requires a URI"):
            RemoteSource("/tmp/x.thread", spark=MagicMock())


class TestRemoteSourceJoin:
    URI = "abfss://workspace@onelake.dfs.fabric.microsoft.com/lh/Files/proj.weevr"

    def test_join_simple(self) -> None:
        loc = RemoteSource(self.URI, spark=MagicMock())
        joined = loc.join("silver.loom")
        assert str(joined) == self.URI + "/silver.loom"
        # Critical: double slash preserved.
        assert "abfss://" in str(joined)

    def test_join_with_subdir(self) -> None:
        loc = RemoteSource(self.URI, spark=MagicMock())
        joined = loc.join("dimensions/dim_customer.thread")
        assert str(joined).endswith("/dimensions/dim_customer.thread")

    def test_join_normalizes_dot_dot(self) -> None:
        loc = RemoteSource(self.URI + "/sub", spark=MagicMock())
        joined = loc.join("../silver.loom")
        assert str(joined) == self.URI + "/silver.loom"

    def test_join_rejects_absolute_path(self) -> None:
        loc = RemoteSource(self.URI, spark=MagicMock())
        with pytest.raises(ValueError, match="absolute"):
            loc.join("/etc/passwd")

    def test_join_rejects_uri(self) -> None:
        loc = RemoteSource(self.URI, spark=MagicMock())
        with pytest.raises(ValueError, match="absolute URI"):
            loc.join("abfss://other@host/x")

    def test_join_traversal_above_authority_raises(self) -> None:
        loc = RemoteSource(self.URI, spark=MagicMock())
        with pytest.raises(ValueError, match="escapes"):
            loc.join("../../../../../../../etc/passwd")


class TestRemoteSourceIsRelativeTo:
    BASE = "abfss://ws@host/lh/Files/proj.weevr"

    def test_positive(self) -> None:
        spark = MagicMock()
        base = RemoteSource(self.BASE, spark)
        child = RemoteSource(self.BASE + "/silver.loom", spark)
        assert child.is_relative_to(base) is True

    def test_self(self) -> None:
        spark = MagicMock()
        base = RemoteSource(self.BASE, spark)
        assert base.is_relative_to(base) is True

    def test_different_authority(self) -> None:
        spark = MagicMock()
        base = RemoteSource(self.BASE, spark)
        other = RemoteSource("abfss://other@host/lh/Files/proj.weevr", spark)
        assert other.is_relative_to(base) is False

    def test_different_scheme(self) -> None:
        spark = MagicMock()
        base = RemoteSource(self.BASE, spark)
        other = RemoteSource("file://" + self.BASE.split("://", 1)[1], spark)
        assert other.is_relative_to(base) is False

    def test_sibling_prefix_not_a_match(self) -> None:
        # A path that shares a prefix string but is a sibling, not a child.
        spark = MagicMock()
        base = RemoteSource(self.BASE, spark)
        sibling = RemoteSource(self.BASE + "-evil/silver.loom", spark)
        assert sibling.is_relative_to(base) is False

    def test_cross_type_returns_false(self, tmp_path: Path) -> None:
        spark = MagicMock()
        remote = RemoteSource(self.BASE, spark)
        assert remote.is_relative_to(LocalSource(tmp_path)) is False


# ---------------------------------------------------------------------------
# RemoteSource — JVM bridge with mocks
# ---------------------------------------------------------------------------


def _make_mock_spark_with_jvm() -> tuple[MagicMock, MagicMock, MagicMock]:
    """Construct a mock SparkSession with the minimum JVM surface area.

    Returns:
        Tuple of (spark mock, fs mock, jvm mock) so individual tests can
        override behavior.
    """
    spark = MagicMock(name="spark")
    jvm = MagicMock(name="jvm")
    spark._jvm = jvm
    spark._jsc = MagicMock(name="jsc")
    spark._jsc.hadoopConfiguration.return_value = MagicMock(name="hadoopConf")

    # The Path constructor and FileSystem.get chain.
    hpath = MagicMock(name="hadoopPath")
    jvm.org.apache.hadoop.fs.Path.return_value = hpath

    fs = MagicMock(name="filesystem")
    hpath.getFileSystem.return_value = fs

    return spark, fs, jvm


class TestRemoteSourceExists:
    URI = "abfss://ws@host/lh/Files/proj.weevr/silver.loom"

    def test_exists_true(self) -> None:
        spark, fs, _ = _make_mock_spark_with_jvm()
        fs.exists.return_value = True
        loc = RemoteSource(self.URI, spark)
        assert loc.exists() is True
        fs.exists.assert_called_once()

    def test_exists_false(self) -> None:
        spark, fs, _ = _make_mock_spark_with_jvm()
        fs.exists.return_value = False
        loc = RemoteSource(self.URI, spark)
        assert loc.exists() is False

    def test_exists_jvm_error_wrapped(self) -> None:
        spark, fs, _ = _make_mock_spark_with_jvm()
        fs.exists.side_effect = RuntimeError("py4j boom")
        loc = RemoteSource(self.URI, spark)
        with pytest.raises(OSError, match="Failed to check existence"):
            loc.exists()


class TestRemoteSourceReadText:
    URI = "abfss://ws@host/lh/Files/proj.weevr/silver.loom"

    def test_read_text_happy_path(self) -> None:
        spark, fs, jvm = _make_mock_spark_with_jvm()
        fs.exists.return_value = True
        stream = MagicMock(name="inputStream")
        fs.open.return_value = stream

        # IOUtils.toByteArray returns a Java byte[]; in real Py4J the proxy
        # exposes the buffer protocol so bytes() can coerce it. Use a
        # bytearray here (not a bytes literal) so the production code path
        # is forced through the bytes() coercion in read_text — if the
        # coercion is ever removed, this assertion still passes only if
        # the result is correctly decoded.
        jvm.org.apache.commons.io.IOUtils.toByteArray.return_value = bytearray(b"name: x\n")

        loc = RemoteSource(self.URI, spark)
        assert loc.read_text() == "name: x\n"
        stream.close.assert_called_once()

    def test_read_text_not_exists_raises_filenotfound(self) -> None:
        spark, fs, _ = _make_mock_spark_with_jvm()
        fs.exists.return_value = False
        loc = RemoteSource(self.URI, spark)
        with pytest.raises(FileNotFoundError):
            loc.read_text()

    def test_read_text_jvm_filenotfound_wrapped(self) -> None:
        spark, fs, _ = _make_mock_spark_with_jvm()
        fs.exists.side_effect = RuntimeError("java.io.FileNotFoundException: file not found")
        loc = RemoteSource(self.URI, spark)
        with pytest.raises(FileNotFoundError):
            loc.read_text()

    def test_read_text_jvm_other_error_wrapped_oserror(self) -> None:
        spark, fs, _ = _make_mock_spark_with_jvm()
        fs.exists.return_value = True
        fs.open.side_effect = RuntimeError("AccessControlException")
        loc = RemoteSource(self.URI, spark)
        with pytest.raises(OSError, match="Failed to open"):
            loc.read_text()

    def test_read_text_close_error_is_swallowed(self) -> None:
        spark, fs, jvm = _make_mock_spark_with_jvm()
        fs.exists.return_value = True
        stream = MagicMock(name="inputStream")
        stream.close.side_effect = RuntimeError("close failed")
        fs.open.return_value = stream
        jvm.org.apache.commons.io.IOUtils.toByteArray.return_value = bytearray(b"x: 1\n")
        loc = RemoteSource(self.URI, spark)
        # Should still return the content; close error is non-fatal.
        assert loc.read_text() == "x: 1\n"


# ---------------------------------------------------------------------------
# make_source factory
# ---------------------------------------------------------------------------


class TestMakeSource:
    def test_local_path_string(self, tmp_path: Path) -> None:
        loc = make_source(str(tmp_path / "x.thread"))
        assert isinstance(loc, LocalSource)

    def test_local_pathlib(self, tmp_path: Path) -> None:
        loc = make_source(tmp_path / "x.thread")
        assert isinstance(loc, LocalSource)

    def test_core_rejects_remote_uri_with_c316(self) -> None:
        from weevr.errors import ConfigLocationError

        with pytest.raises(ConfigLocationError) as exc_info:
            make_source("abfss://ws@host/lh/Files/proj/x.loom")
        assert [d.code for d in exc_info.value.diagnostics] == ["C316"]

    def test_engine_remote_uri_requires_spark(self) -> None:
        with pytest.raises(ValueError, match="requires an active SparkSession"):
            make_engine_source("abfss://ws@host/lh/Files/proj/x.loom")

    def test_engine_remote_uri_with_spark(self) -> None:
        spark = MagicMock()
        loc = make_engine_source("abfss://ws@host/lh/Files/proj/x.loom", spark)
        assert isinstance(loc, RemoteSource)
        assert "abfss://" in str(loc)

    def test_engine_factory_keeps_local_paths_local(self, tmp_path: Path) -> None:
        assert isinstance(make_engine_source(tmp_path), LocalSource)

    def test_passthrough_existing_location(self, tmp_path: Path) -> None:
        original = LocalSource(tmp_path)
        assert make_source(original) is original

    def test_iso_concrete_classes_implement_abc(self) -> None:
        assert issubclass(LocalSource, ConfigSource)
        assert issubclass(RemoteSource, UriSource)
        assert issubclass(UriSource, ConfigSource)


class _StringUriSource(UriSource):
    """A URI source with no I/O, to test the core addressing without Spark."""

    def with_path(self, uri: str) -> UriSource:
        return _StringUriSource(uri)

    def exists(self) -> bool:
        return False

    def read_text(self) -> str:
        raise FileNotFoundError(self.uri)

    def list_files(self) -> Iterator[str]:
        return iter(())


class TestUriSourceAddressing:
    """URI addressing lives in the core package and needs no session."""

    def test_join_normalizes_and_keeps_type(self) -> None:
        root = _StringUriSource("abfss://ws@host/lh/Files/p.weevr")
        joined = root.join("threads/../looms/x.loom")
        assert isinstance(joined, _StringUriSource)
        assert joined.uri == "abfss://ws@host/lh/Files/p.weevr/looms/x.loom"

    def test_parent_name_and_containment(self) -> None:
        f = _StringUriSource("abfss://ws@host/lh/Files/p.weevr/a/b.thread")
        assert f.name == "b.thread" and f.stem == "b" and f.suffix == ".thread"
        assert f.parent.uri == "abfss://ws@host/lh/Files/p.weevr/a"  # type: ignore[attr-defined]
        assert f.is_relative_to(_StringUriSource("abfss://ws@host/lh/Files/p.weevr"))
        assert f.kind == "remote" and f.writable is False

    def test_equality_needs_the_same_type(self) -> None:
        uri = "abfss://ws@host/lh/Files/p"
        assert _StringUriSource(uri) == _StringUriSource(uri)
        assert _StringUriSource(uri) != RemoteSource(uri, object())  # type: ignore[arg-type]


class TestSibling:
    """``sibling`` rebuilds a source of the same kind from a path or URI string."""

    def test_local_source_gives_local_sibling(self, tmp_path):
        loc = LocalSource(tmp_path).sibling(str(tmp_path / "a.thread"))
        assert isinstance(loc, LocalSource)
        assert str(loc) == str(tmp_path / "a.thread")

    def test_remote_sibling_shares_its_session(self):
        session = object()
        root = RemoteSource("abfss://ws@host/lh/Files/p.weevr", session)  # type: ignore[arg-type]
        loc = root.sibling("abfss://ws@host/lh/Files/p.weevr/threads/a.thread")
        assert isinstance(loc, RemoteSource)
        assert loc.uri == "abfss://ws@host/lh/Files/p.weevr/threads/a.thread"
        assert loc.with_path("abfss://ws@host/x").uri == "abfss://ws@host/x"


class TestKindAndWritable:
    """Each source states its kind and whether the engine may write to it."""

    def test_local_source(self, tmp_path):
        src = LocalSource(tmp_path)
        assert src.kind == "local"
        assert src.writable is True

    def test_remote_source(self):
        src = RemoteSource("abfss://ws@host/lh/Files/p.weevr", object())  # type: ignore[arg-type]
        assert src.kind == "remote"
        assert src.writable is False

    def test_joined_sources_keep_kind(self, tmp_path):
        assert LocalSource(tmp_path).join("a/b.thread").kind == "local"
        remote = RemoteSource("abfss://ws@host/lh/Files/p", object())  # type: ignore[arg-type]
        assert remote.join("a.thread").kind == "remote"


class TestLocationDiagnostics:
    """Location failures carry codes and stay catchable as ``ValueError``."""

    def test_absolute_join(self, tmp_path):
        from weevr.config.sources import LocalSource
        from weevr.errors import ConfigLocationError

        with pytest.raises(ConfigLocationError) as exc_info:
            LocalSource(tmp_path).join("/etc/x.thread")
        assert isinstance(exc_info.value, ValueError)
        assert [d.code for d in exc_info.value.diagnostics] == ["C311"]

    def test_remote_absolute_join(self):
        from unittest.mock import MagicMock

        from weevr.config.remote import RemoteSource
        from weevr.errors import ConfigLocationError

        root = RemoteSource("abfss://ws@onelake.dfs.fabric.microsoft.com/p", MagicMock())
        for rel in ("abfss://other/x.thread", "/x.thread"):
            with pytest.raises(ConfigLocationError) as exc_info:
                root.join(rel)
            assert [d.code for d in exc_info.value.diagnostics] == ["C311"]

    def test_traversal_out_of_authority(self):
        from unittest.mock import MagicMock

        from weevr.config.remote import RemoteSource
        from weevr.errors import ConfigLocationError

        root = RemoteSource("abfss://ws@onelake.dfs.fabric.microsoft.com/p", MagicMock())
        with pytest.raises(ConfigLocationError) as exc_info:
            root.join("../../../x.thread")
        assert [d.code for d in exc_info.value.diagnostics] == ["C303"]


class TestConnectionPathDiagnostics:
    """An undefined connection carries a code and stays a ``ValueError``."""

    def test_undefined_connection(self):
        from weevr.config.connection_registry import ConnectionRegistry
        from weevr.errors import ConfigLocationError

        with pytest.raises(ConfigLocationError) as exc_info:
            ConnectionRegistry().location("missing", None, "t")
        assert isinstance(exc_info.value, ValueError)
        diag = exc_info.value.diagnostics[0]
        assert diag.code == "R201"
        assert diag.expected == ()

    def test_connection_without_table(self):
        from weevr.config.connection_registry import ConnectionRegistry
        from weevr.errors import ConfigLocationError
        from weevr.model.connection import OneLakeConnection

        conn = {"c": OneLakeConnection(type="onelake", workspace="w", lakehouse="l")}
        with pytest.raises(ConfigLocationError) as exc_info:
            ConnectionRegistry(conn).location("c", None, None)
        assert exc_info.value.diagnostics[0].code == "C403"
