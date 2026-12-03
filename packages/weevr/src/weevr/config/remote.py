"""Remote config sources: read a project over Hadoop on the active SparkSession.

Spark-bound half of :mod:`weevr.config.sources`: the URI addressing lives in
the core package's :class:`~weevr.config.sources.UriSource`; this module adds
the reads.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

from weevr.config.sources import ConfigSource, LocalSource, UriSource

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class RemoteSource(UriSource):
    """A :class:`ConfigSource` backed by a Hadoop-accessible URI.

    Operations route through the JVM ``org.apache.hadoop.fs.FileSystem`` API
    available on the active :class:`SparkSession`. The implementation works
    for any scheme that Spark's Hadoop client can resolve, including
    ``abfss://``, ``wasbs://``, ``s3a://``, ``gs://``, and ``file://``.
    """

    def __init__(self, uri: str, spark: SparkSession) -> None:
        """Construct a remote source.

        Args:
            uri: A fully qualified URI such as
                ``abfss://workspace@onelake.dfs.fabric.microsoft.com/lh/Files/proj``.
            spark: Active :class:`SparkSession`. Used only to access
                ``_jvm`` and ``_jsc``; the session is not stored in any
                long-lived state outside this object.

        Raises:
            ValueError: If ``uri`` does not contain ``://``.
        """
        super().__init__(uri)
        self._spark = spark

    def with_path(self, uri: str) -> RemoteSource:
        """Return a source for another URI on the same session.

        Args:
            uri: A fully qualified URI.

        Returns:
            A new :class:`RemoteSource` sharing this session.
        """
        return RemoteSource(uri, self._spark)

    def __eq__(self, other: object) -> bool:
        """Equal by type and URI; the session is not part of a source's identity."""
        return super().__eq__(other)

    def __hash__(self) -> int:
        """Hash by URI, consistent with :meth:`__eq__`."""
        return super().__hash__()

    # -- JVM helpers --------------------------------------------------------

    def _jvm(self) -> Any:
        """Return the active ``spark._jvm`` handle (Py4J dynamic proxy)."""
        return self._spark._jvm  # type: ignore[attr-defined]

    def _hadoop_path(self) -> Any:
        """Construct a JVM ``org.apache.hadoop.fs.Path`` for this URI."""
        jvm = self._jvm()
        return jvm.org.apache.hadoop.fs.Path(self._uri)

    def _filesystem(self) -> Any:
        """Resolve the JVM ``FileSystem`` for this URI."""
        hpath = self._hadoop_path()
        hadoop_conf = self._spark._jsc.hadoopConfiguration()  # type: ignore[attr-defined]
        return hpath.getFileSystem(hadoop_conf)

    def exists(self) -> bool:
        """Return whether the underlying URI exists.

        Wraps ``FileSystem.exists``. JVM exceptions are propagated as
        :class:`OSError` so callers can handle filesystem errors uniformly.
        """
        try:
            return bool(self._filesystem().exists(self._hadoop_path()))
        except Exception as exc:  # Py4JJavaError or similar
            raise OSError(f"Failed to check existence of {self._uri}: {exc}") from exc

    def read_text(self) -> str:
        """Read the file as UTF-8 text via Hadoop ``FileSystem.open``.

        Raises:
            FileNotFoundError: If the underlying file does not exist.
            OSError: For any other I/O failure.
        """
        jvm = self._jvm()
        try:
            fs = self._filesystem()
            hpath = self._hadoop_path()
            if not fs.exists(hpath):
                raise FileNotFoundError(self._uri)
            stream = fs.open(hpath)
        except FileNotFoundError:
            raise
        except Exception as exc:  # Py4JJavaError, etc.
            msg = str(exc)
            if "FileNotFoundException" in msg or "does not exist" in msg.lower():
                raise FileNotFoundError(self._uri) from exc
            raise OSError(f"Failed to open {self._uri}: {exc}") from exc

        try:
            try:
                bytes_obj = jvm.org.apache.commons.io.IOUtils.toByteArray(stream)
            except Exception as exc:  # commons-io missing or read failed
                raise OSError(f"Failed to read {self._uri}: {exc}") from exc
        finally:
            # Silenced: the read already succeeded or is raising; a failed
            # close of a read-only stream has nothing left to report.
            with contextlib.suppress(Exception):
                stream.close()

        return bytes(bytes_obj).decode("utf-8")

    def list_files(self) -> Iterator[str]:
        """List files under this URI through Hadoop, skipping dot-directories.

        Raises:
            OSError: The listing failed.
        """
        return _list_remote(self)


def _list_remote(source: RemoteSource) -> Iterator[str]:
    """Yield ``source``'s files relative to it, through Hadoop's recursive listing."""
    try:
        fs = source._filesystem()
        root = source._hadoop_path()
        root_path = str(root.toUri().getPath()).rstrip("/")
        files = fs.listFiles(root, True)
        found: list[str] = []
        while files.hasNext():
            path = str(files.next().getPath().toUri().getPath())
            if not path.startswith(root_path + "/"):
                continue
            rel = path[len(root_path) + 1 :]
            if any(part.startswith(".") for part in rel.split("/")[:-1]):
                continue
            found.append(rel)
    except Exception as exc:  # Py4JJavaError or similar
        raise OSError(f"Failed to list {source.uri}: {exc}") from exc
    yield from found


def make_source(
    path_or_uri: str | Path | ConfigSource,
    spark: SparkSession | None = None,
) -> ConfigSource:
    """Construct a :class:`ConfigSource` from a path, URI, or existing source.

    A string containing ``://`` is treated as a remote URI and requires a
    ``spark`` session. Anything else is treated as a local filesystem path.
    Existing :class:`ConfigSource` inputs are returned unchanged.

    Args:
        path_or_uri: A local path, a URI string, or an existing
            :class:`ConfigSource`.
        spark: Active :class:`SparkSession`. Required when ``path_or_uri``
            is a remote URI.

    Returns:
        A :class:`ConfigSource` instance.

    Raises:
        ValueError: If a remote URI is supplied without a ``spark`` session.
    """
    if isinstance(path_or_uri, ConfigSource):
        return path_or_uri

    s = str(path_or_uri)
    if "://" in s:
        if spark is None:
            raise ValueError(f"Remote config location '{s}' requires an active SparkSession")
        return RemoteSource(s, spark)
    return LocalSource(Path(s))
