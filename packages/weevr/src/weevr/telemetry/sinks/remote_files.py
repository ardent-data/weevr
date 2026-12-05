"""Run files on OneLake: the writer for ``abfss://`` and lakehouse-relative paths.

:class:`HadoopFileWriter` writes through the Hadoop ``FileSystem`` of the
Spark session, which serves notebooks and Spark Job Definitions alike. Each
file is written to a temporary name beside the target and renamed into
place, so a reader never sees a partly written file. ``rename`` never
overwrites on OneLake (it answers ``False`` when the target exists), so an
existing target is deleted first: replacing a file leaves a short window
with no file. Each run writes into a folder of its own, so a replace is
rare.

:func:`run_files_target` picks the writer for a folder. A path under
``/lakehouse/`` is never written through the mount: a Spark Job Definition
has none, and writing there would land on the driver's local disk. It is
written by its ``abfss://`` path instead (:func:`~weevr.config.paths.resolve_fuse_path`).
"""

from __future__ import annotations

import contextlib
import uuid
from typing import TYPE_CHECKING, Any

from weevr.config.paths import resolve_fuse_path
from weevr.telemetry.sinks.file import LocalFileWriter, RunFilesWriter

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

WRITE_CHUNK_BYTES = 1024 * 1024
"""The most bytes handed to the JVM in one call while writing a run file."""


class HadoopFileWriter:
    """Writes files through the Spark session's Hadoop ``FileSystem``.

    Args:
        spark: The run's Spark session.
    """

    def __init__(self, spark: SparkSession) -> None:
        """Bind the writer to the session's Hadoop configuration."""
        self._spark = spark

    def write(self, uri: str, data: bytes) -> None:
        """Write ``data`` to ``uri`` whole: a temporary file, then a rename into place.

        An existing file is deleted just before the rename, so replacing one
        leaves a short window with no file. A failed write removes the
        temporary file. A relative path is qualified by the session's ``fs.defaultFS`` (the
        default lakehouse on Fabric).

        Raises:
            OSError: The rename into place was refused.
        """
        jvm: Any = self._spark._jvm  # noqa: SLF001
        jsc: Any = self._spark._jsc  # noqa: SLF001
        hadoop_path = jvm.org.apache.hadoop.fs.Path
        target = hadoop_path(uri)
        fs = target.getFileSystem(jsc.hadoopConfiguration())
        temporary = hadoop_path(target.getParent(), f".{target.getName()}.{uuid.uuid4().hex}.tmp")
        try:
            _write_slices(fs.create(temporary, True), data)
        except Exception:
            with contextlib.suppress(Exception):
                fs.delete(temporary, False)
            raise
        if fs.exists(target):
            fs.delete(target, False)
        if not fs.rename(temporary, target):
            fs.delete(temporary, False)
            raise OSError(f"Could not move the run file into place at {uri}")


def _write_slices(out: Any, data: bytes) -> None:
    """Write ``data`` to a Hadoop stream in :data:`WRITE_CHUNK_BYTES` slices, then close it."""
    try:
        for start in range(0, len(data), WRITE_CHUNK_BYTES):
            out.write(bytearray(data[start : start + WRITE_CHUNK_BYTES]))
    finally:
        out.close()


def run_files_target(spark: SparkSession, path: str) -> tuple[str, RunFilesWriter]:
    """Where a folder of run files is written, and the writer that writes it.

    Args:
        spark: The run's Spark session.
        path: The folder: a local path, a ``/lakehouse/…`` path, an
            ``abfss://`` (or other Hadoop) URI, or a path relative to the
            default lakehouse (``Files/…``).

    Returns:
        The folder to write to — a ``/lakehouse/…`` path rewritten to its
        ``abfss://`` form when the session names its lakehouse — and the
        writer: :class:`~weevr.telemetry.sinks.file.LocalFileWriter` for an
        absolute local path (which refuses an unmounted ``/lakehouse/``),
        else :class:`HadoopFileWriter`.
    """
    resolved = resolve_fuse_path(path, spark)
    if resolved.startswith("/"):
        return resolved, LocalFileWriter()
    return resolved, HadoopFileWriter(spark)
