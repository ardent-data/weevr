"""The file sink: each execute run's summary and telemetry tree, written as run files.

At the end of an execute run, :class:`FileSink` writes two JSON documents
into the run's own folder, ``<path>/<utc-ts>_<run_id>/``
(:func:`run_folder`):

- ``run-summary.json`` — the run's :class:`~weevr.telemetry.summary.RunSummary`;
- ``telemetry.json`` — its :class:`~weevr.telemetry.tree.RunTelemetry`, or
  ``null`` for a run that recorded none (it failed before it executed, or
  its ``telemetry.spans`` is off).

Both are the redacted documents the engine hands its sinks. Runs in other
modes write nothing. Each file is written whole or not at all: a writer
(:class:`RunFilesWriter`) writes a temporary file beside the target and
renames it into place. :class:`LocalFileWriter` does so on the local
filesystem; the engine brings a writer for ``abfss://`` and lakehouse paths.

A sink that cannot write raises from ``close``: the engine reports it as
``E120`` and the run's status stands.
"""

from __future__ import annotations

import contextlib
import errno
import os
import tempfile
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from weevr.model.execution import LogLevel
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.sink import RunContextInfo, sink_threshold
from weevr.telemetry.summary import RunArtifact, RunSummary
from weevr.telemetry.tree import RunTelemetry

RUN_SUMMARY_FILE = "run-summary.json"
"""The run file holding the run's summary."""

TELEMETRY_FILE = "telemetry.json"
"""The run file holding the run's telemetry tree."""

LAKEHOUSE_MOUNTS = "/lakehouse/"
"""Where Fabric mounts a notebook's lakehouses; absent in a Spark Job Definition."""


class RunFilesWriter(Protocol):
    """Writes one file whole: a reader never sees a partly written file.

    Whether replacing an existing file is atomic depends on the writer:
    :class:`LocalFileWriter` replaces it atomically; the engine's OneLake
    writer deletes it first, leaving a short window with no file.
    """

    def write(self, uri: str, data: bytes) -> None:
        """Write ``data`` to ``uri``, replacing any file there; raise when it can't."""
        ...


def run_folder_name(started_at: datetime, run_id: str) -> str:
    """The name of a run's folder: ``<utc-ts>_<run_id>``, ``20261204T153012Z_<run_id>``.

    Names sort by start time, to the second; the run id keeps them unique.

    Args:
        started_at: When the run opened; converted to UTC (naive means UTC).
        run_id: The run's id.

    Returns:
        The folder name.
    """
    at = started_at.astimezone(UTC) if started_at.tzinfo is not None else started_at
    return f"{at:%Y%m%dT%H%M%S}Z_{run_id}"


def run_folder(base: str, run: RunContextInfo) -> str:
    """The folder a run's files go in: :func:`run_folder_name` under ``base``.

    Args:
        base: The folder run folders are created under.
        run: The run's identity.

    Returns:
        ``<base>/<utc-ts>_<run_id>``.
    """
    return f"{base.rstrip('/')}/{run_folder_name(run.started_at, run.run_id)}"


def check_lakehouse_mounted(path: str) -> None:
    """Refuse a ``/lakehouse/<name>/…`` path whose lakehouse is not mounted.

    Without the mount (a Spark Job Definition, or any machine outside a
    Fabric notebook) creating the folders would succeed on local disk and
    the file would be lost with the machine.

    Args:
        path: A local path.

    Raises:
        FileNotFoundError: ``path`` is under ``/lakehouse/`` and its
            lakehouse folder does not exist.
    """
    if not path.startswith(LAKEHOUSE_MOUNTS):
        return
    name = path[len(LAKEHOUSE_MOUNTS) :].split("/", 1)[0]
    mount = f"{LAKEHOUSE_MOUNTS}{name}"
    if not os.path.isdir(mount):
        raise FileNotFoundError(
            errno.ENOENT,
            f"No lakehouse is mounted at {mount}; write to its abfss:// path instead",
            mount,
        )


class LocalFileWriter:
    """Writes files on the local filesystem: a temporary file in the same folder, then a rename.

    A replaced file is swapped atomically: a reader sees the old content or
    the new, never part of it.

    Missing folders are created. A path under ``/lakehouse/`` whose
    lakehouse is not mounted is refused (:func:`check_lakehouse_mounted`).
    """

    def write(self, uri: str, data: bytes) -> None:
        """Write ``data`` to the file at ``uri``, replacing it whole.

        Raises:
            FileNotFoundError: ``uri`` is under an unmounted lakehouse.
            OSError: The folder or the file cannot be written.
        """
        check_lakehouse_mounted(uri)
        target = Path(uri)
        target.parent.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(
            dir=target.parent, prefix=f".{target.name}.", suffix=".tmp"
        )
        try:
            with os.fdopen(handle, "wb") as out:
                out.write(data)
            os.replace(temporary, target)
        except Exception:
            with contextlib.suppress(OSError):
                os.unlink(temporary)
            raise


class FileSink:
    """Writes each execute run's ``run-summary.json`` and ``telemetry.json`` under ``path``.

    Args:
        path: The folder run folders are created under.
        name: Names the sink in logs and in ``E120``.
        level: The sink's level; it receives no records, so the level only
            has to be valid.
        writer: Writes each file; :class:`LocalFileWriter` when omitted.

    Raises:
        ValueError: If ``level`` is not one of the four levels.
    """

    def __init__(
        self,
        path: str,
        name: str = "file",
        level: LogLevel | str = LogLevel.STANDARD,
        *,
        writer: RunFilesWriter | None = None,
    ) -> None:
        """Set the sink's folder, name, level and writer."""
        sink_threshold(level)
        self._path = path
        self._name = name
        self._level = LogLevel(level)
        self._writer: RunFilesWriter = writer if writer is not None else LocalFileWriter()
        self._folder: str | None = None
        self._telemetry: RunTelemetry | None = None

    @property
    def name(self) -> str:
        """Names the sink in logs and in ``E120``."""
        return self._name

    @property
    def level(self) -> str:
        """The sink's level."""
        return self._level.value

    @property
    def folder(self) -> str | None:
        """The open execute run's folder; ``None`` when no execute run is open."""
        return self._folder

    def open(self, run: RunContextInfo) -> None:
        """Place an execute run's folder; a run in another mode writes nothing."""
        self._folder = run_folder(self._path, run) if run.mode == "execute" else None
        self._telemetry = None

    def emit(self, record: TelemetryRecord) -> None:
        """Nothing to do: the files are written when the run closes."""

    def artifacts(self) -> Sequence[RunArtifact]:
        """The two run files of the open execute run; empty when none is open."""
        folder = self._folder
        if folder is None:
            return []
        return [
            RunArtifact(kind="file", name=name, uri=f"{folder}/{name}")
            for name in (RUN_SUMMARY_FILE, TELEMETRY_FILE)
        ]

    def receive_telemetry(self, telemetry: RunTelemetry | None) -> None:
        """Keep the run's redacted tree for ``telemetry.json``."""
        self._telemetry = telemetry

    def close(self, summary: RunSummary) -> None:
        """Write both files of an execute run; both are attempted before the first error raises.

        Raises:
            OSError: A file could not be written (or what the writer raised).
        """
        folder, telemetry = self._folder, self._telemetry
        self._folder, self._telemetry = None, None
        if folder is None or summary.mode != "execute":
            return
        tree = telemetry.model_dump_json(indent=2) if telemetry is not None else "null"
        # The summary goes last: once it is there, the run's folder is complete.
        documents = {
            TELEMETRY_FILE: tree,
            RUN_SUMMARY_FILE: summary.model_dump_json(indent=2),
        }
        first: Exception | None = None
        for name, text in documents.items():
            try:
                self._writer.write(f"{folder}/{name}", (text + "\n").encode("utf-8"))
            except Exception as exc:
                first = first or exc
        if first is not None:
            raise first
