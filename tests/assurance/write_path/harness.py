"""Run one weevr thread over a local Delta source and target, through the public API."""

from __future__ import annotations

import datetime as dt
import time
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from weevr import Context

Row = dict[str, Any]
CONFIG_VERSION = "2.0"
THREAD_FILE = "target.thread"


@dataclass(frozen=True)
class Outcome:
    """How one run ended, with the harness's clock readings around it.

    ``codes`` are the diagnostic codes of an error the run raised. ``started`` and
    ``finished`` are wall-clock readings (a host clock can step back between them);
    ``ticks`` are the monotonic readings taken at the same moments.
    """

    status: str
    error: str | None
    codes: tuple[str, ...]
    started: dt.datetime
    finished: dt.datetime
    ticks: tuple[float, float]

    @property
    def ok(self) -> bool:
        """True when the run succeeded."""
        return self.status == "success"


class ThreadProject:
    """A project holding one thread: one Delta source, one Delta target.

    ``target``, ``write``, ``load``, ``keys`` and ``steps`` are the thread's YAML blocks;
    the source and target locations are filled in here.
    """

    def __init__(
        self,
        spark: SparkSession,
        root: Path,
        *,
        target: Mapping[str, Any] | None = None,
        write: Mapping[str, Any] | None = None,
        load: Mapping[str, Any] | None = None,
        keys: Mapping[str, Any] | None = None,
        steps: Sequence[Mapping[str, Any]] | None = None,
    ) -> None:
        """Write the project files under ``root``."""
        self.spark = spark
        self.root = root
        self.source_path = str(root / "source")
        self.target_path = str(root / "target")
        root.mkdir(parents=True, exist_ok=True)
        thread: dict[str, Any] = {
            "kind": "thread",
            "config_version": CONFIG_VERSION,
            "name": "target",
            "sources": {"main": {"type": "delta", "alias": self.source_path}},
            "target": {"path": self.target_path, **(target or {})},
        }
        if write:
            thread["write"] = dict(write)
        if load:
            thread["load"] = dict(load)
        if keys:
            thread["keys"] = dict(keys)
        if steps:
            thread["steps"] = [dict(step) for step in steps]
        project = {
            "kind": "project",
            "config_version": CONFIG_VERSION,
            "id": str(uuid.uuid4()),
            "name": "write_path",
            "telemetry": {"defaults": False},
        }
        (root / "weevr.yaml").write_text(yaml.safe_dump(project, sort_keys=False))
        (root / THREAD_FILE).write_text(yaml.safe_dump(thread, sort_keys=False))

    def write_source(
        self,
        rows: Iterable[Row],
        schema: StructType,
        *,
        mode: str = "overwrite",
        options: Mapping[str, str] | None = None,
    ) -> None:
        """Write ``rows`` to the source table (a missing column is null)."""
        data = [tuple(row.get(name) for name in schema.names) for row in rows]
        writer = self.spark.createDataFrame(data, schema).write.format("delta").mode(mode)
        if mode == "overwrite":
            writer = writer.option("overwriteSchema", "true")
        writer.options(**(options or {})).save(self.source_path)

    def run(self) -> Outcome:
        """Run the thread. A raised error becomes a failed outcome: rejecting is a result."""
        started, tick = dt.datetime.now(dt.UTC), time.monotonic()
        try:
            result = Context(self.spark, project=self.root).run(THREAD_FILE)
        except Exception as exc:  # a rejected batch or config is what some checks expect
            codes = tuple(d.code for d in getattr(exc, "diagnostics", ()))
            error = f"{type(exc).__name__}: {exc}"
            status = "failure"
        else:
            errors = [d for d in result.diagnostics if d.is_error]
            error = "; ".join(str(d) for d in errors) or None
            codes = tuple(d.code for d in errors)
            status = result.status
        finished = dt.datetime.now(dt.UTC)
        return Outcome(status, error, codes, started, finished, (tick, time.monotonic()))

    def target_exists(self) -> bool:
        """Return True once a run has created the target table."""
        return (Path(self.target_path) / "_delta_log").is_dir()

    def target_rows(self) -> list[Row]:
        """Return the target's rows, or none before the first write."""
        if not self.target_exists():
            return []
        frame = self.spark.read.format("delta").load(self.target_path)
        return [row.asDict() for row in frame.collect()]

    def target_types(self) -> dict[str, str]:
        """Return the target's column types by name, or none before the first write."""
        if not self.target_exists():
            return {}
        frame = self.spark.read.format("delta").load(self.target_path)
        return {field.name: field.dataType.simpleString() for field in frame.schema.fields}

    def rows_updated(self) -> int:
        """Return the rows the target's latest commit updated, which must be a merge's."""
        history = self.spark.sql(f"DESCRIBE HISTORY delta.`{self.target_path}` LIMIT 1")
        commit = history.collect()[0]
        assert commit["operation"] == "MERGE", f"the last commit is a {commit['operation']}"
        return int(commit["operationMetrics"]["numTargetRowsUpdated"])

    def target_version(self) -> int:
        """Return the target's latest Delta version, or -1 before the first write."""
        if not self.target_exists():
            return -1
        history = self.spark.sql(f"DESCRIBE HISTORY delta.`{self.target_path}` LIMIT 1")
        return int(history.collect()[0]["version"])
