"""A local Run Store for tests of quarantined rows, and what a run left in it."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, Row, SparkSession

from documents import TEST_PROJECT_ID
from weevr.config.run_store import RunStoreLocation, resolve_run_store
from weevr.config.sources import LocalSource
from weevr.delta import delta_table_exists
from weevr.model.project import Project
from weevr.operations.quarantine import QuarantineStore


def local_store(root: Path) -> QuarantineStore:
    """The Run Store of a project held in ``root``."""
    project = Project.model_validate(
        {"config_version": "2.0", "id": TEST_PROJECT_ID, "name": "test"}
    )
    location = resolve_run_store(project, LocalSource(Path(root)))
    assert location is not None
    return QuarantineStore(location)


def _location(store: QuarantineStore | RunStoreLocation) -> RunStoreLocation:
    location = store.location if isinstance(store, QuarantineStore) else store
    assert location is not None
    return location


def quarantine_lines(
    spark: SparkSession, store: QuarantineStore | RunStoreLocation, kind: str | None = None
) -> list[Row]:
    """The store's ``quarantine`` rows, oldest first; empty when there is no table."""
    path = _location(store).tables["quarantine"].path
    if not delta_table_exists(spark, path):
        return []
    found = spark.read.format("delta").load(path).orderBy("quarantined_at", "path").collect()
    return [row for row in found if kind in (None, row["kind"])]


def quarantine_folders(store: QuarantineStore | RunStoreLocation) -> list[Path]:
    """The store's folders of quarantined rows, by name."""
    root = Path(_location(store).quarantine_files)
    return sorted(root.iterdir()) if root.exists() else []


def quarantined(
    spark: SparkSession, store: QuarantineStore | RunStoreLocation, kind: str | None = None
) -> DataFrame:
    """The rows of the store's only set of rejects (of ``kind``, when given)."""
    (line,) = quarantine_lines(spark, store, kind)
    return spark.read.parquet(line["path"])
