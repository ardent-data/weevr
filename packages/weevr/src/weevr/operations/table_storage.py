"""Create a target's Delta table with its declared partitioning and storage settings."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession

from weevr.delta import is_table_alias, quote_identifier, table_ref
from weevr.errors.exceptions import ExecutionError
from weevr.model.storage import STORAGE_PROPERTIES, StorageConfig
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.operations.target_handle import CommitStamp, TargetHandle

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TableLayout:
    """What a target declares about its table, applied when the table is created.

    Attributes:
        partition_by: The columns the table is partitioned by.
        storage: The effective ``target.storage`` block; ``None`` without one.
        sources: By setting (``storage.v_order``), where it was declared, for
            messages; empty for a thread built in code.
    """

    partition_by: tuple[str, ...] = ()
    storage: StorageConfig | None = None
    sources: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def of(cls, target: Target, sources: Mapping[str, str] | None = None) -> TableLayout:
        """The layout a target declares."""
        return cls(tuple(target.partition_by or ()), target.storage, dict(sources or {}))

    @classmethod
    def of_thread(cls, thread: Thread) -> TableLayout:
        """The layout a thread's target declares, with where each setting comes from."""
        return cls.of(thread.target, thread.setting_sources)

    def cluster_by(self) -> list[str]:
        """The clustering columns; empty when none are declared."""
        return list((self.storage and self.storage.cluster_by) or ())

    def properties(self) -> dict[str, tuple[str, str]]:
        """The declared table properties, each with its value and its setting's name."""
        if self.storage is None:
            return {}
        found: dict[str, tuple[str, str]] = {}
        for setting, name in STORAGE_PROPERTIES.items():
            value = getattr(self.storage, setting)
            if value is not None:
                found[name] = (str(value).lower(), f"storage.{setting}")
        for name, value in (self.storage.properties or {}).items():
            found[name] = (value, f"storage.properties.{name}")
        return found

    def described(self, setting: str) -> str:
        """A setting with where it was declared: ``storage.v_order (weave, w.weave)``."""
        source = self.sources.get(setting)
        return f"target.{setting}" + (f" ({source})" if source else "")


def create_table(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
    layout: TableLayout | None = None,
    *,
    stamp: CommitStamp | None = None,
    replace: bool = False,
    add_columns: bool = False,
    metrics_from: TargetHandle | None = None,
) -> dict[str, str] | None:
    """Write ``df`` as a new Delta table with everything the target declares.

    The first commit holds the data, the partitioning, the ``delta.*``
    properties and the stamp. Delta's writer drops other properties, and can't
    cluster, so those follow as commits of their own. If one of them fails the
    table is complete but for that setting.

    Args:
        spark: Active SparkSession.
        df: The first rows, which may be none.
        target_path: Table alias or file path.
        layout: What the target declares; ``None`` for nothing.
        stamp: Lineage stamp for the first commit. Delta doesn't record it on a
            table created by alias without ``replace``.
        replace: Write even if the table turns out to exist, replacing its rows.
            Without it Delta refuses, which is what keeps a wrong answer to
            "does it exist?" from overwriting a table.
        add_columns: With ``replace``, let the write add columns to a table
            that turns out to exist.
        metrics_from: Read the first commit's operation metrics through this
            handle, before any later commit.

    Returns:
        The metrics; ``None`` without ``metrics_from``, or when they can't be
        attributed to this write.

    Raises:
        ExecutionError: If a clustering column isn't in ``df`` (nothing is
            written), or Delta rejects a declared setting.
    """
    layout = layout or TableLayout()
    clustering = _clustering_columns(df, layout)
    properties = layout.properties()

    writer = df.write.format("delta")
    if replace:
        writer = writer.mode("overwrite")
        if add_columns:
            writer = writer.option("mergeSchema", "true")
    if stamp is not None:
        writer = writer.option("userMetadata", stamp.to_json())
    if layout.partition_by:
        writer = writer.partitionBy(*layout.partition_by)
    for name, (value, _) in properties.items():
        if _is_delta(name):
            writer = writer.option(name, value)
    try:
        if is_table_alias(target_path):
            writer.saveAsTable(target_path)
        else:
            writer.save(target_path)
    except Exception as exc:
        rejected = _rejected_properties(layout, str(exc), type(exc).__name__)
        if not rejected:
            raise
        raise ExecutionError(
            f"Cannot create '{target_path}': Delta rejected {rejected}: {_first_line(exc)}",
            cause=exc,
        ) from exc

    metrics = None
    if metrics_from is not None:
        # Without a recorded stamp the first commit is found by its version.
        recorded = replace or not is_table_alias(target_path)
        metrics = metrics_from.commit_metrics_after(None, stamp=stamp if recorded else None)

    others = {name: value for name, (value, _) in properties.items() if not _is_delta(name)}
    if others:
        pairs = ", ".join(f"{_literal(name)} = {_literal(value)}" for name, value in others.items())
        settings = ", ".join(layout.described(f"storage.properties.{name}") for name in others)
        _alter(spark, target_path, f"SET TBLPROPERTIES ({pairs})", settings)
    if clustering:
        cluster_by = f"CLUSTER BY ({', '.join(clustering)})"
        _alter(spark, target_path, cluster_by, layout.described("storage.cluster_by"))
    return metrics


def _is_delta(name: str) -> bool:
    return name.lower().startswith("delta.")


def _literal(text: str) -> str:
    """``text`` as a SQL string literal."""
    escaped = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _first_line(exc: Exception) -> str:
    return (str(exc).splitlines() or [type(exc).__name__])[0]


def _clustering_columns(df: DataFrame, layout: TableLayout) -> list[str]:
    """The clustering columns, quoted; a name that isn't a column may be a struct field's path."""
    columns = {name.lower() for name in df.columns}
    quoted: list[str] = []
    missing: list[str] = []
    for name in layout.cluster_by():
        head, *rest = [name] if name.lower() in columns else name.split(".")
        if head.lower() not in columns:
            missing.append(name)
        quoted.append(".".join(quote_identifier(part) for part in (head, *rest)))
    if missing:
        raise ExecutionError(
            f"{layout.described('storage.cluster_by')} names columns the output lacks: "
            f"{', '.join(missing)}"
        )
    return quoted


def _rejected_properties(layout: TableLayout, message: str, kind: str) -> str | None:
    """The declared properties a failed create is about, or ``None`` when it is about none.

    Delta names an unknown property, but for a wrong value it often gives only
    the value, or neither. Then every property that could be meant is listed.
    """
    declared = {n: pair for n, pair in layout.properties().items() if _is_delta(n)}
    named = {n: pair for n, pair in declared.items() if n.lower() in message.lower()}
    if not named and kind == "IllegalArgumentException":
        named = {n: pair for n, pair in declared.items() if pair[0] and pair[0] in message}
        named = named or declared
    if not named:
        return None
    return ", ".join(
        f"{name} = '{value}' from {layout.described(setting)}"
        for name, (value, setting) in named.items()
    )


def _alter(spark: SparkSession, target_path: str, change: str, setting: str) -> None:
    """Run one ``ALTER TABLE`` on a table just created."""
    try:
        spark.sql(f"ALTER TABLE {table_ref(target_path)} {change}")
    except Exception as exc:
        raise ExecutionError(
            f"'{target_path}' was created with its rows, but Delta rejected {setting}: "
            f"{_first_line(exc)}",
            cause=exc,
        ) from exc
    logger.debug("Applied %s to new table '%s'", setting, target_path)
