"""Create a target's Delta table as declared, and compare an existing one with it."""

from __future__ import annotations

import logging
import re
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession

from weevr.delta import is_table_alias, quote_identifier, read_delta, table_ref
from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors.exceptions import ExecutionError, failure_reason
from weevr.model.storage import (
    STORAGE_PROPERTIES,
    WIDENING_PROPERTY,
    StorageConfig,
    property_key,
)
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.operations.target_handle import CommitStamp, TableState, TargetHandle

logger = logging.getLogger(__name__)

WIDEN_SETTING = "drift.data_type"
"""The setting that declares type widening on the table."""


@dataclass(frozen=True)
class TableLayout:
    """What a target declares about its table, applied when the table is created.

    Attributes:
        partition_by: The columns the table is partitioned by.
        storage: The effective ``target.storage`` block; ``None`` without one.
        widen: Whether ``drift.data_type: widen`` asks for type widening.
        sources: By setting (``storage.v_order``), where it was declared, for
            messages; empty for a thread built in code.
    """

    partition_by: tuple[str, ...] = ()
    storage: StorageConfig | None = None
    widen: bool = False
    sources: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def of(cls, target: Target, sources: Mapping[str, str] | None = None) -> TableLayout:
        """The layout a target declares."""
        return cls(
            tuple(target.partition_by or ()),
            target.storage,
            target.drift.data_type == "widen",
            dict(sources or {}),
        )

    @classmethod
    def of_thread(cls, thread: Thread) -> TableLayout:
        """The layout a thread's target declares, with where each setting comes from."""
        return cls.of(thread.target, thread.setting_sources)

    def declares_settings(self) -> bool:
        """Whether there is anything to compare an existing table with."""
        return bool(self.properties() or self.cluster_by())

    def cluster_by(self) -> list[str]:
        """The clustering columns; empty when none are declared."""
        return list((self.storage and self.storage.cluster_by) or ())

    def properties(self) -> dict[str, tuple[str, str]]:
        """The declared table properties, each with its value and its setting's name."""
        found: dict[str, tuple[str, str]] = {}
        if self.widen:
            found[WIDENING_PROPERTY] = ("true", WIDEN_SETTING)
        if self.storage is None:
            return found
        for setting, name in STORAGE_PROPERTIES.items():
            value = getattr(self.storage, setting)
            if value is not None:
                found[name] = (str(value).lower(), f"storage.{setting}")
        for name, value in (self.storage.properties or {}).items():
            if not (self.widen and property_key(name) == WIDENING_PROPERTY.lower()):
                found[name] = (value, f"storage.properties.{name}")
        return found

    def missing_columns(self, columns: Collection[str]) -> list[str]:
        """The partitioning and clustering columns that aren't among ``columns``."""
        known = {name.lower() for name in columns}
        paths = [_column_path(name, columns) for name in self.cluster_by()]
        needed = [*self.partition_by, *(path[0] for path in paths)]
        return [name for name in dict.fromkeys(needed) if name.lower() not in known]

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


@dataclass(frozen=True)
class StorageMismatch:
    """One declared setting an existing table doesn't have.

    Attributes:
        setting: The setting's name (``storage.v_order``).
        declared: Its declared value.
        actual: The table's value, or ``not set``.
        change: The ``ALTER TABLE`` clause that sets it.
    """

    setting: str
    declared: str
    actual: str
    change: str


def storage_mismatches(
    layout: TableLayout, state: TableState, columns: Collection[str] = ()
) -> list[StorageMismatch]:
    """The declared settings a table doesn't have. What isn't declared is never compared.

    Args:
        layout: What the target declares.
        state: What the table has.
        columns: The table's columns, to tell a column with a dot in its name
            from a struct field's path.
    """
    found: list[StorageMismatch] = []
    features = {f"delta.feature.{name}".lower() for name in state.features}
    actual = {property_key(name): value for name, value in state.properties.items()}
    for name, (value, setting) in layout.properties().items():
        if name.lower() in features:
            # Delta keeps a feature in the table's protocol, not among its properties.
            continue
        has = actual.get(property_key(name))
        same = has == value or (_is_delta(name) and (has or "").lower() == value.lower())
        if not same:
            change = f"SET TBLPROPERTIES ({_literal(name)} = {_literal(value)})"
            shown = "not set" if has is None else f"'{has}'"
            found.append(StorageMismatch(setting, f"'{value}'", shown, change))
    declared = layout.cluster_by()
    if declared and not _same_columns(declared, state.clustering):
        quoted = ", ".join(_quoted_path(name, columns) for name in declared)
        shown = f"[{', '.join(state.clustering)}]" if state.clustering else "not set"
        change = f"CLUSTER BY ({quoted})"
        found.append(
            StorageMismatch("storage.cluster_by", f"[{', '.join(declared)}]", shown, change)
        )
    return found


def check_storage(
    spark: SparkSession,
    target_path: str,
    layout: TableLayout,
    *,
    reconcile: bool = False,
    handle: TargetHandle | None = None,
    found: list[Diagnostic] | None = None,
) -> list[Diagnostic]:
    """Compare an existing table with what its target declares, and alter it when asked.

    Args:
        spark: Active SparkSession.
        target_path: Alias or path of a table that exists.
        layout: What the target declares. Without a declared setting nothing
            is read.
        reconcile: Alter the table to match.
        handle: The table's handle, which keeps what is read for the write.
        found: Where to put the diagnostics as they arise, so changes made
            before a rejected one aren't lost.

    Returns:
        One diagnostic per difference: ``S202`` (``S205`` for type widening),
        or ``S203`` for one that was altered. ``S204`` alone when the table's
        settings can't be read.

    Raises:
        ExecutionError: If Delta rejects a change.
    """
    found = [] if found is None else found
    if not layout.declares_settings():
        return found
    try:
        state = (handle or TargetHandle(spark, target_path)).state()
        dotted = any("." in name for name in layout.cluster_by())
        columns = read_delta(spark, target_path).columns if dotted else []
    except Exception as exc:
        logger.debug("Reading the settings of '%s' failed", target_path, exc_info=True)
        message = (
            f"the settings of '{target_path}' can't be read, so target.storage wasn't compared "
            f"with them: {failure_reason(exc)}"
        )
        found.append(diagnostic("S204", message, expected=[type(exc).__name__]))
        return found

    for each in storage_mismatches(layout, state, columns):
        what = f"{layout.described(each.setting)} is {each.declared}"
        if not reconcile:
            if each.setting == WIDEN_SETTING:
                found.append(_widening_off(each, target_path, layout))
                continue
            remedy = _remedy(each, state, target_path)
            message = f"{what}, but '{target_path}' has {each.actual}; {remedy}"
            found.append(diagnostic("S202", message, expected=[each.declared, each.actual]))
            continue
        try:
            spark.sql(f"ALTER TABLE {table_ref(target_path)} {each.change}")
        except Exception as exc:
            raise ExecutionError(
                f"Cannot change '{target_path}' to match {layout.described(each.setting)}: "
                f"{_first_line(exc)}",
                cause=exc,
            ) from exc
        if handle is not None:
            handle.forget_state()
        message = f"'{target_path}' was altered: {what}, was {each.actual}"
        found.append(diagnostic("S203", message, expected=[each.declared, each.actual]))
    return found


def _widening_off(mismatch: StorageMismatch, target_path: str, layout: TableLayout) -> Diagnostic:
    """``S205``: the table doesn't let its columns change type."""
    return diagnostic(
        "S205",
        f"{layout.described(WIDEN_SETTING)} is widen, but type widening is off on "
        f"'{target_path}', so a wider type stops the thread; to turn it on, run ALTER TABLE "
        f"{table_ref(target_path)} {mismatch.change}, or set storage.reconcile: true",
    )


def widen_column(spark: SparkSession, target_path: str, path: tuple[str, ...], kind: str) -> None:
    """Change a column, or a part of one, of an existing table to a wider type."""
    column = ".".join(quote_identifier(part) for part in path)
    spark.sql(f"ALTER TABLE {table_ref(target_path)} ALTER COLUMN {column} TYPE {kind}")


def _remedy(mismatch: StorageMismatch, state: TableState, target_path: str) -> str:
    """What to do about a difference weevr leaves alone."""
    if mismatch.setting == "storage.cluster_by" and state.partitioning:
        return (
            f"Delta can't cluster a table partitioned by {', '.join(state.partitioning)}, so it "
            "has to be created again"
        )
    return (
        f"to change it, run ALTER TABLE {table_ref(target_path)} {mismatch.change}, or set "
        "storage.reconcile: true"
    )


def _path_parts(name: str) -> list[str]:
    """The parts of a column path, with any backquotes around a part removed."""
    parts = re.findall(r"`(?:[^`]|``)*`|[^.`]+", name)
    return [p[1:-1].replace("``", "`") if p.startswith("`") else p for p in parts]


def _column_path(name: str, columns: Collection[str]) -> list[str]:
    """A declared column as a path: one part if it is a column, else a struct field's path."""
    whole = name.lower() in {column.lower() for column in columns}
    return [name] if whole else name.split(".")


def _quoted_path(name: str, columns: Collection[str]) -> str:
    return ".".join(quote_identifier(part) for part in _column_path(name, columns))


def _same_columns(declared: list[str], actual: tuple[str, ...]) -> bool:
    """Whether two clustering lists name the same columns in the same order.

    A declared name with a dot may be a struct field's path or one column's name.
    """
    return len(declared) == len(actual) and all(
        [part.lower() for part in _path_parts(has)] in (name.lower().split("."), [name.lower()])
        for name, has in zip(declared, actual, strict=True)
    )


def _is_delta(name: str) -> bool:
    return name.lower().startswith("delta.")


def _literal(text: str) -> str:
    """``text`` as a SQL string literal."""
    escaped = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _first_line(exc: Exception) -> str:
    return (str(exc).splitlines() or [type(exc).__name__])[0]


def _clustering_columns(df: DataFrame, layout: TableLayout) -> list[str]:
    """The clustering columns, quoted for SQL."""
    known = {name.lower() for name in df.columns}
    declared = layout.cluster_by()
    missing = [name for name in declared if _column_path(name, df.columns)[0].lower() not in known]
    if missing:
        raise ExecutionError(
            f"{layout.described('storage.cluster_by')} names columns the output lacks: "
            f"{', '.join(missing)}"
        )
    return [_quoted_path(name, df.columns) for name in declared]


def _rejected_properties(layout: TableLayout, message: str, kind: str) -> str | None:
    """The declared properties a failed create is about, or ``None`` when it is about none.

    Delta names an unknown property, but for a wrong value it often gives only
    the value, or neither. Then every property that could be meant is listed.
    """
    declared = {n: pair for n, pair in layout.properties().items() if _is_delta(n)}
    named = {n: pair for n, pair in declared.items() if n.lower() in message.lower()}
    illegal = kind == "IllegalArgumentException"
    if not named:
        named = {
            n: pair
            for n, pair in declared.items()
            if _mentions(message, pair[0], quoted=not illegal)
        }
    if not named and illegal:
        named = declared
    if not named:
        return None
    return ", ".join(
        f"{name} = '{value}' from {layout.described(setting)}"
        for name, (value, setting) in named.items()
    )


def _mentions(message: str, value: str, *, quoted: bool) -> bool:
    """Whether a message holds a value as a word, or only in quotes.

    A value such as ``name`` or ``supported`` is an ordinary word too, so an
    error that may be about something else has to quote it.
    """
    before, after = ("[`'\"]", "[`'\"]") if quoted else (r"(?<!\w)", r"(?!\w)")
    return bool(value) and re.search(f"{before}{re.escape(value)}{after}", message) is not None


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
