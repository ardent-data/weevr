"""Warp discovery, effective warp computation, and drift baseline resolution."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from weevr.config.document_load import load_document
from weevr.config.sources import ConfigSource, LocalSource
from weevr.diagnostics import Diagnostic, diagnostic
from weevr.diagnostics.positions import place, read_position_map
from weevr.errors import ConfigError
from weevr.model.target import Target
from weevr.model.warp import EffectiveWarp, WarpColumn, WarpConfig

if TYPE_CHECKING:
    from weevr.config.document import ResolvedDocument
    from weevr.model.thread import Thread

logger = logging.getLogger(__name__)

_QUOTED_NAME = re.compile(r"`(?:[^`]|``)*`")
_VARIANT_TYPE = re.compile(
    r"(?:^|[<,:\s])variant\s*(?:$|[,>]|(?<=\s)(?:not\s+null|comment)\b)", re.IGNORECASE
)


@dataclass(frozen=True)
class WarpUse:
    """Which warp a thread uses, and how it was found.

    Attributes:
        how: ``"explicit"`` when the thread's ``target.warp`` names it,
            ``"auto"`` when it was discovered by the target's name.
        file: The warp file, relative to the project root when inside it.
    """

    how: Literal["explicit", "auto"]
    file: str


_DOCUMENT_SUFFIXES = (".thread", ".weave", ".loom", ".yaml", ".yml")


def find_orphan_warps(root: ConfigSource) -> list[str]:
    """List the ``.warp`` files under ``root`` that no thread in the project can use.

    Every config document in the project is read (YAML only — no load,
    params or references), and each ``target`` found in it — a thread's own,
    or an inline thread's in a weave or loom — contributes the warp name it
    would discover (alias, path or table, as :func:`target_warp_name`) and any
    ``warp:`` it names. A ``.warp`` file whose name matches none is an orphan.
    Dot-directories are skipped; a document that can't be read or parsed is
    skipped. A target name built from ``${...}`` can't be matched, so a warp
    for one is reported.

    Args:
        root: The project root.

    Returns:
        The orphan warp files, relative to ``root``, sorted.
    """
    import yaml

    files = list(root.list_files())
    used: set[str] = set()
    for rel in files:
        if not rel.lower().endswith(_DOCUMENT_SUFFIXES):
            continue
        try:
            data = yaml.safe_load(root.join(rel).read_text())
        except Exception:  # unreadable or invalid YAML: the load reports it
            logger.debug("Orphan warp scan skipped %s", rel, exc_info=True)
            continue
        for target in _targets(data):
            used.update(_target_warp_names(target))
    return sorted(
        rel
        for rel in files
        if rel.endswith(".warp") and rel.rsplit("/", 1)[-1][: -len(".warp")] not in used
    )


def _targets(data: object) -> list[dict[str, object]]:
    """Every ``target`` mapping anywhere in a parsed document."""
    found: list[dict[str, object]] = []
    stack = [data]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            target = node.get("target")
            if isinstance(target, dict):
                found.append(target)
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    return found


def _target_warp_names(target: dict[str, object]) -> set[str]:
    """The warp file stems a raw target can bind: its discovered name and a named ``warp:``."""
    names: set[str] = set()
    warp = target.get("warp")
    if isinstance(warp, str):
        names.add(warp.replace("\\", "/").rsplit("/", 1)[-1].removesuffix(".warp"))
    alias, path, table = target.get("alias"), target.get("path"), target.get("table")
    if isinstance(alias, str) and alias:
        names.add(_derive_table_name(alias))
    elif isinstance(path, str) and path.rstrip("/"):
        names.add(path.rstrip("/").rsplit("/", 1)[-1])
    elif isinstance(table, str) and table:
        names.add(table)
    return names


def warp_use(thread: Thread, project_root: str | None = None) -> WarpUse | None:
    """Describe the warp a loaded thread uses, or ``None`` when it uses none.

    Args:
        thread: A thread loaded through the config loader (it carries a warp
            binding).
        project_root: The project root's string form; a warp file under it is
            reported relative to it.

    Returns:
        The warp's origin and file, or ``None``.
    """
    binding = thread.warp_binding
    if binding is None or binding.warp is None or binding.warp_file is None:
        return None
    file = binding.warp_file
    if project_root:
        prefix = project_root.rstrip("/") + "/"
        if file.startswith(prefix):
            file = file[len(prefix) :]
    how: Literal["explicit", "auto"] = "explicit" if isinstance(thread.target.warp, str) else "auto"
    return WarpUse(how, file)


def resolve_warp(
    warp_ref: str | bool | None,
    thread_dir: ConfigSource | Path,
    config_root: ConfigSource | Path,
    target_alias: str | None = None,
) -> WarpConfig | None:
    """Resolve a warp config from a reference, auto-discovery, or opt-out.

    Args:
        warp_ref: Explicit warp name/path (str), opt-out (False), or
            auto-discover (None).
        thread_dir: Directory containing the thread config file.
        config_root: Root directory for the config project.
        target_alias: Target alias used for auto-discovery. The last
            dot-separated segment is used as the table name.

    Returns:
        Resolved WarpConfig, or None if opted out or not found.

    Raises:
        ConfigError: If an explicit reference cannot be resolved.
    """
    found = find_warp(warp_ref, thread_dir, config_root, target_alias)
    return found[0] if found is not None else None


def find_warp(
    warp_ref: str | bool | None,
    thread_dir: ConfigSource | Path,
    config_root: ConfigSource | Path,
    target_alias: str | None = None,
) -> tuple[WarpConfig, ConfigSource] | None:
    """Resolve a warp and return it with the location of its file.

    Same rules as :func:`resolve_warp`.

    Args:
        warp_ref: Explicit warp name/path (str), opt-out (False), or
            auto-discover (None).
        thread_dir: Directory containing the thread config file.
        config_root: Root directory for the config project.
        target_alias: Target alias used for auto-discovery.

    Returns:
        ``(warp, file location)``, or None if opted out or not found.

    Raises:
        ConfigError: If an explicit reference cannot be resolved.
    """
    thread_loc = _as_location(thread_dir)
    root_loc = _as_location(config_root)

    if warp_ref is False:
        return None

    if isinstance(warp_ref, str):
        return _resolve_named(warp_ref, thread_loc, root_loc)

    # Auto-discovery: try to find a .warp file matching the target
    if target_alias is not None:
        table_name = _derive_table_name(target_alias)
        return _auto_discover(table_name, thread_loc, root_loc)

    return None


def discover_warp(
    target: Target,
    thread_dir: ConfigSource | Path,
    config_root: ConfigSource | Path,
) -> tuple[WarpConfig, ConfigSource] | None:
    """Find a warp named after a target, for a thread with no ``target.warp``.

    Looks for ``<target name>.warp`` in the thread's directory, then the
    project root (see :func:`target_warp_name`).

    Args:
        target: The thread's target.
        thread_dir: Directory containing the thread config file.
        config_root: Root directory for the config project.

    Returns:
        ``(warp, file location)``, or None when the target has no usable name
        or no matching file exists.
    """
    name = target_warp_name(target)
    if name is None:
        return None
    return _auto_discover(name, _as_location(thread_dir), _as_location(config_root))


def target_warp_name(target: Target) -> str | None:
    """Return the warp file stem a target maps to.

    The alias's last dot segment, else the path's last segment, else the
    connection target's ``table``.

    Args:
        target: The thread's target.

    Returns:
        The name, or None when the target has none of these.
    """
    if target.alias:
        return _derive_table_name(target.alias)
    if target.path:
        segment = target.path.rstrip("/").rsplit("/", maxsplit=1)[-1]
        return segment or None
    return target.table


def _as_location(loc: ConfigSource | Path) -> ConfigSource:
    """Wrap a local path; pass a ConfigSource through."""
    return loc if isinstance(loc, ConfigSource) else LocalSource(Path(loc))


def _resolve_named(
    name: str, thread_dir: ConfigSource, config_root: ConfigSource
) -> tuple[WarpConfig, ConfigSource]:
    """Resolve an explicitly named warp reference.

    Search order:
    1. thread_dir / {name}.warp (or {name} if already has extension)
    2. config_root / {name}.warp (or {name})
    3. config_root / {name} (for paths with directory separators)

    Args:
        name: Warp file name or relative path.
        thread_dir: Thread's directory.
        config_root: Config project root.

    Returns:
        Parsed WarpConfig and its file location.

    Raises:
        ConfigError: If the named warp cannot be found.
    """
    has_extension = name.endswith(".warp")
    filename = name if has_extension else f"{name}.warp"
    has_separator = "/" in name or "\\" in name

    candidates: list[ConfigSource] = []

    if not has_separator:
        # Try thread directory first
        candidates.append(thread_dir.join(filename))
    # Then config root
    candidates.append(config_root.join(filename))

    for candidate in candidates:
        if candidate.exists():
            return _load_warp(candidate), candidate

    message = f"Warp file not found: '{name}'. Searched: " + ", ".join(str(c) for c in candidates)
    raise ConfigError(
        message,
        diagnostics=[
            diagnostic(
                "C310",
                message,
                expected=[str(c) for c in candidates],
                hint=f"Create {filename} in one of the searched locations.",
                origin=__name__,
            )
        ],
    )


def _auto_discover(
    table_name: str, thread_dir: ConfigSource, config_root: ConfigSource
) -> tuple[WarpConfig, ConfigSource] | None:
    """Auto-discover a .warp file matching the table name.

    Search order:
    1. thread_dir / {table_name}.warp
    2. config_root / {table_name}.warp

    Args:
        table_name: Derived table name to match.
        thread_dir: Thread's directory.
        config_root: Config project root.

    Returns:
        Parsed WarpConfig and its file location if found, None otherwise.
    """
    candidates = [
        thread_dir.join(f"{table_name}.warp"),
        config_root.join(f"{table_name}.warp"),
    ]
    for candidate in candidates:
        if candidate.exists():
            logger.debug("Auto-discovered warp: %s", candidate)
            return _load_warp(candidate), candidate
    return None


def _derive_table_name(target_alias: str) -> str:
    """Derive table name from a target alias.

    For dotted aliases like 'gold.dim_customer', extracts the last
    segment ('dim_customer'). For simple aliases, returns as-is.

    Args:
        target_alias: Target alias string.

    Returns:
        Derived table name.
    """
    if "." in target_alias:
        return target_alias.rsplit(".", maxsplit=1)[1]
    return target_alias


def _load_warp(location: ConfigSource) -> WarpConfig:
    """Load and validate a warp config from a file location.

    Args:
        location: Location of the .warp file.

    Returns:
        Validated WarpConfig instance.
    """
    _, result = load_document(location)
    if not isinstance(result, WarpConfig):
        message = f"Expected WarpConfig from '{location}', got {type(result).__name__}"
        raise ConfigError(
            message,
            diagnostics=[diagnostic("C400", message, file=str(location), origin=__name__)],
        )
    return result


def build_effective_warp(
    warp_columns: list[WarpColumn],
    pipeline_columns: list[str],
    engine_columns: list[str],
) -> EffectiveWarp:
    """Build the effective warp from declared, pipeline, and engine columns.

    Computes which warp columns are "warp-only" (declared in the warp
    but absent from the pipeline output) and which engine columns are
    truly new (not already declared in the warp).

    Args:
        warp_columns: Columns declared in the warp.
        pipeline_columns: Column names present in the pipeline output.
        engine_columns: Engine-managed column names (audit, SCD, etc.).

    Returns:
        EffectiveWarp with declared, warp_only, and engine lists.
    """
    # Names that differ only in case are one column, as they are to Spark and Delta.
    pipeline_set = {name.lower() for name in pipeline_columns}
    warp_names = {col.name.lower() for col in warp_columns}

    warp_only = [col for col in warp_columns if col.name.lower() not in pipeline_set]

    # Engine columns that aren't already in the warp
    effective_engine = [c for c in engine_columns if c.lower() not in warp_names]

    return EffectiveWarp(
        declared=list(warp_columns),
        warp_only=warp_only,
        engine=effective_engine,
    )


def get_drift_baseline(
    warp: WarpConfig | None = None,
    spark: object | None = None,
    target_path: str | None = None,
) -> list[str] | None:
    """Get the drift baseline column list.

    When a warp exists, uses warp column names as the baseline.
    Without a warp, attempts to read the existing Delta table schema.
    Returns None if no baseline can be established.

    Args:
        warp: Resolved warp config, if any.
        spark: Spark session for table schema reads (optional).
        target_path: Target table path for schema reads (optional).

    Returns:
        List of baseline column names, or None.
    """
    if warp is not None:
        return [col.name for col in warp.columns]

    if spark is not None and target_path is not None:
        try:
            # Read existing table schema as fallback baseline
            df = spark.read.format("delta").load(target_path)  # type: ignore[union-attr]
            return [field.name for field in df.schema.fields]  # type: ignore[union-attr]
        except Exception:
            logger.warning(
                "Could not read table schema for drift baseline: %s",
                target_path,
                exc_info=True,
            )
            return None

    return None


def is_variant_type(kind: str) -> bool:
    """Whether a Spark SQL type is ``variant``, or holds one in a struct, an array or a map.

    A struct field that is only named ``variant`` doesn't count.
    """
    return _VARIANT_TYPE.search(_QUOTED_NAME.sub("_", kind)) is not None


def variant_warp_diagnostics(document: ResolvedDocument) -> list[Diagnostic]:
    """Find the threads whose warp declares variant columns the target doesn't allow.

    Args:
        document: The loaded tree, its warps bound.

    Returns:
        One ``C495`` warning per thread, in the warp's file at the first such column.
    """
    from weevr.model.thread import Thread

    found: list[Diagnostic] = []
    pending = [document]
    while pending:
        node = pending.pop(0)
        pending += node.children.values()
        thread = node.model
        if not isinstance(thread, Thread) or thread.target.allow_variant:
            continue
        binding = thread.warp_binding
        if binding is None or binding.warp is None:
            continue
        at = [i for i, c in enumerate(binding.warp.columns) if is_variant_type(c.type)]
        if not at:
            continue
        names = [binding.warp.columns[i].name for i in at]
        problem = diagnostic(
            "C495",
            f"thread '{node.name}': its warp declares variant columns "
            f"{', '.join(repr(name) for name in names)}, so in Fabric Direct Lake can't load "
            f"the target, and the SQL analytics endpoint leaves the column out",
            file=binding.warp_file,
            pointer=f"/columns/{at[0]}/type",
            node=node.name,
            expected=names,
            hint="Declare typed columns, or set target.allow_variant: true when no Direct "
            "Lake model reads the table.",
            origin=__name__,
        )
        positions = read_position_map(binding.warp_file) if binding.warp_file else None
        found.append(place(problem, positions))
    return found
