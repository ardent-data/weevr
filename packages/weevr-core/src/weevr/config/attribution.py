"""Attach the right source file to config errors raised while loading.

Errors raised while loading a file name that file; a problem with a value a ``defaults:``
block supplied names the file and position that block wrote it at.
"""

import copy
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import Any

from weevr.config.collect import recorded
from weevr.config.inheritance import CascadeTier
from weevr.config.param_provenance import RegistryDeclaration
from weevr.config.sources import ConfigSource
from weevr.diagnostics import Diagnostic
from weevr.diagnostics.positions import (
    ABSENT,
    PositionMap,
    Segments,
    fill_lines,
    json_pointer,
    parse_pointer,
    place,
    read_position_map,
    value_at,
)
from weevr.errors.exceptions import ConfigError


@contextmanager
def attribute_errors(location: ConfigSource | str, at: Segments = ()) -> Iterator[None]:
    """Name ``location`` on any ``ConfigError`` raised inside the block.

    Only errors and diagnostics that don't already name a file are updated,
    so when blocks nest (a weave loading a referenced thread), the innermost
    file wins. Diagnostics in that file with an authored pointer also gain
    their line and column. Inside a collecting load, errors that children
    recorded and skipped past within the block are attributed the same way.

    Args:
        location: The config file being processed.
        at: Where the document being processed sits in ``location`` (an
            inline thread's ``("threads", 2)``). Pointers raised inside the
            block are relative to that document and are prefixed with it.

    Yields:
        Nothing; the block runs unchanged.
    """
    file = str(location)
    collected = recorded()
    start = len(collected) if collected is not None else 0
    try:
        yield
    except ConfigError as exc:
        _attribute(exc, file, at)
        raise
    finally:
        # Errors a child recorded and skipped past inside this block belong
        # to this file too; the innermost block claims them first.
        for exc in (collected or [])[start:]:
            _attribute(exc, file, at)


def _attribute(exc: ConfigError, file: str, at: Segments) -> None:
    """Prefix pointers with ``at``, name ``file``, and add lines from its position map."""
    if at:
        exc.diagnostics = [
            replace(d, pointer=json_pointer(at + parse_pointer(d.pointer)))
            if d.file is None and d.pointer is not None
            else d
            for d in exc.diagnostics
        ]
    exc.locate(file)
    exc.diagnostics = fill_lines(exc.diagnostics, file)


# A value ``defaults.naming`` supplies lands in the thread's target (``_cascade_naming``);
# every other ``defaults:`` key lands at the same path in the thread.
_DEFAULTS_ALIASES: dict[tuple[str, ...], tuple[str, ...]] = {("target", "naming"): ("naming",)}


def _defaults_path(path: Segments) -> Segments:
    """The path under a tier's ``defaults:`` that supplies the thread's ``path``."""
    for thread_prefix, defaults_prefix in _DEFAULTS_ALIASES.items():
        if tuple(path[: len(thread_prefix)]) == thread_prefix:
            return defaults_prefix + tuple(path[len(thread_prefix) :])
    return tuple(path)


def defaults_snapshot(tiers: Sequence[CascadeTier], data: dict[str, Any]) -> dict[str, Any]:
    """Copy the parts of a thread's dict a ``defaults:`` tier could have supplied.

    Only the top-level keys some tier's ``defaults:`` sets are copied (``target`` too when
    a tier sets ``naming``, which lands there), so a thread that validates costs little.
    Taken before hydration mutates the dict (joining source paths), for
    :func:`attribute_to_defaults` to compare against.

    Args:
        tiers: The tiers the thread was cascaded under.
        data: The thread's cascaded dict.

    Returns:
        Deep copies of those keys' values.
    """
    keys: set[str] = set()
    for tier in tiers:
        for key in tier.defaults or {}:
            keys.add("target" if key == "naming" else key)
    return {key: copy.deepcopy(data[key]) for key in keys if key in data}


def attribute_to_defaults(
    diagnostics: Sequence[Diagnostic], tiers: Sequence[CascadeTier], received: Any
) -> list[Diagnostic]:
    """Report problems with values a ``defaults:`` block supplied where that block wrote them.

    A diagnostic placed in the receiving thread's file at a value the file doesn't hold
    (``location_fallback``) is re-pointed at the nearest tier whose ``defaults:`` holds the
    same value at that path: that tier's file, ``/defaults/<path>`` under the tier's
    position, and the line there. The value must be equal to what the thread received, so
    a value the thread wrote, a block merged across tiers, a missing key, or a value from a
    param keeps its place. A ``${…}`` reference inside the ``defaults:`` block is named at
    its declaration and stays flagged, as any substituted value is.

    Args:
        diagnostics: Diagnostics placed in the thread's file.
        tiers: The tiers the thread was cascaded under, outermost first.
        received: The thread's resolved dict, as validated.

    Returns:
        The diagnostics, re-pointed where a tier supplied the value.
    """
    return [_attribute_one(d, tiers, received) for d in diagnostics]


def _keys_in(data: Any, pointer: str) -> Segments:
    """Split ``pointer`` as ``data`` is keyed: digits are a string key where there is one.

    Otherwise they are a list index, or a key YAML read as a number (an unquoted ``1:``).
    """
    segments: list[str | int] = []
    node = data
    for part in pointer.split("/")[1:]:
        text = part.replace("~1", "/").replace("~0", "~")
        keyed = isinstance(node, Mapping) and text in node
        segment = text if keyed else parse_pointer(f"/{part}")[0]
        segments.append(segment)
        node = value_at(node, (segment,))
    return tuple(segments)


def _attribute_one(d: Diagnostic, tiers: Sequence[CascadeTier], received: Any) -> Diagnostic:
    if not d.location_fallback or d.resolved_path is None:
        return d
    path = _keys_in(received, d.resolved_path)
    value = value_at(received, path)
    if value is ABSENT:
        return d
    for tier in reversed(tiers):
        supplied = value_at(tier.defaults, _defaults_path(path))
        if supplied is ABSENT:
            continue
        if tier.file is None or supplied != value:
            # The nearest tier setting this path didn't supply what the thread holds.
            return d
        segments = (*tier.at, "defaults", *_defaults_path(path))
        pointer = json_pointer(segments)
        positions = read_position_map(tier.file)
        line = column = None
        fallback = False
        if positions is not None:
            line, column = positions.positions.get(pointer, (None, None))
            fallback = pointer in positions.substituted
        return replace(
            d,
            file=tier.file,
            pointer=pointer,
            line=line,
            column=column,
            location_fallback=fallback,
        )
    return d


TreePath = tuple[str, ...]
"""Where a config sits in a loaded tree: the effective names from the loaded file's children
down, empty for the loaded file itself."""


@dataclass(frozen=True)
class AuthoredNode:
    """Where one config of a loaded tree is written.

    Attributes:
        file: The file that holds it: its own, or the one it is inline in.
        at: Its position in ``file``; empty for a config in its own file.
        data: Its resolved dict.
        own: For a thread, its resolved dict before the cascade: what it writes itself.
        tiers: For a thread, the tiers it was cascaded under, outermost first.
    """

    file: str
    at: Segments
    data: dict[str, Any]
    own: Mapping[str, Any] | None = None
    tiers: tuple[CascadeTier, ...] = ()


class AuthoredPlaces:
    """Places problems found in a loaded tree where their values are written.

    For checks that run on the hydrated tree, after the per-file load.
    """

    def __init__(self, nodes: Mapping[TreePath, AuthoredNode]) -> None:
        """Place against ``nodes``, the tree's configs by path."""
        self._nodes = nodes
        self._positions: dict[str, PositionMap | None] = {}

    def place(self, path: TreePath | None, found: Diagnostic) -> Diagnostic:
        """Give a problem its authored file, pointer, line and column.

        A value a ``defaults:`` block supplied to a thread is placed in that block.

        Args:
            path: The config that holds it; ``None`` when the diagnostic already
                names its file, as the project's do.
            found: The problem, its ``resolved_path`` relative to that config; a
                ``pointer`` it already has is kept.

        Returns:
            The placed diagnostic.
        """
        if path is None:
            return self._at(found, None, ())
        node = self._nodes[path]
        export = _authored_export(node, parse_pointer(found.resolved_path or ""))
        if export is not None:
            file, pointer = export
            return self._at(replace(found, file=file, pointer=json_pointer(pointer)), None, ())
        placed = self._at(replace(found, file=node.file), node.data, node.at)
        block = parse_pointer(found.resolved_path or "")[:1]
        if node.own is None or not block or block[0] in node.own:
            return placed
        inherited = replace(placed, location_fallback=True)
        return attribute_to_defaults([inherited], node.tiers, node.data)[0]

    def declaration(
        self, path: TreePath | None, name: str, recorded: RegistryDeclaration | None
    ) -> RegistryDeclaration | None:
        """Where the connection ``name`` that a config uses is declared.

        A thread that has no ``connections:`` of its own takes the nearest tier's
        ``defaults.connections`` block, whose entries win over every tier's top-level
        ``connections:``. Provenance records only the latter.

        Args:
            path: The config that uses it; ``None`` for the project.
            name: The connection.
            recorded: Its declaration by the config's provenance.

        Returns:
            The declaration; ``None`` when unknown.
        """
        node = None if path is None else self._nodes[path]
        if node is None or node.own is None or "connections" in node.own:
            return recorded
        for tier in reversed(node.tiers):
            if "connections" not in (tier.defaults or {}):
                continue
            at = (*tier.at, "defaults", "connections", name)
            if value_at(tier.defaults, ("connections", name)) is ABSENT:
                return recorded
            return RegistryDeclaration(tier.level, tier.file, json_pointer(at))
        return recorded

    def _at(self, found: Diagnostic, data: Any, at: Segments) -> Diagnostic:
        """Place ``found`` in its file, reading that file's position map once."""
        positions = None
        if found.file is not None:
            if found.file not in self._positions:
                self._positions[found.file] = read_position_map(found.file)
            positions = self._positions[found.file]
        return place(found, positions, data, at)


def _authored_export(node: AuthoredNode, path: Segments) -> tuple[str, Segments] | None:
    """Where the export that ``path`` (``/exports/<i>/...``) reads was written.

    The cascade merges exports by name, so an index in the merged list says nothing about the
    authored ones: the entry is found by name, the thread's own list first, then the nearest
    tier's, the last entry of a name winning, as :func:`weevr.config.inheritance.apply_tiers`
    merges them.

    Returns:
        The file and the pointer's segments there; ``None`` for any other path.
    """
    if node.own is None or len(path) < 2 or path[0] != "exports":
        return None
    name = value_at(node.data, (*path[:2], "name"))
    holders = [(node.file, (*node.at, "exports"), node.own.get("exports"))]
    for tier in reversed(node.tiers):
        if tier.file is not None:
            at = (*tier.at, "defaults", "exports")
            holders.append((tier.file, at, (tier.defaults or {}).get("exports")))
    for file, at, exports in holders:
        for index, export in reversed(list(enumerate(exports or []))):
            if export.get("name") == name:
                return file, (*at, index, *path[2:])
    return None
