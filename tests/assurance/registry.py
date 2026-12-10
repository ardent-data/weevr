"""The guarantees registry: names and metadata for guarantees and trusted assumptions.

The registry (``guarantees.yaml`` beside this module) records identity only. A guarantee's
``relies_on`` names the trusted assumptions it holds only while they hold; platform behavior
the engine works around (rather than depends on) is registered but not relied on.

What each guarantee promises is worded once, in ``docs/reference/guarantees.md``, under a
heading whose explicit anchor is the entry's ``anchor``. Tests cite guarantees with
``@pytest.mark.guarantee``; which tests guard what is derived from those markers.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

REGISTRY_PATH = Path(__file__).with_name("guarantees.yaml")
DOCS_PAGE = Path(__file__).parents[2] / "docs" / "reference" / "guarantees.md"

SUPPORTED_VERSION = 1
KINDS = ("guarantee", "assumption")
TRUST_CLASSES = (
    "documented",
    "empirical",
    "operational-precondition",
    "constrained-environment",
    "unverified",
)

_NAME = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*(?:\.[a-z0-9]+(?:-[a-z0-9]+)*)+$")
_HEADING_ANCHOR = re.compile(r"^#{1,6} .*\{#([a-z0-9-]+)\}\s*$", re.MULTILINE)
_TOP_KEYS = {"version", "entries"}
_ENTRY_KEYS = {"name", "kind", "anchor", "relies_on", "trust_basis"}
_TRUST_KEYS = {"class", "evidence"}


class RegistryError(ValueError):
    """The registry file is malformed or inconsistent."""


@dataclass(frozen=True)
class TrustBasis:
    """Why a trusted assumption is trusted: one of ``TRUST_CLASSES`` plus its evidence."""

    basis_class: str
    evidence: str


@dataclass(frozen=True)
class Entry:
    """One guarantee or trusted assumption."""

    name: str
    kind: str
    anchor: str
    relies_on: tuple[str, ...] = ()
    trust_basis: TrustBasis | None = None


@dataclass(frozen=True)
class Registry:
    """All registered guarantees and trusted assumptions, in file order."""

    entries: tuple[Entry, ...]

    def names(self) -> set[str]:
        """Return every registered name."""
        return {entry.name for entry in self.entries}

    def get(self, name: str) -> Entry:
        """Return the entry called ``name``; raise ``KeyError`` if there is none."""
        for entry in self.entries:
            if entry.name == name:
                return entry
        raise KeyError(name)

    def guarantees(self) -> tuple[Entry, ...]:
        """Return the guarantee entries."""
        return tuple(e for e in self.entries if e.kind == "guarantee")

    def assumptions(self) -> tuple[Entry, ...]:
        """Return the trusted-assumption entries."""
        return tuple(e for e in self.entries if e.kind == "assumption")


def anchor_for(name: str) -> str:
    """Return the docs anchor a registry name must use."""
    return name.replace(".", "-")


def load_registry(path: Path = REGISTRY_PATH) -> Registry:
    """Load and validate the registry at ``path``.

    Raises:
        RegistryError: on an unknown version or key, a malformed or duplicate name, a
            missing or misplaced trust basis, or a ``relies_on`` that names anything but a
            registered assumption.
    """
    raw = yaml.safe_load(path.read_text())
    if not isinstance(raw, dict):
        raise RegistryError(f"{path.name}: expected a mapping with 'version' and 'entries'")
    _no_unknown_keys(raw, _TOP_KEYS, path.name)
    if raw.get("version") != SUPPORTED_VERSION:
        raise RegistryError(
            f"{path.name}: unsupported version {raw.get('version')!r} "
            f"(expected {SUPPORTED_VERSION})"
        )
    items = raw.get("entries")
    if not isinstance(items, list) or not items:
        raise RegistryError(f"{path.name}: 'entries' must be a non-empty list")

    entries = tuple(_entry(item) for item in items)
    seen: set[str] = set()
    for entry in entries:
        if entry.name in seen:
            raise RegistryError(f"duplicate name {entry.name!r}")
        seen.add(entry.name)

    kinds = {entry.name: entry.kind for entry in entries}
    for entry in entries:
        for target in entry.relies_on:
            if kinds.get(target) != "assumption":
                raise RegistryError(
                    f"{entry.name}: relies_on {target!r} is not a registered assumption"
                )
    return Registry(entries)


def _entry(item: Any) -> Entry:
    if not isinstance(item, dict):
        raise RegistryError(f"entry {item!r} is not a mapping")
    name = item.get("name")
    if not isinstance(name, str) or not _NAME.match(name):
        raise RegistryError(
            f"entry name {name!r} must be lowercase, dot-separated '<area>.<promise>'"
        )
    _no_unknown_keys(item, _ENTRY_KEYS, name)

    kind = item.get("kind")
    if kind not in KINDS:
        raise RegistryError(f"{name}: kind {kind!r} must be one of {', '.join(KINDS)}")
    anchor = item.get("anchor")
    if anchor != anchor_for(name):
        raise RegistryError(f"{name}: anchor {anchor!r} must be {anchor_for(name)!r}")

    relies_on = item.get("relies_on", [])
    if not isinstance(relies_on, list) or not all(isinstance(r, str) for r in relies_on):
        raise RegistryError(f"{name}: relies_on must be a list of names")

    trust_basis = _trust_basis(name, kind, item.get("trust_basis"))
    return Entry(name, kind, anchor_for(name), tuple(relies_on), trust_basis)


def _trust_basis(name: str, kind: str, raw: Any) -> TrustBasis | None:
    if kind == "guarantee":
        if raw is not None:
            raise RegistryError(f"{name}: a guarantee has no trust_basis")
        return None
    if not isinstance(raw, dict):
        raise RegistryError(f"{name}: an assumption needs a trust_basis")
    _no_unknown_keys(raw, _TRUST_KEYS, f"{name}.trust_basis")
    basis_class = raw.get("class")
    if basis_class not in TRUST_CLASSES:
        raise RegistryError(
            f"{name}: trust_basis class {basis_class!r} must be one of {', '.join(TRUST_CLASSES)}"
        )
    evidence = raw.get("evidence")
    if not isinstance(evidence, str) or not evidence.strip():
        raise RegistryError(f"{name}: trust_basis needs evidence")
    return TrustBasis(basis_class, evidence)


def _no_unknown_keys(mapping: dict[str, Any], allowed: set[str], where: str) -> None:
    unknown = sorted(set(mapping) - allowed)
    if unknown:
        raise RegistryError(f"{where}: unknown key(s) {', '.join(unknown)}")


def docs_anchors(text: str) -> set[str]:
    """Return the explicit ``{#anchor}`` ids on Markdown headings in ``text``."""
    return set(_HEADING_ANCHOR.findall(text))


def check_against_docs(registry: Registry, page_text: str) -> list[str]:
    """Return every mismatch between registry anchors and the page's anchored headings."""
    anchors = docs_anchors(page_text)
    registered = {entry.anchor: entry.name for entry in registry.entries}
    problems = [
        f"{name}: no heading with anchor {{#{anchor}}} on the guarantees page"
        for anchor, name in registered.items()
        if anchor not in anchors
    ]
    problems += [
        f"heading {{#{anchor}}} on the guarantees page has no registry entry"
        for anchor in sorted(anchors - set(registered))
    ]
    return problems
