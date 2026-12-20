"""Load and check the curated mutant library (``tests/assurance/mutants/library.yaml``).

A curated mutant is a deliberate, plausible bug kept as a patch. Its manifest entry names
the guarantee the bug breaks, its risk class and where it came from. The library holds
only mutants that a test kills: a curated mutant that survives a milestone run is a
regression in the tests.

Checks made here need no Spark and apply no patch:

* the manifest's shape (known keys and values, a supported version, unique ids);
* every ``guarantee`` is registered in ``tests/assurance/guarantees.yaml``;
* every ``patch`` exists and touches only files in the ``mutation`` family's scope
  (``tests/assurance/scopes.yaml``).

Held-out mutants for one run use the same format in ``fresh.yaml``, with only ``id``,
``patch`` and ``guarantee``.

This module needs PyYAML and the scope declarations' loader beside it in ``scripts/``.
"""

from __future__ import annotations

import importlib
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
MUTANTS_DIR = ROOT / "tests" / "assurance" / "mutants"
LIBRARY_PATH = MUTANTS_DIR / "library.yaml"
FRESH_DIR = MUTANTS_DIR / "fresh"
FRESH_PATH = FRESH_DIR / "fresh.yaml"
REGISTRY_PATH = ROOT / "tests" / "assurance" / "guarantees.yaml"
MUTATION_FAMILY = "mutation"

SUPPORTED_VERSION = 1
RISK_CLASSES = ("data-integrity",)
PROVENANCES = ("re-injected-regression", "concern-directed", "held-out-survivor")

_ID = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_TOP_KEYS = {"version", "mutants"}
_CURATED_KEYS = {"id", "patch", "guarantee", "risk_class", "provenance"}
_FRESH_KEYS = {"id", "patch", "guarantee"}
_DIFF_TARGET = re.compile(r"^\+\+\+ b/(.+)$", re.MULTILINE)
_DIFF_SOURCE = re.compile(r"^--- a/(.+)$", re.MULTILINE)


class LibraryError(ValueError):
    """The mutant manifest or one of its patches is malformed."""


@dataclass(frozen=True)
class Mutant:
    """One mutant: its id, patch file, the guarantee it breaks, and (if curated) more."""

    id: str
    patch: Path
    guarantee: str
    risk_class: str | None = None
    provenance: str | None = None

    def files(self) -> tuple[str, ...]:
        """Return the repo-relative files the patch changes."""
        return patched_files(self.patch.read_text())


@dataclass(frozen=True)
class Library:
    """Every mutant in a manifest, in file order."""

    mutants: tuple[Mutant, ...]

    def get(self, mutant_id: str) -> Mutant:
        """Return the mutant called ``mutant_id``; raise ``KeyError`` if there is none."""
        for mutant in self.mutants:
            if mutant.id == mutant_id:
                return mutant
        raise KeyError(mutant_id)


def scopes_module() -> ModuleType:
    """Import the scope declarations' loader from ``scripts/``."""
    if str(SCRIPTS) not in sys.path:
        sys.path.insert(0, str(SCRIPTS))
    return importlib.import_module("assurance_scopes")


def patched_files(diff: str) -> tuple[str, ...]:
    """Return the repo-relative paths a unified diff touches, in first-seen order."""
    seen: dict[str, None] = {}
    for match in (*_DIFF_SOURCE.finditer(diff), *_DIFF_TARGET.finditer(diff)):
        seen.setdefault(match.group(1).strip(), None)
    return tuple(seen)


def registered_guarantees(path: Path = REGISTRY_PATH) -> set[str]:
    """Return the names of the guarantees (not assumptions) in the registry."""
    raw = yaml.safe_load(path.read_text())
    return {
        entry["name"]
        for entry in raw.get("entries", [])
        if isinstance(entry, dict) and entry.get("kind") == "guarantee"
    }


def _fail(source: Path, where: str, problem: str) -> LibraryError:
    return LibraryError(f"{source}: {where}: {problem}")


def _mutant(raw: Any, index: int, source: Path, *, curated: bool) -> Mutant:
    where = f"mutants[{index}]"
    if not isinstance(raw, dict):
        raise _fail(source, where, "must be a mapping")
    mutant_id = raw.get("id")
    if not isinstance(mutant_id, str) or not _ID.match(mutant_id):
        raise _fail(source, f"{where}.id", "must match [a-z0-9]+(-[a-z0-9]+)*")
    where = f"mutant {mutant_id!r}"
    allowed = _CURATED_KEYS if curated else _FRESH_KEYS
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise _fail(source, where, f"unknown key(s) {', '.join(map(str, unknown))}")
    missing = sorted(allowed - set(raw))
    if missing:
        raise _fail(source, where, f"missing key(s) {', '.join(missing)}")
    for key in sorted(allowed):
        if not isinstance(raw[key], str) or not raw[key]:
            raise _fail(source, f"{where}.{key}", "must be a non-empty string")
    if curated and raw["risk_class"] not in RISK_CLASSES:
        raise _fail(source, f"{where}.risk_class", f"must be one of {', '.join(RISK_CLASSES)}")
    if curated and raw["provenance"] not in PROVENANCES:
        raise _fail(source, f"{where}.provenance", f"must be one of {', '.join(PROVENANCES)}")
    return Mutant(
        id=mutant_id,
        patch=source.parent / raw["patch"],
        guarantee=raw["guarantee"],
        risk_class=raw.get("risk_class"),
        provenance=raw.get("provenance"),
    )


def load_library(
    path: Path = LIBRARY_PATH,
    *,
    curated: bool = True,
    registry_path: Path = REGISTRY_PATH,
    scopes_path: Path | None = None,
) -> Library:
    """Load and check a mutant manifest: the curated library, or a fresh one.

    Raises:
        LibraryError: The manifest is malformed, names an unregistered guarantee, or has a
            patch that is missing, empty, or touches a file outside the mutation scope; the
            message names the file and the mutant.
    """
    try:
        raw = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as exc:
        raise LibraryError(f"{path}: unreadable: {exc}") from exc
    if not isinstance(raw, dict):
        raise _fail(path, "top level", "must be a mapping")
    unknown = sorted(set(raw) - _TOP_KEYS)
    if unknown:
        raise _fail(path, "top level", f"unknown key(s) {', '.join(map(str, unknown))}")
    if raw.get("version") != SUPPORTED_VERSION:
        raise _fail(path, "version", f"must be {SUPPORTED_VERSION}, got {raw.get('version')!r}")
    entries = raw.get("mutants")
    if not isinstance(entries, list):
        raise _fail(path, "mutants", "must be a list")
    mutants = tuple(_mutant(e, i, path, curated=curated) for i, e in enumerate(entries))

    guarantees = registered_guarantees(registry_path)
    module = scopes_module()
    scope = module.load_scopes(scopes_path or module.SCOPES_PATH).get(MUTATION_FAMILY)
    seen: set[str] = set()
    for mutant in mutants:
        where = f"mutant {mutant.id!r}"
        if mutant.id in seen:
            raise _fail(path, where, "duplicate id")
        seen.add(mutant.id)
        if mutant.guarantee not in guarantees:
            raise _fail(path, f"{where}.guarantee", f"{mutant.guarantee!r} is not registered")
        if not mutant.patch.is_file():
            raise _fail(path, f"{where}.patch", f"{mutant.patch.name} does not exist")
        files = mutant.files()
        if not files:
            raise _fail(path, f"{where}.patch", "changes no file")
        outside = [f for f in files if not scope.matches(f)]
        if outside:
            raise _fail(
                path,
                f"{where}.patch",
                f"touches {', '.join(outside)}, outside the {MUTATION_FAMILY} family's scope",
            )
    return Library(mutants)
