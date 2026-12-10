"""Pytest plugin for the ``guarantee`` marker.

A test cites the guarantees it guards::

    @pytest.mark.guarantee("scd2.one-current-row-per-key", control="skip closing the old version")

``control`` is optional. Add it only after seeing the test fail against the break it names
(the negative control), then reverting the break. Every name must be a registered guarantee:
an unknown or malformed marker stops the run at collection.

``--guarantee-index=PATH`` writes the guarantee → mechanism index, derived from the
markers, as JSON (``scripts/assurance/guarantee_index.py`` renders it).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from assurance.registry import REGISTRY_PATH, Registry, RegistryError, load_registry

MARKER = "guarantee"
_REGISTRY_KEY = pytest.StashKey[Registry]()


INDEX_VERSION = 1


def pytest_addoption(parser: pytest.Parser) -> None:
    """Add the ``guarantee_registry`` ini option and the ``--guarantee-index`` flag."""
    parser.addoption(
        "--guarantee-index",
        metavar="PATH",
        default=None,
        help="Write the guarantee → mechanism index, derived from markers, to PATH as JSON",
    )
    parser.addini(
        "guarantee_registry",
        "Path to the guarantees registry, relative to the rootdir",
        default=None,
    )


def pytest_configure(config: pytest.Config) -> None:
    """Load the registry once per run."""
    configured = config.getini("guarantee_registry")
    path = Path(config.rootpath, configured) if configured else REGISTRY_PATH
    try:
        config.stash[_REGISTRY_KEY] = load_registry(path)
    except (OSError, RegistryError) as err:
        raise pytest.UsageError(f"Invalid guarantees registry {path}: {err}") from err


def registry_of(config: pytest.Config) -> Registry:
    """Return the registry loaded for this run."""
    return config.stash[_REGISTRY_KEY]


def citations(item: pytest.Item) -> list[tuple[str, str | None]]:
    """Return ``(name, control)`` for every guarantee ``item`` cites."""
    return [
        (name, marker.kwargs.get("control"))
        for marker in item.iter_markers(MARKER)
        for name in marker.args
    ]


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Stop the run if any ``guarantee`` marker is malformed or names no registered guarantee."""
    registry = registry_of(config)
    guarantees = {entry.name for entry in registry.guarantees()}
    problems: list[str] = []
    for item in items:
        for marker in item.iter_markers(MARKER):
            problems += [f"{item.nodeid}: {p}" for p in _marker_problems(marker, guarantees)]
    if problems:
        raise pytest.UsageError(
            "Invalid guarantee markers (names must be registered guarantees in "
            "tests/assurance/guarantees.yaml):\n  " + "\n  ".join(problems)
        )
    index_path = config.getoption("--guarantee-index")
    if index_path:
        index = build_index(registry, items)
        Path(index_path).write_text(json.dumps(index, indent=2) + "\n")


def build_index(registry: Registry, items: list[pytest.Item]) -> dict[str, Any]:
    """Derive the guarantee → mechanism index from the collected items' markers.

    A mechanism is a test citing the guarantee; it is controlled when one of its citations
    of that guarantee records a negative control. A guarantee is complete when at least one
    of its mechanisms is controlled.
    """
    controlled: dict[str, dict[str, bool]] = {g.name: {} for g in registry.guarantees()}
    for item in items:
        for name, control in citations(item):
            seen = controlled[name].get(item.nodeid, False)
            controlled[name][item.nodeid] = seen or control is not None
    relied_on_by: dict[str, list[str]] = {a.name: [] for a in registry.assumptions()}
    for guarantee in registry.guarantees():
        for assumption in guarantee.relies_on:
            relied_on_by[assumption].append(guarantee.name)
    return {
        "version": INDEX_VERSION,
        "guarantees": [
            {
                "name": name,
                "kind": "guarantee",
                "mechanisms": [
                    {"nodeid": nodeid, "controlled": flag}
                    for nodeid, flag in sorted(mechanisms.items())
                ],
                "complete": any(mechanisms.values()),
            }
            for name, mechanisms in controlled.items()
        ],
        "assumptions": [
            {
                "name": a.name,
                "trust_basis": {
                    "class": a.trust_basis.basis_class if a.trust_basis else None,
                    "evidence": a.trust_basis.evidence if a.trust_basis else None,
                },
                "relied_on_by": relied_on_by[a.name],
            }
            for a in registry.assumptions()
        ],
    }


def _marker_problems(marker: pytest.Mark, guarantees: set[str]) -> list[str]:
    problems: list[str] = []
    if not marker.args:
        problems.append("guarantee marker names no guarantee")
    for name in marker.args:
        if not isinstance(name, str):
            problems.append(f"guarantee name {name!r} is not a string")
        elif name not in guarantees:
            problems.append(f"{name!r} is not a registered guarantee")
    unknown = sorted(set(marker.kwargs) - {"control"})
    if unknown:
        problems.append(f"unknown guarantee marker keyword(s): {', '.join(unknown)}")
    control = marker.kwargs.get("control")
    if control is not None and (not isinstance(control, str) or not control.strip()):
        problems.append("control must name the break the test was seen failing against")
    return problems
