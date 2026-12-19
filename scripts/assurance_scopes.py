"""Load the assurance scope declarations (``tests/assurance/scopes.yaml``).

A scope declaration maps source globs to a mechanism family and its risk class. One
file declares every family: the whole-tree ``suite`` (the existing test suite) and the
families whose mechanisms arrive later, declared as stubs (globs and a risk class, no
mechanism). The declarations drive which families a change triggers, which evidence it
invalidates, and the risk class of a diff.

Globs are matched against repo-relative POSIX paths: ``**`` matches any run of path
segments (including none), ``*`` any characters within one segment, ``?`` one character
within a segment. Everything else is literal.

This module needs PyYAML and nothing else beyond the standard library, so CI jobs that
have not synced the project environment load it with
``uv run --no-project --with pyyaml==<version in uv.lock> python scripts/<script>.py``.
"""

from __future__ import annotations

import functools
import re
import subprocess
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

SCOPES_PATH = Path(__file__).resolve().parents[1] / "tests" / "assurance" / "scopes.yaml"

SUPPORTED_VERSION = 1
RISK_CLASSES = ("data-integrity", "semantic", "other")
RUNS_IN = ("spark-tests", "code-quality", "assurance")
WHOLE_TREE = ("**",)

_NAME = re.compile(r"^[a-z][a-z0-9-]*$")
_TOP_KEYS = {"version", "families"}
_FAMILY_KEYS = {"name", "risk_class", "paths", "exclude", "mechanism"}
_MECHANISM_KEYS = {"command", "version_paths", "budget_minutes", "runs_in"}


class ScopesError(ValueError):
    """The scope declarations are malformed."""


@functools.lru_cache(maxsize=512)
def _glob_regex(pattern: str) -> re.Pattern[str]:
    out: list[str] = []
    i = 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out.append("(?:[^/]+/)*")
            i += 3
        elif pattern.startswith("**", i):
            out.append(".*")
            i += 2
        elif pattern[i] == "*":
            out.append("[^/]*")
            i += 1
        elif pattern[i] == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(pattern[i]))
            i += 1
    return re.compile("".join(out) + r"\Z")


def glob_matches(pattern: str, path: str) -> bool:
    """Return True when the repo-relative ``path`` matches the glob ``pattern``."""
    return _glob_regex(pattern).match(path) is not None


@dataclass(frozen=True)
class Mechanism:
    """How a family's checks run.

    ``runs_in`` names a workflow whose own jobs run the family on pull requests: Spark Tests
    for the whole-tree suite, Code Quality for checks that live in the default suite.
    ``assurance`` means the family never runs on pull requests, only in the assurance
    workflow (mutation scoring, one leg per mutant). Families without it run in the
    targeted matrix.
    """

    command: tuple[str, ...]
    version_paths: tuple[str, ...]
    budget_minutes: int
    runs_in: str | None = None


@dataclass(frozen=True)
class Family:
    """One mechanism family: its scope, risk class and (unless a stub) mechanism."""

    name: str
    risk_class: str
    paths: tuple[str, ...]
    exclude: tuple[str, ...] = ()
    mechanism: Mechanism | None = None

    @property
    def is_stub(self) -> bool:
        """True when no mechanism is attached yet: the family classifies but never runs."""
        return self.mechanism is None

    @property
    def whole_tree(self) -> bool:
        """True for a family scoped to the whole tree; it claims nothing for classification."""
        return self.paths == WHOLE_TREE and not self.exclude

    def matches(self, path: str) -> bool:
        """Return True when ``path`` is in this family's scope."""
        if not any(glob_matches(p, path) for p in self.paths):
            return False
        return not any(glob_matches(p, path) for p in self.exclude)


@dataclass(frozen=True)
class Scopes:
    """Every declared family, in file order."""

    families: tuple[Family, ...]

    def get(self, name: str) -> Family:
        """Return the family called ``name``; raise ``KeyError`` if there is none."""
        for family in self.families:
            if family.name == name:
                return family
        raise KeyError(name)


def _fail(source: Path, where: str, problem: str) -> ScopesError:
    return ScopesError(f"{source}: {where}: {problem}")


def _string_list(value: Any, source: Path, where: str, *, allow_empty: bool) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value):
        raise _fail(source, where, "must be a list of non-empty strings")
    if not value and not allow_empty:
        raise _fail(source, where, "must not be empty")
    return tuple(value)


def _mechanism(raw: Any, source: Path, where: str) -> Mechanism:
    if not isinstance(raw, dict):
        raise _fail(source, where, "must be a mapping")
    unknown = sorted(set(raw) - _MECHANISM_KEYS)
    if unknown:
        raise _fail(source, where, f"unknown key(s) {', '.join(map(str, unknown))}")
    for key in ("command", "version_paths", "budget_minutes"):
        if key not in raw:
            raise _fail(source, f"{where}.{key}", "is required")
    budget = raw["budget_minutes"]
    if isinstance(budget, bool) or not isinstance(budget, int) or budget < 1:
        raise _fail(source, f"{where}.budget_minutes", "must be a positive integer")
    runs_in = raw.get("runs_in")
    if runs_in is not None and runs_in not in RUNS_IN:
        raise _fail(source, f"{where}.runs_in", f"must be one of {', '.join(RUNS_IN)}")
    return Mechanism(
        command=_string_list(raw["command"], source, f"{where}.command", allow_empty=False),
        version_paths=_string_list(
            raw["version_paths"], source, f"{where}.version_paths", allow_empty=True
        ),
        budget_minutes=budget,
        runs_in=runs_in,
    )


def _family(raw: Any, index: int, source: Path) -> Family:
    where = f"families[{index}]"
    if not isinstance(raw, dict):
        raise _fail(source, where, "must be a mapping")
    name = raw.get("name")
    if not isinstance(name, str) or not _NAME.match(name):
        raise _fail(source, f"{where}.name", "must match [a-z][a-z0-9-]*")
    where = f"family {name!r}"
    unknown = sorted(set(raw) - _FAMILY_KEYS)
    if unknown:
        raise _fail(source, where, f"unknown key(s) {', '.join(map(str, unknown))}")
    risk_class = raw.get("risk_class")
    if risk_class not in RISK_CLASSES:
        raise _fail(source, f"{where}.risk_class", f"must be one of {', '.join(RISK_CLASSES)}")
    if "paths" not in raw:
        raise _fail(source, f"{where}.paths", "is required")
    mechanism = raw.get("mechanism")
    return Family(
        name=name,
        risk_class=risk_class,
        paths=_string_list(raw["paths"], source, f"{where}.paths", allow_empty=False),
        exclude=_string_list(raw.get("exclude", []), source, f"{where}.exclude", allow_empty=True),
        mechanism=None
        if mechanism is None
        else _mechanism(mechanism, source, f"{where}.mechanism"),
    )


def load_scopes(path: Path = SCOPES_PATH) -> Scopes:
    """Load and check the scope declarations at ``path``.

    Raises:
        ScopesError: The file is malformed; the message names the file, the family and
            the field.
    """
    try:
        raw = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as exc:
        raise ScopesError(f"{path}: unreadable: {exc}") from exc
    if not isinstance(raw, dict):
        raise _fail(path, "top level", "must be a mapping")
    unknown = sorted(set(raw) - _TOP_KEYS)
    if unknown:
        raise _fail(path, "top level", f"unknown key(s) {', '.join(map(str, unknown))}")
    if raw.get("version") != SUPPORTED_VERSION:
        raise _fail(path, "version", f"must be {SUPPORTED_VERSION}, got {raw.get('version')!r}")
    entries = raw.get("families")
    if not isinstance(entries, list):
        raise _fail(path, "families", "must be a list")
    families = tuple(_family(entry, i, path) for i, entry in enumerate(entries))
    seen: set[str] = set()
    for family in families:
        if family.name in seen:
            raise _fail(path, f"family {family.name!r}", "duplicate name")
        seen.add(family.name)
    return Scopes(families)


def tracked_files(root: Path) -> list[str]:
    """Return the repo-relative paths git tracks under ``root``."""
    result = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z"], check=True, capture_output=True
    )
    return sorted(p for p in result.stdout.decode().split("\0") if p)


def unmatched_globs(scopes: Scopes, files: Iterable[str]) -> list[tuple[str, str, str]]:
    """Return ``(family, field, glob)`` for every glob that matches none of ``files``.

    A glob that matches nothing is almost always a typo, and a typo silently narrows a
    scope, so the declarations' test fails on any.
    """
    paths = list(files)
    missing: list[tuple[str, str, str]] = []
    for family in scopes.families:
        version_paths = family.mechanism.version_paths if family.mechanism else ()
        fields = (("paths", family.paths), ("exclude", family.exclude))
        for field, globs in (*fields, ("version_paths", version_paths)):
            for glob in globs:
                if not any(glob_matches(glob, p) for p in paths):
                    missing.append((family.name, field, glob))
    return missing


RANK = {name: rank for rank, name in enumerate(reversed(RISK_CLASSES))}
PRODUCT_PREFIX = "packages/"


@dataclass(frozen=True)
class Classification:
    """What a set of changed paths touches: the families, the risk class, unclaimed code."""

    risk_class: str
    families: tuple[str, ...]
    unclaimed_product: tuple[str, ...]

    def as_dict(self) -> dict[str, Any]:
        """Return the JSON shape printed by ``scripts/assurance/classify.py``."""
        return {
            "risk_class": self.risk_class,
            "families": list(self.families),
            "unclaimed_product": list(self.unclaimed_product),
        }


def classify_paths(scopes: Scopes, paths: Iterable[str]) -> Classification:
    """Classify changed ``paths`` by the families that claim them.

    The risk class is the highest class among the matched families. A product file
    (under ``packages/``) that no family claims counts as ``semantic``, any other
    unclaimed file as ``other``. A whole-tree family claims nothing here, so it neither
    raises every change to its class nor hides unclaimed product files.
    """
    claiming = [f for f in scopes.families if not f.whole_tree]
    matched: set[str] = set()
    classes = {"other"}
    unclaimed: list[str] = []
    for path in sorted(set(paths)):
        owners = [f for f in claiming if f.matches(path)]
        if owners:
            matched.update(f.name for f in owners)
            classes.update(f.risk_class for f in owners)
        elif path.startswith(PRODUCT_PREFIX):
            unclaimed.append(path)
            classes.add("semantic")
    return Classification(
        risk_class=max(classes, key=RANK.__getitem__),
        families=tuple(f.name for f in claiming if f.name in matched),
        unclaimed_product=tuple(unclaimed),
    )
