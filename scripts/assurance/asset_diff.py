#!/usr/bin/env python3
"""List changes to the assurance assets between a base ref and HEAD.

The assurance assets are the files and lines that decide how strongly the
tests verify the engine: the guarantee registry, ``guarantee`` markers and
their ``control=`` text, comparison-mode choices, Hypothesis settings, the
scope declarations, the gap baseline, the curated mutant library and mutmut floors,
anti-vacuity thresholds, strict xfails, and the write path's reference model (its
rules, mirror, divergence entries, specs and arrays).
A change to any of them can weaken verification without failing a test, so the
listing makes it visible in review.

Usage:
    python scripts/assurance/asset_diff.py BASE [--json]

The diff is ``BASE...HEAD`` (against the merge base). When a shallow clone has
no merge base, it falls back to a plain ``BASE HEAD`` diff. Output is Markdown
sections, one per asset class, each line ``path:line — added|removed: text``;
``--json`` prints the same data as an object keyed by asset class. The exit
status is 0 whatever is found, and 2 when git fails.

Only the standard library is used.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections.abc import Callable
from typing import Any

REGISTRY_PATH = "tests/assurance/guarantees.yaml"
WATCHED_FILES: dict[str, tuple[str, ...]] = {
    "registry": (REGISTRY_PATH,),
    "comparison-modes": ("tests/assurance/frames.py",),
    "hypothesis": ("tests/assurance/hypothesis_profiles.py",),
    "anti-vacuity": ("tests/assurance/vacuity.py",),
    "scopes": ("tests/assurance/scopes.yaml", "scripts/assurance_scopes.py"),
    "gap-baseline": ("tests/assurance/gap-baseline.json",),
    "asset-diff": ("scripts/assurance/asset_diff.py",),
    "mutants": (
        "tests/assurance/mutants/library.yaml",
        "tests/assurance/mutants/mutmut-floor.json",
        "scripts/assurance/mutant_library.py",
    ),
    "reference-model": (
        "tests/assurance/write_path/model.py",
        "tests/assurance/write_path/mirror.py",
        "tests/assurance/write_path/divergences.py",
        "tests/assurance/write_path/specs.py",
        "tests/assurance/covering.py",
    ),
}

# Directories whose every file belongs to a class: a curated patch removed or edited
# changes what the kill matrix measures.
WATCHED_DIRS: dict[str, tuple[str, ...]] = {
    "mutants": ("tests/assurance/mutants/patches/",),
}

# Line-level patterns, applied to tests/**/*.py only.
LINE_MATCHERS: dict[str, Callable[[str], bool]] = {
    "markers": lambda t: "mark.guarantee" in t or "control=" in t,
    "comparison-modes": lambda t: "assert_frames_equal" in t or 'mode="' in t,
    "hypothesis": lambda t: any(
        k in t for k in ("@settings(", "settings.register_profile", "max_examples", "derandomize")
    ),
    "anti-vacuity": lambda t: "@requires_cases(" in t,
    "xfail": lambda t: "pytest.mark.xfail" in t or ("xfail(" in t and "strict=True" in t),
}

CLASSES = (
    "registry",
    "markers",
    "comparison-modes",
    "hypothesis",
    "anti-vacuity",
    "xfail",
    "scopes",
    "gap-baseline",
    "asset-diff",
    "reference-model",
    "mutants",
)

_HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


class GitError(Exception):
    """Raised when a git command fails."""


def _git_diff(base: str, spec: str) -> str:
    """Run ``git diff`` for ``spec`` (a revision range) and return its output."""
    cmd = ["git", "-c", "core.quotepath=off", "diff", "--no-color", "--unified=0"]
    proc = subprocess.run([*cmd, *spec.split()], capture_output=True, text=True)
    if proc.returncode != 0:
        raise GitError(proc.stderr.strip() or f"git diff failed for {base}")
    return proc.stdout


def get_diff(base: str) -> str:
    """Return the zero-context diff of ``base`` against HEAD."""
    try:
        return _git_diff(base, f"{base}...HEAD")
    except GitError as err:
        if "no merge base" not in str(err):
            raise
    return _git_diff(base, f"{base} HEAD")


def parse_diff(diff: str) -> list[tuple[str, int, str, str]]:
    """Parse a zero-context diff into ``(path, line, change, text)`` tuples."""
    changes: list[tuple[str, int, str, str]] = []
    old_path = new_path = ""
    old_line = new_line = 0
    in_hunk = False
    for raw in diff.splitlines():
        if raw.startswith("diff --git "):
            in_hunk = False
        elif not in_hunk and raw.startswith("--- "):
            old_path = raw[4:].removeprefix("a/")
        elif not in_hunk and raw.startswith("+++ "):
            new_path = raw[4:].removeprefix("b/")
        elif m := _HUNK.match(raw):
            in_hunk = True
            old_line, new_line = int(m.group(1)), int(m.group(3))
        elif in_hunk and raw.startswith("+"):
            path = old_path if new_path == "/dev/null" else new_path
            changes.append((path, new_line, "added", raw[1:].strip()))
            new_line += 1
        elif in_hunk and raw.startswith("-"):
            path = new_path if old_path == "/dev/null" else old_path
            changes.append((path, old_line, "removed", raw[1:].strip()))
            old_line += 1
    return changes


def classify(changes: list[tuple[str, int, str, str]]) -> dict[str, list[dict[str, Any]]]:
    """Group changed lines by asset class, omitting classes with no changes."""
    found: dict[str, list[dict[str, Any]]] = {name: [] for name in CLASSES}
    for path, line, change, text in changes:
        item = {"path": path, "line": line, "change": change, "text": text}
        is_test = path.startswith("tests/") and path.endswith(".py")
        for name in CLASSES:
            by_path = path in WATCHED_FILES.get(name, ()) or path.startswith(
                WATCHED_DIRS.get(name, ())
            )
            by_line = is_test and name in LINE_MATCHERS and LINE_MATCHERS[name](text)
            if by_path or by_line:
                found[name].append(item)
    return {name: items for name, items in found.items() if items}


def render_markdown(listing: dict[str, list[dict[str, Any]]]) -> str:
    """Render the listing as Markdown sections."""
    if not listing:
        return "No assurance asset changes.\n"
    out: list[str] = []
    for name in CLASSES:
        if name not in listing:
            continue
        out.append(f"### {name}\n")
        for i in listing[name]:
            out.append(f"- {i['path']}:{i['line']} — {i['change']}: {i['text']}")
        out.append("")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    """Print the asset-change listing for BASE...HEAD."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("base", help="base ref to compare HEAD against")
    parser.add_argument("--json", action="store_true", help="print JSON instead of Markdown")
    args = parser.parse_args(argv)
    try:
        listing = classify(parse_diff(get_diff(args.base)))
    except GitError as err:
        print(f"asset_diff: {err}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(listing, indent=2))
    else:
        print(render_markdown(listing), end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
