#!/usr/bin/env python3
"""Classify a change by the assurance families it touches and its risk class.

Reads the scope declarations (``tests/assurance/scopes.yaml``) and prints JSON:
``{"risk_class": ..., "families": [...], "unclaimed_product": [...]}``. The risk class
is the highest class among the matched families; a changed ``packages/`` file no family
claims counts as ``semantic``, any other unclaimed file as ``other``.

Usage:
    python scripts/assurance/classify.py PATH [PATH ...]
    python scripts/assurance/classify.py --diff BASE    (changes in BASE...HEAD)

Exit status: 0 with the classification, 2 when git or the declarations fail (the
reason is on stderr). Needs PyYAML (``uv run --no-project --with pyyaml==<lock>``).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from types import ModuleType

SCRIPTS = Path(__file__).resolve().parents[1]


def _scopes_module() -> ModuleType:
    """Import the scopes loader that sits one directory up, beside the other scripts."""
    if str(SCRIPTS) not in sys.path:
        sys.path.insert(0, str(SCRIPTS))
    import assurance_scopes

    return assurance_scopes


def changed_paths(base: str) -> list[str]:
    """Return every path changed in ``BASE...HEAD`` (both sides of a rename).

    Falls back to a plain ``BASE HEAD`` diff when a shallow clone has no merge base.
    """
    cmd = ["git", "-c", "core.quotepath=off", "diff", "--name-only", "--no-renames"]
    proc = subprocess.run([*cmd, f"{base}...HEAD"], capture_output=True, text=True)
    if proc.returncode != 0 and "no merge base" in proc.stderr:
        proc = subprocess.run([*cmd, base, "HEAD"], capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or f"git diff failed for {base}")
    return [line for line in proc.stdout.splitlines() if line]


def main(argv: list[str] | None = None) -> int:
    """Print the classification of the given paths or diff."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("paths", nargs="*", help="repo-relative changed paths")
    parser.add_argument("--diff", metavar="BASE", help="classify the changes in BASE...HEAD")
    parser.add_argument("--scopes", type=Path, help="declarations file (default: the repo's)")
    args = parser.parse_args(argv)
    if bool(args.paths) == bool(args.diff):
        parser.error("give either PATHs or --diff BASE")
    scopes_module = _scopes_module()
    try:
        scopes = scopes_module.load_scopes(args.scopes or scopes_module.SCOPES_PATH)
        paths = changed_paths(args.diff) if args.diff else args.paths
    except (scopes_module.ScopesError, RuntimeError, OSError) as exc:
        print(f"classify: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(scopes_module.classify_paths(scopes, paths).as_dict(), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
