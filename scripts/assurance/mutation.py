#!/usr/bin/env python3
"""Score the suite against curated and held-out mutants.

A mutant is a patch that puts a plausible bug into the engine. The suite **kills** it
when a test that passed (or xfailed) on clean code fails, errors or strictly XPASSes
with the patch applied, and passes again on clean code. A mutant no test kills
**survives**. Detection is always measured this way; it is never inferred from which
code a test reaches.

Subcommands:

* ``check-apply`` — check that every curated patch applies to the checkout
  (``git apply --check``). Exits 1 naming each patch that doesn't.

Usage:
    python scripts/assurance/mutation.py [--root DIR] check-apply

Needs PyYAML (``mutant_library.py`` reads the manifest).
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mutant_library  # noqa: E402  (beside this script, found through the path above)


def check_apply(root: Path, library: mutant_library.Library) -> list[str]:
    """Return a problem line for each curated patch that doesn't apply under ``root``."""
    problems: list[str] = []
    for mutant in library.mutants:
        result = subprocess.run(
            ["git", "-C", str(root), "apply", "--check", str(mutant.patch)],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            cause = " ".join(result.stderr.split()) or "git apply --check failed"
            problems.append(f"{mutant.id}: {mutant.patch.name} does not apply: {cause}")
    return problems


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--root", type=Path, default=mutant_library.ROOT)
    parser.add_argument("--library", type=Path, default=mutant_library.LIBRARY_PATH)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check-apply", help="check that every curated patch applies")
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run one subcommand and return its exit status."""
    args = _parser().parse_args(argv)
    try:
        library = mutant_library.load_library(args.library)
    except mutant_library.LibraryError as exc:
        print(exc, file=sys.stderr)
        return 2
    if args.command == "check-apply":
        problems = check_apply(args.root, library)
        for line in problems:
            print(line, file=sys.stderr)
        if not problems:
            print(f"{len(library.mutants)} patches apply")
        return 1 if problems else 0
    return 2  # pragma: no cover - argparse rejects unknown subcommands


if __name__ == "__main__":
    sys.exit(main())
