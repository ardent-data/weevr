#!/usr/bin/env python3
"""Print the guarantee → mechanism index, derived from ``guarantee`` markers.

The index shows, for every registered guarantee, the tests that cite it and whether each
has a recorded negative control (``control=``); a guarantee is complete when at least one
of its tests has one. It also lists the trusted assumptions by trust basis, unverified
first, with the guarantees that rely on each.

Usage:
    python scripts/assurance/guarantee_index.py [--json]

The index comes from a collect-only pytest run over the whole suite (Spark tests
included; no test runs). Exit status: 0 on success, 2 when the registry or collection
fails.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
TRUST_ORDER = (
    "unverified",
    "empirical",
    "operational-precondition",
    "constrained-environment",
    "documented",
)


def collect_index() -> dict[str, Any]:
    """Run a collect-only pytest pass and return the index it writes.

    Raises:
        RuntimeError: when pytest fails to collect (an invalid registry or marker).
    """
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "index.json"
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "--collect-only",
                "-q",
                "-m",
                "",
                "-p",
                "no:cacheprovider",
                f"--guarantee-index={out}",
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0 or not out.exists():
            raise RuntimeError((proc.stderr or proc.stdout).strip() or "collection failed")
        return json.loads(out.read_text())


def render_markdown(index: dict[str, Any]) -> str:
    """Render the index as Markdown: incomplete guarantees first, then assumptions."""
    guarantees = sorted(index["guarantees"], key=lambda g: (g["complete"], g["name"]))
    done = sum(1 for g in guarantees if g["complete"])
    lines = [f"## Guarantees ({done} of {len(guarantees)} complete)", ""]
    for g in guarantees:
        controlled = sum(1 for m in g["mechanisms"] if m["controlled"])
        status = "complete" if g["complete"] else "**incomplete**"
        lines.append(
            f"- `{g['name']}` — {status}: {len(g['mechanisms'])} test(s), {controlled} controlled"
        )
        for m in g["mechanisms"]:
            mark = "controlled" if m["controlled"] else "uncontrolled"
            lines.append(f"    - `{m['nodeid']}` ({mark})")
    assumptions = sorted(
        index["assumptions"],
        key=lambda a: (_trust_rank(a["trust_basis"]["class"]), a["name"]),
    )
    lines += ["", f"## Trusted assumptions ({len(assumptions)})", ""]
    for a in assumptions:
        relied = ", ".join(f"`{n}`" for n in a["relied_on_by"]) or "none"
        lines.append(f"- `{a['name']}` — {a['trust_basis']['class']}; relied on by {relied}")
    return "\n".join(lines) + "\n"


def _trust_rank(basis_class: str | None) -> int:
    return TRUST_ORDER.index(basis_class) if basis_class in TRUST_ORDER else -1


def main(argv: list[str] | None = None) -> int:
    """Print the index as Markdown, or JSON with ``--json``."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--json", action="store_true", help="print JSON instead of Markdown")
    args = parser.parse_args(argv)
    try:
        index = collect_index()
    except RuntimeError as err:
        print(f"guarantee_index: {err}", file=sys.stderr)
        return 2
    print(json.dumps(index, indent=2) if args.json else render_markdown(index), end="")
    if args.json:
        print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
