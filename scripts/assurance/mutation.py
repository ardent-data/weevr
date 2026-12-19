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
* ``plan`` — print each mutant's leg as JSON: ``[{"mutant", "commands", "budget"}]``
  (see :func:`plan_legs`).
* ``family-evidence --matrix FILE --results-dir DIR`` — print the mutation family's key
  parts (from the plan's matrix) when every leg's result passed on the planned runner
  image; exit 1 with the reason otherwise. The report job records evidence from them.
* ``score ID --commands JSON --out FILE`` — apply one mutant, run each command (a pytest
  argv list) with the ``mutation_outcomes`` plugin, revert, and re-run on clean code only
  the tests that failed. Writes ``{"version", "mutant", "guarantee", "verdict", "killers",
  "flaky", "seconds", "detail"}``; ``verdict`` is ``killed``, ``survived``,
  ``does-not-apply`` or ``error``. Exits 0 when killed, 1 when survived, 2 otherwise.
  Refuses a checkout with changes to tracked files, and reports an error if one is left
  behind.

Usage:
    python scripts/assurance/mutation.py [--root DIR] [--library FILE] [--fresh] check-apply
    python scripts/assurance/mutation.py [--root DIR] [--library FILE] [--fresh] score ID
        --commands JSON --out FILE

``--fresh`` reads the library as a held-out manifest (``id``, ``patch``, ``guarantee``).
Run ``score`` only in a checkout nothing else is using: it edits tracked files.

Needs PyYAML (``mutant_library.py`` reads the manifest).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mutant_library  # noqa: E402  (beside this script, found through the path above)
import mutation_outcomes  # noqa: E402

RESULT_VERSION = 1
SUITE = "suite"
# Added to a leg's budget for checkout, sync, Spark start-up and the clean re-check.
LEG_SETUP_MINUTES = 10
VERDICTS = ("killed", "survived", "does-not-apply", "error")
PLUGIN_DIR = Path(__file__).resolve().parent
# pytest exit codes 0 (all passed), 1 (some failed) and 2 (interrupted, which includes
# collection errors) mean the run recorded what it could; others mean it didn't run.
RAN = (0, 1, 2)


class ScoreError(RuntimeError):
    """The checkout can't be scored (it has changes to tracked files)."""


@dataclass
class Result:
    """What scoring one mutant found."""

    mutant: str
    guarantee: str
    verdict: str
    killers: list[str] = field(default_factory=list)
    flaky: list[str] = field(default_factory=list)
    seconds: float = 0.0
    detail: str = ""
    runner_image: str | None = field(default_factory=lambda: _runner_image())

    def as_dict(self) -> dict[str, object]:
        """Return the result file's body."""
        return {
            "version": RESULT_VERSION,
            "mutant": self.mutant,
            "guarantee": self.guarantee,
            "verdict": self.verdict,
            "killers": self.killers,
            "flaky": self.flaky,
            "seconds": round(self.seconds, 1),
            "detail": self.detail,
            "runner_image": self.runner_image,
        }


def _runner_image() -> str | None:
    """The runner image the workflow passes in ``RUNNER_IMAGE`` (``ImageOS/ImageVersion``)."""
    return os.environ.get("RUNNER_IMAGE") or None


# Verdicts of a leg that passed: a curated mutant killed, a score at or above its floor.
PASSING = ("killed", "pass")


def family_evidence(
    matrix: list[dict[str, Any]], results_dir: Path, family: str = "mutation"
) -> tuple[dict[str, Any] | None, str]:
    """Return the family's key parts if every one of its legs passed, else ``None``.

    Evidence for the mutation family is written once, after all its legs: one passing leg
    must never vouch for the others. Every planned leg needs its ``mutant-<id>.json``
    with a passing verdict, run on the runner image the plan keyed.
    """
    legs = [entry for entry in matrix if entry.get("family") == family and entry.get("mutant")]
    if not legs:
        return None, "no legs planned"
    parts = legs[0].get("parts")
    if not parts:
        return None, "the plan has no key parts"
    planned_image = (parts.get("environment") or {}).get("runner_image")
    for leg in legs:
        path = results_dir / f"mutant-{leg['mutant']}.json"
        if not path.is_file():
            return None, f"{leg['mutant']}: no result"
        body = json.loads(path.read_text())
        if body.get("version") != RESULT_VERSION:
            return None, f"{leg['mutant']}: unknown result version {body.get('version')!r}"
        if body.get("verdict") not in PASSING:
            return None, f"{leg['mutant']}: {body.get('verdict')}"
        if body.get("runner_image") != planned_image:
            return (
                None,
                f"{leg['mutant']}: ran on {body.get('runner_image')}, planned on {planned_image}",
            )
    return parts, "every leg passed"


def write_result(result: Result, path: Path) -> None:
    """Write ``result`` as JSON to ``path``."""
    path.write_text(json.dumps(result.as_dict(), indent=2) + "\n")


def check_apply(root: Path, library: mutant_library.Library) -> list[str]:
    """Return a problem line for each patch that doesn't apply under ``root``."""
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


def plan_legs(
    *,
    scopes_path: Path | None = None,
    library_path: Path = mutant_library.LIBRARY_PATH,
    curated: bool = True,
) -> list[dict[str, object]]:
    """Return one leg per mutant: the commands it runs and its budget in minutes.

    A leg runs the suite's declared command, then the command of every family with a
    mechanism whose scope covers a file the patch touches, in declaration order. Stubs,
    the whole-tree suite (already first) and families that run only in the assurance
    workflow (the mutation family itself) are skipped. Commands run under ``uv run``.
    """
    module = mutant_library.scopes_module()
    scopes = module.load_scopes(scopes_path or module.SCOPES_PATH)
    library = mutant_library.load_library(library_path, curated=curated, scopes_path=scopes_path)
    suite = scopes.get(SUITE)
    if suite.mechanism is None:
        raise ValueError("the suite family has no mechanism")
    covering = [
        family
        for family in scopes.families
        if family.mechanism is not None
        and not family.whole_tree
        and family.mechanism.runs_in != "assurance"
    ]
    legs: list[dict[str, object]] = []
    for mutant in library.mutants:
        files = mutant.files()
        chosen = [suite, *(f for f in covering if any(f.matches(path) for path in files))]
        legs.append(
            {
                "mutant": mutant.id,
                "commands": [["uv", "run", *f.mechanism.command] for f in chosen if f.mechanism],
                "budget": sum(f.mechanism.budget_minutes for f in chosen if f.mechanism)
                + LEG_SETUP_MINUTES,
            }
        )
    return legs


def _tracked_changes(root: Path) -> str:
    return subprocess.run(
        ["git", "-C", str(root), "status", "--porcelain", "--untracked-files=no"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def recheck_command(command: list[str], nodeids: list[str]) -> list[str]:
    """Return the command that re-runs only ``nodeids``: the pytest launcher, no filters."""
    launcher = command[: command.index("pytest") + 1] if "pytest" in command else command[:1]
    return [*launcher, "-o", "addopts=", "-m", "", "-p", "no:cacheprovider", *nodeids]


def _run(root: Path, argv: list[str], outcomes: Path) -> tuple[int, dict[str, bool]]:
    env = dict(os.environ)
    env[mutation_outcomes.ENV] = str(outcomes)
    # A fresh bytecode cache per run: a same-size edit within the same second would
    # otherwise reuse bytecode compiled from the other version of the file.
    env["PYTHONPYCACHEPREFIX"] = str(outcomes.with_suffix(".pycache"))
    env["PYTHONPATH"] = os.pathsep.join(p for p in (str(PLUGIN_DIR), env.get("PYTHONPATH")) if p)
    code = subprocess.run([*argv, "-p", "mutation_outcomes"], cwd=root, env=env).returncode
    return code, mutation_outcomes.read_outcomes(outcomes)


def _revert(root: Path, patch: Path, files: tuple[str, ...]) -> None:
    reverted = subprocess.run(
        ["git", "-C", str(root), "apply", "-R", str(patch)], capture_output=True
    )
    if reverted.returncode != 0:
        subprocess.run(["git", "-C", str(root), "checkout", "--", *files], capture_output=True)


def _failed_on_clean(nodeid: str, clean: dict[str, bool]) -> bool:
    """Whether ``nodeid`` failed (or wasn't seen) in the clean re-run.

    A module that failed to collect on the mutant is recorded under the module's id; on
    clean code it collects, and its tests are recorded instead. A test the clean re-run
    didn't record at all didn't pass there.
    """
    if nodeid in clean:
        return clean[nodeid]
    return not any(seen.startswith(f"{nodeid}::") for seen in clean)


def _finish(result: Result, started: float, verdict: str, detail: str = "") -> Result:
    result.verdict = verdict
    result.detail = detail
    result.seconds = time.monotonic() - started
    return result


def score(
    root: Path, mutant: mutant_library.Mutant, commands: list[list[str]], work: Path
) -> Result:
    """Score ``mutant`` in the checkout at ``root`` against ``commands`` (pytest argv lists).

    Raises:
        ScoreError: The checkout has changes to tracked files before scoring.
    """
    if _tracked_changes(root):
        raise ScoreError(f"{root}: not clean (tracked files changed); refusing to score")
    work.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    result = Result(mutant=mutant.id, guarantee=mutant.guarantee, verdict="error")
    applied = subprocess.run(
        ["git", "-C", str(root), "apply", str(mutant.patch)], capture_output=True, text=True
    )
    if applied.returncode != 0:
        return _finish(result, started, "does-not-apply", " ".join(applied.stderr.split()))

    failing: list[tuple[list[str], list[str]]] = []
    problem = ""
    try:
        for i, command in enumerate(commands):
            code, outcomes = _run(root, command, work / f"mutant-{i}.jsonl")
            if code not in RAN or (code != 0 and not outcomes):
                problem = f"command {i} exited {code} without running tests"
                break
            failing.append((command, sorted(n for n, failed in outcomes.items() if failed)))
    finally:
        _revert(root, mutant.patch, mutant.files())
    if _tracked_changes(root):
        return _finish(result, started, "error", "the checkout has changes after the revert")
    if problem:
        return _finish(result, started, "error", problem)

    killers: set[str] = set()
    flaky: set[str] = set()
    for i, (command, nodeids) in enumerate(failing):
        if not nodeids:
            continue
        _, clean = _run(root, recheck_command(command, nodeids), work / f"clean-{i}.jsonl")
        for nodeid in nodeids:
            if _failed_on_clean(nodeid, clean):
                flaky.add(nodeid)
            else:
                killers.add(nodeid)
    result.killers = sorted(killers)
    result.flaky = sorted(flaky - killers)
    return _finish(result, started, "killed" if killers else "survived")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--root", type=Path, default=mutant_library.ROOT)
    parser.add_argument("--library", type=Path, default=mutant_library.LIBRARY_PATH)
    parser.add_argument("--fresh", action="store_true", help="read a held-out manifest")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check-apply", help="check that every patch applies")
    sub.add_parser("plan", help="print each mutant's leg (commands, budget) as JSON")
    record = sub.add_parser(
        "family-evidence", help="print the family's key parts if every leg passed"
    )
    record.add_argument("--matrix", type=Path, required=True)
    record.add_argument("--results-dir", type=Path, required=True)
    scorer = sub.add_parser("score", help="score one mutant")
    scorer.add_argument("mutant")
    scorer.add_argument("--commands", required=True, help="JSON list of pytest argv lists")
    scorer.add_argument("--out", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run one subcommand and return its exit status."""
    args = _parser().parse_args(argv)
    if args.command == "family-evidence":
        parts, reason = family_evidence(json.loads(args.matrix.read_text()), args.results_dir)
        print(reason, file=sys.stderr)
        if parts is None:
            return 1
        print(json.dumps(parts, separators=(",", ":")))
        return 0
    try:
        library = mutant_library.load_library(args.library, curated=not args.fresh)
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
    if args.command == "plan":
        print(json.dumps(plan_legs(library_path=args.library, curated=not args.fresh)))
        return 0
    if args.command == "score":
        commands = json.loads(args.commands)
        with tempfile.TemporaryDirectory() as work:
            try:
                result = score(args.root, library.get(args.mutant), commands, Path(work))
            except ScoreError as exc:
                print(exc, file=sys.stderr)
                return 2
        write_result(result, args.out)
        print(f"{result.mutant}: {result.verdict} ({len(result.killers)} killing tests)")
        return {"killed": 0, "survived": 1}.get(result.verdict, 2)
    return 2  # pragma: no cover - argparse rejects unknown subcommands


if __name__ == "__main__":
    sys.exit(main())
