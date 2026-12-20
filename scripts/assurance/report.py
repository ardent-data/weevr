#!/usr/bin/env python3
"""Report an assurance run and hold the guarantee gaps to a baseline.

Combines a milestone or campaign run's family results with the guarantee → mechanism
index (``scripts/assurance/guarantee_index.py --json``) into a Markdown summary and a
JSON report. Three kinds of gap are counted:

* ``no-mechanism``: a registered guarantee no test cites;
* ``uncontrolled``: a test citing a guarantee with no recorded negative control (one per
  guarantee and test);
* ``unverified-assumption``: a trusted assumption whose trust basis is ``unverified`` or
  missing.

``tests/assurance/gap-baseline.json`` holds the accepted count of each. The run fails
when any count rises above it. A count below it is reported so the baseline can be
lowered; raising the baseline weakens verification and needs the owner's approval.

Usage:
    python scripts/assurance/report.py --index INDEX.json --decisions DECISIONS.json
        --results-dir DIR --profile milestone|campaign [--fresh] [--seed SEED]
        [--baseline PATH] [--json-out PATH] [--markdown-out PATH] [--matrix MATRIX.json]

``DECISIONS.json`` is the plan's decision list (``[{"family", "decision", "reason"}]``,
from ``scripts/evidence.py assurance-plan``). ``DIR`` holds one result file per family
that ran (``{"family", "decision", "result", "seconds", "key"}``). A family the plan
reused is reported as ``reused``; one it ran that left no result file (a timeout, a
cancelled leg) as ``missing``; stubs are left out.

``DIR`` also holds one ``mutant-<id>.json`` per mutant leg (``scripts/assurance/mutation.py
score``). With ``--matrix`` (the plan's matrix), the report adds the kill matrix: one row
per planned mutant, ``missing`` when its leg left no file. The mutation family has no
family result file; its row passes only when every planned mutant was killed. A family a
campaign skips is reported as ``skipped``.

Exit status: 0 when every family passed, was reused or was skipped, every curated
mutant was killed, and every gap is within its baseline; 1 when a family failed or is
missing, a curated mutant survived, didn't apply, errored or is missing, or a gap count
exceeds its baseline; 2 when an input can't be read.

Only the standard library is used.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
BASELINE_PATH = ROOT / "tests" / "assurance" / "gap-baseline.json"
INDEX_VERSION = 1
MUTANT_RESULT_VERSION = 1
FAN_OUT_FAMILY = "mutation"
# A leg passed: a curated mutant was killed, or mutmut met every floor.
PASSING = ("killed", "pass")
BASELINE_VERSION = 1
GAP_CLASSES = ("no-mechanism", "uncontrolled", "unverified-assumption")


class ReportError(ValueError):
    """An input to the report is missing or malformed."""


def gaps(index: dict[str, Any]) -> dict[str, list[str]]:
    """Return the names behind each gap class in the guarantee index."""
    if index.get("version") != INDEX_VERSION:
        raise ReportError(f"unknown guarantee index version {index.get('version')!r}")
    found: dict[str, list[str]] = {name: [] for name in GAP_CLASSES}
    for guarantee in index.get("guarantees", []):
        if not guarantee["mechanisms"]:
            found["no-mechanism"].append(guarantee["name"])
        for mechanism in guarantee["mechanisms"]:
            if not mechanism["controlled"]:
                found["uncontrolled"].append(f"{guarantee['name']} — {mechanism['nodeid']}")
    for assumption in index.get("assumptions", []):
        if (assumption.get("trust_basis") or {}).get("class") in (None, "unverified"):
            found["unverified-assumption"].append(assumption["name"])
    return {name: sorted(names) for name, names in found.items()}


def merge_mutants(
    matrix: list[dict[str, Any]], results: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """One row per mutant leg the plan's matrix holds: its result, or ``missing``."""
    found = {r.get("mutant"): r for r in results}
    rows: list[dict[str, Any]] = []
    for entry in matrix:
        mutant = entry.get("mutant")
        if entry.get("family") != FAN_OUT_FAMILY or not mutant:
            continue
        result = found.get(mutant)
        if result is None:
            rows.append(
                {
                    "mutant": mutant,
                    "guarantee": "",
                    "verdict": "missing",
                    "killers": [],
                    "flaky": [],
                    "seconds": None,
                }
            )
            continue
        if result.get("version") != MUTANT_RESULT_VERSION:
            raise ReportError(f"mutant {mutant}: unknown result version {result.get('version')!r}")
        rows.append(
            {
                "mutant": mutant,
                "guarantee": result.get("guarantee", ""),
                "verdict": result.get("verdict", ""),
                "killers": list(result.get("killers", [])),
                "flaky": list(result.get("flaky", [])),
                "seconds": result.get("seconds"),
                **({"modules": result["modules"]} if "modules" in result else {}),
            }
        )
    return rows


def merge_results(
    decisions: list[dict[str, Any]],
    results: list[dict[str, Any]],
    mutants: list[dict[str, Any]] | None = None,
    held_out: bool = False,
) -> list[dict[str, Any]]:
    """One row per non-stub family: its result file, or ``reused`` / ``missing`` without one.

    The mutation family runs as one leg per mutant and leaves no family result file: when
    ``mutants`` (from :func:`merge_mutants`) is given, its row passes only if every
    planned mutant was killed. A family a campaign skips is reported as ``skipped``.
    """
    ran = {r.get("family"): r for r in results}
    rows: list[dict[str, Any]] = []
    for decision in decisions:
        family, verdict = decision.get("family", ""), decision.get("decision", "")
        if verdict == "stub":
            continue
        if verdict == "skipped":
            rows.append(
                {"family": family, "decision": verdict, "result": "skipped", "seconds": None}
            )
            continue
        if family == FAN_OUT_FAMILY and verdict == "ran" and mutants is not None:
            ok = PASSING if not held_out else ("killed", "survived", "does-not-apply")
            passed = bool(mutants) and all(m["verdict"] in ok for m in mutants)
            rows.append(
                {
                    "family": family,
                    "decision": verdict,
                    "result": "pass" if passed else "fail",
                    "seconds": max((m.get("seconds") or 0 for m in mutants), default=None),
                    "key": "",
                }
            )
            continue
        if family in ran:
            rows.append(ran[family])
        else:
            result = "reused" if verdict.startswith("reused") else "missing"
            rows.append(
                {
                    "family": family,
                    "decision": verdict,
                    "result": result,
                    "seconds": None,
                    "key": "",
                }
            )
    return rows


def load_baseline(path: Path) -> dict[str, int]:
    """Read the accepted gap counts."""
    try:
        raw = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise ReportError(f"{path}: unreadable: {exc}") from exc
    if raw.get("version") != BASELINE_VERSION:
        raise ReportError(f"{path}: unknown version {raw.get('version')!r}")
    counts = raw.get("counts", {})
    if set(counts) != set(GAP_CLASSES) or not all(
        isinstance(v, int) and v >= 0 for v in counts.values()
    ):
        raise ReportError(f"{path}: counts must give a whole number for {', '.join(GAP_CLASSES)}")
    return counts


def build_report(
    *,
    profile: str,
    fresh: bool,
    seed: str | None,
    families: list[dict[str, Any]],
    index: dict[str, Any],
    baseline: dict[str, int],
    mutants: list[dict[str, Any]] | None = None,
    held_out: bool = False,
) -> dict[str, Any]:
    """Assemble the JSON report; ``over_baseline`` lists the gap classes above it.

    With ``held_out`` the mutants are fresh ones: a survivor or a patch that doesn't
    apply is a finding, not a failure, and the report gives the held-out kill rate.
    Only a leg that errored or left no result fails the run.
    """
    mutants = mutants or []
    failing = ("error", "missing") if held_out else None
    found = gaps(index)
    gap_report = {
        name: {"count": len(found[name]), "baseline": baseline[name], "names": found[name]}
        for name in GAP_CLASSES
    }
    return {
        "version": 1,
        "profile": profile,
        "fresh": fresh,
        "hypothesis": {"profile": profile, "seed": seed},
        "families": [
            {
                "family": f.get("family", ""),
                "decision": f.get("decision", ""),
                "result": f.get("result", ""),
                "seconds": f.get("seconds"),
                "key": (f.get("key") or "")[:12],
            }
            for f in families
        ],
        "gaps": gap_report,
        "over_baseline": [n for n in GAP_CLASSES if gap_report[n]["count"] > baseline[n]],
        "under_baseline": [n for n in GAP_CLASSES if gap_report[n]["count"] < baseline[n]],
        "not_passed": [
            f.get("family", "")
            for f in families
            if f.get("result") not in ("pass", "reused", "skipped")
        ],
        "mutants": mutants,
        "not_killed": [
            m["mutant"]
            for m in mutants
            if (m["verdict"] in failing if failing else m["verdict"] not in PASSING)
        ],
        "held_out": _held_out(mutants) if held_out else None,
        "mutmut": next((m["modules"] for m in mutants if "modules" in m), {}),
        "flaky": sorted({nodeid for m in mutants for nodeid in m["flaky"]}),
    }


def _held_out(mutants: list[dict[str, Any]]) -> dict[str, Any]:
    """The held-out kill rate: killed over scored (a patch that didn't apply isn't scored)."""
    scored = [m for m in mutants if m["verdict"] in ("killed", "survived")]
    killed = [m for m in scored if m["verdict"] == "killed"]
    by_guarantee: dict[str, dict[str, int]] = {}
    for m in scored:
        entry = by_guarantee.setdefault(m["guarantee"], {"scored": 0, "killed": 0})
        entry["scored"] += 1
        entry["killed"] += m["verdict"] == "killed"
    return {
        "scored": len(scored),
        "killed": len(killed),
        "kill_rate": round(len(killed) / len(scored), 4) if scored else None,
        "survivors": [m["mutant"] for m in scored if m["verdict"] == "survived"],
        "not_applied": [m["mutant"] for m in mutants if m["verdict"] == "does-not-apply"],
        "by_guarantee": dict(sorted(by_guarantee.items())),
    }


def render_markdown(report: dict[str, Any]) -> str:
    """Render the report for the job summary."""
    lines = [f"### Assurance run: {report['profile']}" + (" (fresh)" if report["fresh"] else "")]
    lines.append("")
    if report["hypothesis"]["seed"]:
        lines += [f"- Hypothesis seed: `{report['hypothesis']['seed']}`", ""]
    lines += ["| family | decision | result | seconds |", "|---|---|---|---|"]
    for f in report["families"]:
        lines.append(f"| {f['family']} | {f['decision']} | {f['result']} | {f['seconds']} |")
    lines += ["", "| gap | count | baseline |", "|---|---|---|"]
    for name, gap in report["gaps"].items():
        lines.append(f"| {name} | {gap['count']} | {gap['baseline']} |")
    for name in report["over_baseline"]:
        lines += ["", f"**{name} is above its baseline:**"]
        lines += [f"- {n}" for n in report["gaps"][name]["names"]]
    if report["not_passed"]:
        lines += ["", f"**Did not pass:** {', '.join(report['not_passed'])}"]
    for name in report["under_baseline"]:
        lines += ["", f"{name} is below its baseline: the baseline can be lowered."]
    if report["mutmut"]:
        lines += ["", "#### mutmut", "", "| module | score | floor | killed | survived |"]
        lines += ["|---|---|---|---|---|"]
        for module, m in report["mutmut"].items():
            lines.append(
                f"| {module} | {m['score']} | {m['floor']} | {m['killed']} | {m['survived']} |"
            )
        rising = [module for module, m in report["mutmut"].items() if m["score"] > m["floor"]]
        if rising:
            lines += ["", f"Above its floor (the floor can rise): {', '.join(rising)}"]
    curated = [m for m in report["mutants"] if "modules" not in m]
    if curated:
        lines += ["", "#### Kill matrix", ""]
        lines += ["| mutant | guarantee | verdict | killing tests | seconds |"]
        lines += ["|---|---|---|---|---|"]
        for m in curated:
            lines.append(
                f"| {m['mutant']} | {m['guarantee']} | {m['verdict']} | "
                f"{len(m['killers'])} | {m['seconds']} |"
            )
    held = report.get("held_out")
    if held:
        lines += ["", f"Held-out kill rate: {held['killed']} of {held['scored']}"]
        lines += ["", "| guarantee | scored | killed |", "|---|---|---|"]
        for name, counts in held["by_guarantee"].items():
            lines.append(f"| {name} | {counts['scored']} | {counts['killed']} |")
        if held["survivors"]:
            lines += ["", f"Survived (each needs a disposition): {', '.join(held['survivors'])}"]
        if held["not_applied"]:
            lines += ["", f"Did not apply: {', '.join(held['not_applied'])}"]
    if report["not_killed"]:
        label = "Errored or missing" if held else "Not killed"
        lines += ["", f"**{label}:** {', '.join(report['not_killed'])}"]
    if report["flaky"]:
        lines += ["", "Failed on clean code too (flaky, not counted as kills):"]
        lines += [f"- {nodeid}" for nodeid in report["flaky"]]
    return "\n".join(lines) + "\n"


def _read_json(path: Path, kind: type = dict) -> Any:
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise ReportError(f"{path}: unreadable: {exc}") from exc
    if not isinstance(data, kind):
        raise ReportError(f"{path}: not a JSON {'object' if kind is dict else 'list'}")
    return data


def _read_results(directory: Path, prefix: str) -> list[dict[str, Any]]:
    if not directory.is_dir():
        return []
    return [_read_json(path) for path in sorted(directory.glob(f"{prefix}-*.json"))]


def main(argv: list[str] | None = None) -> int:
    """Write the report; exit 1 when a family didn't pass or a gap count exceeds its baseline."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument("--decisions", type=Path, required=True)
    parser.add_argument("--results-dir", type=Path, required=True)
    parser.add_argument("--profile", required=True, choices=("milestone", "campaign"))
    parser.add_argument("--fresh", action="store_true")
    parser.add_argument("--seed")
    parser.add_argument("--baseline", type=Path, default=BASELINE_PATH)
    parser.add_argument("--json-out", type=Path)
    parser.add_argument("--markdown-out", type=Path)
    parser.add_argument("--matrix", type=Path, help="the plan's matrix (mutant legs)")
    parser.add_argument(
        "--mutants", choices=("curated", "fresh"), default="curated", help="which mutants ran"
    )
    args = parser.parse_args(argv)
    try:
        matrix = _read_json(args.matrix, list) if args.matrix else []
        mutants = merge_mutants(matrix, _read_results(args.results_dir, "mutant"))
        report = build_report(
            profile=args.profile,
            fresh=args.fresh,
            seed=args.seed,
            families=merge_results(
                _read_json(args.decisions, list),
                _read_results(args.results_dir, "result"),
                mutants if any(e.get("mutant") for e in matrix) else None,
                held_out=args.mutants == "fresh",
            ),
            index=_read_json(args.index),
            baseline=load_baseline(args.baseline),
            mutants=mutants,
            held_out=args.mutants == "fresh",
        )
    except (ReportError, KeyError, TypeError) as exc:
        print(f"report: {exc}", file=sys.stderr)
        return 2
    markdown = render_markdown(report)
    if args.json_out:
        args.json_out.write_text(json.dumps(report, indent=2) + "\n")
    if args.markdown_out:
        args.markdown_out.write_text(markdown)
    else:
        print(markdown, end="")
    failed = report["over_baseline"] or report["not_passed"] or report["not_killed"]
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
