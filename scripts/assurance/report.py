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
        [--baseline PATH] [--json-out PATH] [--markdown-out PATH]

``DECISIONS.json`` is the plan's decision list (``[{"family", "decision", "reason"}]``,
from ``scripts/evidence.py assurance-plan``). ``DIR`` holds one result file per family
that ran (``{"family", "decision", "result", "seconds", "key"}``). A family the plan
reused is reported as ``reused``; one it ran that left no result file (a timeout, a
cancelled leg) as ``missing``; stubs are left out.

Exit status: 0 when every family passed or was reused and every gap is within its
baseline; 1 when a family failed or is missing, or a gap count exceeds its baseline;
2 when an input can't be read.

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


def merge_results(
    decisions: list[dict[str, Any]], results: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """One row per non-stub family: its result file, or ``reused`` / ``missing`` without one."""
    ran = {r.get("family"): r for r in results}
    rows: list[dict[str, Any]] = []
    for decision in decisions:
        family, verdict = decision.get("family", ""), decision.get("decision", "")
        if verdict == "stub":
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
) -> dict[str, Any]:
    """Assemble the JSON report; ``over_baseline`` lists the gap classes above it."""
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
            f.get("family", "") for f in families if f.get("result") not in ("pass", "reused")
        ],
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
    return "\n".join(lines) + "\n"


def _read_json(path: Path, kind: type = dict) -> Any:
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise ReportError(f"{path}: unreadable: {exc}") from exc
    if not isinstance(data, kind):
        raise ReportError(f"{path}: not a JSON {'object' if kind is dict else 'list'}")
    return data


def _read_results(directory: Path) -> list[dict[str, Any]]:
    if not directory.is_dir():
        return []
    return [_read_json(path) for path in sorted(directory.glob("*.json"))]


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
    args = parser.parse_args(argv)
    try:
        report = build_report(
            profile=args.profile,
            fresh=args.fresh,
            seed=args.seed,
            families=merge_results(
                _read_json(args.decisions, list), _read_results(args.results_dir)
            ),
            index=_read_json(args.index),
            baseline=load_baseline(args.baseline),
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
    return 1 if report["over_baseline"] or report["not_passed"] else 0


if __name__ == "__main__":
    sys.exit(main())
