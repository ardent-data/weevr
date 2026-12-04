"""Shared helpers for the telemetry characterization goldens.

Used by ``tests/weevr/telemetry/test_characterization.py`` (which records and
checks the goldens) and ``tests/weevr/telemetry/test_tree.py`` (which checks
the stored-run fixture against them).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

GOLDENS = Path(__file__).parent / "weevr" / "telemetry" / "goldens"
# The stored run keeps the tmp paths of the machine that recorded it, and rendered
# paths are truncated by length. Whenever the stored run is regenerated, re-record
# the render goldens in the same run (WEEVR_REGEN_GOLDENS=1) so they stay in step.
STORED_RUN = Path(__file__).parent / "fixtures" / "telemetry"
# Shared by the characterization tmp-dir fixture and the path normalizer.
TMP_BASENAME = "characterization"
NODE_SPAN_PREFIXES = ("loom:", "weave:", "thread:")


def span_structure(spans: list[Any]) -> list[dict[str, Any]]:
    """Reduce spans to name, parent name, status, attribute keys, links and events, sorted."""
    by_id = {s.span_id: s.name for s in spans}
    rows = [
        {
            "name": s.name,
            "parent": by_id.get(s.parent_span_id) if s.parent_span_id else None,
            "status": str(s.status),
            "attribute_keys": sorted(s.attributes),
            "links": sorted(
                [
                    {
                        "target": by_id.get(link.span_id, "?"),
                        "kind": link.attributes.get("weevr.link.kind"),
                    }
                    for link in s.links
                ],
                key=lambda link: (link["target"], str(link["kind"])),
            ),
            "events": sorted(
                [{"name": e.name, "attribute_keys": sorted(e.attributes)} for e in s.events],
                key=lambda e: e["name"],
            ),
        }
        for s in spans
    ]
    return sorted(rows, key=lambda r: (r["name"], r["parent"] or ""))


def node_spans(spans: list[Any]) -> list[Any]:
    """Keep only loom, weave and thread spans (the set the v1 ``*Trace`` family carried)."""
    return [s for s in spans if s.name.startswith(NODE_SPAN_PREFIXES)]


_SUBS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"/[^\s\"'<>]*pytest-[^\s\"'<>]*"), "<TMP>"),
    # Truncated tmp paths ("…9/characterization0/x") lose the pytest- prefix.
    (re.compile(rf"[^\s\"'<>]*{TMP_BASENAME}\d+/"), "<TMP>/"),
    (re.compile(r"\b[0-9a-f]{32}\b"), "<TRACE_ID>"),
    (re.compile(r"\b[0-9a-f]{16}\b"), "<SPAN_ID>"),
    (re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?"), "<TS>"),
    # Deliberately loose: any "N s/m/h/ms" token is blanked, wherever it appears. Real
    # durations vary run to run, and a tighter pattern would let one slip into a golden.
    # Spans are timed on the wall clock, so a host clock stepping back mid-span yields a
    # negative duration: its sign is blanked with it.
    (re.compile(r"-?\b\d+(\.\d+)?\s?(ms|s|m|h)\b"), "<DUR>"),
    (re.compile(r"\b\d+m \d+s\b"), "<DUR>"),
]

_SVG = re.compile(r"<svg.*?</svg>", re.DOTALL)
_SVG_NUM_ATTR = re.compile(r'="-?\d+(\.\d+)?"')


def normalize(text: str) -> str:
    """Blank durations, timestamps, ids, temp paths and SVG geometry in rendered output."""
    # Timeline bars are positioned from durations: blank numeric attributes inside SVG.
    text = _SVG.sub(lambda m: _SVG_NUM_ATTR.sub('="N"', m.group(0)), text)
    for pattern, repl in _SUBS:
        text = pattern.sub(repl, text)
    return text
