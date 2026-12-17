"""The upstream mirror: after a CDC run, every key the window touched holds its upstream state.

Upstream is the source system the change log describes. The mirror replays the log as
upstream applied it (an insert or update sets the row, a delete removes it; a delete and
an insert at one position leave the insert, an update and a delete leave nothing) and
checks the target against that, without the doc model. It exists because the model would
repeat a contradiction in the docs.

Where the docs let the target differ from upstream, the spec declares the step
(``CDC_MIRROR_EXEMPT``); a lane is left out of the mirror from that step on.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

Key = tuple[Any, ...]
# Upstream's row: the ordering stamp belongs to the change log, not to the row, so a change
# delivered twice leaves upstream as it was (the doc model checks the stamp).
VALUES = ("v", "w")


def apply(
    upstream: dict[Key, dict[str, Any] | None],
    window: Sequence[Mapping[str, Any]],
    keys: Sequence[str],
) -> set[Key]:
    """Apply one window to ``upstream`` in place; return the keys it touched."""
    by_position: dict[tuple[Key, Any], list[Mapping[str, Any]]] = {}
    for change in window:
        key = tuple(change[k] for k in keys)
        by_position.setdefault((key, change["ts"]), []).append(change)
    for (key, _), changes in sorted(by_position.items(), key=lambda item: item[0][1]):
        ops = {change["op"]: change for change in changes}
        if "I" in ops and "D" in ops:
            upstream[key] = {k: ops["I"][k] for k in VALUES}
        elif "D" in ops:
            upstream[key] = None
        else:
            change = ops.get("U") or ops["I"]
            upstream[key] = {k: change[k] for k in VALUES}
    return {key for key, _ in by_position}


def problems(
    target: Sequence[Mapping[str, Any]],
    upstream: Mapping[Key, dict[str, Any] | None],
    touched: set[Key],
    keys: Sequence[str],
    *,
    flag: str | None,
    deleted_value: bool = True,
) -> list[str]:
    """How the target differs from upstream on the touched keys."""
    found: list[str] = []
    rows: dict[Key, list[Mapping[str, Any]]] = {}
    for row in target:
        rows.setdefault(tuple(row[k] for k in keys), []).append(row)
    for key in sorted(touched, key=repr):
        held = rows.get(key, [])
        live = [row for row in held if not (flag and row.get(flag) == deleted_value)]
        want = upstream.get(key)
        if want is None:
            if live:
                found.append(f"{key}: deleted upstream, live in the target")
        elif len(held) != 1 or len(live) != 1:
            found.append(
                f"{key}: live upstream, {len(live)} live of {len(held)} rows in the target"
            )
        elif {k: live[0][k] for k in VALUES} != want:
            got = {k: live[0][k] for k in VALUES}
            found.append(f"{key}: upstream {want}, target {got}")
    return found
