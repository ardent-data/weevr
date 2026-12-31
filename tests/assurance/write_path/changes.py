"""CDC lanes: each step is a set of change rows for one key in one window.

The source is an append-only change log: every run appends one window whose change rows
carry an operation (``I``, ``U``, ``D``) and an ordering value ``ts`` past the previous
window's. A step's meaning depends on whether the key is live upstream, deleted, or never
held; ``classify`` names a window's rows from that state, so the histories reached are
measured from the rows written. Keys are never null: a CDC window with a null key fails
(``test_rejected_input.py`` checks that).
"""

from __future__ import annotations

import datetime as dt
import random
from collections.abc import Mapping, Sequence
from typing import Any

from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

import assurance.write_path.lanes as lanes_

Row = dict[str, Any]
OP, TS = "op", "ts"
INSERT, UPDATE, DELETE = "I", "U", "D"
BASE = dt.datetime(2026, 1, 1)
STRING_FORMAT = "yyyy-MM-dd HH:mm:ss"
PYTHON_FORMAT = "%Y-%m-%d %H:%M:%S"

NEVER, LIVE, GONE = "never", "live", "gone"
# The state a step leaves the key in, upstream.
AFTER: dict[str, str] = {
    "absent": NEVER,
    "delete_new": NEVER,
    "insert": LIVE,
    "update_new": LIVE,
    "quiet": LIVE,
    "update": LIVE,
    "twice": LIVE,
    "replace": LIVE,
    "replace_tie": LIVE,
    "stale_insert": LIVE,
    "replay_live": LIVE,
    "revive": LIVE,
    "revive_update": LIVE,
    "replace_update": LIVE,
    "revive_twice": LIVE,
    "delete": GONE,
    "tie": GONE,
    "replay_gone": GONE,
    "quiet_gone": GONE,
}


def schema(ordering: str) -> StructType:
    """The change log's columns; ``ordering`` is ``timestamp`` or ``string``."""
    ts_type = TimestampType() if ordering == "timestamp" else StringType()
    return StructType(
        [
            StructField("k1", StringType()),
            StructField("k2", IntegerType()),
            StructField("lane", IntegerType()),
            StructField("v", StringType()),
            StructField("w", StringType()),
            StructField(OP, StringType()),
            StructField(TS, ts_type),
        ]
    )


def stamp(window: int, position: int, ordering: str) -> dt.datetime | str:
    """The ordering value of a position (from 1) in window ``window`` (from 1)."""
    value = BASE + dt.timedelta(days=window, minutes=position)
    return value if ordering == "timestamp" else value.strftime(PYTHON_FORMAT)


def classify(state: str, rows: Sequence[Mapping[str, Any]], previous: Sequence[Mapping]) -> str:
    """Name a window's change rows for one key, given its state and the window before's.

    A window that repeats the one before it (same operations, values and order) is a
    replay, so a delete right after a delete is ``replay_gone``.
    """
    if not rows:
        return {NEVER: "absent", LIVE: "quiet", GONE: "quiet_gone"}[state]
    if previous and _shape(rows) == _shape(previous) and state != NEVER:
        return "replay_live" if state == LIVE else "replay_gone"
    ops = [(row[OP], _position(row)) for row in rows]
    if len(ops) == 1:
        op = ops[0][0]
        return {
            (NEVER, INSERT): "insert",
            (NEVER, UPDATE): "update_new",
            (NEVER, DELETE): "delete_new",
            (LIVE, INSERT): "stale_insert",
            (LIVE, UPDATE): "update",
            (LIVE, DELETE): "delete",
            (GONE, INSERT): "revive",
            (GONE, UPDATE): "revive_update",
            (GONE, DELETE): "delete_gone",
        }[(state, op)]
    in_order = [op for op, _ in sorted(ops, key=lambda item: (item[1], item[0]))]
    if len({at for _, at in ops}) == len(ops):
        if state == LIVE and in_order == [DELETE, INSERT, UPDATE]:
            return "replace_update"
        if state == GONE and in_order == [INSERT, UPDATE]:
            return "revive_twice"
    if len(ops) > 2:
        return f"unknown({''.join(in_order)})"
    (first, at_first), (second, at_second) = sorted(ops, key=lambda item: (item[1], item[0]))
    same = at_first == at_second
    pair = {first, second}
    if pair == {UPDATE} and not same:
        return "twice"
    if pair == {DELETE, INSERT}:
        return "replace_tie" if same else "replace"
    if pair == {UPDATE, DELETE} and same:
        return "tie"
    return f"unknown({first}{second}{'=' if same else '<'})"


def _position(row: Mapping[str, Any]) -> Any:
    return row[TS]


def _shape(rows: Sequence[Mapping[str, Any]]) -> list[tuple[Any, ...]]:
    """A window's rows without their window: ops, values and order of positions."""
    positions = sorted({_position(row) for row in rows})
    shape = [(row[OP], row["v"], row["w"], positions.index(_position(row))) for row in rows]
    return sorted(shape, key=repr)


def changes_of(lane: lanes_.Lane, *, ordering: str, seed: str) -> list[list[Row]]:
    """The lane's change rows in each window, drawn as its history says.

    Raises:
        ValueError: when a step can't follow the state before it.
    """
    rng = random.Random(f"{seed}:{lane.index}")
    k1, k2 = lane.key
    state, live, previous = NEVER, None, []
    out: list[list[Row]] = []
    for window, step in enumerate(lane.history, start=1):
        # Fresh values can repeat the window before (a stale insert leaves the live row as
        # it was), which reads as a replay: draw again until the rows are the step.
        rows, got = [], ""
        for _ in range(lanes_.DRAWS):
            rows = _rows(step, window, live, previous, rng, ordering)
            for row in rows:
                row.update({"k1": k1, "k2": k2, "lane": lane.index})
            got = classify(state, rows, previous)
            if got == step:
                break
        else:
            raise ValueError(f"lane {lane.index}: step {step!r} gave {got!r} (window {window})")
        out.append(rows)
        live = _live_after(step, rows, live)
        state, previous = AFTER[step], rows
    return out


def _rows(
    step: str,
    window: int,
    live: Row | None,
    previous: Sequence[Row],
    rng: random.Random,
    ordering: str,
) -> list[Row]:
    def at(position: int) -> Any:
        return stamp(window, position, ordering)

    def fresh() -> Row:
        while True:
            values = {"v": rng.choice(lanes_.POOL), "w": rng.choice(lanes_.POOL)}
            if live is None or values != {"v": live["v"], "w": live["w"]}:
                return values

    def change(op: str, values: Row, position: int) -> Row:
        return {**values, OP: op, TS: at(position)}

    last = {"v": live["v"], "w": live["w"]} if live else fresh()
    if step in ("absent", "quiet", "quiet_gone"):
        return []
    if step in ("replay_live", "replay_gone"):
        positions = sorted({_position(row) for row in previous})
        return [
            change(row[OP], {"v": row["v"], "w": row["w"]}, positions.index(_position(row)) + 1)
            for row in previous
        ]
    single = {
        "insert": INSERT,
        "update_new": UPDATE,
        "stale_insert": INSERT,
        "update": UPDATE,
        "revive": INSERT,
        "revive_update": UPDATE,
    }
    if step in single:
        return [change(single[step], fresh(), 1)]
    if step in ("delete", "delete_new"):
        return [change(DELETE, last, 1)]
    if step == "twice":
        first = fresh()
        second = fresh()
        while second == first:
            second = fresh()
        return [change(UPDATE, first, 1), change(UPDATE, second, 2)]
    if step == "replace":
        return [change(DELETE, last, 1), change(INSERT, fresh(), 2)]
    if step == "replace_tie":
        return [change(DELETE, last, 1), change(INSERT, fresh(), 1)]
    if step == "replace_update":
        return [change(DELETE, last, 1), change(INSERT, fresh(), 2), change(UPDATE, fresh(), 3)]
    if step == "revive_twice":
        return [change(INSERT, fresh(), 1), change(UPDATE, fresh(), 2)]
    if step == "tie":
        return [change(UPDATE, fresh(), 1), change(DELETE, last, 1)]
    raise ValueError(f"unknown CDC step {step!r}")


def _live_after(step: str, rows: Sequence[Row], live: Row | None) -> Row | None:
    """The key's upstream values after the window (None when it isn't live)."""
    if AFTER[step] != LIVE:
        return None
    if step in ("quiet", "stale_insert", "replay_live"):
        return live
    last = max(rows, key=lambda row: (_position(row), row[OP] == INSERT))
    return {"v": last["v"], "w": last["w"]}


def batches(lanes: Sequence[lanes_.Lane], *, ordering: str, seed: str) -> list[list[Row]]:
    """Each window's change rows: every lane's rows for that window, in lane order."""
    runs = max((len(lane.history) for lane in lanes), default=0)
    out: list[list[Row]] = [[] for _ in range(runs)]
    for lane in lanes:
        for window, rows in enumerate(changes_of(lane, ordering=ordering, seed=seed)):
            out[window].extend(rows)
    return out


def measured(lane: int, windows: Sequence[Sequence[Mapping[str, Any]]]) -> tuple[str, ...]:
    """The history a lane really had in ``windows``, the change rows written for its steps."""
    state, previous = NEVER, []
    steps: list[str] = []
    for window in windows:
        rows = [row for row in window if row["lane"] == lane]
        step = classify(state, rows, previous)
        steps.append(step)
        state, previous = AFTER.get(step, state), rows
    return tuple(steps)
