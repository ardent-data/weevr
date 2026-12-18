"""Lanes: independent key histories packed into one table.

A **lane** is one key and its **history**, one step per run: whether the key is in that
run's batch, and how its values relate to the last ones written. A **sequence** runs one
table configuration over all its lanes together. Lanes never share a key, so a merge can't
make them interact; the ``lane`` column names a row's lane even when its key is null.

Keys come in groups of four whose first part differs only by case or whitespace
(``K3``, ``k3``, ``K3 ``, `` K3``), in three shapes: every part set, the second part null, or
every part null. Values are drawn from a pool of look-alikes (null, empty, case, spaces,
the text ``__NULL__``, pipes) by a generator seeded from the family, the configuration,
the lane and the fill, so a lane replayed alone gets the values it had when packed.
"""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pyspark.sql.types import BooleanType, IntegerType, StringType, StructField, StructType

Row = dict[str, Any]
Values = dict[str, Any]

KEYS = ("k1", "k2")
PAYLOAD = ("v", "w")
FLAG = "is_deleted"
POOL: tuple[str | None, ...] = (None, "", "x", "X", "x ", "__NULL__", "a|b", "a", "b|c")
FLAGS: tuple[bool | None, ...] = (None, True, False)
TEXTS = ("K{}", "k{}", "K{} ", " K{}")
SHAPES = ("full", "k2_null", "full", "all_null")
PIPED: Values = {"v": "a|b", "w": "c"}
SHIFTED: Values = {"v": "a", "w": "b|c"}
OUT = ("absent", "gone", "still_gone")
DRAWS = 200


@dataclass(frozen=True)
class Lane:
    """One key and its history."""

    index: int
    history: tuple[str, ...]
    shape: str

    @property
    def key(self) -> tuple[str | None, int | None]:
        """The lane's match key: a group of four shares the second part."""
        group, place = divmod(self.index, len(TEXTS))
        k1 = None if self.shape == "all_null" else TEXTS[place].format(group)
        k2 = group if self.shape == "full" else None
        return k1, k2


def pack(
    histories: Sequence[Sequence[str]],
    offset: int = 0,
    *,
    null_keys_match: bool = False,
    shapes: Sequence[str] | None = None,
) -> list[Lane]:
    """One lane per history; key shapes rotate from ``offset`` so arrays vary them.

    Where null keys match (dimensions), two all-null lanes would share a key, so only the
    first lane keeps that shape and later ones get a null second part instead. ``shapes``
    limits the shapes used (CDC keys are never null).
    """
    shapes = shapes or SHAPES
    lanes: list[Lane] = []
    for i, history in enumerate(histories):
        shape = shapes[(i + offset) % len(shapes)]
        if null_keys_match and shape == "all_null" and any(lane.shape == shape for lane in lanes):
            shape = "k2_null"
        lanes.append(Lane(i, tuple(history), shape))
    return lanes


def schema(flag: bool) -> StructType:
    """The source's columns; ``flag`` adds the soft-delete column."""
    fields = [
        StructField("k1", StringType()),
        StructField("k2", IntegerType()),
        StructField("lane", IntegerType()),
        StructField("v", StringType()),
        StructField("w", StringType()),
    ]
    if flag:
        fields.append(StructField(FLAG, BooleanType()))
    return StructType(fields)


def classify(last: Values | None, values: Values | None, was_in: bool) -> str:
    """Name the step from the lane's last written values to this run's.

    ``last`` is None until the key was first in a batch; ``values`` is None when the key is
    not in this batch; ``was_in`` says whether it was in the previous batch.
    """
    if values is None:
        if last is None:
            return "absent"
        return "gone" if was_in else "still_gone"
    if last is None:
        return "new"
    if not was_in:
        return "back_same" if values == last else "back_changed"
    if values == last:
        return "same"
    rest_same = all(values[name] == last[name] for name in last if name != "v")
    if rest_same and last["v"] is not None and values["v"] is None:
        return "to_null"
    if rest_same and last["v"] is None and values["v"] == "__NULL__":
        return "look_alike"
    if rest_same and last["v"] is None:
        return "from_null"
    if values == PIPED | _extra(last):
        return "piped"
    if last == PIPED | _extra(last) and values == SHIFTED | _extra(last):
        return "shifted"
    return "changed"


def _extra(values: Values) -> Values:
    return {name: value for name, value in values.items() if name not in PAYLOAD}


def values_of(lane: Lane, *, flag: bool, seed: str) -> list[Values | None]:
    """The lane's values in each run (None: not in that batch), drawn as its history says.

    Raises:
        ValueError: when a step can't follow the values before it.
    """
    rng = random.Random(f"{seed}:{lane.index}")
    last: Values | None = None
    was_in = False
    out: list[Values | None] = []
    for run, step in enumerate(lane.history):
        values = None if step in OUT else _draw(step, last, rng, flag=flag)
        if classify(last, values, was_in) != step:
            raise ValueError(f"lane {lane.index}: step {step!r} can't follow {last!r} (run {run})")
        out.append(values)
        was_in = values is not None
        last = values if values is not None else last
    return out


def _draw(step: str, last: Values | None, rng: random.Random, *, flag: bool) -> Values:
    fixed = _fixed(step, last)
    if fixed is not None:
        return fixed
    for _ in range(DRAWS):
        if step == "from_null" and last is not None:
            values: Values = {**last, "v": rng.choice(POOL[1:])}
        else:
            values = {"v": rng.choice(POOL[1:]), "w": rng.choice(POOL)}
            if flag:
                values[FLAG] = rng.choice(FLAGS)
        if classify(last, values, step != "back_changed") == step:
            return values
    raise ValueError(f"no values for step {step!r} after {last!r}")


def _fixed(step: str, last: Values | None) -> Values | None:
    if last is None:
        return None
    extra = _extra(last)
    fixed = {
        "same": last,
        "back_same": last,
        "to_null": {**last, "v": None},
        "look_alike": {**last, "v": "__NULL__"},
        "piped": PIPED | extra,
        "shifted": SHIFTED | extra,
    }
    return dict(fixed[step]) if step in fixed else None


def batches(lanes: Sequence[Lane], *, flag: bool, seed: str) -> list[list[Row]]:
    """Each run's batch: every lane's row for that run, in lane order."""
    runs = max((len(lane.history) for lane in lanes), default=0)
    out: list[list[Row]] = [[] for _ in range(runs)]
    for lane in lanes:
        k1, k2 = lane.key
        for run, values in enumerate(values_of(lane, flag=flag, seed=seed)):
            if values is not None:
                out[run].append({"k1": k1, "k2": k2, "lane": lane.index, **values})
    return out


def measured(lane: int, runs: Sequence[Sequence[Mapping[str, Any]]]) -> tuple[str, ...]:
    """The history a lane really had in ``runs``, the batches written for its steps."""
    last: Values | None = None
    was_in = False
    steps: list[str] = []
    for batch in runs:
        mine = [row for row in batch if row["lane"] == lane]
        if len(mine) > 1:
            raise ValueError(f"lane {lane} has {len(mine)} rows in one batch")
        values = {k: v for k, v in mine[0].items() if k not in (*KEYS, "lane")} if mine else None
        steps.append(classify(last, values, was_in))
        was_in = values is not None
        last = values if values is not None else last
    return tuple(steps)
