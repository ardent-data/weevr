"""Tests for the upstream mirror (no Spark)."""

from __future__ import annotations

from assurance.write_path import mirror

KEYS = ("k",)


def change(op: str, v: str, ts: int, k: str = "a") -> dict:
    return {"k": k, "v": v, "w": None, "op": op, "ts": ts}


def test_upstream_applies_changes_in_order_with_ties_resolved() -> None:
    upstream: dict = {}
    touched = mirror.apply(upstream, [change("I", "1", 1), change("U", "2", 2)], KEYS)
    assert touched == {("a",)}
    assert upstream[("a",)] == {"v": "2", "w": None}
    mirror.apply(upstream, [change("D", "2", 3), change("I", "3", 3)], KEYS)
    assert upstream[("a",)]["v"] == "3"
    mirror.apply(upstream, [change("U", "4", 4), change("D", "4", 4)], KEYS)
    assert upstream[("a",)] is None


def test_problems_name_each_key_that_differs() -> None:
    upstream = {("a",): {"v": "1", "w": None}, ("b",): None}
    target = [
        {"k": "a", "v": "0", "w": None, "ts": 1},
        {"k": "b", "v": "1", "w": None, "ts": 1, "is_deleted": None},
    ]
    found = mirror.problems(target, upstream, {("a",), ("b",)}, KEYS, flag="is_deleted")
    assert len(found) == 2
    flagged = [{**target[1], "is_deleted": True}]
    assert mirror.problems(flagged, upstream, {("b",)}, KEYS, flag="is_deleted") == []
