"""Writes with a scope, checked against the documented rules over partial batches.

A table of keys spread over three parts, one of them null. Each run sends some keys of the
parts it owns; the model says what a row outside them, and one inside, is afterwards.
"""

from __future__ import annotations

import random
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructType

from assurance.write_path.harness import ThreadProject
from assurance.write_path.model import (
    IS_CURRENT,
    DimensionOptions,
    MergeOptions,
    Rows,
    overwrite,
    scd2,
    scoped,
    type_1,
)
from assurance.write_path.model import merge as merge_
from assurance.write_path.sequences import profile
from assurance.write_path.specs import FILLS

pytestmark = pytest.mark.differential

KEYS = range(1, 13)
PARTS: tuple[str | None, ...] = ("x", "y's", None)
SCHEMA = StructType().add("k", IntegerType()).add("part", StringType()).add("v", StringType())
FORMS = ("where", "columns")
DELETES = {
    ("merge", "where"): "hard_delete",
    ("merge", "columns"): "soft_delete",
    ("type-1", "where"): "soft_delete",
    ("type-1", "columns"): "hard_delete",
    ("scd2", "where"): "hard_delete",
    ("scd2", "columns"): "soft_delete",
}
Step = Callable[[Rows | None, Sequence[Mapping[str, Any]], int], Rows]


def _fills() -> range:
    return range(FILLS.get(profile(), 1) if profile() != "campaign" else 10)


def _write(family: str, form: str) -> tuple[dict[str, Any], dict[str, Any], Step]:
    """The thread's ``target`` and ``write`` blocks, and the model of its write."""
    if family == "overwrite":
        return {}, {"mode": "overwrite"}, lambda target, batch, _: overwrite(target, batch)
    action = DELETES[family, form]
    flag = "gone" if action == "soft_delete" else None
    if family == "merge":
        options = MergeOptions(("k",), on_no_match_source=action, soft_delete_column=flag)
        return {}, options.write_block(), lambda t, batch, _: merge_(t, batch, options)
    dimension = DimensionOptions(
        ("k",),
        on_no_match_source=action,
        soft_delete_column=flag,
        track_history=family == "scd2",
    )
    if family == "scd2":
        step: Step = lambda target, batch, run: scd2(target, batch, dimension, run=run)  # noqa: E731
    else:
        step = lambda target, batch, _: type_1(target, batch, dimension)  # noqa: E731
    return dimension.target_block(), dimension.write_block(), step


def _scope(form: str, parts: set[str | None]) -> dict[str, Any]:
    if form == "columns":
        return {"columns": ["part"]}
    terms = [
        "part IS NULL" if part is None else f'part = "{part}"' for part in sorted(parts, key=str)
    ]
    return {"where": " OR ".join(terms)}


def _runs(rng: random.Random) -> list[tuple[set[str | None], Rows]]:
    """Each run's parts and batch: the whole table, a part with and without null, nothing."""
    part_of: dict[int, str | None] = {key: PARTS[key % 3] for key in KEYS}

    def batch(parts: set[str | None], share: float) -> Rows:
        keys = [key for key in KEYS if part_of[key] in parts and rng.random() < share]
        # At least one row of each part, so that both forms own the same rows
        keys = sorted({*keys, *(min(k for k in KEYS if part_of[k] == part) for part in parts)})
        return [{"k": key, "part": part_of[key], "v": rng.choice("ab")} for key in keys]

    first = batch(set(PARTS), 0.9)
    one, other = {rng.choice(PARTS[:2])}, {None, rng.choice(PARTS[:2])}
    partial = batch(one, 0.4)
    # A key that changes part moves into the scope
    moved = rng.choice([key for key in KEYS if part_of[key] not in other])
    part_of[moved] = None
    return [
        (set(PARTS), first),
        (one, partial),
        (one, partial),
        (one, []),
        (other, batch(other, 0.5)),
    ]


def _check(spark: SparkSession, root: Path, family: str, form: str, fill: int) -> None:
    target, write, step = _write(family, form)
    expected: Rows | None = None
    outside = removed = 0
    for run, (parts, batch) in enumerate(_runs(random.Random(f"{family}:{form}:{fill}")), start=1):
        at = f"{family} by {form}, fill {fill}, run {run}: {parts} {batch}"
        scope = _scope(form, parts)
        project = ThreadProject(spark, root, target=target, write={**write, "scope": scope})
        project.write_source(batch, SCHEMA)
        outcome = project.run()
        assert outcome.ok, f"{at} failed: {outcome.error}"
        owned = {row["part"] for row in batch} if form == "columns" else parts
        before = expected or []
        expected = scoped(
            lambda rows, sent, run=run: step(rows, sent, run),
            expected,
            batch,
            lambda row, owned=owned: row["part"] in owned,
            "k",
        )
        names = [name for name in ("k", "part", "v", "gone", IS_CURRENT) if name in expected[0]]
        got = [tuple(row.get(name) for name in names) for row in project.target_rows()]
        want = [tuple(row[name] for name in names) for row in expected]
        assert sorted(got, key=repr) == sorted(want, key=repr), at
        outside += sum(row["part"] not in owned for row in before)
        removed += sum(row not in expected for row in before if row["part"] in owned)
    assert outside, "no run left a row outside its scope"
    assert removed, "no run removed a row inside its scope"


@pytest.mark.guarantee(
    "overwrite.scope-replaces-only-its-rows", control="overwrite without the scope's condition"
)
@pytest.mark.parametrize("fill", _fills())
@pytest.mark.parametrize("form", FORMS)
def test_a_scoped_overwrite_follows_the_documented_rules(
    spark: SparkSession, tmp_path: Path, form: str, fill: int
) -> None:
    _check(spark, tmp_path, "overwrite", form, fill)


@pytest.mark.guarantee(
    "merge.scoped-deletes-stay-inside", control="delete unmatched rows without the condition"
)
@pytest.mark.parametrize("fill", _fills())
@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("family", ["merge", "type-1", "scd2"])
def test_scoped_deletes_follow_the_documented_rules(
    spark: SparkSession, tmp_path: Path, family: str, form: str, fill: int
) -> None:
    _check(spark, tmp_path, family, form, fill)
