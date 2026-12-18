"""Adaptive schema drift on a merge: new columns arrive, existing rows stay.

guides/schema-drift.md § adaptive: "New columns are added to the Delta table on ... merge
... Evolution is additive only ... Missing columns are reported and written as null." The
expected target is the merge model's, with those rules applied to the rows first.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

import assurance.write_path.lanes as lanes_
from assurance.write_path.divergences import of_family
from assurance.write_path.harness import ThreadProject
from assurance.write_path.model import MergeOptions, merge

pytestmark = pytest.mark.differential

ADDED = "x"
MISSING = "w"
HISTORIES = [
    ("new", "same"),
    ("new", "changed"),
    ("new", "gone"),
    ("absent", "new"),
    ("new", "to_null"),
]
OPTIONS = MergeOptions(lanes_.KEYS)
WRITE = {**OPTIONS.write_block()}


def _drifted(rows: Sequence[Mapping[str, Any]], *, add: bool, drop: bool) -> list[dict]:
    out = []
    for row in rows:
        new = {k: v for k, v in row.items() if not (drop and k == MISSING)}
        if add:
            new[ADDED] = f"x{row['lane']}"
        out.append(new)
    return out


def _schema(*, add: bool, drop: bool) -> StructType:
    fields = [f for f in lanes_.schema(False).fields if not (drop and f.name == MISSING)]
    if add:
        fields.append(StructField(ADDED, StringType()))
    return StructType(fields)


@pytest.mark.guarantee(
    "drift.adaptive-adds-columns-keeps-rows",
    control="merge without schema evolution",
)
@pytest.mark.parametrize(
    ("add", "drop"), [(True, False), (False, True), (True, True)], ids=["added", "missing", "both"]
)
def test_adaptive_drift_adds_columns_and_keeps_rows(
    spark: SparkSession, tmp_path: Path, add: bool, drop: bool
) -> None:
    lanes = lanes_.pack(HISTORIES, shapes=("full",))
    first, second = lanes_.batches(lanes, flag=False, seed="drift")
    project = ThreadProject(spark, tmp_path, target={"schema_drift": "adaptive"}, write=WRITE)
    project.write_source(first, lanes_.schema(False))
    assert project.run().ok
    batch = _drifted(second, add=add, drop=drop)
    project.write_source(batch, _schema(add=add, drop=drop))
    outcome = project.run()
    assert outcome.ok, outcome.error

    columns = [*lanes_.schema(False).names, *([ADDED] if add else [])]
    # Rows the run doesn't write get null in an added column; a missing column is null on
    # the rows it writes.
    before = [{**row, **({ADDED: None} if add else {})} for row in merge(None, first, OPTIONS)]

    def expect(divergences: frozenset[str]) -> list[dict]:
        rows = merge(before, batch, OPTIONS, divergences)
        return sorted(({name: row.get(name) for name in columns} for row in rows), key=repr)

    listed = of_family("drift")
    expected, documented = expect(listed), expect(frozenset())
    # The listed divergence must change the expectation exactly where it applies.
    assert (expected != documented) == drop
    assert list(project.target_types()) == columns
    assert sorted(project.target_rows(), key=repr) == expected, (
        "" if expected == documented else f"documented: {documented} (known divergence: {listed})"
    )
