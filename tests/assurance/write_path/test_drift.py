"""Schema drift on a merge: what new and missing columns do to the table and its rows.

guides/schema-drift.md: a new column is left out by default and added to the table under
``columns: add``; a table column the output lacks is written as null. The expected target is
the merge model's, with those rules applied to the rows first.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

import assurance.write_path.lanes as lanes_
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
@pytest.mark.parametrize("option", ["discard", "add"])
@pytest.mark.parametrize(
    ("add", "drop"), [(True, False), (False, True), (True, True)], ids=["added", "missing", "both"]
)
def test_a_merge_handles_new_and_missing_columns(
    spark: SparkSession, tmp_path: Path, add: bool, drop: bool, option: str
) -> None:
    lanes = lanes_.pack(HISTORIES)
    first, second = lanes_.batches(lanes, flag=False, seed="drift")
    target = {} if option == "discard" else {"drift": {"columns": option}}
    project = ThreadProject(spark, tmp_path, target=target, write=WRITE)
    project.write_source(first, lanes_.schema(False))
    assert project.run().ok
    batch = _drifted(second, add=add, drop=drop)
    project.write_source(batch, _schema(add=add, drop=drop))
    outcome = project.run()
    assert outcome.ok, outcome.error

    stored = add and option == "add"
    columns = [*lanes_.schema(False).names, *([ADDED] if stored else [])]
    # Rows the run doesn't write get null in an added column.
    before = [{**row, **({ADDED: None} if stored else {})} for row in merge(None, first, OPTIONS)]
    rows = merge(before, batch, OPTIONS)
    expected = sorted(({name: row.get(name) for name in columns} for row in rows), key=repr)
    assert list(project.target_types()) == columns
    assert sorted(project.target_rows(), key=repr) == expected
