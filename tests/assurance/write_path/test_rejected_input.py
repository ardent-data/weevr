"""Batches the docs say must fail do fail, and leave the target as it was.

Each case first runs a valid batch of the same shape, which also shows the configuration
works, then the batch the docs reject. The run must fail with the diagnostic for that
defect, and the target must keep its rows and its Delta version. A defect that only a
first window can hold is checked on the first run: no target may be created.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from assurance.write_path.harness import Row, ThreadProject

pytestmark = pytest.mark.differential

REPEATED_KEYS = "E101"
NULL_KEYS = "E102"
EXECUTION_FAILED = "E103"
PLAIN = StructType([StructField("k", StringType()), StructField("v", StringType())])
CHANGES = StructType(
    [
        StructField("k", StringType()),
        StructField("v", StringType()),
        StructField("op", StringType()),
        StructField("ts", TimestampType()),
    ]
)
T0 = dt.datetime(2026, 1, 1)
T1 = dt.datetime(2026, 1, 2)
T2 = dt.datetime(2026, 1, 3)

MERGE = {"write": {"mode": "merge", "match_keys": ["k"]}}


def dimension(history: bool) -> dict[str, Any]:
    """A dimension target keyed on ``k``."""
    block = {
        "business_key": ["k"],
        "surrogate_key": {"name": "sk", "columns": ["k"]},
        "track_history": history,
    }
    return {"target": {"dimension": block}}


CDC = {
    "write": {"mode": "merge", "match_keys": ["k"]},
    "load": {
        "mode": "cdc",
        "cdc": {
            "operation_column": "op",
            "insert_value": "I",
            "update_value": "U",
            "delete_value": "D",
        },
        "watermark_column": "ts",
        "watermark_type": "timestamp",
    },
}
INSERT_ONLY = {
    "write": {"mode": "merge", "match_keys": ["k"]},
    "load": {"mode": "cdc", "cdc": {"operation_column": "op", "insert_value": "I"}},
}


@dataclass(frozen=True)
class Case:
    """A configuration, a valid first batch, and the batch the docs reject."""

    blocks: dict[str, Any]
    schema: StructType
    valid: list[Row] | None
    rejected: list[Row]
    code: str
    append: bool = False


def _row(k: str | None, v: str, op: str | None = None, ts: dt.datetime | None = None) -> Row:
    return {"k": k, "v": v, "op": op, "ts": ts}


CASES = {
    # execution-modes.md § Merge: "a batch that repeats a match key fails before any of
    # its rows are written".
    "merge-repeated-match-key": Case(
        MERGE,
        PLAIN,
        [_row("a", "1"), _row("b", "1")],
        [_row("a", "2"), _row("a", "3")],
        REPEATED_KEYS,
    ),
    # dimension-modeling.md: "Each business key must appear once per batch".
    "type-1-repeated-business-key": Case(
        dimension(False), PLAIN, [_row("a", "1")], [_row("a", "2"), _row("a", "3")], REPEATED_KEYS
    ),
    # guarantees.md: a null in a match key or business key fails the batch.
    "merge-null-match-key": Case(
        MERGE, PLAIN, [_row("a", "1")], [_row("a", "2"), _row(None, "2")], NULL_KEYS
    ),
    "merge-null-match-key-first-batch": Case(MERGE, PLAIN, None, [_row(None, "1")], NULL_KEYS),
    "type-1-null-business-key": Case(
        dimension(False), PLAIN, [_row("a", "1")], [_row("a", "2"), _row(None, "2")], NULL_KEYS
    ),
    "scd2-null-business-key": Case(
        dimension(True), PLAIN, [_row("a", "1")], [_row("a", "2"), _row(None, "2")], NULL_KEYS
    ),
    "scd2-null-business-key-first-batch": Case(
        dimension(True), PLAIN, None, [_row(None, "1")], NULL_KEYS
    ),
    "scd2-repeated-business-key": Case(
        dimension(True), PLAIN, [_row("a", "1")], [_row("a", "2"), _row("a", "3")], REPEATED_KEYS
    ),
    # execution-modes.md § CDC: "Every change window needs non-null match keys ... A window
    # with one fails before any of its rows are written."
    "cdc-null-match-key": Case(
        CDC,
        CHANGES,
        [_row("a", "1", "I", T0)],
        [_row("a", "2", "U", T1), _row(None, "2", "I", T1)],
        NULL_KEYS,
        append=True,
    ),
    # "A change row whose ordering value is NULL ... fails the merge". Only a first window
    # can hold one: later runs read rows whose ordering value exceeds the stored watermark
    # (§ Incremental watermark), and null exceeds nothing.
    "cdc-null-ordering-value": Case(
        CDC,
        CHANGES,
        None,
        [_row("a", "1", "I", T0), _row("b", "2", "I", None)],
        EXECUTION_FAILED,
    ),
    # "An insert-only window that repeats a match key fails the same way."
    "insert-only-repeated-key": Case(
        INSERT_ONLY,
        CHANGES,
        [_row("a", "1", "I", T0)],
        [_row("b", "2", "I", T2), _row("b", "3", "I", T2)],
        REPEATED_KEYS,
        append=True,
    ),
}


def _project(spark: SparkSession, root: Path, case: Case) -> ThreadProject:
    return ThreadProject(spark, root, **case.blocks)


def _write(project: ThreadProject, case: Case, rows: list[Row], *, first: bool) -> None:
    mode = "append" if case.append and not first else "overwrite"
    project.write_source(rows, case.schema, mode=mode)


# Cases that guard a registered guarantee; the controls removed the key checks.
GUARANTEED = {
    "merge-repeated-match-key": pytest.mark.guarantee(
        "merge.batch-match-keys-unique", control="remove the repeated-key checks"
    ),
    "merge-null-match-key": pytest.mark.guarantee(
        "merge.null-match-keys-fail", control="remove the null-key checks"
    ),
    "type-1-null-business-key": pytest.mark.guarantee(
        "dimension.null-business-keys-fail", control="remove the null-key checks"
    ),
    "scd2-null-business-key": pytest.mark.guarantee(
        "dimension.null-business-keys-fail", control="remove the null-key checks"
    ),
}


@pytest.mark.parametrize(
    "name", [pytest.param(name, marks=GUARANTEED.get(name, ())) for name in CASES]
)
def test_a_rejected_batch_leaves_the_target_as_it_was(
    spark: SparkSession, tmp_path: Path, name: str
) -> None:
    case = CASES[name]
    project = _project(spark, tmp_path, case)
    rows: list[Row] = []
    version = -1
    if case.valid is not None:
        _write(project, case, case.valid, first=True)
        first = project.run()
        assert first.ok, f"{name}: the valid batch failed: {first.error}"
        rows, version = project.target_rows(), project.target_version()

    _write(project, case, case.rejected, first=case.valid is None)
    outcome = project.run()
    assert not outcome.ok, f"{name}: the rejected batch was accepted"
    assert outcome.codes == (case.code,), f"{name}: {outcome.error}"
    assert project.target_version() == version
    assert sorted(project.target_rows(), key=repr) == sorted(rows, key=repr)
