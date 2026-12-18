"""An incremental merge never moves its watermark back when the source loses rows.

concepts/execution-modes.md § Incremental watermark: "only rows where modified_date
exceeds the stored watermark are read", and a run that reads no rows persists nothing
(§ String-typed watermark columns). Everything is observed through the target.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from assurance.write_path.harness import Row, ThreadProject

pytestmark = pytest.mark.differential

SCHEMA = StructType(
    [
        StructField("k", StringType()),
        StructField("v", StringType()),
        StructField("ts", TimestampType()),
    ]
)
BLOCKS = {
    "write": {"mode": "merge", "match_keys": ["k"]},
    "load": {
        "mode": "incremental_watermark",
        "watermark_column": "ts",
        "watermark_type": "timestamp",
    },
}


def at(day: int, hour: int = 0) -> dt.datetime:
    return dt.datetime(2026, 1, day, hour)


def row(k: str, v: str, ts: dt.datetime) -> Row:
    return {"k": k, "v": v, "ts": ts}


def values(project: ThreadProject) -> dict[str, str]:
    return {r["k"]: r["v"] for r in project.target_rows()}


@pytest.mark.guarantee(
    "watermark.reruns-do-not-duplicate",
    control="take the high-water mark from the unfiltered source",
)
@pytest.mark.parametrize("rewound", [True, False], ids=["newest-rows-vanish", "no-new-rows"])
def test_a_rewound_source_never_moves_the_watermark_back(
    spark: SparkSession, tmp_path: Path, rewound: bool
) -> None:
    project = ThreadProject(spark, tmp_path, **BLOCKS)
    old = [row("a", "1", at(1)), row("b", "1", at(2)), row("c", "1", at(3))]
    project.write_source(old, SCHEMA)
    assert project.run().ok
    assert values(project) == {"a": "1", "b": "1", "c": "1"}

    # The source loses its newest row (stored watermark: day 3), or gains nothing.
    kept = old[:2] if rewound else old
    project.write_source(kept, SCHEMA)
    version = project.target_version()
    assert project.run().ok
    assert values(project) == {"a": "1", "b": "1", "c": "1"}
    assert project.target_version() == version

    # A row between the remaining rows and the stored watermark isn't read; one past it is.
    project.write_source([*kept, row("d", "1", at(2, 12)), row("e", "1", at(4))], SCHEMA)
    assert project.run().ok
    assert values(project) == {"a": "1", "b": "1", "c": "1", "e": "1"}

    # Changing that row without moving its ordering value doesn't bring it back.
    project.write_source([*kept, row("d", "1", at(2, 12)), row("e", "2", at(4))], SCHEMA)
    assert project.run().ok
    assert values(project)["e"] == "1"
