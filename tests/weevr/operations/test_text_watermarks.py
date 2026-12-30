"""A watermark column that holds text is read as its declared type."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from weevr.engine.executor import execute_thread
from weevr.errors.exceptions import StateError
from weevr.model.load import LoadConfig
from weevr.model.source import Source
from weevr.model.thread import Thread
from weevr.operations.readers import read_source_incremental
from weevr.state.watermark import WatermarkState

pytestmark = [pytest.mark.spark, pytest.mark.usefixtures("ansi")]


def _read(
    spark: SparkSession, root: Path, kind: str, values: list[str | None], last: str | None = None
) -> tuple[list[str | None], str | None]:
    """The values one incremental read returns, and the mark it would store."""
    path = str(root / "source")
    df = spark.createDataFrame([(value,) for value in values], "w string")
    df.write.format("delta").mode("overwrite").save(path)
    load = LoadConfig.model_validate(
        {"mode": "incremental_watermark", "watermark_column": "w", "watermark_type": kind}
    )
    prior = None
    if last is not None:
        prior = WatermarkState(
            thread_name="t",
            watermark_column="w",
            watermark_type=kind,  # type: ignore[arg-type]
            last_value=last,
            last_updated=datetime(2026, 1, 1),
        )
    out, mark = read_source_incremental(
        spark, "src", Source(type="delta", alias=path), load, prior_state=prior
    )
    return sorted((row["w"] for row in out.collect()), key=str), mark


@pytest.mark.parametrize("kind", ["int", "long"])
def test_the_mark_is_the_largest_number(spark: SparkSession, tmp_path: Path, kind: str) -> None:
    _, mark = _read(spark, tmp_path, kind, ["9", "10", "x", None])
    assert mark == "10"
    assert _read(spark, tmp_path, kind, ["9", "10", "11", "x"], mark) == (["11"], "11")


def test_a_number_larger_than_an_int_is_not_lost(spark: SparkSession, tmp_path: Path) -> None:
    assert _read(spark, tmp_path, "int", ["5", "3000000000"], "5") == (
        ["3000000000"],
        "3000000000",
    )


@pytest.mark.parametrize(
    ("kind", "old", "new", "mark"),
    [
        ("date", "2026-01-02", "2026-01-10", "2026-01-10"),
        ("timestamp", "2026-01-02 08:00:00", "2026-01-02 10:00:00", "2026-01-02 10:00:00"),
    ],
)
def test_dates_and_times(
    spark: SparkSession, tmp_path: Path, kind: str, old: str, new: str, mark: str
) -> None:
    assert _read(spark, tmp_path, kind, [old, new, "soon"], old) == ([new], mark)
    assert _read(spark, tmp_path, kind, [old, new, "soon"], mark) == ([], None)


def test_a_mark_follows_a_change_of_the_sessions_zone(spark: SparkSession, tmp_path: Path) -> None:
    before = spark.conf.get("spark.sql.session.timeZone") or "UTC"
    values: list[str | None] = ["2026-01-02 08:00:00", "2026-01-02 09:00:00"]
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        _, mark = _read(spark, tmp_path, "timestamp", values[:1])
        spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
        assert _read(spark, tmp_path, "timestamp", values, mark) == (values[1:], values[1])
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)


def test_times_with_offsets_are_ordered_as_instants(spark: SparkSession, tmp_path: Path) -> None:
    late, early = "2026-01-02T08:00:00+00:00", "2026-01-02T09:00:00+02:00"
    assert _read(spark, tmp_path, "timestamp", [late, early])[1] == late


@pytest.mark.parametrize(
    ("kind", "pattern", "old", "new"),
    [("int", None, "9", "10"), ("date", "dd/MM/yyyy", "31/01/2026", "01/02/2026")],
    ids=["number", "formatted-date"],
)
def test_dedup_keeps_the_row_the_mark_passes(
    spark: SparkSession, tmp_path: Path, kind: str, pattern: str | None, old: str, new: str
) -> None:
    path = str(tmp_path / "source")
    df = spark.createDataFrame([(1, old), (1, new)], "id int, w string")
    df.write.format("delta").save(path)
    source = Source.model_validate(
        {"type": "delta", "alias": path, "dedup": {"keys": ["id"], "order_by": "w DESC"}}
    )
    load = LoadConfig.model_validate(
        {
            "mode": "incremental_watermark",
            "watermark_column": "w",
            "watermark_type": kind,
            "watermark_format": pattern,
        }
    )
    out, _ = read_source_incremental(spark, "src", source, load, prior_state=None)
    assert [row["w"] for row in out.collect()] == [new]


@pytest.mark.parametrize("kind", ["int", "timestamp"])
def test_a_column_with_no_readable_value_stops(
    spark: SparkSession, tmp_path: Path, kind: str
) -> None:
    with pytest.raises(StateError, match="can be read as"):
        _read(spark, tmp_path, kind, ["x", None])


def test_a_column_of_nulls_does_not_stop(spark: SparkSession, tmp_path: Path) -> None:
    assert _read(spark, tmp_path, "int", [None]) == ([None], None)


def test_the_latest_change_is_the_largest_number(spark: SparkSession, tmp_path: Path) -> None:
    rows = [(1, "old", "9", "U"), (1, "new", "10", "U")]
    changes = spark.createDataFrame(rows, "id int, v string, seq string, op string")
    changes.write.format("delta").save(str(tmp_path / "s"))
    thread = Thread.model_validate(
        {
            "name": "t",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(tmp_path / "s")}},
            "target": {"path": str(tmp_path / "t")},
            "write": {"mode": "merge", "match_keys": ["id"]},
            "load": {
                "mode": "cdc",
                "cdc": {"operation_column": "op", "insert_value": "I", "update_value": "U"},
                "watermark_column": "seq",
                "watermark_type": "long",
            },
        }
    )
    execute_thread(spark, thread)
    loaded = spark.read.format("delta").load(str(tmp_path / "t")).collect()
    assert [row["v"] for row in loaded] == ["new"]
