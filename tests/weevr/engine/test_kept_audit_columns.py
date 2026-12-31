"""Audit columns with ``on_update: keep``, on every path that writes a row."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from merge_table import MergeTable, batch_of
from weevr.engine.executor import execute_thread
from weevr.model.thread import Thread

pytestmark = pytest.mark.spark

MERGE = {"mode": "merge", "match_keys": ["id"]}
CDC: dict[str, Any] = {
    "mode": "cdc",
    "cdc": {
        "operation_column": "op",
        "insert_value": "I",
        "update_value": "U",
        "delete_value": "D",
    },
    "watermark_column": "seq",
    "watermark_type": "long",
}
DIMENSION = {"business_key": ["id"], "surrogate_key": {"name": "sk", "columns": ["id"]}}
GROUPS = {
    "ver": {"columns": ["v"], "on_change": "version"},
    "ovr": {"columns": ["w"], "on_change": "overwrite"},
}
ROUTES: dict[str, dict[str, Any]] = {
    "merge": {"write": MERGE},
    "cdc": {"write": MERGE, "load": CDC},
    "fact": {"write": MERGE, "target": {"fact": {"foreign_keys": ["id"]}}},
    "type-1": {"target": {"dimension": DIMENSION}},
    "scd2": {
        "target": {"dimension": {**DIMENSION, "track_history": True, "change_detection": GROUPS}}
    },
    "append": {"write": {"mode": "append"}},
    "overwrite": {"write": {"mode": "overwrite"}},
}


@dataclass
class Audited:
    """A thread with a kept and an ordinary audit column, both naming the run that set them."""

    spark: SparkSession
    root: Path
    route: str
    runs: int = 0
    write: dict[str, Any] = field(default_factory=dict)
    load: dict[str, Any] | None = None
    drift: str = "discard"
    kept: bool = True

    def run(self, *rows: tuple[int, str, str], op: str = "U") -> None:
        self.runs += 1
        columns = "id int, v string, w string"
        if self.route == "cdc":
            columns += ", op string, seq long"
        values = [(*row, op, self.runs) if self.route == "cdc" else row for row in rows]
        source = str(self.root / f"source{self.runs}")
        self.spark.createDataFrame(values, columns).write.format("delta").save(source)
        blocks = ROUTES[self.route]
        audit: dict[str, Any] = {"updated": f"'run {self.runs}'"}
        if self.kept:
            expr = f"concat('${{thread.name}} ', '{self.runs}')"
            audit["created"] = {"expr": expr, "on_update": "keep"}
        body: dict[str, Any] = {
            "name": "t",
            "config_version": "2.0",
            "sources": {"s": {"type": "delta", "alias": source}},
            **{name: block for name, block in blocks.items() if name not in ("target", "write")},
            "target": {
                "path": str(self.root / "target"),
                "audit_columns": audit,
                "drift": {"columns": self.drift},
                **blocks.get("target", {}),
            },
        }
        if write := {**blocks.get("write", {}), **self.write}:
            body["write"] = write
        if self.load is not None:
            body["load"] = self.load
        execute_thread(self.spark, Thread.model_validate(body))

    def rows(self) -> set[tuple[Any, ...]]:
        stored = self.spark.read.format("delta").load(str(self.root / "target"))
        return {tuple(row) for row in stored.select("id", "v", "w", "created", "updated").collect()}


@pytest.fixture()
def audited(request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path) -> Audited:
    return Audited(spark, tmp_path, request.param)


@pytest.mark.parametrize("audited", ["merge", "cdc", "fact", "type-1"], indirect=True)
def test_an_update_keeps_the_first_value(audited: Audited) -> None:
    audited.run((1, "a", "x"), (2, "b", "x"), op="I")
    audited.run((1, "a", "x"), (2, "z", "x"), (3, "c", "x"))
    # A change carries a new ordering value, which is data too, so its row is updated.
    unchanged = "run 2" if audited.route == "cdc" else "run 1"
    assert audited.rows() == {
        (1, "a", "x", "t 1", unchanged),
        (2, "z", "x", "t 1", "run 2"),
        (3, "c", "x", "t 2", "run 2"),
    }


@pytest.mark.parametrize("audited", ["merge", "cdc"], indirect=True)
def test_an_update_of_every_row_keeps_it_too(audited: Audited) -> None:
    audited.write = {"update_when": "always"}
    audited.run((1, "a", "x"), op="I")
    audited.run((1, "a", "x"))
    assert audited.rows() == {(1, "a", "x", "t 1", "run 2")}


@pytest.mark.parametrize("audited", ["scd2"], indirect=True)
def test_each_version_has_its_own_values(audited: Audited) -> None:
    audited.run((1, "a", "x"))
    audited.run((1, "a", "y"))  # overwritten in place
    audited.run((1, "b", "y"))  # a new version
    assert audited.rows() == {
        (1, "a", "y", "t 1", "run 1"),
        (1, "b", "y", "t 3", "run 3"),
    }


@pytest.mark.parametrize("audited", ["append", "overwrite"], indirect=True)
def test_a_row_written_anew_gets_a_new_value(audited: Audited) -> None:
    audited.run((1, "a", "x"))
    audited.run((1, "a", "x"))
    second = (1, "a", "x", "t 2", "run 2")
    first = {(1, "a", "x", "t 1", "run 1")} if audited.route == "append" else set()
    assert audited.rows() == {second, *first}


@pytest.mark.parametrize("audited", ["cdc"], indirect=True)
@pytest.mark.parametrize("soft", [False, True], ids=["hard delete", "soft delete"])
def test_a_row_inserted_after_its_delete_gets_a_new_value(audited: Audited, soft: bool) -> None:
    if soft:
        audited.write = {"soft_delete_column": "gone"}
        audited.load = {**CDC, "cdc": {**CDC["cdc"], "on_delete": "soft_delete"}}
    audited.run((1, "a", "x"), op="I")
    audited.run((1, "a", "x"), op="D")
    audited.run((1, "a", "x"), op="I")
    assert audited.rows() == {(1, "a", "x", "t 3", "run 3")}


def test_a_replacement_by_the_same_values_leaves_the_row(
    spark: SparkSession, tmp_delta_path
) -> None:
    """As an upstream overwrite sends it: a delete and an insert in one window."""
    first = batch_of(spark, "(1, 'a')").withColumn("ts", F.lit(0))
    table = MergeTable(spark, tmp_delta_path("t"), first)
    window = spark.sql(
        "SELECT * FROM VALUES ('D', 0, 1, 'a'), ('I', 0, 1, 'a') AS t(op, ts, id, v)"
    )
    table.apply(window.withColumn("loaded_at", F.lit(2)))
    assert table.rows()[1]["loaded_at"] == 1


@pytest.mark.parametrize("audited", ["merge", "type-1"], indirect=True)
def test_a_kept_column_added_later_is_null_for_the_rows_that_exist(audited: Audited) -> None:
    audited.kept, audited.drift = False, "add"
    audited.run((1, "a", "x"), (2, "b", "x"))
    audited.kept = True
    audited.run((1, "z", "x"), (2, "b", "x"), (3, "c", "x"))
    assert audited.rows() == {
        (1, "z", "x", None, "run 2"),
        (2, "b", "x", None, "run 1"),
        (3, "c", "x", "t 2", "run 2"),
    }
