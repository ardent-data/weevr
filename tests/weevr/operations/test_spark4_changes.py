"""Spark 4 behaviour changes the engine could meet, and what holds for each.

Hash functions are locked by the goldens in ``test_hashing_goldens.py``. ORC's new default
codec and the normalised ``-0.0`` map key don't reach anything weevr does itself.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

import weevr.operations
from weevr.engine.executor import execute_thread
from weevr.model.thread import Thread

ENGINE = Path(str(weevr.operations.__file__)).parents[1]
CHANGED_CALLS = {
    "encode": "accepts fewer character sets",
    "decode": "accepts fewer character sets",
    "format_string": "counts its arguments from 1",
    "printf": "counts its arguments from 1",
    "applymap": "gone from the pandas API",
}


def _thread(source: str, target: dict[str, Any], **blocks: Any) -> Thread:
    return Thread.model_validate(
        {
            "name": "t",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": source}},
            "target": target,
            "write": {"mode": "overwrite"},
            **blocks,
        }
    )


@pytest.mark.spark
def test_binary_values_pass_through_unchanged(spark: SparkSession, tmp_path: Path) -> None:
    """A binary column reads as ``bytes``, where Spark 3 gave a ``bytearray``."""
    values = [b"\x00\xff", b"", None]
    df = spark.createDataFrame(list(enumerate(values)), "id int, raw binary")
    df.write.format("delta").save(str(tmp_path / "s"))
    keys = {"surrogate_key": {"name": "sk", "columns": ["id", "raw"], "algorithm": "sha256"}}
    execute_thread(spark, _thread(str(tmp_path / "s"), {"path": str(tmp_path / "t")}, keys=keys))
    rows = spark.read.format("delta").load(str(tmp_path / "t")).orderBy("id").collect()
    assert [row["raw"] for row in rows] == values
    assert type(rows[0]["raw"]) is bytes
    assert len({row["sk"] for row in rows}) == 3


@pytest.mark.spark
def test_a_with_block_wins_over_a_table_of_its_name(spark: SparkSession, tmp_path: Path) -> None:
    """A step that names a ``with`` block reads the block, never the catalog's ``orders``."""
    spark.createDataFrame([(1,), (2,)], "id int").write.format("delta").save(str(tmp_path / "s"))
    spark.createDataFrame([(1, "table")], "id int, origin string").createOrReplaceTempView("orders")
    try:
        block = {
            "from": "main",
            "steps": [{"derive": {"columns": {"origin": "'block'"}}}],
        }
        thread = _thread(
            str(tmp_path / "s"),
            {"path": str(tmp_path / "t")},
            **{"with": {"orders": block}},
            steps=[{"join": {"source": "orders", "on": ["id"]}}],
        )
        execute_thread(spark, thread)
        rows = spark.read.format("delta").load(str(tmp_path / "t")).collect()
        assert {(row["id"], row["origin"]) for row in rows} == {(1, "block"), (2, "block")}
    finally:
        spark.catalog.dropTempView("orders")


@pytest.mark.spark
def test_a_statistic_spark_loses_is_absent_not_zero(
    spark: SparkSession, tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    """Spark 4.1 drops observed metrics when a write by name creates or replaces the table."""
    spark.sql(f"CREATE DATABASE spark4_changes LOCATION '{tmp_path / 'db'}'")
    request.addfinalizer(lambda: spark.sql("DROP DATABASE IF EXISTS spark4_changes CASCADE"))
    spark.createDataFrame([("x",)], "a string").write.format("delta").save(str(tmp_path / "s"))
    cast = {"cast": {"columns": {"a": "int"}, "on_error": "set_null"}}
    found = []
    for target in ({"alias": "spark4_changes.t"}, {"path": str(tmp_path / "t")}):
        result = execute_thread(spark, _thread(str(tmp_path / "s"), target, steps=[cast]))
        assert result.telemetry is not None
        assert result.rows_written == 1
        found.append(result.telemetry.steps[0].extras.get("failed"))
    assert found == [None, {"a": 1}]


def test_the_engine_calls_no_function_whose_meaning_changed() -> None:
    found = []
    for path in ENGINE.rglob("*.py"):
        text = path.read_text()
        for node in ast.walk(ast.parse(text)):
            # ``F.encode(...)``; a Python string's own ``encode`` takes no part in Spark.
            if (
                isinstance(node, ast.Attribute)
                and node.attr in CHANGED_CALLS
                and (
                    node.attr == "applymap" or getattr(node.value, "id", None) in ("F", "functions")
                )
            ):
                found.append((path.name, node.attr))
        for name in CHANGED_CALLS:
            if re.search(rf"""["'(, ]{name}\([`{{]""", text):
                found.append((path.name, f"SQL {name}"))
        if "pyspark.pandas" in text:
            found.append((path.name, "pyspark.pandas"))
    assert found == []
