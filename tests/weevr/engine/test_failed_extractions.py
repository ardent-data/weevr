"""An extraction that fails stops its thread the same way, wherever Spark first reads the field."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from documents import write_document, write_project
from quarantine_store import local_store
from spark_helpers import dataframe_class
from weevr.context import Context
from weevr.delta import delta_table_exists
from weevr.engine.executor import execute_thread
from weevr.engine.result import ThreadResult
from weevr.errors import ExecutionError
from weevr.model.thread import Thread

pytestmark = pytest.mark.spark

MERGE: dict[str, Any] = {"mode": "merge", "match_keys": ["id"]}
ROUTES: dict[str, dict[str, Any]] = {
    "append": {"write": {"mode": "append"}},
    "merge": {"write": MERGE},
    "scd2": {
        "target": {
            "dimension": {
                "business_key": ["id"],
                "surrogate_key": {"name": "sk", "columns": ["id"]},
                "track_history": True,
                "change_detection": {"all": {"columns": ["amount"], "on_change": "version"}},
            }
        }
    },
    "cdc": {
        "write": MERGE,
        "load": {
            "mode": "cdc",
            "cdc": {"operation_column": "op", "insert_value": "I", "update_value": "U"},
            "watermark_column": "seq",
            "watermark_type": "long",
        },
    },
}
CLEAN = [(1, '{"amount": 10}'), (2, "{}")]
UNFIT = [(1, '{"amount": 11}'), (3, '{"amount": "x-1"}'), (4, '{"amount": "x-2"}')]
UNREADABLE = [(1, '{"amount": 11}'), (3, "x-1"), (4, "x-2")]
EXTRACT: dict[str, Any] = {
    "column": "body",
    "fields": {"amount": {"path": "$.amount", "type": "int"}},
}


def _source(spark: SparkSession, root: Path, rows: list[tuple]) -> str:
    seq = 1 if rows == CLEAN else 2
    frame = spark.createDataFrame(rows, "id int, body string")
    frame = frame.selectExpr("*", "'U' AS op", f"{seq}L AS seq")
    frame.write.format("delta").mode("overwrite").save(str(root / "source"))
    return str(root / "source")


def _run(
    spark: SparkSession, root: Path, rows: list[tuple], body: dict[str, Any], **step: Any
) -> ThreadResult:
    blocks = {k: v for k, v in body.items() if k not in ("target", "steps")}
    thread = Thread.model_validate(
        {
            "name": "orders",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": _source(spark, root, rows)}},
            "steps": [{"variant_extract": {**EXTRACT, **step}}, *body.get("steps", [])],
            "target": {"path": str(root / "target"), **body.get("target", {})},
            **blocks,
        }
    )
    return execute_thread(spark, thread, quarantine_store=local_store(root))


def _check(caught: pytest.ExceptionInfo[ExecutionError], column: str = "amount") -> None:
    error = caught.value
    (problem,) = error.diagnostics
    assert (problem.code, problem.expected) == ("E139", (column,))
    assert (error.thread_name, error.step_index) == ("orders", 0)
    assert error.step_type == "variant_extract"
    assert "2 values" in error.message
    assert "x-1" not in str(error)


@pytest.mark.parametrize(("rows", "column"), [(UNFIT, "amount"), (UNREADABLE, "body")])
@pytest.mark.parametrize("route", list(ROUTES))
def test_none_of_the_batch_is_written(
    spark: SparkSession, tmp_path: Path, ansi: str, route: str, rows: list[tuple], column: str
) -> None:
    _run(spark, tmp_path, CLEAN, ROUTES[route])
    with pytest.raises(ExecutionError) as caught:
        _run(spark, tmp_path, rows, ROUTES[route])
    _check(caught, column)
    loaded = spark.read.format("delta").load(str(tmp_path / "target"))
    assert {row["id"] for row in loaded.collect()} == {1, 2}


def test_one_step_loads_typed_columns(spark: SparkSession, tmp_path: Path) -> None:
    _run(spark, tmp_path, CLEAN, ROUTES["append"])
    loaded = spark.read.format("delta").load(str(tmp_path / "target"))
    assert dict(loaded.dtypes)["amount"] == "int"
    assert "variant" not in dict(loaded.dtypes).values()
    assert {row["id"]: row["amount"] for row in loaded.collect()} == {1: 10, 2: None}


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({"validations": [{"name": "r", "expr": "amount > 0"}]}, id="rule"),
        pytest.param(
            {"validations": [{"name": "r", "expr": "id < 3", "on_failure": "quarantine"}]},
            id="quarantine-write",
        ),
        pytest.param({"steps": [{"sort": {"columns": ["amount"]}}]}, id="sort"),
        pytest.param({"exports": [{"name": "out", "type": "parquet"}]}, id="export"),
        pytest.param({"steps": [{"cast": {"columns": {"amount": "tinyint"}}}]}, id="cast"),
    ],
)
def test_the_extraction_is_the_error_wherever_it_is_read(
    spark: SparkSession, tmp_path: Path, body: dict[str, Any]
) -> None:
    body = {"write": {"mode": "overwrite"}, **body}
    if "exports" in body:
        body["exports"] = [{**body["exports"][0], "path": str(tmp_path / "out")}]
    with pytest.raises(ExecutionError) as caught:
        _run(spark, tmp_path, UNFIT, body)
    _check(caught)
    assert not delta_table_exists(spark, str(tmp_path / "target"))


def test_a_field_nothing_reads_is_not_checked(spark: SparkSession, tmp_path: Path) -> None:
    body = {**ROUTES["append"], "steps": [{"drop": {"columns": ["amount"]}}]}
    assert _run(spark, tmp_path, UNFIT, body).status == "success"


def test_clean_data_costs_no_extra_job(spark: SparkSession, tmp_path: Path, job_counter) -> None:
    jobs = {}
    for on_error in ("set_null", "abort"):
        with job_counter() as counted:
            _run(spark, tmp_path / on_error, CLEAN, ROUTES["append"], on_error=on_error)
        jobs[on_error] = counted.jobs
    assert jobs["abort"] == jobs["set_null"]


@pytest.mark.parametrize(
    ("extract", "code"),
    [
        (EXTRACT, "E139"),
        ({**EXTRACT, "column": "id"}, "E140"),
        ({**EXTRACT, "keep": "id"}, "E141"),
    ],
)
def test_preview_reports_the_same_code(
    spark: SparkSession,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    extract: dict[str, Any],
    code: str,
) -> None:
    # The sample needs only the rows, and pandas isn't installed here.
    monkeypatch.setattr(dataframe_class(), "toPandas", lambda self: self.collect())
    project = write_project(tmp_path / "p")
    write_document(
        project / "orders.thread",
        {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": _source(spark, tmp_path, UNFIT)}},
            "steps": [{"variant_extract": extract}],
            "target": {"path": str(tmp_path / "target")},
        },
    )
    result = Context(spark, project).run("orders.thread", mode="preview")
    assert result.status == "failure"
    (problem,) = [d for d in result.diagnostics if d.is_error]
    assert (problem.code, problem.node) == (code, "orders")


def test_a_step_record_is_labelled_by_its_fields(spark: SparkSession, tmp_path: Path) -> None:
    result = _run(spark, tmp_path, CLEAN, ROUTES["append"])
    assert result.telemetry is not None
    (step,) = result.telemetry.steps
    assert (step.type, step.label) == ("variant_extract", "amount")
