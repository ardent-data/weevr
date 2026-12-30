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
from weevr.model.pipeline import VariantExtractParams
from weevr.model.thread import Thread
from weevr.operations.pipeline import ObservationRegistry, variant
from weevr.operations.pipeline.nested import StepPlace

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


def test_the_step_that_failed_is_the_one_named(spark: SparkSession, tmp_path: Path) -> None:
    fits = {"column": "body", "fields": {"text": {"path": "$.amount", "type": "string"}}}
    body = {**ROUTES["append"], "steps": [{"variant_extract": EXTRACT}]}
    with pytest.raises(ExecutionError) as caught:
        _run(spark, tmp_path, UNFIT, body, **fits)
    assert caught.value.step_index == 1
    assert "'orders', step 1:" in caught.value.message
    assert caught.value.diagnostics[0].expected == ("amount",)


def test_a_with_block_is_named(spark: SparkSession, tmp_path: Path) -> None:
    """The main pipeline has the same extraction, of a field that fits, at the same index."""
    fits = {"column": "body", "fields": {"amount": {"path": "$.amount", "type": "string"}}}
    typed = {
        "from": "main",
        "steps": [
            {"variant_extract": EXTRACT},
            {"rename": {"columns": {"amount": "typed"}}},
            {"select": {"columns": ["id", "typed"]}},
        ],
    }
    thread = Thread.model_validate(
        {
            "name": "orders",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": _source(spark, tmp_path, UNFIT)}},
            "with": {"typed": typed},
            "steps": [{"variant_extract": fits}, {"join": {"source": "typed", "on": ["id"]}}],
            "target": {"path": str(tmp_path / "target")},
            "write": {"mode": "append"},
        }
    )
    with pytest.raises(ExecutionError) as caught:
        execute_thread(spark, thread)
    assert caught.value.diagnostics[0].code == "E139"
    assert "step 0 of with block 'typed'" in caught.value.message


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


def _failed_counts(result: ThreadResult) -> Any:
    assert result.telemetry is not None
    return result.telemetry.steps[0].extras.get("failed")


MIXED = [*UNFIT, (5, "{bad"), (6, "{}"), (7, '{"amount": null}')]


@pytest.mark.parametrize("route", ["append", "merge"])
def test_nulled_values_are_counted(spark: SparkSession, tmp_path: Path, route: str) -> None:
    first = _run(spark, tmp_path, CLEAN, ROUTES[route], on_error="set_null")
    second = _run(spark, tmp_path, MIXED, ROUTES[route], on_error="set_null")
    assert _failed_counts(first) == {"body": 0, "amount": 0}
    assert _failed_counts(second) == {"body": 1, "amount": 2}


def test_only_what_is_nulled_is_counted(spark: SparkSession, tmp_path: Path) -> None:
    fields = {
        "amount": {"path": "$.amount", "type": "int", "on_error": "set_null"},
        "raw": {"path": "$.amount", "type": "string"},
    }
    result = _run(spark, tmp_path, UNFIT, ROUTES["append"], fields=fields)
    assert _failed_counts(result) == {"amount": 2}


def test_an_aborting_step_counts_nothing(spark: SparkSession, tmp_path: Path) -> None:
    assert _failed_counts(_run(spark, tmp_path, CLEAN, ROUTES["append"])) is None


def test_counting_leaves_a_field_nothing_reads_unchecked(
    spark: SparkSession, tmp_path: Path
) -> None:
    fields = {
        "amount": {"path": "$.amount", "type": "int"},
        "other": {"path": "$.amount", "type": "date", "on_error": "set_null"},
    }
    body = {**ROUTES["append"], "steps": [{"drop": {"columns": ["amount", "other"]}}]}
    result = _run(spark, tmp_path, [*UNFIT, (5, "{bad")], body, fields=fields)
    assert result.status == "success"


def test_counting_costs_no_extra_job(
    spark: SparkSession, tmp_path: Path, job_counter, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = []
    for name in ("counted", "uncounted"):
        if name == "uncounted":
            monkeypatch.setattr(variant, "count_failed", lambda df, *_: df)
        with job_counter() as counted:
            _run(spark, tmp_path / name, MIXED, ROUTES["append"], on_error="set_null")
        jobs.append(counted.jobs)
    assert jobs[0] == jobs[1]


@pytest.mark.parametrize(("native", "expected"), [("true", None), ("false", 0)])
def test_counts_the_native_engine_lost_are_unknown(
    spark: SparkSession, native: str, expected: int | None
) -> None:
    before = spark.conf.get("spark.native.enabled", None)
    spark.conf.set("spark.native.enabled", native)
    try:
        registry = ObservationRegistry()
        params = VariantExtractParams.model_validate({**EXTRACT, "on_error": "set_null"})
        place = StepPlace(0, "variant_extract")
        variant.apply_variant_extract(
            spark.sql("SELECT '{}' AS body"), params, place, observations=registry
        )
        (entry,) = registry._entries
        assert entry.derive is not None
        assert entry.derive({"rows": 0}) == {"body": expected, "amount": expected}
    finally:
        if before is None:
            spark.conf.unset("spark.native.enabled")
        else:
            spark.conf.set("spark.native.enabled", before)
