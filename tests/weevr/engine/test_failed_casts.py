"""A cast that fails stops its thread the same way, wherever Spark first reads the column."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from documents import write_document, write_project
from quarantine_store import local_store, quarantine_lines
from spark_helpers import dataframe_class
from weevr.context import Context
from weevr.delta import delta_table_exists
from weevr.engine.executor import execute_thread
from weevr.engine.result import ThreadResult
from weevr.errors import ExecutionError
from weevr.model.thread import Thread, WarpBinding
from weevr.model.warp import WarpConfig
from weevr.operations import pipeline
from weevr.operations.pipeline.transforms import count_nulled

pytestmark = pytest.mark.spark

MERGE: dict[str, Any] = {"mode": "merge", "match_keys": ["id"]}
DIMENSION: dict[str, Any] = {
    "business_key": ["id"],
    "surrogate_key": {"name": "sk", "columns": ["id"]},
    "track_history": True,
    "change_detection": {"all": {"columns": ["amount"], "on_change": "version"}},
}
ROUTES: dict[str, dict[str, Any]] = {
    "append": {"write": {"mode": "append"}},
    "overwrite": {"write": {"mode": "overwrite"}},
    "merge": {"write": MERGE},
    "scd2": {"target": {"dimension": DIMENSION}},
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

CLEAN = [(1, "10", "a"), (2, "20", "b")]
DIRTY = [(1, "11", "a"), (3, "x-1", "c"), (4, "x-2", "d")]


def _source(spark: SparkSession, root: Path, rows: list[tuple]) -> None:
    frame = spark.createDataFrame(rows, "id int, amount string, note string")
    seq = 1 if rows == CLEAN else 2
    frame = frame.selectExpr("*", "'U' AS op", f"{seq}L AS seq")
    frame.write.format("delta").mode("overwrite").save(str(root / "source"))


def _run(
    spark: SparkSession, root: Path, rows: list[tuple], body: dict[str, Any], **step: Any
) -> ThreadResult:
    _source(spark, root, rows)
    blocks = {k: v for k, v in body.items() if k not in ("target", "steps")}
    cast = {"cast": {"columns": {"amount": "int"}, **step}}
    thread = Thread.model_validate(
        {
            "name": "orders",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(root / "source")}},
            "steps": [cast, *body.get("steps", [])],
            "target": {"path": str(root / "target"), **body.get("target", {})},
            **blocks,
        }
    )
    return execute_thread(spark, thread, quarantine_store=local_store(root))


def _ids(spark: SparkSession, root: Path) -> set[int]:
    rows = spark.read.format("delta").load(str(root / "target")).collect()
    return {row["id"] for row in rows if row["id"] in (1, 2, 3, 4)}


def _check(caught: pytest.ExceptionInfo[ExecutionError], rows: int = 2) -> None:
    error = caught.value
    (problem,) = error.diagnostics
    assert problem.code == "E137"
    assert problem.expected == ("amount",)
    assert (error.thread_name, error.step_index, error.step_type) == ("orders", 0, "cast")
    assert "'orders', step 0" in error.message
    assert f"{rows} value" in error.message
    assert "to int" in error.message
    assert "x-1" not in str(error)


@pytest.mark.parametrize("route", list(ROUTES))
def test_none_of_the_batch_is_written(
    spark: SparkSession, tmp_path: Path, ansi: str, route: str
) -> None:
    _run(spark, tmp_path, CLEAN, ROUTES[route])
    with pytest.raises(ExecutionError) as caught:
        _run(spark, tmp_path, DIRTY, ROUTES[route])
    _check(caught)
    assert _ids(spark, tmp_path) == {1, 2}


@pytest.mark.parametrize("route", list(ROUTES))
def test_set_null_loads_the_row_without_the_value(
    spark: SparkSession, tmp_path: Path, ansi: str, route: str
) -> None:
    _run(spark, tmp_path, CLEAN, ROUTES[route], on_error="set_null")
    _run(spark, tmp_path, DIRTY, ROUTES[route], on_error="set_null")
    loaded = spark.read.format("delta").load(str(tmp_path / "target"))
    found = {row["id"]: row["amount"] for row in loaded.orderBy("amount").collect()}
    assert (found[1], found[3], found[4]) == (11, None, None)


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({"validations": [{"name": "r", "expr": "amount > 0"}]}, id="rule"),
        pytest.param(
            {"validations": [{"name": "r", "expr": "id < 3", "on_failure": "quarantine"}]},
            id="quarantine-write",
        ),
        pytest.param({"steps": [{"sort": {"columns": ["amount"]}}]}, id="sort"),
        pytest.param(
            {
                "exports": [
                    {"name": "out", "type": "parquet", "path": "{root}/out", "on_failure": "warn"}
                ]
            },
            id="export",
        ),
        pytest.param({"target": {"columns": {"amount": {"type": "bigint"}}}}, id="mapping"),
    ],
)
def test_the_cast_is_the_error_wherever_it_is_read(
    spark: SparkSession, tmp_path: Path, body: dict[str, Any]
) -> None:
    body = {"write": {"mode": "overwrite"}, **body}
    if "exports" in body:
        body["exports"] = [{**body["exports"][0], "path": str(tmp_path / "out")}]
    with pytest.raises(ExecutionError) as caught:
        _run(spark, tmp_path, DIRTY, body)
    _check(caught)
    assert not delta_table_exists(spark, str(tmp_path / "target"))


def test_a_dropped_column_is_not_checked(spark: SparkSession, tmp_path: Path) -> None:
    body = {**ROUTES["overwrite"], "steps": [{"drop": {"columns": ["amount"]}}]}
    assert _run(spark, tmp_path, DIRTY, body).status == "success"


def test_a_with_block_is_named(spark: SparkSession, tmp_path: Path) -> None:
    _source(spark, tmp_path, DIRTY)
    thread = Thread.model_validate(
        {
            "name": "orders",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(tmp_path / "source")}},
            "with": {
                "typed": {
                    "from": "main",
                    "steps": [
                        {"cast": {"columns": {"amount": "int"}}},
                        {"rename": {"columns": {"amount": "typed_amount"}}},
                        {"select": {"columns": ["id", "typed_amount"]}},
                    ],
                }
            },
            "steps": [{"join": {"source": "typed", "on": ["id"]}}],
            "target": {"path": str(tmp_path / "target")},
            "write": {"mode": "overwrite"},
        }
    )
    with pytest.raises(ExecutionError) as caught:
        execute_thread(spark, thread)
    assert caught.value.diagnostics[0].code == "E137"
    assert "with block 'typed'" in caught.value.message


def test_the_cast_that_failed_is_the_one_named(spark: SparkSession, tmp_path: Path) -> None:
    body = {**ROUTES["overwrite"], "steps": [{"cast": {"columns": {"note": "date"}}}]}
    rows = [(1, "10", "nope")]
    with pytest.raises(ExecutionError) as caught:
        _run(spark, tmp_path, rows, body)
    assert caught.value.step_index == 1
    assert caught.value.diagnostics[0].expected == ("note",)


def test_clean_data_costs_no_extra_job(spark: SparkSession, tmp_path: Path, job_counter) -> None:
    jobs = {}
    for on_error in ("set_null", "abort"):
        with job_counter() as counted:
            _run(spark, tmp_path / on_error, CLEAN, ROUTES["overwrite"], on_error=on_error)
        jobs[on_error] = counted.jobs
    assert jobs["abort"] == jobs["set_null"]


def test_a_seeded_dimension_keeps_its_seeds(spark: SparkSession, tmp_path: Path, ansi: str) -> None:
    seeded = {
        **DIMENSION,
        "seed_system_members": True,
        "system_members": [{"sk": -1, "code": "UNKNOWN", "label": "Unknown"}],
    }
    with pytest.raises(ExecutionError) as caught:
        _run(spark, tmp_path, DIRTY, {"target": {"dimension": seeded}})
    _check(caught)
    rows = spark.read.format("delta").load(str(tmp_path / "target")).collect()
    assert [row["sk"] for row in rows] == ["-1"]


def test_a_bad_warp_default_stops_before_rejects_are_saved(
    spark: SparkSession, tmp_path: Path
) -> None:
    _source(spark, tmp_path, CLEAN)
    thread = Thread.model_validate(
        {
            "name": "orders",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(tmp_path / "source")}},
            "validations": [{"name": "r", "expr": "id > 1", "on_failure": "quarantine"}],
            "target": {"path": str(tmp_path / "target")},
            "write": {"mode": "overwrite"},
        }
    )
    columns = [{"name": "n", "type": "int", "default": "none"}]
    warp = WarpConfig.model_validate({"config_version": "2.0", "columns": columns})
    thread.bind_warp(
        WarpBinding(warp=warp, warp_file=None, thread_dir=str(tmp_path), writable=True)
    )
    store = local_store(tmp_path)
    with pytest.raises(ExecutionError) as caught:
        execute_thread(spark, thread, quarantine_store=store)
    assert caught.value.diagnostics[0].code == "E138"
    assert quarantine_lines(spark, store) == []


def test_a_cdc_operation_the_column_cannot_hold(
    spark: SparkSession, tmp_path: Path, ansi: str
) -> None:
    _source(spark, tmp_path, CLEAN)
    changes = spark.read.format("delta").load(str(tmp_path / "source")).withColumn("op", F.lit(2))
    changes.write.format("delta").save(str(tmp_path / "numbered"))
    results = []
    for insert in ("2", "I"):
        load = {**ROUTES["cdc"]["load"], "cdc": {"operation_column": "op", "insert_value": insert}}
        thread = Thread.model_validate(
            {
                "name": "orders",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": str(tmp_path / "numbered")}},
                "target": {"path": str(tmp_path / insert)},
                "write": MERGE,
                "load": load,
            }
        )
        try:
            results.append(execute_thread(spark, thread).status)
        except ExecutionError as exc:
            results.append(exc.diagnostics[0].code)
    assert results == ["success", "E138"]


def test_cdc_operations_are_judged_after_the_steps(spark: SparkSession, tmp_path: Path) -> None:
    """A step may turn a feed's integer codes into the words the config names."""
    _source(spark, tmp_path, CLEAN)
    changes = spark.read.format("delta").load(str(tmp_path / "source")).withColumn("op", F.lit(4))
    changes.write.format("delta").save(str(tmp_path / "numbered"))
    named = {"map": {"column": "op", "values": {"2": "I", "4": "U"}}}
    thread = Thread.model_validate(
        {
            "name": "orders",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(tmp_path / "numbered")}},
            "steps": [named],
            "target": {"path": str(tmp_path / "target")},
            **ROUTES["cdc"],
        }
    )
    execute_thread(spark, thread)
    assert _ids(spark, tmp_path) == {1, 2}


def test_preview_reports_a_bad_value_past_the_sample(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The row count reads every sampled row when a filter needs the cast."""
    monkeypatch.setattr(dataframe_class(), "toPandas", lambda self: self.collect())
    _source(spark, tmp_path, [*((n, str(n), "a") for n in range(1, 41)), (99, "x-1", "b")])
    project = write_project(tmp_path / "p")
    write_document(
        project / "orders.thread",
        {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(tmp_path / "source")}},
            "steps": [{"cast": {"columns": {"amount": "int"}}}, {"filter": {"expr": "amount > 0"}}],
            "target": {"path": str(tmp_path / "target")},
        },
    )
    result = Context(spark, project).run("orders.thread", mode="preview")
    assert result.status == "failure"
    assert [d.code for d in result.diagnostics if d.code in ("E137", "E112", "E118")] == ["E137"]


def test_preview_reports_the_error_of_an_earlier_action(
    spark: SparkSession, tmp_path: Path
) -> None:
    """A resolve counts duplicates before the sample is taken, and reads the cast first."""
    _source(spark, tmp_path, DIRTY)
    lookup = spark.createDataFrame([(11, 1), (11, 2)], "amount int, sk int")
    lookup.write.format("delta").save(str(tmp_path / "lookup"))
    project = write_project(tmp_path / "p")
    resolve = {"name": "k", "lookup": "l", "match": {"amount": "amount"}, "pk": "sk"}
    write_document(
        project / "orders.thread",
        {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(tmp_path / "source")}},
            "lookups": {
                "l": {"source": {"type": "delta", "alias": str(tmp_path / "lookup")}},
            },
            "steps": [{"cast": {"columns": {"amount": "int"}}}, {"resolve": resolve}],
            "target": {"path": str(tmp_path / "target")},
        },
    )
    result = Context(spark, project).run("orders.thread", mode="preview")
    assert result.status == "failure"
    assert "E137" in [d.code for d in result.diagnostics]
    assert "E118" not in [d.code for d in result.diagnostics]


def test_preview_reports_the_same_error(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The sample needs only the rows, and pandas isn't installed here.
    monkeypatch.setattr(dataframe_class(), "toPandas", lambda self: self.collect())
    _source(spark, tmp_path, DIRTY)
    project = write_project(tmp_path / "p")
    write_document(
        project / "orders.thread",
        {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(tmp_path / "source")}},
            "steps": [{"cast": {"columns": {"amount": "int"}}}],
            "target": {"path": str(tmp_path / "target")},
        },
    )
    result = Context(spark, project).run("orders.thread", mode="preview")
    assert result.status == "failure"
    (problem,) = [d for d in result.diagnostics if d.code == "E137"]
    assert problem.node == "orders"
    assert "2 values" in problem.message


def _failed_counts(result: ThreadResult) -> Any:
    assert result.telemetry is not None
    return result.telemetry.steps[0].extras.get("failed")


@pytest.mark.parametrize("route", ["append", "merge"])
def test_nulled_values_are_counted(spark: SparkSession, tmp_path: Path, route: str) -> None:
    first = _run(spark, tmp_path, CLEAN, ROUTES[route], on_error="set_null")
    second = _run(spark, tmp_path, DIRTY, ROUTES[route], on_error="set_null")
    assert _failed_counts(first) == {"amount": 0}
    assert _failed_counts(second) == {"amount": 2}


def test_an_aborting_cast_counts_nothing(spark: SparkSession, tmp_path: Path) -> None:
    assert _failed_counts(_run(spark, tmp_path, CLEAN, ROUTES["append"])) is None


def test_counting_costs_no_extra_job(
    spark: SparkSession, tmp_path: Path, job_counter, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = []
    for name in ("counted", "uncounted"):
        if name == "uncounted":
            monkeypatch.setattr(pipeline, "count_nulled", lambda df, *_: df)
        with job_counter() as counted:
            _run(spark, tmp_path / name, DIRTY, ROUTES["overwrite"], on_error="set_null")
        jobs.append(counted.jobs)
    assert jobs[0] == jobs[1]


@pytest.mark.parametrize(
    ("native", "rows", "expected"),
    [("true", 0, None), ("true", 3, 2), ("false", 0, 0), ("false", 3, 2)],
)
def test_a_count_the_native_engine_lost_is_unknown(
    spark: SparkSession, native: str, rows: int, expected: int | None
) -> None:
    before = spark.conf.get("spark.native.enabled", None)
    spark.conf.set("spark.native.enabled", native)
    try:
        registry = pipeline.ObservationRegistry()
        df = spark.sql("SELECT 'x' AS amount")
        count_nulled(df, {"amount": "int"}, registry)
        (entry,) = registry._entries
        assert entry.derive is not None
        seen = {"rows": rows, "failed_0": 2 if rows else 0}
        assert entry.derive(seen) == {"amount": expected}
    finally:
        if before is None:
            spark.conf.unset("spark.native.enabled")
        else:
            spark.conf.set("spark.native.enabled", before)


def _mapped(
    spark: SparkSession, root: Path, rows: list[tuple], mapping: dict[str, Any], **blocks: Any
) -> ThreadResult:
    """Load ``rows`` with ``amount`` mapped, and no cast step."""
    _source(spark, root, rows)
    target = {"path": str(root / "target"), "columns": {"amount": mapping}}
    thread = Thread.model_validate(
        {
            "name": "orders",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(root / "source")}},
            "target": {**target, **blocks.pop("target", {})},
            "write": {"mode": "append"},
            **blocks,
        }
    )
    return execute_thread(spark, thread, quarantine_store=local_store(root))


def _loaded(spark: SparkSession, root: Path) -> dict[int, Any]:
    rows = spark.read.format("delta").load(str(root / "target")).orderBy("id").collect()
    return {row["id"]: row["amount"] for row in rows}


class TestTargetMapping:
    """``type:`` in ``target.columns`` follows ``on_error`` as a cast step does."""

    def test_none_of_the_batch_is_written(
        self, spark: SparkSession, tmp_path: Path, ansi: str
    ) -> None:
        _mapped(spark, tmp_path, CLEAN, {"type": "int"})
        with pytest.raises(ExecutionError) as caught:
            _mapped(spark, tmp_path, DIRTY, {"type": "int"})
        (problem,) = caught.value.diagnostics
        assert (problem.code, problem.expected) == ("E137", ("amount",))
        assert "'orders', target.columns: 2 values of column 'amount'" in problem.message
        assert caught.value.step_index is None
        assert _loaded(spark, tmp_path) == {1: 10, 2: 20}

    def test_set_null(self, spark: SparkSession, tmp_path: Path, ansi: str) -> None:
        _mapped(spark, tmp_path, DIRTY, {"type": "int", "on_error": "set_null"})
        assert _loaded(spark, tmp_path) == {1: 11, 3: None, 4: None}

    def test_the_expression_is_cast_and_then_given_its_default(
        self, spark: SparkSession, tmp_path: Path, ansi: str
    ) -> None:
        mapping = {
            "expr": "substr(amount, 1, 1)",
            "type": "int",
            "default": -1,
            "on_error": "set_null",
        }
        _mapped(spark, tmp_path, DIRTY, mapping)
        assert _loaded(spark, tmp_path) == {1: 1, 3: -1, 4: -1}

    def test_a_default_does_not_hide_a_failed_cast(
        self, spark: SparkSession, tmp_path: Path, ansi: str
    ) -> None:
        with pytest.raises(ExecutionError) as caught:
            _mapped(spark, tmp_path, DIRTY, {"type": "int", "default": 0})
        assert caught.value.diagnostics[0].code == "E137"

    @pytest.mark.parametrize(
        ("mapping", "expected"),
        [
            ({"type": "int", "default": "none"}, {1: "10", 2: "none"}),
            ({"default": 0}, {1: "10", 2: "0"}),
            ({"type": "int", "default": 0.5}, {1: 10.0, 2: 0.5}),
        ],
        ids=["text-for-a-number", "number-for-text", "wider-number"],
    )
    def test_a_default_of_another_type(
        self,
        spark: SparkSession,
        tmp_path: Path,
        ansi: str,
        mapping: dict[str, Any],
        expected: dict[int, Any],
    ) -> None:
        _mapped(spark, tmp_path, [(1, "10", "a"), (2, None, "b")], mapping)
        assert _loaded(spark, tmp_path) == expected

    @pytest.mark.parametrize("algorithm", ["sha256", "copy"])
    def test_a_key_made_from_the_column_fails_the_same_way(
        self, spark: SparkSession, tmp_path: Path, ansi: str, algorithm: str
    ) -> None:
        keys = {"surrogate_key": {"name": "sk", "columns": ["amount"], "algorithm": algorithm}}
        with pytest.raises(ExecutionError) as caught:
            _mapped(spark, tmp_path, DIRTY, {"type": "int"}, keys=keys)
        assert caught.value.diagnostics[0].code == "E137"

    def test_a_key_and_its_column_null_the_same_values(
        self, spark: SparkSession, tmp_path: Path, ansi: str
    ) -> None:
        keys = {"surrogate_key": {"name": "sk", "columns": ["amount"], "algorithm": "copy"}}
        _mapped(spark, tmp_path, DIRTY, {"type": "int", "on_error": "set_null"}, keys=keys)
        rows = spark.read.format("delta").load(str(tmp_path / "target")).collect()
        assert {(row["amount"], row["sk"]) for row in rows} == {(11, 11), (None, None)}

    @pytest.mark.parametrize("on_error", ["abort", "set_null"])
    def test_a_cast_to_the_tables_type_is_no_drift(
        self, spark: SparkSession, tmp_path: Path, ansi: str, on_error: str
    ) -> None:
        mapping = {"type": "int", "on_error": on_error}
        drift = {"drift": {"data_type": "abort"}}
        _mapped(spark, tmp_path, CLEAN, mapping, target=drift)
        _mapped(spark, tmp_path, [(3, "30", "c")], mapping, target=drift)
        assert _loaded(spark, tmp_path) == {1: 10, 2: 20, 3: 30}

    def test_the_mapped_type_widens_the_column(
        self, spark: SparkSession, tmp_path: Path, ansi: str
    ) -> None:
        drift = {"drift": {"data_type": "widen"}}
        _mapped(spark, tmp_path, CLEAN, {"type": "int"}, target=drift)
        _mapped(spark, tmp_path, [(3, "5000000000", "c")], {"type": "bigint"}, target=drift)
        assert _loaded(spark, tmp_path)[3] == 5_000_000_000
