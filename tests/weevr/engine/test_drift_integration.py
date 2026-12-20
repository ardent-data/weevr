"""Schema drift on existing targets, end to end through ``execute_thread``."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from pyspark.sql import DataFrame, SparkSession

from weevr.engine.executor import execute_thread
from weevr.errors import SchemaDriftError
from weevr.model.thread import Thread

pytestmark = pytest.mark.spark

DIMENSION = {
    "business_key": ["id"],
    "surrogate_key": {"name": "sk", "columns": ["id"]},
    "change_detection": {"attrs": {"columns": ["name"], "on_change": "overwrite"}},
}


def _thread(target: dict[str, Any], write: dict[str, Any] | None = None, **extra: Any) -> Thread:
    body: dict[str, Any] = {
        "name": "t",
        "config_version": "2.0",
        "sources": {"src": {"type": "delta", "alias": "src_table"}},
        "target": target,
        **extra,
    }
    if write is not None:
        body["write"] = write
    return Thread.model_validate(body)


def _run(spark: SparkSession, thread: Thread, df: DataFrame):
    with patch("weevr.engine.executor.read_source", side_effect=lambda *a, **k: df):
        return execute_thread(spark, thread)


WRITES = {
    "append": {"mode": "append"},
    "overwrite": {"mode": "overwrite"},
    "merge": {"mode": "merge", "match_keys": ["id"]},
}


class TestNewColumnOnExistingTable:
    """A new output column on an existing table is drift, for every write mode."""

    @pytest.fixture()
    def target(self, spark: SparkSession, tmp_path: Path) -> str:
        path = str(tmp_path / "tgt")
        spark.createDataFrame([(1, "a")], ["id", "name"]).write.format("delta").save(path)
        return path

    @pytest.fixture()
    def output(self, spark: SparkSession) -> DataFrame:
        return spark.createDataFrame([(2, "b", "e@x")], ["id", "name", "email"])

    @pytest.mark.parametrize("write", list(WRITES))
    def test_strict_error_raises(self, spark, target, output, write):
        thread = _thread(
            {"path": target, "schema_drift": "strict", "on_drift": "error"}, WRITES[write]
        )
        with pytest.raises(SchemaDriftError, match="email"):
            _run(spark, thread, output)
        assert spark.read.format("delta").load(target).count() == 1

    @pytest.mark.parametrize("write", list(WRITES))
    def test_strict_warn_drops_with_report(self, spark, target, output, write):
        thread = _thread(
            {"path": target, "schema_drift": "strict", "on_drift": "warn"}, WRITES[write]
        )
        result = _run(spark, thread, output)
        assert result.status == "success"
        assert result.drift_report is not None
        assert result.drift_report["extra_columns"] == ["email"]
        assert result.drift_report["action_taken"] == "drop_warn"
        assert spark.read.format("delta").load(target).columns == ["id", "name"]

    @pytest.mark.parametrize("write", list(WRITES))
    def test_lenient_reports_and_writes_target_columns(self, spark, target, output, write):
        thread = _thread({"path": target, "schema_drift": "lenient"}, WRITES[write])
        result = _run(spark, thread, output)
        assert result.status == "success"
        assert result.drift_report is not None
        assert result.drift_report["extra_columns"] == ["email"]
        assert spark.read.format("delta").load(target).columns == ["id", "name"]

    def test_no_drift_has_empty_report(self, spark, target):
        df = spark.createDataFrame([(2, "b")], ["id", "name"])
        result = _run(
            spark, _thread({"path": target, "schema_drift": "strict"}, WRITES["append"]), df
        )
        assert result.status == "success"
        assert result.drift_report is None

    def test_column_order_follows_the_table(self, spark, target):
        df = spark.createDataFrame([("b", 2, "e@x")], ["name", "id", "email"])
        result = _run(spark, _thread({"path": target}, WRITES["append"]), df)
        assert result.status == "success"
        rows = spark.read.format("delta").load(target).orderBy("id").collect()
        assert [tuple(r) for r in rows] == [(1, "a"), (2, "b")]

    def test_audit_columns_are_not_drift(self, spark, tmp_path: Path):
        path = str(tmp_path / "audited")
        spark.createDataFrame([(1, "a", "x")], ["id", "name", "loaded_by"]).write.format(
            "delta"
        ).save(path)
        thread = _thread(
            {
                "path": path,
                "schema_drift": "strict",
                "on_drift": "error",
                "audit_columns": {"loaded_by": "'weevr'"},
            },
            WRITES["append"],
        )
        result = _run(spark, thread, spark.createDataFrame([(2, "b")], ["id", "name"]))
        assert result.status == "success", result.error
        assert result.drift_report is None


class TestDimensionDrift:
    """Dimension targets see drift on existing tables too."""

    @pytest.fixture()
    def target(self, spark: SparkSession, tmp_path: Path) -> str:
        path = str(tmp_path / "dim")
        first = _thread({"path": path, "dimension": DIMENSION})
        result = _run(spark, first, spark.createDataFrame([(1, "a")], ["id", "name"]))
        assert result.status == "success", result.error
        return path

    def test_strict_error_raises(self, spark, target):
        thread = _thread(
            {"path": target, "dimension": DIMENSION, "schema_drift": "strict", "on_drift": "error"}
        )
        with pytest.raises(SchemaDriftError, match="email"):
            _run(spark, thread, spark.createDataFrame([(2, "b", "e")], ["id", "name", "email"]))

    def test_lenient_reports(self, spark, target):
        before = spark.read.format("delta").load(target).columns
        thread = _thread({"path": target, "dimension": DIMENSION, "schema_drift": "lenient"})
        result = _run(
            spark, thread, spark.createDataFrame([(2, "b", "e")], ["id", "name", "email"])
        )
        assert result.status == "success", result.error
        assert result.drift_report is not None
        assert result.drift_report["extra_columns"] == ["email"]
        assert spark.read.format("delta").load(target).columns == before

    def test_no_drift_on_rerun(self, spark, target):
        thread = _thread(
            {"path": target, "dimension": DIMENSION, "schema_drift": "strict", "on_drift": "error"}
        )
        result = _run(spark, thread, spark.createDataFrame([(1, "a2")], ["id", "name"]))
        assert result.status == "success", result.error
        assert result.drift_report is None


class TestAdaptiveEvolution:
    """schema_drift: adaptive adds new output columns to the table."""

    @pytest.fixture()
    def target(self, spark: SparkSession, tmp_path: Path) -> str:
        path = str(tmp_path / "tgt")
        spark.createDataFrame([(1, "a")], ["id", "name"]).write.format("delta").save(path)
        return path

    @pytest.mark.parametrize("write", list(WRITES))
    def test_new_column_added(self, spark, target, write):
        thread = _thread({"path": target, "schema_drift": "adaptive"}, WRITES[write])
        output = spark.createDataFrame([(2, "b", "e@x")], ["id", "name", "email"])
        result = _run(spark, thread, output)
        assert result.status == "success", result.error
        table = spark.read.format("delta").load(target)
        assert table.columns == ["id", "name", "email"]
        assert table.filter("id = 2").first().email == "e@x"

    @pytest.mark.guarantee(
        "drift.adaptive-adds-columns-keeps-rows",
        control="append with adaptive drift overwrites the table",
    )
    def test_append_that_adds_a_column_keeps_the_existing_rows(self, spark, target):
        thread = _thread({"path": target, "schema_drift": "adaptive"}, WRITES["append"])
        output = spark.createDataFrame([(2, "b", "e@x")], ["id", "name", "email"])
        result = _run(spark, thread, output)
        assert result.status == "success", result.error
        rows = sorted(spark.read.format("delta").load(target).collect(), key=lambda r: r.id)
        assert [(r.id, r.name, r.email) for r in rows] == [(1, "a", None), (2, "b", "e@x")]

    def test_explicit_mapping_declaring_new_column(self, spark, target):
        thread = _thread(
            {
                "path": target,
                "schema_drift": "adaptive",
                "mapping_mode": "explicit",
                "columns": {"id": {}, "name": {}, "email": {}},
            },
            WRITES["append"],
        )
        output = spark.createDataFrame([(2, "b", "e@x")], ["id", "name", "email"])
        result = _run(spark, thread, output)
        assert result.status == "success", result.error
        assert spark.read.format("delta").load(target).columns == ["id", "name", "email"]

    def test_evolved_column_kept_on_next_run(self, spark, target):
        thread = _thread({"path": target, "schema_drift": "adaptive"}, WRITES["append"])
        _run(spark, thread, spark.createDataFrame([(2, "b", "e2")], ["id", "name", "email"]))
        lenient = _thread({"path": target}, WRITES["append"])
        result = _run(
            spark, lenient, spark.createDataFrame([(3, "c", "e3")], ["id", "name", "email"])
        )
        assert result.status == "success", result.error
        assert spark.read.format("delta").load(target).filter("id = 3").first().email == "e3"

    def test_dimension_merge_evolves(self, spark, tmp_path: Path):
        path = str(tmp_path / "dim")
        first = _thread({"path": path, "dimension": DIMENSION})
        assert _run(spark, first, spark.createDataFrame([(1, "a")], ["id", "name"])).status == (
            "success"
        )
        thread = _thread({"path": path, "dimension": DIMENSION, "schema_drift": "adaptive"})
        result = _run(
            spark, thread, spark.createDataFrame([(2, "b", "e")], ["id", "name", "email"])
        )
        assert result.status == "success", result.error
        table = spark.read.format("delta").load(path)
        assert "email" in table.columns
        assert table.filter("id = 2").first().email == "e"

    def test_cdc_merge_evolves(self, spark, tmp_path: Path):
        src = str(tmp_path / "cdc_src")
        tgt = str(tmp_path / "cdc_tgt")
        spark.createDataFrame([(1, "a")], ["id", "name"]).write.format("delta").save(tgt)
        spark.createDataFrame(
            [(1, "a2", "e1", "U", 1), (2, "b", "e2", "I", 2)], ["id", "name", "email", "op", "seq"]
        ).write.format("delta").save(src)
        thread = Thread.model_validate(
            {
                "name": "cdc",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "target": {"path": tgt, "schema_drift": "adaptive"},
                "write": {"mode": "merge", "match_keys": ["id"]},
                "load": {
                    "mode": "cdc",
                    "cdc": {
                        "operation_column": "op",
                        "insert_value": "I",
                        "update_value": "U",
                        "delete_value": "D",
                    },
                    "watermark_column": "seq",
                    "watermark_type": "long",
                },
            }
        )
        result = execute_thread(spark, thread)
        assert result.status == "success", result.error
        rows = spark.read.format("delta").load(tgt).orderBy("id").collect()
        assert [(r.id, r.name, r.email) for r in rows] == [(1, "a2", "e1"), (2, "b", "e2")]


class TestMissingColumns:
    """A target column missing from the output is drift."""

    @pytest.fixture()
    def target(self, spark: SparkSession, tmp_path: Path) -> str:
        path = str(tmp_path / "tgt")
        spark.createDataFrame([(1, "a", "e@x")], ["id", "name", "email"]).write.format(
            "delta"
        ).save(path)
        return path

    def test_strict_error_raises_and_writes_nothing(self, spark, target):
        thread = _thread(
            {"path": target, "schema_drift": "strict", "on_drift": "error"}, WRITES["append"]
        )
        with pytest.raises(SchemaDriftError, match="email"):
            _run(spark, thread, spark.createDataFrame([(2, "b")], ["id", "name"]))
        assert spark.read.format("delta").load(target).count() == 1

    def test_strict_warn_writes_null_and_reports(self, spark, target):
        thread = _thread(
            {"path": target, "schema_drift": "strict", "on_drift": "warn"}, WRITES["append"]
        )
        result = _run(spark, thread, spark.createDataFrame([(2, "b")], ["id", "name"]))
        assert result.status == "success", result.error
        assert result.drift_report is not None
        assert result.drift_report["missing_columns"] == ["email"]
        assert result.telemetry is not None
        assert result.telemetry.drift_detected
        assert result.telemetry.drift_missing_columns == ["email"]
        assert spark.read.format("delta").load(target).filter("id = 2").first().email is None

    def test_lenient_reports(self, spark, target):
        result = _run(
            spark,
            _thread({"path": target}, WRITES["append"]),
            spark.createDataFrame([(2, "b")], ["id", "name"]),
        )
        assert result.status == "success", result.error
        assert result.drift_report is not None
        assert result.drift_report["missing_columns"] == ["email"]

    def test_soft_delete_column_is_not_missing(self, spark, tmp_path: Path):
        path = str(tmp_path / "sd")
        write = {
            "mode": "merge",
            "match_keys": ["id"],
            "on_no_match_source": "soft_delete",
            "soft_delete_column": "is_deleted",
        }
        df = spark.createDataFrame([(1, "a")], ["id", "name"])
        first = _run(spark, _thread({"path": path}, write), df)
        assert first.status == "success", first.error
        strict = _thread({"path": path, "schema_drift": "strict", "on_drift": "error"}, write)
        result = _run(spark, strict, df)
        assert result.status == "success", result.error
        assert result.drift_report is None

    def test_warp_only_columns_are_not_missing(self, spark, tmp_path: Path):
        from weevr.model.warp import WarpBinding, WarpConfig

        path = str(tmp_path / "warped")
        spark.createDataFrame([(1, "a", "x")], ["id", "name", "region"]).write.format("delta").save(
            path
        )
        warp = WarpConfig.model_validate(
            {
                "config_version": "2.0",
                "columns": [
                    {"name": "id", "type": "bigint"},
                    {"name": "name", "type": "string"},
                    {"name": "region", "type": "string", "default": "n/a"},
                ],
            }
        )
        thread = _thread(
            {"path": path, "schema_drift": "strict", "on_drift": "error"}, WRITES["append"]
        )
        thread.bind_warp(
            WarpBinding(warp=warp, warp_file=None, thread_dir=str(tmp_path), writable=True)
        )
        result = _run(spark, thread, spark.createDataFrame([(2, "b")], ["id", "name"]))
        assert result.status == "success", result.error
        assert spark.read.format("delta").load(path).filter("id = 2").first().region == "n/a"

    @pytest.mark.parametrize("on_drift", ["warn", "error"])
    def test_cdc_metadata_is_not_drift(self, spark, tmp_path: Path, on_drift: str):
        src = str(tmp_path / "cdc_src")
        tgt = str(tmp_path / "cdc_tgt")
        spark.createDataFrame([(1, "a", 0)], ["id", "name", "seq"]).write.format("delta").save(tgt)
        spark.createDataFrame([(1, "a2", "U", 1)], ["id", "name", "op", "seq"]).write.format(
            "delta"
        ).save(src)
        thread = Thread.model_validate(
            {
                "name": "cdc",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "target": {"path": tgt, "schema_drift": "strict", "on_drift": on_drift},
                "write": {"mode": "merge", "match_keys": ["id"]},
                "load": {
                    "mode": "cdc",
                    "cdc": {
                        "operation_column": "op",
                        "insert_value": "I",
                        "update_value": "U",
                        "delete_value": "D",
                    },
                    "watermark_column": "seq",
                    "watermark_type": "long",
                },
            }
        )
        result = execute_thread(spark, thread)
        assert result.status == "success", result.error
        assert result.drift_report is None
        assert spark.read.format("delta").load(tgt).first().name == "a2"


class TestAliasTargetDrift:
    """Drift works for alias targets (the usual Fabric case), not only paths."""

    def test_strict_error_sees_new_column_on_alias_target(
        self, spark: SparkSession, tmp_path: Path, request: pytest.FixtureRequest
    ):
        spark.sql(f"CREATE DATABASE b028_drift LOCATION '{tmp_path / 'b028_drift.db'}'")
        request.addfinalizer(lambda: spark.sql("DROP DATABASE IF EXISTS b028_drift CASCADE"))
        spark.sql("CREATE TABLE b028_drift.t (id BIGINT, name STRING) USING delta")
        thread = _thread(
            {"alias": "b028_drift.t", "schema_drift": "strict", "on_drift": "error"},
            WRITES["append"],
        )
        with pytest.raises(SchemaDriftError, match="email"):
            _run(spark, thread, spark.createDataFrame([(2, "b", "e")], ["id", "name", "email"]))
