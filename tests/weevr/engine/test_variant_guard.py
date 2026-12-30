"""What a run says, and does, when a VARIANT column reaches its target."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from documents import write_document, write_project
from quarantine_store import local_store
from spark_helpers import dataframe_class
from weevr.context import Context
from weevr.diagnostics import Diagnostic
from weevr.engine.executor import execute_thread
from weevr.engine.result import ThreadResult
from weevr.model.thread import Thread

pytestmark = pytest.mark.spark

MERGE: dict[str, Any] = {"mode": "merge", "match_keys": ["id"]}
ROUTES: dict[str, dict[str, Any]] = {
    "append": {"write": {"mode": "append"}},
    "overwrite": {"write": {"mode": "overwrite"}},
    "merge": {"write": MERGE},
    "scd2": {
        "target": {
            "dimension": {
                "business_key": ["id"],
                "surrogate_key": {"name": "sk", "columns": ["id"]},
                "track_history": True,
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
KEEP: dict[str, Any] = {
    "variant_extract": {
        "column": "body",
        "fields": {"n": {"path": "$.n", "type": "int"}},
        "keep": "doc",
    }
}


def _source(spark: SparkSession, root: Path, run: int = 1) -> str:
    frame = spark.sql(f"""SELECT {run} AS id, '{{"n": 1}}' AS body, 'I' AS op, {run}L AS seq""")
    frame.write.format("delta").mode("overwrite").save(str(root / "source"))
    return str(root / "source")


def _run(
    spark: SparkSession, root: Path, route: str, steps: list[Any], run: int = 1, **target: Any
) -> ThreadResult:
    body = ROUTES[route]
    thread = Thread.model_validate(
        {
            "name": "orders",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": _source(spark, root, run)}},
            "steps": steps,
            **{k: v for k, v in body.items() if k != "target"},
            "target": {"path": str(root / "target"), **body.get("target", {}), **target},
        }
    )
    return execute_thread(spark, thread, quarantine_store=local_store(root))


def _warnings(result: ThreadResult) -> list[Diagnostic]:
    assert result.telemetry is not None
    return [d for d in result.telemetry.diagnostics if d.code == "E142"]


class TestWarning:
    """A new table with a VARIANT column can be read only by Spark."""

    @pytest.mark.parametrize("route", list(ROUTES))
    def test_every_route_warns_once(self, spark: SparkSession, tmp_path: Path, route: str) -> None:
        result = _run(spark, tmp_path, route, [KEEP])
        (problem,) = _warnings(result)
        assert problem.expected == ("doc",)
        assert not problem.is_error
        assert problem.node == "orders"
        for part in ("'orders'", str(tmp_path / "target"), "SQL analytics endpoint", "Direct Lake"):
            assert part in problem.message
        assert "allow_variant" in (problem.hint or "")
        assert result.telemetry is not None
        assert result.telemetry.variant_columns == ["doc"]
        assert result.telemetry.variant_allowed is False

    def test_allowing_it_silences_the_warning_only(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        result = _run(spark, tmp_path, "append", [KEEP], allow_variant=True)
        assert _warnings(result) == []
        assert result.telemetry is not None
        assert result.telemetry.variant_columns == ["doc"]
        assert result.telemetry.variant_allowed is True

    @pytest.mark.parametrize(
        ("steps", "target", "columns"),
        [
            pytest.param(
                [{"derive": {"columns": {"v": "parse_json(body)"}}}], {}, ("v",), id="derive"
            ),
            pytest.param(
                [{"derive": {"columns": {"s": "struct(array(parse_json(body)) AS a)"}}}],
                {},
                ("s",),
                id="nested",
            ),
            pytest.param([], {"columns": {"body": {"type": "variant"}}}, ("body",), id="mapping"),
        ],
    )
    def test_whatever_made_the_column(
        self,
        spark: SparkSession,
        tmp_path: Path,
        steps: list[Any],
        target: dict[str, Any],
        columns: tuple[str, ...],
    ) -> None:
        (problem,) = _warnings(_run(spark, tmp_path, "append", steps, **target))
        assert problem.expected == columns

    def test_a_dropped_column_is_not_written(self, spark: SparkSession, tmp_path: Path) -> None:
        result = _run(spark, tmp_path, "append", [KEEP, {"drop": {"columns": ["doc"]}}])
        assert _warnings(result) == []
        assert result.telemetry is not None
        assert result.telemetry.variant_columns == []
        assert result.telemetry.variant_allowed is None

    def test_a_column_drift_discards_is_not_written(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        _run(spark, tmp_path, "append", [])
        assert _warnings(_run(spark, tmp_path, "append", [KEEP], run=2)) == []

    @pytest.mark.parametrize("allowed", [False, True])
    def test_preview_warns_too(
        self,
        spark: SparkSession,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        allowed: bool,
    ) -> None:
        # The sample needs only the rows, and pandas isn't installed here.
        monkeypatch.setattr(dataframe_class(), "toPandas", lambda self: self.collect())
        project = write_project(tmp_path / "p")
        write_document(
            project / "orders.thread",
            {
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": _source(spark, tmp_path)}},
                "steps": [KEEP],
                "target": {"path": str(tmp_path / "target"), "allow_variant": allowed},
            },
        )
        result = Context(spark, project).run("orders.thread", mode="preview")
        assert result.status == "success"
        found = [(d.node, d.expected) for d in result.diagnostics if d.code == "E142"]
        assert found == ([] if allowed else [("orders", ("doc",))])
