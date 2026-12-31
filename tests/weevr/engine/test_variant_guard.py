"""What a run says, and does, when a VARIANT column reaches its target."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from pyspark.sql import SparkSession

from documents import write_document, write_project
from quarantine_store import local_store
from spark_helpers import dataframe_class
from weevr.context import Context
from weevr.diagnostics import Diagnostic
from weevr.engine.executor import execute_thread
from weevr.engine.result import ThreadResult
from weevr.engine.runner import failed_thread_node
from weevr.errors import ExecutionError, SchemaDriftError
from weevr.model.thread import Thread, WarpBinding
from weevr.model.warp import WarpConfig
from weevr.telemetry.collector import SpanCollector
from weevr.telemetry.span import generate_trace_id

pytestmark = pytest.mark.spark

MERGE: dict[str, Any] = {"mode": "merge", "match_keys": ["id"]}
READERS = (
    "Direct Lake can't load a table with one",
    "the SQL analytics endpoint leaves the column out",
)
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
    spark: SparkSession,
    root: Path,
    route: str,
    steps: list[Any],
    run: int = 1,
    collector: SpanCollector | None = None,
    **target: Any,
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
    store = local_store(root)
    return execute_thread(spark, thread, collector=collector, quarantine_store=store)


def _warnings(result: ThreadResult) -> list[Diagnostic]:
    assert result.telemetry is not None
    return [d for d in result.telemetry.diagnostics if d.code == "E142"]


class TestWarning:
    """Direct Lake can't load a table with a VARIANT column."""

    @pytest.mark.parametrize("route", list(ROUTES))
    def test_every_route_warns_once(self, spark: SparkSession, tmp_path: Path, route: str) -> None:
        result = _run(spark, tmp_path, route, [KEEP])
        (problem,) = _warnings(result)
        assert problem.expected == ("doc",)
        assert not problem.is_error
        assert problem.node == "orders"
        for part in ("'orders'", str(tmp_path / "target"), *READERS):
            assert part in problem.message
        assert "when no Direct Lake model reads the table" in (problem.hint or "")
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

    def test_a_column_of_the_source(self, spark: SparkSession, tmp_path: Path) -> None:
        feed = tmp_path / "feed"
        _run(spark, feed, "append", [KEEP])
        thread = Thread.model_validate(
            {
                "name": "orders",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": str(feed / "target")}},
                "target": {"path": str(tmp_path / "target")},
                "write": {"mode": "append"},
            }
        )
        (problem,) = _warnings(execute_thread(spark, thread))
        assert problem.expected == ("doc",)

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


def _table_state(spark: SparkSession, root: Path) -> tuple[int, list[str], list[str]]:
    """The target's version, columns and table features."""
    path = str(root / "target")
    version = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").agg({"version": "max"}).collect()[0][0]
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0]
    columns = spark.read.format("delta").load(path).columns
    return version, columns, sorted(detail["tableFeatures"])


def _overwrite_without(spark: SparkSession, root: Path, column: str) -> None:
    """Rewrite the target in Spark without one column, which a run can't do."""
    path = str(root / "target")
    kept = spark.read.format("delta").load(path).drop(column)
    kept.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


ADD: dict[str, Any] = {"drift": {"columns": "add"}}


class TestStop:
    """An existing table gets its first VARIANT column only when the config says so."""

    @pytest.mark.parametrize("route", list(ROUTES))
    def test_the_first_variant_column_stops_the_thread(
        self, spark: SparkSession, tmp_path: Path, route: str
    ) -> None:
        _run(spark, tmp_path, route, [], **ADD)
        before = _table_state(spark, tmp_path)
        collector = SpanCollector(generate_trace_id())
        with pytest.raises(ExecutionError) as caught:
            _run(spark, tmp_path, route, [KEEP], run=2, collector=collector, **ADD)
        node = failed_thread_node(collector, None, list(caught.value.diagnostics))
        assert node is not None
        assert "E133" not in [d.code for d in node.diagnostics]
        (problem,) = caught.value.diagnostics
        assert (problem.code, problem.expected) == ("E143", ("doc",))
        stale = "would stop refreshing and keep their old rows"
        for part in ("'orders'", str(tmp_path / "target"), READERS[1], stale):
            assert part in problem.message
        assert "when no Direct Lake model reads the table" in (problem.hint or "")
        assert _table_state(spark, tmp_path) == before

    @pytest.mark.parametrize("route", list(ROUTES))
    def test_allowing_it_lets_the_write_through(
        self, spark: SparkSession, tmp_path: Path, route: str
    ) -> None:
        _run(spark, tmp_path, route, [], **ADD)
        result = _run(spark, tmp_path, route, [KEEP], run=2, allow_variant=True, **ADD)
        assert result.status == "success"
        _, columns, features = _table_state(spark, tmp_path)
        assert "doc" in columns
        assert "variantType" in features

    @pytest.mark.parametrize("route", list(ROUTES))
    def test_a_table_that_has_one_only_warns(
        self, spark: SparkSession, tmp_path: Path, route: str
    ) -> None:
        _run(spark, tmp_path, route, [KEEP])
        assert len(_warnings(_run(spark, tmp_path, route, [KEEP], run=2))) == 1

    def test_nothing_is_widened_first(self, spark: SparkSession, tmp_path: Path) -> None:
        drift: dict[str, Any] = {"drift": {"columns": "add", "data_type": "widen"}}
        storage: dict[str, Any] = {"storage": {"properties": {"delta.enableTypeWidening": "true"}}}
        _run(spark, tmp_path, "append", [], **drift, **storage)
        before = _table_state(spark, tmp_path)
        wider = {"derive": {"columns": {"id": "id + 5000000000"}}}
        with pytest.raises(ExecutionError) as caught:
            _run(spark, tmp_path, "append", [wider, KEEP], run=2, **drift, **storage)
        assert caught.value.diagnostics[0].code == "E143"
        assert _table_state(spark, tmp_path) == before

    @pytest.mark.parametrize("steps", [[], [KEEP]])
    def test_an_empty_table_is_not_seeded_first(
        self, spark: SparkSession, tmp_path: Path, steps: list[Any]
    ) -> None:
        _run(spark, tmp_path, "append", [{"filter": {"expr": "id < 0"}}])
        before = _table_state(spark, tmp_path)
        seed: dict[str, Any] = {"seed": {"on": "empty", "rows": [{"id": 0}]}}
        if not steps:
            # The seed does run on such a table, when nothing stops the thread.
            _run(spark, tmp_path, "append", steps, run=2, **ADD, **seed)
            loaded = spark.read.format("delta").load(str(tmp_path / "target"))
            assert {row["id"] for row in loaded.collect()} == {0, 2}
            return
        with pytest.raises(ExecutionError) as caught:
            _run(spark, tmp_path, "append", steps, run=2, **ADD, **seed)
        assert caught.value.diagnostics[0].code == "E143"
        assert _table_state(spark, tmp_path) == before

    def test_a_table_that_no_longer_has_one_stops_again(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """The table keeps the feature, which harms nobody; the column is what does."""
        _run(spark, tmp_path, "append", [KEEP])
        _overwrite_without(spark, tmp_path, "doc")
        before = _table_state(spark, tmp_path)
        assert "variantType" in before[2]
        with pytest.raises(ExecutionError) as caught:
            _run(spark, tmp_path, "append", [KEEP], run=2, **ADD)
        assert caught.value.diagnostics[0].code == "E143"
        assert _table_state(spark, tmp_path) == before

    @pytest.mark.parametrize("made", ["parse_json(body)", "struct(array(parse_json(body)) AS a)"])
    def test_a_second_variant_column_only_warns(
        self, spark: SparkSession, tmp_path: Path, made: str
    ) -> None:
        first = {"derive": {"columns": {"v": made}}}
        _run(spark, tmp_path, "append", [first])
        (problem,) = _warnings(_run(spark, tmp_path, "append", [first, KEEP], run=2, **ADD))
        assert problem.expected == ("v", "doc")

    def test_a_table_the_run_created_from_its_warp_is_new(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        columns = [{"name": "id", "type": "int"}, {"name": "body", "type": "string"}]
        warp = WarpConfig.model_validate({"config_version": "2.0", "columns": columns})
        source = _source(spark, tmp_path)
        thread = Thread.model_validate(
            {
                "name": "orders",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": source}},
                "steps": [KEEP],
                "target": {"path": str(tmp_path / "target"), "warp_init": True, **ADD},
                "write": {"mode": "append"},
            }
        )
        binding = WarpBinding(warp=warp, warp_file=None, thread_dir=str(tmp_path), writable=True)
        thread.bind_warp(binding)
        assert len(_warnings(execute_thread(spark, thread))) == 1

    def test_the_documented_way_back(self, spark: SparkSession, tmp_path: Path) -> None:
        """A new table, or an overwrite of the old one, has no variant and loads as before."""
        _run(spark, tmp_path, "append", [KEEP])
        fresh = tmp_path / "fresh"
        fresh.mkdir()
        old = spark.read.format("delta").load(str(tmp_path / "target"))
        old.drop("doc").write.format("delta").save(str(fresh / "target"))
        _overwrite_without(spark, tmp_path, "doc")
        for root in (tmp_path, fresh):
            result = _run(spark, root, "append", [KEEP, {"drop": {"columns": ["doc"]}}], run=2)
            assert _warnings(result) == []
            loaded = spark.read.format("delta").load(str(root / "target"))
            assert {(row["id"], row["n"]) for row in loaded.collect()} == {(1, 1), (2, 1)}
            assert "doc" not in loaded.columns

    def test_the_way_back_of_a_dimension(self, spark: SparkSession, tmp_path: Path) -> None:
        """Its history stays. Automatic change detection covered the column, so all rows change."""
        detect = {"all": {"columns": "auto", "on_change": "version"}}
        dimension = {**ROUTES["scd2"]["target"]["dimension"], "change_detection": detect}
        _run(spark, tmp_path, "scd2", [KEEP], dimension=dimension)
        _run(spark, tmp_path, "scd2", [KEEP], dimension=dimension)
        history = spark.read.format("delta").load(str(tmp_path / "target")).drop("doc").collect()
        _overwrite_without(spark, tmp_path, "doc")
        assert spark.read.format("delta").load(str(tmp_path / "target")).collect() == history
        assert len(history) == 1
        without = [KEEP, {"drop": {"columns": ["doc"]}}]
        _run(spark, tmp_path, "scd2", without, dimension=dimension)
        assert spark.read.format("delta").load(str(tmp_path / "target")).count() == 2


def _warped(
    spark: SparkSession, root: Path, columns: list[dict[str, Any]], steps: list[Any], **target: Any
) -> ThreadResult:
    thread = Thread.model_validate(
        {
            "name": "orders",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": _source(spark, root)}},
            "steps": steps,
            "target": {"path": str(root / "target"), "allow_variant": True, **target},
            "write": {"mode": "append"},
        }
    )
    warp = WarpConfig.model_validate({"config_version": "2.0", "columns": columns})
    file = str(root / "orders.warp")
    thread.bind_warp(WarpBinding(warp=warp, warp_file=file, thread_dir=str(root), writable=True))
    return execute_thread(spark, thread)


class TestWarpAndDrift:
    """A warp and drift take ``variant`` like any other type."""

    BASE = [{"name": n, "type": t} for n, t in [("id", "int"), ("body", "string"), ("n", "int")]]
    REST = [{"name": "op", "type": "string"}, {"name": "seq", "type": "bigint"}]
    DOC = {"name": "doc", "type": "variant"}

    @pytest.mark.parametrize("init", [False, True])
    def test_a_declared_column_passes_the_warp_check(
        self, spark: SparkSession, tmp_path: Path, init: bool
    ) -> None:
        columns = [*self.BASE, *self.REST, self.DOC]
        result = _warped(
            spark, tmp_path, columns, [KEEP], warp_init=init, on_warp_violation="abort"
        )
        assert result.status == "success"
        assert not result.warp_findings

    def test_a_column_only_the_warp_has_is_null_and_warns(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        columns = [{"name": "id", "type": "int"}, self.DOC]
        result = _warped(spark, tmp_path, columns, [], allow_variant=False)
        assert [problem.expected for problem in _warnings(result)] == [("doc",)]
        (row,) = spark.read.format("delta").load(str(tmp_path / "target")).collect()
        assert row["doc"] is None

    def test_a_column_only_the_warp_has_counts_as_the_first(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        _run(spark, tmp_path, "append", [])
        columns = [{"name": "id", "type": "int"}, self.DOC]
        with pytest.raises(ExecutionError) as caught:
            _warped(spark, tmp_path, columns, [], allow_variant=False, **ADD)
        assert caught.value.diagnostics[0].code == "E143"

    @pytest.mark.parametrize("allowed", [True, False])
    def test_the_way_back_needs_the_warp_changed_too(
        self, spark: SparkSession, tmp_path: Path, allowed: bool
    ) -> None:
        """A column the warp still lists is put back, or stops the thread."""
        plain = [*self.BASE, *self.REST]
        without = [KEEP, {"drop": {"columns": ["doc"]}}]
        target: dict[str, Any] = {**ADD, "warp_mode": "auto"}
        _warped(spark, tmp_path, [*plain, self.DOC], [KEEP], **target)
        _overwrite_without(spark, tmp_path, "doc")
        target["allow_variant"] = allowed
        _warped(spark, tmp_path, plain, without, **target)
        assert "doc" not in _table_state(spark, tmp_path)[1]
        if allowed:
            _warped(spark, tmp_path, [*plain, self.DOC], without, **target)
            assert "doc" in _table_state(spark, tmp_path)[1]
        else:
            with pytest.raises(ExecutionError) as caught:
                _warped(spark, tmp_path, [*plain, self.DOC], without, **target)
            assert caught.value.diagnostics[0].code == "E143"

    def test_a_new_column_is_marked_discovered(self, spark: SparkSession, tmp_path: Path) -> None:
        _run(spark, tmp_path, "append", [])
        columns = [*self.BASE[:2], *self.REST]
        _warped(spark, tmp_path, columns, [KEEP], warp_mode="auto", **ADD)
        written = yaml.safe_load((tmp_path / "orders.warp").read_text())
        found = {c["name"]: (c["type"], c.get("discovered")) for c in written["columns"]}
        assert found["doc"] == ("variant", True)

    def test_abort_stops_on_a_new_column(self, spark: SparkSession, tmp_path: Path) -> None:
        _run(spark, tmp_path, "append", [])
        with pytest.raises(SchemaDriftError) as caught:
            _run(spark, tmp_path, "append", [KEEP], run=2, drift={"columns": "abort"})
        assert caught.value.diagnostics[0].code == "E127"

    @pytest.mark.parametrize("option", ["abort", "widen", "set_null", "quarantine", "discard_row"])
    @pytest.mark.parametrize("stored", ["string", "variant"])
    def test_text_and_variant_never_fit_each_other(
        self, spark: SparkSession, tmp_path: Path, option: str, stored: str
    ) -> None:
        incoming = "variant" if stored == "string" else "string"
        make = {"string": "body", "variant": "parse_json(body)"}
        first = [{"derive": {"columns": {"v": make[stored]}}}]
        _run(spark, tmp_path, "append", first, allow_variant=True)
        then = [{"derive": {"columns": {"v": make[incoming]}}}]
        with pytest.raises(SchemaDriftError) as caught:
            _run(
                spark,
                tmp_path,
                "append",
                then,
                run=2,
                allow_variant=True,
                drift={"data_type": option},
            )
        assert caught.value.diagnostics[0].code == "E127"
