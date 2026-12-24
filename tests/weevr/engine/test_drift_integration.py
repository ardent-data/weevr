"""Schema drift on existing targets, end to end through ``execute_thread``.

Every outcome is checked in all six write paths: the same drift must have the same result
whichever way a thread writes.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import Row, SparkSession

from weevr.delta import delta_table_exists
from weevr.engine.executor import execute_thread
from weevr.engine.result import ThreadResult
from weevr.errors import SchemaDriftError
from weevr.model.thread import Thread
from weevr.model.warp import WarpBinding, WarpConfig

pytestmark = pytest.mark.spark

DIMENSION: dict[str, Any] = {
    "business_key": ["id"],
    "surrogate_key": {"name": "sk", "columns": ["id"]},
    "change_detection": {"names": {"columns": ["name"], "on_change": "overwrite"}},
}
SCD2: dict[str, Any] = {
    **DIMENSION,
    "track_history": True,
    "change_detection": {"names": {"columns": ["name"], "on_change": "version"}},
}
MERGE: dict[str, Any] = {"mode": "merge", "match_keys": ["id"]}
CDC: dict[str, Any] = {
    "mode": "cdc",
    "cdc": {"operation_column": "op", "insert_value": "I", "update_value": "U"},
    "watermark_column": "seq",
    "watermark_type": "long",
}
ROUTES: dict[str, dict[str, Any]] = {
    "append": {"write": {"mode": "append"}},
    "overwrite": {"write": {"mode": "overwrite"}},
    "merge": {"write": MERGE},
    "cdc": {"write": MERGE, "load": CDC},
    "type-1": {"target": {"dimension": DIMENSION}},
    "scd2": {"target": {"dimension": SCD2}},
}


@dataclass
class Route:
    """One write path over its own source and target; each run's batch replaces the source."""

    spark: SparkSession
    root: Path
    name: str
    runs: int = 0
    warp: list[dict[str, Any]] | None = None
    target: dict[str, Any] = field(default_factory=dict)

    @property
    def path(self) -> str:
        return str(self.root / "target")

    def thread(self, drift: dict[str, str] | None) -> Thread:
        blocks = ROUTES[self.name]
        target = {"path": self.path, **blocks.get("target", {}), **self.target}
        if drift is not None:
            target["drift"] = drift
        body = {
            "name": "t",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": str(self.root / "source")}},
            **{k: v for k, v in blocks.items() if k != "target"},
            "target": target,
        }
        thread = Thread.model_validate(body)
        if self.warp is not None:
            warp = WarpConfig.model_validate({"config_version": "2.0", "columns": self.warp})
            thread.bind_warp(
                WarpBinding(warp=warp, warp_file=None, thread_dir=str(self.root), writable=True)
            )
        return thread

    def run(self, columns: str, *rows: tuple, drift: dict[str, str] | None = None) -> ThreadResult:
        """Write ``rows`` as the source and run the thread; ``columns`` are ``name type``s."""
        self.runs += 1
        if self.name == "cdc":
            columns += ", op string, seq long"
            rows = tuple((*row, "U", self.runs) for row in rows)
        frame = self.spark.createDataFrame(list(rows), columns)
        writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        writer.save(str(self.root / "source"))
        return execute_thread(self.spark, self.thread(drift))

    def rows(self) -> list[Row]:
        return self.spark.read.format("delta").load(self.path).collect()

    def columns(self) -> set[str]:
        return set(self.spark.read.format("delta").load(self.path).columns)

    def version(self) -> int:
        history = self.spark.sql(f"DESCRIBE HISTORY delta.`{self.path}` LIMIT 1")
        return history.collect()[0]["version"]


@pytest.fixture(params=list(ROUTES))
def route(request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path) -> Route:
    return Route(spark, tmp_path, request.param)


def codes(result: ThreadResult) -> list[str]:
    assert result.telemetry is not None
    return [d.code for d in result.telemetry.diagnostics if d.code.startswith("E12")] + [
        d.code for d in result.telemetry.diagnostics if d.code.startswith("E13")
    ]


BASE = "id long, name string"
WIDE = "id long, name string, email string"


class TestNewColumn:
    """An output column the table doesn't have."""

    @pytest.mark.parametrize("drift", [None, {"columns": "discard"}], ids=["default", "discard"])
    def test_discard_loads_the_rows_without_it(self, route: Route, drift) -> None:
        route.run(BASE, (1, "a"))
        before = route.columns()
        result = route.run(WIDE, (1, "a2", "x"), (2, "b", "y"), drift=drift)
        assert codes(result) == ["E128"]
        assert route.columns() == before
        assert {"a2", "b"} <= {row["name"] for row in route.rows()}

    @pytest.mark.guarantee(
        "drift.adaptive-adds-columns-keeps-rows",
        control="append that adds a column overwrites the table",
    )
    def test_add_puts_it_in_the_table_and_keeps_the_rows(self, route: Route) -> None:
        route.run(BASE, (1, "a"), (3, "c"))
        result = route.run(WIDE, (1, "a2", "x"), (2, "b", "y"), drift={"columns": "add"})
        assert codes(result) == ["E133"]
        emails = {row["name"]: row["email"] for row in route.rows()}
        assert emails["a2"] == "x" and emails["b"] == "y"
        assert ("c" in emails) == (route.name != "overwrite")
        assert emails.get("c") is None
        # Once added, it is a column like any other.
        again = route.run(WIDE, (4, "d", "z"))
        assert codes(again) == []
        assert {row["name"]: row["email"] for row in route.rows()}["d"] == "z"

    def test_abort_stops_before_the_write(self, route: Route) -> None:
        route.run(BASE, (1, "a"))
        version = route.version()
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(WIDE, (1, "a2", "x"), drift={"columns": "abort"})
        (found,) = exc_info.value.diagnostics
        assert (found.code, found.expected) == ("E127", ("email",))
        assert route.version() == version

    def test_no_drift_reports_nothing(self, route: Route) -> None:
        route.run(BASE, (1, "a"))
        result = route.run(BASE, (1, "a2"), drift={"columns": "abort"})
        assert codes(result) == []
        assert result.drift_report is None


class TestNewColumnAndChangeDetection:
    """A column that isn't loaded can't make a stored row look changed."""

    @pytest.fixture(params=["type-1", "scd2"])
    def dimension(
        self, request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path
    ) -> Route:
        """A dimension with the default, automatic change detection."""
        route = Route(spark, tmp_path, request.param)
        block = {k: v for k, v in DIMENSION.items() if k != "change_detection"}
        route.target = {"dimension": {**block, "track_history": request.param == "scd2"}}
        return route

    def test_a_discarded_column_changes_no_row(self, dimension: Route) -> None:
        dimension.run(BASE, (1, "a"), (2, "b"))
        before = sorted(dimension.rows())
        dimension.run(WIDE, (1, "a", "x"), (2, "b", "y"))
        dimension.run(WIDE, (1, "a", "x2"), (2, "b", "y2"))
        assert sorted(dimension.rows()) == before

    def test_a_real_change_beside_it_is_still_found(self, dimension: Route) -> None:
        dimension.run(BASE, (1, "a"))
        dimension.run(WIDE, (1, "a2", "x"))
        names = {row["name"] for row in dimension.rows()}
        assert names == ({"a", "a2"} if dimension.name == "scd2" else {"a2"})

    def test_an_added_column_is_a_change(self, dimension: Route) -> None:
        dimension.run(BASE, (1, "a"))
        dimension.run(WIDE, (1, "a", "x"), drift={"columns": "add"})
        dimension.run(WIDE, (1, "a", "x2"), drift={"columns": "add"})
        assert "x2" in {row["email"] for row in dimension.rows()}

    def test_a_column_that_feeds_a_mapped_one_still_counts(self, dimension: Route) -> None:
        # The table has ``name``, never ``raw``: a change in ``raw`` is a change in ``name``.
        dimension.target["columns"] = {"name": {"expr": "upper(raw)"}}
        dimension.run("id long, name string, raw string", (1, "", "a"))
        dimension.spark.sql(
            f"ALTER TABLE delta.`{dimension.path}` SET TBLPROPERTIES ("
            "'delta.columnMapping.mode'='name','delta.minReaderVersion'='2',"
            "'delta.minWriterVersion'='5')"
        )
        dimension.spark.sql(f"ALTER TABLE delta.`{dimension.path}` DROP COLUMN raw")
        dimension.run("id long, name string, raw string", (1, "", "b"))
        assert "B" in {row["name"] for row in dimension.rows()}


class TestMissingColumn:
    """A table column the output lacks."""

    @pytest.mark.parametrize("drift", [None, {"columns": "add"}], ids=["default", "add"])
    def test_it_is_null_in_every_row_the_run_writes(self, route: Route, drift) -> None:
        route.run(WIDE, (1, "a", "old"), (3, "c", "kept"))
        result = route.run(BASE, (1, "a2"), (2, "b"), drift=drift)
        assert codes(result) == ["E129"]
        emails = {row["name"]: row["email"] for row in route.rows()}
        assert emails["a2"] is None and emails["b"] is None
        if route.name != "overwrite":
            assert emails["c"] == "kept"

    def test_abort_stops_before_the_write(self, route: Route) -> None:
        route.run(WIDE, (1, "a", "old"))
        version = route.version()
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(BASE, (1, "a2"), drift={"columns": "abort"})
        assert [d.code for d in exc_info.value.diagnostics] == ["E127"]
        assert route.version() == version

    def test_closed_versions_keep_an_overwrite_column(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        # ``email`` is in no group, so it is updated in place on every version of a key.
        route = Route(spark, tmp_path, "scd2")
        route.run(WIDE, (1, "a", "e1"))
        route.run(WIDE, (1, "b", "e2"))
        closed = [r for r in route.rows() if not r["_is_current"]]
        assert [(r["name"], r["email"]) for r in closed] == [("a", "e2")]

        route.run(BASE, (1, "b"))
        versions = {(r["name"], r["_is_current"]): r["email"] for r in route.rows()}
        assert versions == {("a", False): "e2", ("b", True): None}

        route.run(BASE, (1, "c"))
        versions = {(r["name"], r["_is_current"]): r["email"] for r in route.rows()}
        assert versions == {("a", False): "e2", ("b", False): None, ("c", True): None}


class TestTypes:
    """An output column whose type differs from the table's."""

    @pytest.mark.parametrize(
        ("incoming", "stored"),
        [
            ("int", "bigint"),
            ("int", "double"),
            ("float", "double"),
            ("int", "decimal(12,2)"),
            ("decimal(10,2)", "decimal(12,2)"),
            ("date", "timestamp"),
        ],
    )
    def test_a_type_that_fits_loads_alike_everywhere(
        self, route: Route, incoming: str, stored: str
    ) -> None:
        def value(kind: str):  # type: ignore[no-untyped-def]
            literal = "DATE'2026-01-02'" if kind in ("date", "timestamp") else "2"
            return route.spark.sql(f"SELECT CAST({literal} AS {kind})").collect()[0][0]

        route.run(f"id long, name string, v {stored}", (1, "a", value(stored)))
        before = route.spark.read.format("delta").load(route.path).schema["v"]
        result = route.run(f"id long, name string, v {incoming}", (2, "b", value(incoming)))
        assert codes(result) == []
        assert route.spark.read.format("delta").load(route.path).schema["v"] == before
        assert {row["name"]: row["v"] for row in route.rows()}["b"] == value(stored)

    @pytest.mark.parametrize(
        ("incoming", "stored", "value"),
        [("long", "int", 5_000_000_000), ("long", "int", 2), ("string", "int", "2")],
        ids=["too-big", "small-value", "text"],
    )
    def test_a_type_that_does_not_fit_stops_before_the_write(
        self, route: Route, incoming: str, stored: str, value: Any
    ) -> None:
        # Even when this batch's values would fit: the next one's may not.
        route.run(f"id long, name string, v {stored}", (1, "a", 1))
        version = route.version()
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(f"id long, name string, v {incoming}", (1, "a2", value))
        (found,) = exc_info.value.diagnostics
        assert (found.code, found.expected) == ("E127", ("v",))
        assert route.version() == version

    def test_a_declared_type_casts_on_purpose(self, route: Route) -> None:
        route.run("id long, name string, v int", (1, "a", 1))
        route.target = {"columns": {"v": {"type": "int"}}}
        if route.name == "cdc":
            pytest.skip("a CDC thread doesn't apply target.columns")
        assert codes(route.run("id long, name string, v long", (2, "b", 2))) == []

    def test_the_warp_check_reads_the_outputs_own_type(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run("id long, name string, v long", (1, "a", 1))
        route.warp = [
            {"name": "id", "type": "bigint"},
            {"name": "name", "type": "string"},
            {"name": "v", "type": "int"},
        ]
        result = route.run("id long, name string, v int", (2, "b", 2))
        assert result.warp_findings is None


class TestWarp:
    """A warp says what the output should be; an incomplete one never costs stored values."""

    ID_ONLY = [{"name": "id", "type": "bigint"}]

    @pytest.mark.parametrize("option", ["discard", "add"])
    def test_a_stored_column_the_warp_omits_keeps_loading(self, route: Route, option: str) -> None:
        route.run(BASE, (1, "a"))
        route.warp = self.ID_ONLY
        result = route.run(BASE, (1, "a2"), (2, "b"), drift={"columns": option})
        assert codes(result) == []
        assert {"a2", "b"} <= {row["name"] for row in route.rows()}

    def test_abort_stops_on_a_column_the_warp_omits(self, route: Route) -> None:
        route.run(BASE, (1, "a"))
        route.warp = self.ID_ONLY
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(BASE, (1, "a2"), drift={"columns": "abort"})
        found = exc_info.value.diagnostics[0]
        assert found.code == "E127" and "name" in found.expected

    def test_a_column_the_output_lacks_gets_the_warps_default(self, route: Route) -> None:
        route.run("id long, name string, region string", (1, "a", "x"))
        route.warp = [
            {"name": "id", "type": "bigint"},
            {"name": "name", "type": "string"},
            {"name": "region", "type": "string", "default": "n/a"},
        ]
        result = route.run(BASE, (2, "b"))
        assert codes(result) == []
        assert {row["name"]: row["region"] for row in route.rows()}["b"] == "n/a"

    def test_generated_columns_the_warp_omits_are_written(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "scd2")
        route.warp = [{"name": "id", "type": "bigint"}, {"name": "name", "type": "string"}]
        dimension = {**SCD2, "previous_columns": {"old_name": "name"}}
        route.target = {"dimension": dimension, "audit_columns": {"loaded_by": "'weevr'"}}
        assert codes(route.run(BASE, (1, "a"), drift={"columns": "abort"})) == []
        spark.sql(f"ALTER TABLE delta.`{route.path}` ADD COLUMNS (old_name STRING)")
        assert codes(route.run(BASE, (1, "b"), drift={"columns": "abort"})) == []
        current = next(r for r in route.rows() if r["_is_current"])
        assert current["sk"] and current["names"] and current["loaded_by"] == "weevr"


class TestMissingTable:
    """``drift.tables`` decides whether a missing target is created."""

    def test_the_default_creates_it(self, route: Route) -> None:
        assert codes(route.run(BASE, (1, "a"))) == []
        assert len(route.rows()) == 1

    def test_abort_creates_nothing(self, route: Route) -> None:
        route.warp = [{"name": "id", "type": "bigint"}, {"name": "name", "type": "string"}]
        route.target = {"warp_init": True, "seed": {"rows": [{"id": -1, "name": "seed"}]}}
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(BASE, (1, "a"), drift={"tables": "abort"})
        assert [d.code for d in exc_info.value.diagnostics] == ["E127"]
        assert exc_info.value.thread_name == "t"
        assert not delta_table_exists(route.spark, route.path)

    def test_abort_loads_a_table_that_exists(self, route: Route) -> None:
        route.run(BASE, (1, "a"))
        assert codes(route.run(BASE, (2, "b"), drift={"tables": "abort"})) == []


class TestShaping:
    """Cases that don't depend on the write path."""

    def test_columns_follow_the_tables_order(self, spark: SparkSession, tmp_path: Path) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(BASE, (1, "a"))
        route.run("name string, email string, id long", ("b", "x", 2))
        assert sorted(tuple(row) for row in route.rows()) == [(1, "a"), (2, "b")]

    def test_explicit_mapping_adds_a_declared_column(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(BASE, (1, "a"))
        columns = {"id": {}, "name": {}, "email": {}}
        route.target = {"mapping_mode": "explicit", "columns": columns}
        route.run(WIDE, (2, "b", "x"), drift={"columns": "add"})
        assert route.columns() == {"id", "name", "email"}

    def test_the_soft_delete_column_is_not_missing(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        write = {**MERGE, "on_no_match_source": "soft_delete", "soft_delete_column": "gone"}
        monkeypatch.setitem(ROUTES, "merge", {"write": write})
        route = Route(spark, tmp_path, "merge")
        route.run(BASE, (1, "a"))
        assert codes(route.run(BASE, (1, "a2"), drift={"columns": "abort"})) == []

    def test_an_alias_target_is_compared_too(
        self, spark: SparkSession, tmp_path: Path, request: pytest.FixtureRequest
    ) -> None:
        spark.sql(f"CREATE DATABASE drift_alias LOCATION '{tmp_path / 'drift_alias.db'}'")
        request.addfinalizer(lambda: spark.sql("DROP DATABASE IF EXISTS drift_alias CASCADE"))
        spark.sql("CREATE TABLE drift_alias.t (id BIGINT, name STRING) USING delta")
        route = Route(spark, tmp_path, "append")
        route.target = {"path": None, "alias": "drift_alias.t"}
        with pytest.raises(SchemaDriftError):
            route.run(WIDE, (2, "b", "x"), drift={"columns": "abort"})
        assert spark.table("drift_alias.t").count() == 0
