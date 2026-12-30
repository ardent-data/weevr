"""Schema drift on existing targets, end to end through ``execute_thread``.

Every outcome is checked in all six write paths: the same drift must have the same result
whichever way a thread writes.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import Row, SparkSession

from quarantine_store import local_store, quarantine_lines, quarantined
from weevr.delta import delta_table_exists
from weevr.engine.executor import execute_thread
from weevr.engine.result import ThreadResult
from weevr.engine.runner import failed_thread_node
from weevr.errors import ExecutionError, SchemaDriftError, WeevError
from weevr.model.pipeline import CastParams, CastStep
from weevr.model.thread import Thread
from weevr.model.warp import WarpBinding, WarpConfig
from weevr.operations.quarantine import QuarantineStore
from weevr.operations.writers import write_target
from weevr.telemetry.collector import SpanCollector
from weevr.telemetry.span import generate_trace_id
from weevr.telemetry.tree import ThreadNode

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

    @property
    def store(self) -> QuarantineStore:
        return local_store(self.root)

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
        return execute_thread(self.spark, self.thread(drift), quarantine_store=self.store)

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


ADD = {"columns": "add"}


class TestAddedColumnsAreReportedOnceWritten:
    """``E133`` says that a column was added, so a thread that wrote nothing doesn't say it."""

    @staticmethod
    def _fails(route: Route, columns: str, row: tuple, thread: Thread) -> ThreadNode:
        """The node of a thread over ``row`` that fails."""
        frame = route.spark.createDataFrame([row], columns)
        writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        writer.save(str(route.root / "source"))
        collector = SpanCollector(generate_trace_id())
        with pytest.raises(WeevError) as caught:
            execute_thread(route.spark, thread, collector=collector, quarantine_store=route.store)
        report = getattr(caught.value, "drift_report", None)
        assert "E133" not in [d.code for d in (report.diagnostics if report else ())]
        node = failed_thread_node(collector, None, list(caught.value.diagnostics))
        assert node is not None
        return node

    @pytest.mark.parametrize("name", list(ROUTES))
    def test_a_write_that_fails(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
    ) -> None:
        route = Route(spark, tmp_path, name)
        route.run(BASE, (1, "a"))

        def fail(*args: Any, **kwargs: Any) -> int:
            raise RuntimeError("disk full")

        for writer in ("write_target", "execute_cdc_merge", "execute_dimension_merge"):
            monkeypatch.setattr(f"weevr.engine.executor.{writer}", fail)
        columns, row = WIDE, (2, "b", "x")
        if name == "cdc":
            columns, row = f"{WIDE}, op string, seq long", (2, "b", "x", "U", 5)
        node = self._fails(route, columns, row, route.thread(ADD))
        assert "E133" not in [d.code for d in node.diagnostics]
        assert "email" not in route.columns()

    def test_a_cast_that_fails(self, spark: SparkSession, tmp_path: Path) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(BASE, (1, "a"))
        cast = CastStep(cast=CastParams(columns={"email": "int"}))
        thread = route.thread(ADD).model_copy(update={"steps": [cast]})
        node = self._fails(route, "id long, email string", (2, "x"), thread)
        assert [d.code for d in node.diagnostics] == ["E137", "E129"]

    @pytest.mark.parametrize("option", ["abort", "widen"])
    def test_a_type_that_stops_the_thread(
        self, spark: SparkSession, tmp_path: Path, option: str
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(BASE, (1, "a"))
        thread = route.thread({**ADD, "data_type": option})
        node = self._fails(route, "id string, email string", ("x", "y"), thread)
        found = {d.code for d in node.diagnostics}
        assert {"E127", "E129"} <= found
        assert "E133" not in found

    def test_a_failure_after_the_write_does_say_it(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(BASE, (1, "a"))

        def fail(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("no more")

        monkeypatch.setattr("weevr.engine.executor._run_post_write_checks", fail)
        node = self._fails(route, WIDE, (2, "b", "x"), route.thread(ADD))
        assert [d.code for d in node.diagnostics if d.code == "E133"] == ["E133"]
        assert "email" in route.columns()

    def test_it_is_logged_after_the_write(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: Any
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(BASE, (1, "a"))
        logged: list[bool] = []

        def write(*args: Any, **kwargs: Any) -> int | None:
            logged.append("added column" in caplog.text)
            return write_target(*args, **kwargs)

        monkeypatch.setattr("weevr.engine.executor.write_target", write)
        with caplog.at_level(logging.INFO, logger="weevr"):
            route.run(WIDE, (2, "b", "x"), drift=ADD)
        assert logged == [False]
        assert caplog.text.count("added column") == 1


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
        "drift.add-columns-keeps-rows",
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

    def test_the_version_a_run_closes_keeps_its_value(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "scd2")
        route.run(WIDE, (1, "a", "e1"))
        route.run(BASE, (1, "b"))
        versions = {(r["name"], r["_is_current"]): r["email"] for r in route.rows()}
        assert versions == {("a", False): "e1", ("b", True): None}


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


TIMED = "id long, name string, v timestamp"
DATED = "id long, name string, v date"
DAY = dt.date(2026, 1, 2)
MIDNIGHT = dt.datetime(2026, 1, 2)
MORNING = dt.datetime(2026, 1, 2, 10, 30)


class TestValuesThatDoNotFit:
    """``set_null``, ``quarantine`` and ``discard_row`` keep what fits."""

    def _run(self, route: Route, option: str) -> ThreadResult:
        """A date column gets timestamps: one with a time of day, a midnight, and a null."""
        route.run(DATED, (1, "a", DAY))
        rows = ((1, "timed", MORNING), (2, "midnight", MIDNIGHT), (3, "none", None))
        return route.run(TIMED, *rows, drift={"data_type": option})

    @staticmethod
    def _values(route: Route) -> dict[str, Any]:
        return {row["name"]: row["v"] for row in route.rows()}

    def test_set_null_loads_every_row(self, route: Route) -> None:
        result = self._run(route, "set_null")
        assert codes(result) == ["E130"]
        values = self._values(route)
        assert (values["timed"], values["midnight"], values["none"]) == (None, DAY, None)
        found = next(d for d in result.telemetry.diagnostics if d.code == "E130")  # type: ignore[union-attr]
        assert "v (1 value)" in found.message

    def test_discard_row_leaves_the_row_out(self, route: Route) -> None:
        result = self._run(route, "discard_row")
        assert codes(result) == ["E132"]
        values = self._values(route)
        assert "timed" not in values
        assert (values["midnight"], values["none"]) == (DAY, None)
        assert quarantine_lines(route.spark, route.store) == []
        assert result.telemetry is not None and result.telemetry.rows_quarantined == 0
        assert result.rows_written == 2

    def test_quarantine_saves_the_row_with_its_value(self, route: Route) -> None:
        result = self._run(route, "quarantine")
        assert codes(result) == ["E131"]
        assert "timed" not in self._values(route)
        (saved,) = quarantined(route.spark, route.store).collect()
        assert (saved["id"], saved["name"], saved["v"]) == (1, "timed", MORNING)
        assert saved["__reasons"] == [("v", "timestamp doesn't fit date")]
        (line,) = quarantine_lines(route.spark, route.store)
        assert (line["kind"], line["rows"], line["target"]) == ("type", 1, route.path)
        assert json.loads(line["reasons"]) == [{"name": "v", "rows": 1}]
        assert not any(
            column.startswith("__") for column in saved.asDict() if column != "__reasons"
        )
        found = next(d for d in result.telemetry.diagnostics if d.code == "E131")  # type: ignore[union-attr]
        assert line["path"] in found.message and "v (1 value)" in found.message
        assert result.telemetry is not None and result.telemetry.rows_quarantined == 1
        assert result.rows_written == 2

    @pytest.mark.parametrize("option", ["set_null", "quarantine", "discard_row"])
    def test_values_that_all_fit_report_nothing(self, route: Route, option: str) -> None:
        route.run(DATED, (1, "a", DAY))
        result = route.run(TIMED, (2, "b", MIDNIGHT), drift={"data_type": option})
        assert codes(result) == []
        assert self._values(route)["b"] == DAY

    @pytest.mark.parametrize("option", ["set_null", "quarantine", "discard_row"])
    def test_a_nested_column_still_stops_the_thread(self, route: Route, option: str) -> None:
        route.run("id long, name string, v struct<a: int>", (1, "a", (1,)))
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(
                "id long, name string, v struct<a: long>",
                (1, "a2", (1,)),
                drift={"data_type": option},
            )
        (found,) = exc_info.value.diagnostics
        assert (found.code, found.expected) == ("E127", ("v.a",))


class TestRowsThatDoNotFit:
    """What rejecting rows means beyond one column and one write path."""

    def test_a_row_with_two_bad_values_is_kept_once_with_both_reasons(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run("id long, a int, b int", (1, 1, 1))
        big = 5_000_000_000
        result = route.run(
            "id long, a long, b long", (2, big, big), (3, 3, 3), drift={"data_type": "quarantine"}
        )
        assert result.telemetry is not None and result.telemetry.rows_quarantined == 1
        (saved,) = quarantined(spark, route.store).collect()
        assert (saved["id"], saved["a"], saved["b"]) == (2, big, big)
        detail = "bigint doesn't fit int"
        assert saved["__reasons"] == [("a", detail), ("b", detail)]

    def test_a_column_named_like_the_reasons_is_refused(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run("id long, v int, __reasons string", (1, 1, "mine"))
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(
                "id long, v long, __reasons string",
                (2, 5_000_000_000, "mine"),
                drift={"data_type": "quarantine"},
            )
        assert exc_info.value.diagnostics[0].expected == ("__reasons",)

    def test_a_key_that_becomes_null_fails_the_merge(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "merge")
        route.run("id int, name string", (1, "a"))
        version = route.version()
        with pytest.raises(ExecutionError) as exc_info:
            route.run(BASE, (5_000_000_000, "b"), drift={"data_type": "set_null"})
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
        assert route.version() == version

    def test_the_result_is_the_same_with_ansi_on(self, spark: SparkSession, tmp_path: Path) -> None:
        before = spark.conf.get("spark.sql.ansi.enabled")
        try:
            for ansi in ("true", "false"):
                spark.conf.set("spark.sql.ansi.enabled", ansi)
                route = Route(spark, tmp_path / ansi, "append")
                route.run("id long, v int", (1, 1))
                route.run("id long, v string", (2, "x"), (3, "3"), drift={"data_type": "set_null"})
                found = {row["id"]: row["v"] for row in route.rows()}
                assert found == {1: 1, 2: None, 3: 3}
        finally:
            spark.conf.set("spark.sql.ansi.enabled", before or "true")

    @pytest.mark.guarantee(
        "validation.error-rows-quarantined",
        control="a run's type rejects replace its rule rejects",
    )
    def test_a_run_that_rejects_rows_both_ways_keeps_both(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rule = {"name": "positive", "expr": "id > 0", "on_failure": "quarantine"}
        monkeypatch.setitem(ROUTES, "append", {"write": {"mode": "append"}, "validations": [rule]})
        route = Route(spark, tmp_path, "append")
        route.run(DATED, (1, "a", DAY))
        rows = ((-1, "bad", MIDNIGHT), (3, "timed", MORNING))
        result = route.run(TIMED, *rows, drift={"data_type": "quarantine"})
        assert result.telemetry is not None and result.telemetry.rows_quarantined == 2
        assert [row["name"] for row in quarantined(spark, route.store, "rule").collect()] == ["bad"]
        (kept,) = quarantined(spark, route.store, "type").collect()
        assert (kept["name"], kept["v"]) == ("timed", MORNING)
        assert sum(line["rows"] for line in quarantine_lines(spark, route.store)) == 2

    def test_a_failed_quarantine_write_leaves_the_target_alone(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(DATED, (1, "a", DAY))
        version = route.version()

        def fail(*args: Any) -> None:
            raise OSError("storage is full")

        monkeypatch.setattr("weevr.operations.quarantine.append_rows", fail)
        with pytest.raises(ExecutionError) as exc_info:
            route.run(
                TIMED, (2, "b", MIDNIGHT), (3, "c", MORNING), drift={"data_type": "quarantine"}
            )
        assert [d.code for d in exc_info.value.diagnostics] == ["E135"]
        assert route.version() == version

    def test_rows_not_saved_are_not_reported_as_quarantined(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(DATED, (1, "a", DAY))
        collector = SpanCollector(generate_trace_id())
        spark.createDataFrame([(3, "c", MORNING)], TIMED).write.format("delta").mode(
            "overwrite"
        ).option("overwriteSchema", "true").save(str(tmp_path / "source"))
        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, route.thread({"data_type": "quarantine"}), collector=collector)
        assert [d.code for d in exc_info.value.diagnostics] == ["E134"]
        node = failed_thread_node(collector, None, exc_info.value.diagnostics, error="x")
        assert node is not None
        assert [d.code for d in node.diagnostics] == ["E134"]


class TestChangeWindowsThatDoNotFit:
    """A CDC window is judged by each key's latest change."""

    COLUMNS = "id long, name string, v {}, op string, seq long"

    def _run(self, spark: SparkSession, root: Path, option: str, *changes: tuple) -> list[Row]:
        source, target = str(root / "source"), str(root / "target")
        cdc = {**CDC["cdc"], "delete_value": "D"}
        body = {
            "name": "t",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": source}},
            "target": {"path": target, "drift": {"data_type": option}},
            "write": MERGE,
            "load": {**CDC, "cdc": cdc},
        }
        first = [(1, "a", DAY, "I", 1), (2, "b", DAY, "I", 1)]
        for rows, kind in ((first, "date"), (changes, "timestamp")):
            frame = spark.createDataFrame(list(rows), self.COLUMNS.format(kind))
            frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
                source
            )
            thread = Thread.model_validate(body)
            result = execute_thread(spark, thread, quarantine_store=local_store(root))
            assert result.status == "success"
        return sorted(spark.read.format("delta").load(target).collect())

    @pytest.mark.parametrize("option", ["quarantine", "discard_row"])
    def test_a_rejected_latest_change_leaves_the_key_as_it_was(
        self, spark: SparkSession, tmp_path: Path, option: str
    ) -> None:
        rows = self._run(
            spark,
            tmp_path,
            option,
            (1, "older", MIDNIGHT, "U", 2),
            (1, "latest", MORNING, "U", 3),
            (2, "b2", MIDNIGHT, "U", 2),
        )
        assert [(r["id"], r["name"]) for r in rows] == [(1, "a"), (2, "b2")]
        if option == "quarantine":
            saved = quarantined(spark, local_store(tmp_path))
            assert [r["name"] for r in saved.collect()] == ["latest"]
            assert [c for c in saved.columns if c.startswith("__")] == ["__reasons"]

    @pytest.mark.parametrize(("option", "code"), [("quarantine", "E131"), ("discard_row", "E132")])
    def test_a_delete_whose_key_does_not_fit_is_reported(
        self, spark: SparkSession, tmp_path: Path, option: str, code: str
    ) -> None:
        source, target = str(tmp_path / "source"), str(tmp_path / "target")
        spark.sql("SELECT 7L id, 'a' name, 1L seq").write.format("delta").save(target)
        spark.sql("SELECT '007' id, 'a' name, 'D' op, 2L seq").write.format("delta").save(source)
        body = {
            "name": "t",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": source}},
            "target": {"path": target, "drift": {"data_type": option}},
            "write": MERGE,
            "load": {**CDC, "cdc": {**CDC["cdc"], "delete_value": "D"}},
        }
        thread = Thread.model_validate(body)
        result = execute_thread(spark, thread, quarantine_store=local_store(tmp_path))
        assert codes(result) == [code]
        assert spark.read.format("delta").load(target).count() == 1

    def test_exports_hold_the_rows_that_load(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        out = str(tmp_path / "copy")
        exports = [{"name": "copy", "type": "parquet", "path": out}]
        monkeypatch.setitem(ROUTES, "cdc", {**ROUTES["cdc"], "exports": exports})
        route = Route(spark, tmp_path, "cdc")
        route.run(DATED, (1, "a", DAY))
        rows = ((2, "timed", MORNING), (3, "midnight", MIDNIGHT))
        result = route.run(TIMED, *rows, drift={"data_type": "quarantine"})
        copied = spark.read.parquet(out)
        assert [(r["name"], r["v"]) for r in copied.collect()] == [("midnight", DAY)]
        assert dict(result.output_schema or [])["v"] == "date"

    @pytest.mark.parametrize("option", ["set_null", "quarantine", "discard_row"])
    def test_a_delete_applies_whatever_its_values(
        self, spark: SparkSession, tmp_path: Path, option: str
    ) -> None:
        rows = self._run(spark, tmp_path, option, (1, "gone", MORNING, "D", 2))
        assert [r["id"] for r in rows] == [2]


def test_rejected_rows_load_again_after_the_watermark_is_reset(
    spark: SparkSession, tmp_path: Path
) -> None:
    source, target = str(tmp_path / "source"), str(tmp_path / "target")
    store = str(tmp_path / "state")
    body = {
        "name": "t",
        "config_version": "2.0",
        "sources": {"main": {"type": "delta", "alias": source}},
        "target": {"path": target, "drift": {"data_type": "discard_row"}},
        "write": MERGE,
        "load": {
            "mode": "incremental_watermark",
            "watermark_column": "seq",
            "watermark_type": "long",
            "watermark_store": {"type": "metadata_table", "table_path": store},
        },
    }
    thread = Thread.model_validate(body)

    def load(kind: str, *rows: tuple) -> None:
        frame = spark.createDataFrame(list(rows), f"id long, v {kind}, seq long")
        frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(source)

    def ids() -> set[int]:
        return {row["id"] for row in spark.read.format("delta").load(target).collect()}

    load("date", (1, DAY, 1))
    execute_thread(spark, thread)
    load("timestamp", (2, MORNING, 2), (3, MIDNIGHT, 3))
    execute_thread(spark, thread)
    assert ids() == {1, 3}
    # The watermark passed the rejected row: another run doesn't see it.
    execute_thread(spark, thread)
    assert ids() == {1, 3}

    spark.sql(f"DELETE FROM delta.`{store}`")
    fixed = {**body["target"], "columns": {"v": {"type": "date"}}}
    execute_thread(spark, Thread.model_validate({**body, "target": fixed}))
    assert ids() == {1, 2, 3}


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

    @pytest.mark.parametrize(("option", "code"), [("discard", "E128"), ("add", "E133")])
    @pytest.mark.parametrize("sent", [True, False], ids=["sent", "not-sent"])
    def test_a_listed_column_the_table_lacks_is_new(
        self, route: Route, option: str, code: str, sent: bool
    ) -> None:
        route.run(BASE, (1, "a"))
        route.warp = [
            {"name": "id", "type": "bigint"},
            {"name": "name", "type": "string"},
            {"name": "email", "type": "string", "default": "none"},
        ]
        columns, row = (WIDE, (1, "b", "x")) if sent else (BASE, (1, "b"))
        result = route.run(columns, row, drift={"columns": option})
        assert codes(result) == [code]
        assert ("email" in route.columns()) == (option == "add")
        if option == "add":
            loaded = {r["name"]: r["email"] for r in route.rows()}
            assert loaded["b"] == ("x" if sent else "none")

    def test_a_warp_default_the_column_cannot_hold_stops_the_thread(self, route: Route) -> None:
        route.run("id long, name string, v int", (1, "a", 1))
        route.warp = [
            {"name": "id", "type": "bigint"},
            {"name": "name", "type": "string"},
            {"name": "v", "type": "decimal(10,2)", "default": "1.75"},
        ]
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(BASE, (2, "b"))
        assert exc_info.value.diagnostics[0].expected == ("v",)

    def test_a_null_warp_default_fits_any_column(self, route: Route) -> None:
        route.run("id long, name string, v int", (1, "a", 1))
        route.warp = [
            {"name": "id", "type": "bigint"},
            {"name": "name", "type": "string"},
            {"name": "v", "type": "decimal(10,2)"},
        ]
        assert codes(route.run(BASE, (2, "b"))) == []
        assert {r["name"]: r["v"] for r in route.rows()}["b"] is None

    def test_a_static_group_named_like_a_column_generates_nothing(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "type-1")
        groups = {
            "names": {"columns": ["name"], "on_change": "overwrite"},
            "email": {"columns": ["id"], "on_change": "static"},
        }
        route.target = {"dimension": {**DIMENSION, "change_detection": groups}}
        route.run(BASE, (1, "a"))
        assert codes(route.run(WIDE, (1, "b", "x"))) == ["E128"]

    def test_generated_columns_the_warp_omits_are_written(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "scd2")
        route.warp = [{"name": "id", "type": "bigint"}, {"name": "name", "type": "string"}]
        dimension = {**SCD2, "previous_columns": {"old_name": "name"}}
        route.target = {"dimension": dimension, "audit_columns": {"loaded_by": "'weevr'"}}
        assert codes(route.run(BASE, (1, "a"), drift={"columns": "abort"})) == []
        assert codes(route.run(BASE, (1, "b"), drift={"columns": "abort"})) == []
        current = next(r for r in route.rows() if r["_is_current"])
        assert current["sk"] and current["names"] and current["loaded_by"] == "weevr"

    @pytest.mark.parametrize("default", [None, "n/a"])
    def test_a_listed_column_that_stops_arriving_keeps_history(
        self, spark: SparkSession, tmp_path: Path, default: str | None
    ) -> None:
        route = Route(spark, tmp_path, "scd2")
        route.warp = [
            {"name": "id", "type": "bigint"},
            {"name": "name", "type": "string"},
            {"name": "email", "type": "string", "default": default},
        ]
        route.run(WIDE, (1, "a", "e1"))
        route.run(WIDE, (1, "b", "e1"))

        # This run closes a version; the next one only updates the current row in place.
        assert codes(route.run(BASE, (1, "c"))) == []
        emails = {row["name"]: row["email"] for row in route.rows()}
        assert emails == {"a": "e1", "b": "e1", "c": default}
        route.run(WIDE, (1, "c", "e1"))
        route.run(BASE, (1, "c"))
        emails = {row["name"]: row["email"] for row in route.rows()}
        assert emails == {"a": "e1", "b": "e1", "c": default}

    def test_a_listed_column_the_run_adds_leaves_history_null(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "scd2")
        route.run(BASE, (1, "a"))
        route.run(BASE, (1, "b"))
        route.warp = [
            {"name": "id", "type": "bigint"},
            {"name": "name", "type": "string"},
            {"name": "email", "type": "string", "default": "n/a"},
        ]
        assert codes(route.run(BASE, (1, "c"), drift={"columns": "add"})) == ["E133"]
        emails = {row["name"]: row["email"] for row in route.rows()}
        assert emails == {"a": None, "b": None, "c": "n/a"}


class TestPreviousColumns:
    """weevr creates and fills the ``previous_columns`` outputs itself."""

    @pytest.fixture(params=["type-1", "scd2"])
    def dimension(
        self, request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path
    ) -> Route:
        route = Route(spark, tmp_path, request.param)
        self._track(route)
        return route

    @staticmethod
    def _track(route: Route, **settings: Any) -> None:
        block = ROUTES[route.name]["target"]["dimension"]
        tracked = {"previous_columns": {"old_name": "name"}, **settings}
        route.target = {"dimension": {**block, **tracked}}

    @staticmethod
    def _previous(route: Route) -> dict[str, str | None]:
        return {row["name"]: row["old_name"] for row in route.rows()}

    @staticmethod
    def _expected(route: Route) -> dict[str, str | None]:
        """After ``a`` became ``b``: history keeps the value on the version that was closed."""
        return {"a": "a", "b": None} if route.name == "scd2" else {"b": "a"}

    @pytest.mark.parametrize("listed", [None, "old_name", "OLD_NAME"])
    @pytest.mark.parametrize("option", ["discard", "abort"])
    def test_a_change_keeps_the_previous_value(
        self, dimension: Route, listed: str | None, option: str
    ) -> None:
        if listed is not None:
            dimension.warp = [
                {"name": "id", "type": "bigint"},
                {"name": "name", "type": "string"},
                {"name": listed, "type": "string"},
            ]
        drift = {"columns": option}
        assert codes(dimension.run(BASE, (1, "a"), drift=drift)) == []
        assert self._previous(dimension) == {"a": None}
        assert codes(dimension.run(BASE, (1, "b"), drift=drift)) == []
        assert self._previous(dimension) == self._expected(dimension)
        version = {tuple(row) for row in dimension.rows()}
        assert codes(dimension.run(BASE, (1, "b"), drift=drift)) == []
        assert {tuple(row) for row in dimension.rows()} == version

    def test_it_changes_only_with_its_column(self, spark: SparkSession, tmp_path: Path) -> None:
        dimension = Route(spark, tmp_path, "type-1")
        groups = {"all": {"columns": ["name", "email"], "on_change": "overwrite"}}
        self._track(dimension, change_detection=groups)
        dimension.run(WIDE, (1, "silver", "x"))
        dimension.run(WIDE, (1, "gold", "x"))
        assert self._previous(dimension) == {"gold": "silver"}
        dimension.run(WIDE, (1, "gold", "y"))
        assert self._previous(dimension) == {"gold": "silver"}
        dimension.run(WIDE, (1, None, "y"))
        assert self._previous(dimension) == {None: "gold"}
        dimension.run(WIDE, (1, None, "z"))
        assert self._previous(dimension) == {None: "gold"}

    def test_a_static_column_has_no_previous_value(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        dimension = Route(spark, tmp_path, "type-1")
        groups = {
            "all": {"columns": ["email"], "on_change": "overwrite"},
            "fixed": {"columns": ["name"], "on_change": "static"},
        }
        self._track(dimension, change_detection=groups)
        dimension.run(WIDE, (1, "a", "x"))
        dimension.run(WIDE, (1, "b", "y"))
        assert self._previous(dimension) == {"a": None}

    def test_a_column_made_static_keeps_its_previous_value(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        dimension = Route(spark, tmp_path, "type-1")
        both = {"all": {"columns": ["name", "email"], "on_change": "overwrite"}}
        self._track(dimension, change_detection=both)
        dimension.run(WIDE, (1, "a", "x"))
        dimension.run(WIDE, (1, "b", "x"))
        fixed = {"columns": ["name"], "on_change": "static"}
        groups = {"all": {"columns": ["email"], "on_change": "overwrite"}, "fixed": fixed}
        self._track(dimension, change_detection=groups)
        dimension.run(WIDE, (1, "c", "y"))
        assert self._previous(dimension) == {"b": "a"}

    def test_a_column_that_is_updated_has_a_previous_value_whatever_groups_say(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        # The static group's ``Name`` doesn't match ``name``, which is updated.
        dimension = Route(spark, tmp_path, "type-1")
        groups = {
            "all": {"columns": ["email"], "on_change": "overwrite"},
            "fixed": {"columns": ["Name"], "on_change": "static"},
        }
        self._track(dimension, change_detection=groups)
        dimension.run(WIDE, (1, "a", "x"))
        dimension.run(WIDE, (1, "b", "y"))
        assert self._previous(dimension) == {"b": "a"}

    @pytest.mark.parametrize(
        ("old", "new", "first", "second"),
        [
            ("struct<a: int>", "struct<b: int, a: int>", (1,), (2, 1)),
            (
                "map<string, struct<a: int>>",
                "map<string, struct<a: int, b: int>>",
                {"k": (1,)},
                {"k": (1, 2)},
            ),
        ],
        ids=["struct", "struct-in-map"],
    )
    def test_a_tracked_struct_can_gain_a_field(
        self, spark: SparkSession, tmp_path: Path, old: str, new: str, first: Any, second: Any
    ) -> None:
        dimension = Route(spark, tmp_path, "type-1")
        self._track(dimension, previous_columns={"old_s": "s"})
        add = {"columns": "add"}
        dimension.run(f"id long, name string, s {old}", (1, "a", first), drift=add)
        dimension.run(f"id long, name string, s {new}", (1, "b", second), drift=add)
        [row] = dimension.rows()
        stored, previous = row["s"], row["old_s"]
        if isinstance(stored, dict):
            stored, previous = stored["k"], previous["k"]
        assert (stored["a"], stored["b"], previous["a"]) == (1, 2, 1)

    def test_a_tracked_map_changes_only_with_its_entries(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        dimension = Route(spark, tmp_path, "type-1")
        self._track(dimension, previous_columns={"old_m": "m"})
        columns = "id long, name string, m map<string, int>"
        dimension.run(columns, (1, "a", {"k": 1, "l": 2}))
        dimension.run(columns, (1, "b", {"l": 2, "k": 1}))
        assert [row["old_m"] for row in dimension.rows()] == [None]
        dimension.run(columns, (1, "c", {"k": 3}))
        assert [row["old_m"] for row in dimension.rows()] == [{"k": 1, "l": 2}]

    @pytest.mark.parametrize("listed", [False, True])
    def test_a_table_without_the_column_gets_it(self, dimension: Route, listed: bool) -> None:
        dimension.target = {}
        dimension.run(BASE, (1, "a"))
        assert "old_name" not in dimension.columns()
        self._track(dimension)
        if listed:
            dimension.warp = [
                {"name": "id", "type": "bigint"},
                {"name": "name", "type": "string"},
                {"name": "old_name", "type": "string"},
            ]
        assert codes(dimension.run(BASE, (1, "b"))) == []
        assert self._previous(dimension) == self._expected(dimension)

    def test_a_nested_column_can_be_tracked(self, dimension: Route) -> None:
        columns = "id long, name string, s struct<`a-b`: array<int>, c: struct<d: int>>"
        dimension.target = {}
        dimension.run(columns, (1, "a", ([1], (1,))))
        self._track(dimension, previous_columns={"old_s": "s"})
        dimension.run(columns, (1, "b", ([2], (2,))))
        previous = [row["old_s"] for row in dimension.rows() if row["old_s"] is not None]
        assert [tuple(value) for value in previous] == [([1], (1,))]

    def test_a_tracked_column_that_is_new_to_the_table(self, dimension: Route) -> None:
        dimension.target = {}
        dimension.run(BASE, (1, "a"))
        self._track(dimension, previous_columns={"old_email": "email"})
        dimension.run(WIDE, (1, "b", "x"), drift={"columns": "add"})
        assert {row["old_email"] for row in dimension.rows()} == {None}
        dimension.run(WIDE, (1, "c", "y"), drift={"columns": "add"})
        assert "x" in {row["old_email"] for row in dimension.rows()}

    @pytest.mark.parametrize("on", ["first_write", "empty"])
    @pytest.mark.parametrize("listed", [False, True])
    def test_seeded_tables_get_it_too(self, dimension: Route, on: str, listed: bool) -> None:
        if on == "empty":
            dimension.target = {}
            dimension.run(BASE, (9, "gone"))
            dimension.spark.sql(f"DELETE FROM delta.`{dimension.path}`")
        self._track(dimension)
        seed = {"id": 1, "sk": "s", "name": "a"}
        if dimension.name == "scd2":
            seed |= {"_valid_from": "1970-01-01", "_valid_to": "9999-12-31", "_is_current": True}
        dimension.target["seed"] = {"on": on, "rows": [seed]}
        if listed:
            dimension.warp = [
                {"name": "id", "type": "bigint"},
                {"name": "name", "type": "string"},
                {"name": "old_name", "type": "string"},
            ]
        dimension.run(BASE, (2, "a2"))
        dimension.run(BASE, (2, "b2"))
        expected = {"a": None, "a2": "a2", "b2": None}
        if dimension.name == "type-1":
            expected = {"a": None, "b2": "a2"}
        assert self._previous(dimension) == expected

    def test_a_tracked_column_nobody_has_is_named(self, dimension: Route) -> None:
        self._track(dimension, previous_columns={"old_tier": "tier"})
        dimension.target["seed"] = {"on": "first_write", "rows": [{"id": 1, "name": "s"}]}
        with pytest.raises(ExecutionError, match="previous_columns") as exc_info:
            dimension.run(BASE, (1, "a"))
        (found,) = exc_info.value.diagnostics
        assert (found.code, found.expected) == ("E125", ("tier",))
        assert not delta_table_exists(dimension.spark, dimension.path)

    def test_a_tracked_column_that_is_discarded_is_explained(self, dimension: Route) -> None:
        dimension.target = {}
        dimension.run(BASE, (1, "a"))
        version = dimension.version()
        self._track(dimension, previous_columns={"old_email": "email"})
        with pytest.raises(ExecutionError, match="drift.columns: discard"):
            dimension.run(WIDE, (1, "b", "x"))
        assert dimension.version() == version

    @pytest.mark.parametrize("default", [None, "n/a"], ids=["no-warp", "warp-default"])
    def test_a_tracked_column_that_stops_arriving_is_kept_once(
        self, dimension: Route, default: str | None
    ) -> None:
        self._track(dimension, previous_columns={"old_email": "email"})
        if default is not None:
            dimension.warp = [
                {"name": "id", "type": "bigint"},
                {"name": "name", "type": "string"},
                {"name": "email", "type": "string", "default": default},
            ]
        dimension.run(WIDE, (1, "a", "e1"))
        result = dimension.run(BASE, (1, "b"))
        assert codes(result) == (["E129"] if default is None else [])
        found = {(row["name"], row["email"], row["old_email"]) for row in dimension.rows()}
        if dimension.name == "scd2":
            assert found == {("a", "e1", "e1"), ("b", default, None)}
        else:
            assert found == {("b", default, "e1")}

    def test_system_members_have_no_previous_value(self, dimension: Route) -> None:
        self._track(dimension, seed_system_members=True)
        dimension.warp = [
            {"name": "id", "type": "bigint"},
            {"name": "name", "type": "string"},
            {"name": "old_name", "type": "string"},
        ]
        dimension.run(BASE, (1, "a"))
        assert len(dimension.rows()) == 3
        assert {row["old_name"] for row in dimension.rows()} == {None}

    def test_a_group_column_that_stops_arriving_is_named(self, dimension: Route) -> None:
        dimension.run(BASE, (1, "a"))
        version = dimension.version()
        with pytest.raises(ExecutionError, match="'names'") as exc_info:
            dimension.run("id long, other string", (1, "x"))
        (found,) = exc_info.value.diagnostics
        assert (found.code, found.expected) == ("E125", ("name",))
        assert dimension.version() == version


class TestColumnNameCase:
    """Names that differ only in case are one column, as they are to Spark and Delta."""

    @pytest.mark.parametrize("option", ["discard", "add", "abort"])
    def test_the_column_loads_and_nothing_is_nulled(self, route: Route, option: str) -> None:
        # A dimension's settings name ``name``, so only the other column's case varies there.
        dimension = route.name in ("type-1", "scd2")
        stored, sent = ("name", "name") if dimension else ("Name", "NAME")
        route.run(f"id long, {stored} string, V int", (1, "a", 1))
        before = route.columns()
        result = route.run(
            f"id long, {sent} string, v int", (1, "b", 2), (2, "c", 3), drift={"columns": option}
        )
        assert codes(result) == []
        assert route.columns() == before
        found = {row[stored]: row["V"] for row in route.rows()}
        assert (found["b"], found["c"]) == (2, 3)

    def test_the_type_check_sees_the_same_column(self, route: Route) -> None:
        route.run("id long, name string, V int", (1, "a", 1))
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run("id long, name string, v long", (1, "b", 2))
        assert [d.code for d in exc_info.value.diagnostics] == ["E127"]

    def test_a_fitting_type_is_cast(self, route: Route) -> None:
        route.run("id long, name string, V long", (1, "a", 1))
        assert codes(route.run("id long, name string, v int", (2, "b", 2))) == []
        assert {row["name"]: row["V"] for row in route.rows()}["b"] == 2

    @pytest.mark.parametrize("option", ["discard", "abort"])
    def test_a_warp_that_spells_it_differently_agrees(self, route: Route, option: str) -> None:
        route.run(BASE, (1, "a"))
        route.warp = [{"name": "ID", "type": "bigint"}, {"name": "Name", "type": "string"}]
        if route.name == "cdc":
            route.warp.append({"name": "SEQ", "type": "bigint"})
        result = route.run(BASE, (1, "b"), drift={"columns": option})
        assert codes(result) == []
        assert result.warp_findings is None
        assert "b" in {row["name"] for row in route.rows()}

    def test_struct_fields_too(self, route: Route) -> None:
        route.run("id long, name string, s struct<Zip: string>", (1, "a", ("1",)))
        assert (
            codes(route.run("id long, name string, s struct<zip: string>", (2, "b", ("2",)))) == []
        )
        assert {row["name"]: row["s"][0] for row in route.rows()}["b"] == "2"

    def test_discarded_columns_are_judged_the_same_way(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        # Leaving a stored column out of the hash would hide its changes.
        route = Route(spark, tmp_path, "type-1")
        block = {k: v for k, v in DIMENSION.items() if k != "change_detection"}
        route.target = {"dimension": block}
        route.run("id long, name string, Email string", (1, "a", "x"))
        route.run("id long, name string, email string", (1, "a", "y"))
        assert [row["Email"] for row in route.rows()] == ["y"]


class TestMissingStructField:
    """A struct field the output lacks is a missing column, named by its path."""

    FULL = "id long, name string, s struct<a: string, b: string>, l array<struct<a: int, b: int>>"
    PART = "id long, name string, s struct<a: string>, l array<struct<a: int>>"

    def test_it_is_null_and_reported(self, route: Route) -> None:
        route.run(self.FULL, (1, "a", ("x", "keep"), [(1, 2)]))
        result = route.run(self.PART, (1, "a2", ("y",), [(3,)]))
        assert codes(result) == ["E129"]
        assert result.telemetry is not None
        assert result.telemetry.drift_missing_columns == ["s.b", "l[].b"]
        row = {row["name"]: row for row in route.rows()}["a2"]
        assert (row["s"].asDict(), row["l"][0].asDict()) == (
            {"a": "y", "b": None},
            {"a": 3, "b": None},
        )

    def test_abort_stops_before_the_write(self, route: Route) -> None:
        route.run(self.FULL, (1, "a", ("x", "keep"), [(1, 2)]))
        version = route.version()
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(self.PART, (1, "a2", ("y",), [(3,)]), drift={"columns": "abort"})
        (found,) = exc_info.value.diagnostics
        assert (found.code, found.expected) == ("E127", ("s.b", "l[].b"))
        assert route.version() == version

    def test_closed_versions_keep_the_whole_struct(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "scd2")
        full = "id long, name string, s struct<a: string, b: string>"
        route.run(full, (1, "a", ("x", "keep")))
        route.run(full, (1, "b", ("x", "keep")))
        route.run("id long, name string, s struct<a: string>", (1, "b", ("z",)))
        closed = next(r for r in route.rows() if not r["_is_current"])
        assert closed["s"].asDict() == {"a": "x", "b": "keep"}


class TestMapColumns:
    """Spark can't compare maps, so a versioned merge compares their entries."""

    @pytest.mark.parametrize(
        ("kind", "wrap"),
        [
            ("map<string, int>", lambda m: m),
            ("map<string, map<string, int>>", lambda m: {"outer": m}),
            ("struct<`a-b`: map<string, int>, c: int>", lambda m: (m, 1)),
            ("array<struct<m: map<string, int>>>", lambda m: [(m,)]),
        ],
        ids=["map", "map-in-map", "map-in-struct", "map-in-array"],
    )
    def test_a_change_updates_every_version(
        self, spark: SparkSession, tmp_path: Path, kind: str, wrap: Any
    ) -> None:
        route = Route(spark, tmp_path, "scd2")
        columns = f"id long, name string, m {kind}"

        def stored() -> list[Any]:
            return spark.read.format("delta").load(route.path).select("m").collect()

        route.run(columns, (1, "a", wrap({"k": 1, "l": 2})))
        route.run(columns, (1, "b", wrap({"k": 1, "l": 2})))
        before = stored()
        assert len(before) == 2
        # The same entries in another order are the same map: no row is updated.
        route.run(columns, (1, "b", wrap({"l": 2, "k": 1})))
        updated = spark.sql(f"DESCRIBE HISTORY delta.`{route.path}` LIMIT 1").collect()[0]
        assert updated["operationMetrics"].get("numTargetRowsUpdated", "0") == "0"
        for entries in ({"k": 1, "l": 3}, {"k": None}, None, {}):
            route.run(columns, (1, "b", wrap(entries)))
            expected = spark.createDataFrame([(wrap(entries),)], f"m {kind}").collect()
            assert stored() == expected * 2


class TestNewNestedFieldOnVersions:
    """``columns: add`` adds a field to a struct that is updated in place on every version."""

    OLD = "id long, name string, s {}"
    ADD = {"columns": "add"}

    @pytest.mark.parametrize(
        ("old", "new", "wrap"),
        [
            ("struct<a: int>", "struct<a: int, b: int>", lambda s: s),
            ("array<struct<a: int>>", "array<struct<a: int, b: int>>", lambda s: [s]),
            (
                "struct<m: map<string, struct<a: int>>>",
                "struct<m: map<string, struct<a: int, b: int>>>",
                lambda s: ({"k": s},),
            ),
            ("struct<a: int>", "struct<a: int, b: map<string, array<int>>>", lambda s: s),
        ],
        ids=["struct", "in-array", "in-map", "new-map"],
    )
    def test_every_version_gets_the_field(
        self, spark: SparkSession, tmp_path: Path, old: str, new: str, wrap: Any
    ) -> None:
        route = Route(spark, tmp_path, "scd2")
        before, after = self.OLD.format(old), self.OLD.format(new)
        route.run(before, (1, "a", wrap((1,))), drift=self.ADD)
        route.run(before, (1, "b", wrap((1,))), drift=self.ADD)
        value = {"k": [2]} if "array<int>" in new else 2
        # A field that is null everywhere is no change; one with a value is.
        route.run(after, (1, "b", wrap((1, None))), drift=self.ADD)
        route.run(after, (1, "b", wrap((1, value))), drift=self.ADD)
        expected = spark.createDataFrame([(wrap((1, value)),)], f"s {new}").collect()
        found = [row["s"] for row in route.rows()]
        assert found == [expected[0]["s"]] * 2

    def test_one_field_can_go_while_another_arrives(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "scd2")
        before = self.OLD.format("struct<a: int, b: int>")
        route.run(before, (1, "a", (1, 1)), drift=self.ADD)
        route.run(before, (1, "b", (1, 1)), drift=self.ADD)
        route.run(self.OLD.format("struct<a: int, c: int>"), (1, "b", (1, 3)), drift=self.ADD)
        found = {row["name"]: row["s"].asDict() for row in route.rows()}
        # The struct is only partly known, so the closed version keeps its own.
        assert found == {"a": {"a": 1, "b": 1, "c": None}, "b": {"a": 1, "b": None, "c": 3}}


class TestReporting:
    """The thread's node says what was found and done for each kind of drift."""

    def test_each_kind_has_its_own_outcome(self, route: Route) -> None:
        route.run("id long, name string, v date, w string", (1, "a", DAY, "w"))
        result = route.run(
            "id long, name string, v timestamp, x string",
            (1, "timed", MORNING, "x"),
            (2, "b", MIDNIGHT, "y"),
            drift={"data_type": "discard_row"},
        )
        assert result.telemetry is not None and result.drift_report is not None
        found = [(o.kind, o.action, o.columns, o.rows) for o in result.telemetry.drift]
        assert found == [
            ("columns", "discard", ["x"], None),
            ("columns", "set_null", ["w"], None),
            ("data_type", "discard_row", ["v"], 1),
        ]
        assert [o["kind"] for o in result.drift_report["outcomes"]] == [o[0] for o in found]
        assert result.telemetry.drift_columns == ["x"]
        assert result.telemetry.drift_missing_columns == ["w"]

    def test_an_abort_reports_the_drift_found_before_it(self, route: Route) -> None:
        route.run("id long, name string, v int", (1, "a", 1))
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run("id long, name string, v long, x string", (1, "b", 2, "x"))
        assert [d.code for d in exc_info.value.diagnostics] == ["E127", "E128"]

    def test_a_warp_abort_keeps_the_drift_found_before_it(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        from weevr.engine.runner import failed_thread_node
        from weevr.errors import WarpEnforcementError
        from weevr.telemetry.collector import SpanCollector

        route = Route(spark, tmp_path, "append")
        route.run("id long, name string, v long, w string", (1, "a", 1, "w"))
        route.warp = [{"name": "id", "type": "bigint"}, {"name": "v", "type": "string"}]
        route.target = {"on_warp_violation": "abort"}
        frame = spark.createDataFrame([(2, "b", 2)], "id long, name string, v long")
        frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            str(tmp_path / "source")
        )
        collector = SpanCollector("0" * 32)
        with pytest.raises(WarpEnforcementError):
            execute_thread(spark, route.thread(None), collector=collector)
        node = failed_thread_node(collector, None, [])
        assert node is not None and [d.code for d in node.diagnostics] == ["E129"]

    def test_a_write_that_fails_later_keeps_the_drift_it_met(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from weevr.engine import executor
        from weevr.engine.runner import failed_thread_node
        from weevr.telemetry.collector import SpanCollector

        route = Route(spark, tmp_path, "append")
        route.run(DATED, (1, "a", DAY))

        def fail(*args: Any, **kwargs: Any) -> int:
            raise ExecutionError("the write failed")

        monkeypatch.setattr(executor, "write_target", fail)
        collector = SpanCollector("0" * 32)
        frame = spark.createDataFrame([(2, "b", MORNING, "x")], f"{TIMED}, email string")
        frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            str(tmp_path / "source")
        )
        with pytest.raises(ExecutionError):
            execute_thread(spark, route.thread({"data_type": "set_null"}), collector=collector)
        node = failed_thread_node(collector, None, [])
        assert node is not None
        assert [d.code for d in node.diagnostics] == ["E128", "E130"]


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
