"""``write.scope`` in whole threads: a run changes the rows it owns, and no others."""

from __future__ import annotations

import itertools
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from documents import write_project
from weevr import Context
from weevr.engine import executor
from weevr.engine.executor import execute_thread
from weevr.errors.exceptions import ExecutionError
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.write import WriteConfig
from weevr.operations.target_handle import TargetHandle
from weevr.operations.writers import MergeCounts, write_target
from weevr.result import RunResult
from weevr.telemetry.collector import SpanCollector

pytestmark = pytest.mark.spark

SHAPE = "id int, p string, v int"
BASE = [(1, "a", 1), (2, "a", 1), (3, "b", 1), (4, None, 1)]
LAYOUTS: dict[str, dict[str, Any]] = {
    "plain": {},
    "partitioned": {"partition_by": ["p"]},
    "clustered": {"storage": {"cluster_by": ["p"]}},
}
WHERE_A = {"where": "p = 'a'"}
BY_P = {"columns": ["p"]}
CHECK = "spark.databricks.delta.replaceWhere.constraintCheck.enabled"
DYNAMIC = "spark.sql.sources.partitionOverwriteMode"


class Table:
    """A target, and threads that load it; each run's rows replace its source."""

    def __init__(self, spark: SparkSession, root: Path, target: dict[str, Any]) -> None:
        self.spark, self.root = spark, root
        self.path = str(root / "target")
        self.target = {"path": self.path, **target}
        self.runs = itertools.count(1)

    def run(
        self, *rows: tuple[Any, ...], scope: Any = None, shape: str = SHAPE, **blocks: Any
    ) -> Any:
        source = str(self.root / f"source{next(self.runs)}")
        self.spark.createDataFrame(list(rows), shape).write.format("delta").save(source)
        write = {"mode": "overwrite", **blocks.pop("write", {})}
        if scope is not None:
            write["scope"] = scope
        body = {
            "name": "t",
            "config_version": "2.0",
            "sources": {"s": {"type": "delta", "alias": source}},
            "target": {**self.target, **blocks.pop("target", {})},
            "write": write,
            **blocks,
        }
        self.collector = SpanCollector("t" * 32)
        thread = Thread.model_validate(body)
        return execute_thread(self.spark, thread, collector=self.collector)

    def scope_attributes(self) -> dict[str, Any]:
        """What the last run's ``write`` span says about its scope, by short name."""
        [span] = [s for s in self.collector.get_spans() if s.name == "write"]
        prefix = "weevr.write.scope."
        return {k.removeprefix(prefix): v for k, v in span.attributes.items() if prefix in k}

    def rows(self) -> list[tuple[Any, ...]]:
        rows = self.spark.read.format("delta").load(self.path).collect()
        return sorted((tuple(row) for row in rows), key=lambda row: row[0])

    @property
    def version(self) -> int:
        return DeltaTable.forPath(self.spark, self.path).history(1).collect()[0]["version"]

    def detail(self) -> tuple[list[str], list[str]]:
        row = self.spark.sql(f"DESCRIBE DETAIL delta.`{self.path}`").collect()[0]
        return row["clusteringColumns"], row["partitionColumns"]


@pytest.fixture()
def table(spark: SparkSession, tmp_path: Path) -> Table:
    made = Table(spark, tmp_path, {})
    made.run(*BASE)
    return made


@pytest.fixture(params=list(LAYOUTS))
def any_table(request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path) -> Table:
    made = Table(spark, tmp_path, LAYOUTS[request.param])
    made.run(*BASE)
    return made


@pytest.fixture()
def setting(request: pytest.FixtureRequest, spark: SparkSession) -> Any:
    """Set a Spark setting for the test, and put its earlier value back."""

    def set_(name: str, value: str) -> None:
        before = spark.conf.get(name, None)
        undo = (lambda: spark.conf.unset(name)) if before is None else None
        request.addfinalizer(undo or (lambda: spark.conf.set(name, str(before))))
        spark.conf.set(name, value)

    return set_


def _code(caught: pytest.ExceptionInfo[ExecutionError]) -> str:
    return caught.value.diagnostics[0].code


class TestOverwrite:
    @pytest.mark.parametrize("scope", [WHERE_A, BY_P], ids=["where", "columns"])
    def test_only_the_scope_is_replaced(self, any_table: Table, scope: dict[str, Any]) -> None:
        layout = any_table.detail()
        for _ in range(2):
            result = any_table.run((9, "a", 2), scope=scope)
            assert any_table.rows() == [(3, "b", 1), (4, None, 1), (9, "a", 2)]
            assert result.rows_written == 1
        assert any_table.detail() == layout

    def test_a_null_value_is_a_scope_too(self, table: Table) -> None:
        table.run((9, None, 2), scope=BY_P)
        assert table.rows() == [(1, "a", 1), (2, "a", 1), (3, "b", 1), (9, None, 2)]

    def test_a_table_named_by_alias(self, spark: SparkSession, tmp_path: Path) -> None:
        spark.sql("CREATE SCHEMA IF NOT EXISTS scoped")
        spark.sql("DROP TABLE IF EXISTS scoped.target")
        made = Table(spark, tmp_path, {})
        made.target = {"alias": "scoped.target"}
        try:
            made.run(*BASE)
            made.run((9, "a", 2), scope=WHERE_A)
            rows = {tuple(row) for row in spark.table("scoped.target").collect()}
            assert rows == {(3, "b", 1), (4, None, 1), (9, "a", 2)}
        finally:
            spark.sql("DROP TABLE IF EXISTS scoped.target")

    def test_an_empty_batch_empties_a_where_scope(self, table: Table) -> None:
        result = table.run(scope=WHERE_A)
        assert table.rows() == [(3, "b", 1), (4, None, 1)]
        assert result.rows_written == 0
        assert "E119" not in {d.code for d in result.telemetry.diagnostics}

    def test_an_empty_batch_changes_nothing_by_columns(self, table: Table) -> None:
        version = table.version
        result = table.run(scope=BY_P)
        assert (table.rows(), table.version, result.rows_written) == (BASE, version, 0)
        assert "E119" not in {d.code for d in result.telemetry.diagnostics}

    def test_copied_rows_are_not_counted(self, table: Table) -> None:
        # All rows in one file, so the rows outside are copied
        DeltaTable.forPath(table.spark, table.path).optimize().executeCompaction()
        result = table.run((8, "a", 2), (9, "a", 2), scope=WHERE_A)
        assert result.rows_written == 2

    def test_a_new_column_is_null_outside(self, table: Table) -> None:
        drift = {"drift": {"columns": "add"}}
        table.run((9, "a", 2, "n"), scope=BY_P, shape=f"{SHAPE}, extra string", target=drift)
        assert table.rows() == [(3, "b", 1, None), (4, None, 1, None), (9, "a", 2, "n")]

    def test_a_dynamic_session_changes_nothing(self, any_table: Table, setting: Any) -> None:
        setting(DYNAMIC, "dynamic")
        any_table.run((9, "a", 2), scope=WHERE_A)
        assert any_table.rows() == [(3, "b", 1), (4, None, 1), (9, "a", 2)]

    def test_a_wrong_scope_can_be_restored(self, table: Table) -> None:
        version = table.version
        table.run((9, "b", 2), scope={"where": "p = 'b' OR p = 'a'"})
        DeltaTable.forPath(table.spark, table.path).restoreToVersion(version)
        assert table.rows() == BASE

    def test_values_and_rows_come_from_one_evaluation(
        self, table: Table, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        frames: dict[str, DataFrame] = {}

        def spy(name: str) -> None:
            real = getattr(executor, name)

            def call(spark: SparkSession, df: DataFrame, *args: Any, **kwargs: Any) -> Any:
                frames[name] = df
                assert df.is_cached
                return real(spark, df, *args, **kwargs)

            monkeypatch.setattr(executor, name, call)

        spy("owned_rows_of")
        spy("write_target")
        table.run((9, "a", 2), scope=BY_P)
        assert frames["owned_rows_of"] is frames["write_target"]
        assert not frames["write_target"].is_cached

    def test_a_batch_that_differs_each_time_it_is_read(self, table: Table) -> None:
        # A second reading would give other values than those taken for the scope
        steps = [{"derive": {"columns": {"p": "reflect('java.util.UUID', 'randomUUID')"}}}]
        table.run((8, "x", 2), (9, "x", 2), scope=BY_P, steps=steps)
        assert [row[0] for row in table.rows()] == [1, 2, 3, 4, 8, 9]

    def test_an_empty_batch_adds_no_column(self, table: Table) -> None:
        drift = {"drift": {"columns": "add"}}
        shape = f"{SHAPE}, extra string"
        result = table.run(scope=BY_P, shape=shape, target=drift)
        assert "E133" not in {d.code for d in result.telemetry.diagnostics}
        assert table.rows() == BASE
        result = table.run((9, "a", 2, "n"), scope=BY_P, shape=shape, target=drift)
        assert "E133" in {d.code for d in result.telemetry.diagnostics}

    def test_without_a_scope_everything_is_replaced(self, any_table: Table) -> None:
        any_table.run((9, "a", 2))
        assert any_table.rows() == [(9, "a", 2)]


class TestRefused:
    SEED = {"seed": {"on": "first_write", "rows": [{"id": 0, "p": "s", "v": 0}]}}

    @pytest.mark.guarantee(
        "overwrite.scope-replaces-only-its-rows", control="write the rows outside the scope"
    )
    @pytest.mark.parametrize("check", ["true", "false"])
    @pytest.mark.parametrize("p", ["b", None])
    def test_a_row_outside(self, table: Table, setting: Any, check: str, p: str | None) -> None:
        setting(CHECK, check)
        version = table.version
        with pytest.raises(ExecutionError) as caught:
            table.run((8, "a", 2), (9, p, 2), scope=WHERE_A)
        assert _code(caught) == "E148"
        assert (table.rows(), table.version) == (BASE, version)

    @pytest.mark.parametrize("target", [{}, SEED], ids=["first write", "seeds"])
    def test_a_row_outside_leaves_no_table(
        self, spark: SparkSession, tmp_path: Path, target: dict[str, Any]
    ) -> None:
        made = Table(spark, tmp_path, target)
        with pytest.raises(ExecutionError) as caught:
            made.run((9, "b", 2), scope=WHERE_A)
        assert _code(caught) == "E148"
        assert not DeltaTable.isDeltaTable(spark, made.path)

    def test_seeds_outside_the_scope_stay(self, spark: SparkSession, tmp_path: Path) -> None:
        made = Table(spark, tmp_path, self.SEED)
        made.run((9, "a", 2), scope=WHERE_A)
        assert made.rows() == [(0, "s", 0), (9, "a", 2)]

    @pytest.mark.parametrize("scope", [BY_P, {"where": "p IS NULL"}], ids=["columns", "where"])
    def test_a_column_the_output_lacks(self, table: Table, scope: dict[str, Any]) -> None:
        with pytest.raises(ExecutionError) as caught:
            table.run((9, 2), scope=scope, shape="id int, v int")
        assert _code(caught) == "E149"
        assert table.rows() == BASE

    def test_a_table_that_may_exist(self, table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
        import weevr.delta

        def broken(*_: Any, **__: Any) -> bool:
            raise RuntimeError("no answer")

        monkeypatch.setattr(weevr.delta, "probe_delta_table_exists", broken)
        handle = TargetHandle(table.spark, table.path)
        assert handle.exists_uncertain()
        with pytest.raises(ExecutionError, match="existence probe failed"):
            table.run((9, "a", 2), scope=WHERE_A)
        monkeypatch.undo()
        assert table.rows() == BASE

    def test_a_thread_built_in_code(self, table: Table) -> None:
        with pytest.raises(ExecutionError) as caught:
            table.run((9, "a", 2), scope=WHERE_A, write={"mode": "append"})
        assert _code(caught) == "C404"
        assert table.rows() == BASE


MERGE = {"mode": "merge", "match_keys": ["id"]}
HARD = {**MERGE, "on_no_match_source": "hard_delete"}
SOFT = {**MERGE, "on_no_match_source": "soft_delete", "soft_delete_column": "gone"}


class TestTelemetry:
    COLUMNS = {"form": "columns", "columns": "p", "values": 2}

    def test_an_overwrite_says_what_it_replaced(self, table: Table) -> None:
        assert table.scope_attributes() == {}
        table.run((8, "a", 1), (9, None, 1), scope=BY_P)
        assert table.scope_attributes() == {**self.COLUMNS, "rows_removed": 3}
        table.run((8, "a", 1), scope=WHERE_A)
        assert table.scope_attributes() == {"form": "where", "rows_removed": 1}

    def test_an_emptied_range_says_how_many_rows_it_held(self, table: Table) -> None:
        table.run(scope=WHERE_A)
        assert table.scope_attributes() == {"form": "where", "rows_removed": 2}

    def test_a_commit_without_counts(self, table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
        # Delta can leave every count out of a commit that only empties a range
        monkeypatch.setattr(TargetHandle, "commit_metrics_after", lambda *_, **__: {})
        counts = MergeCounts()
        written = write_target(
            table.spark,
            table.spark.createDataFrame([], SHAPE),
            Target(path=table.path),
            WriteConfig.model_validate({"scope": WHERE_A}),
            table.path,
            counts=counts,
        )
        assert (written, counts.removed) == (0, None)
        assert table.rows() == [(3, "b", 1), (4, None, 1)]

    def test_an_empty_batch_removes_nothing(self, table: Table) -> None:
        table.run(scope=BY_P)
        nothing = {"form": "columns", "columns": "p", "values": 0, "rows_removed": 0}
        assert table.scope_attributes() == nothing

    @pytest.mark.parametrize("write", ["hard", "soft"])
    def test_a_merge_says_what_it_removed(
        self, spark: SparkSession, tmp_path: Path, write: str
    ) -> None:
        made = Table(spark, tmp_path, {})
        settings = HARD if write == "hard" else SOFT
        made.run(*BASE, write=settings)
        made.run((1, "a", 1), (4, None, 1), scope=BY_P, write=settings)
        assert made.scope_attributes() == {**self.COLUMNS, "rows_removed": 1}


class TestMergeDeletes:
    @pytest.mark.parametrize("scope", [WHERE_A, BY_P], ids=["where", "columns"])
    def test_only_rows_in_the_scope_are_removed(
        self, any_table: Table, scope: dict[str, Any]
    ) -> None:
        for _ in range(2):
            any_table.run((1, "a", 2), (9, "a", 1), scope=scope, write=HARD)
            assert any_table.rows() == [(1, "a", 2), (3, "b", 1), (4, None, 1), (9, "a", 1)]

    @pytest.mark.parametrize("scope", [WHERE_A, BY_P], ids=["where", "columns"])
    def test_only_rows_in_the_scope_are_flagged(
        self, spark: SparkSession, tmp_path: Path, scope: dict[str, Any]
    ) -> None:
        made = Table(spark, tmp_path, {"storage": {"deletion_vectors": True}})
        made.run(*BASE, write=SOFT)
        made.run((1, "a", 1), scope=scope, write=SOFT)
        flags = {row[0]: row[3] for row in made.rows()}
        assert flags == {1: None, 2: True, 3: None, 4: None}
        version = made.version
        made.run((1, "a", 1), scope=scope, write=SOFT)
        assert made.version == version

    def test_an_or_in_the_condition_stays_together(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        # Without brackets, rows that are flagged already would be flagged again
        made = Table(spark, tmp_path, {"storage": {"deletion_vectors": True}})
        made.run(*BASE, write=SOFT)
        scope = {"where": "p = 'a' OR p = 'b'"}
        made.run((1, "a", 1), scope=scope, write=SOFT)
        version = made.version
        made.run((1, "a", 1), scope=scope, write=SOFT)
        assert made.version == version

    def test_an_empty_batch(self, table: Table) -> None:
        table.run(scope=BY_P, write=HARD)
        assert table.rows() == BASE
        table.run(scope=WHERE_A, write=HARD)
        assert table.rows() == [(3, "b", 1), (4, None, 1)]

    def test_a_row_that_moves_into_the_scope(self, table: Table) -> None:
        table.run((1, "a", 1), (3, "a", 1), scope=BY_P, write=HARD)
        assert table.rows() == [(1, "a", 1), (3, "a", 1), (4, None, 1)]

    @pytest.mark.guarantee(
        "merge.scoped-deletes-stay-inside", control="merge the rows outside the scope"
    )
    @pytest.mark.parametrize("seeds", [False, True], ids=["no seeds", "seeds"])
    def test_a_row_outside_is_refused(self, table: Table, seeds: bool) -> None:
        # Keys are checked before seeds, which must not stand in for this check
        version = table.version
        target = TestRefused.SEED if seeds else {}
        with pytest.raises(ExecutionError) as caught:
            table.run((1, "a", 2), (3, "b", 2), scope=WHERE_A, write=HARD, target=target)
        assert _code(caught) == "E148"
        assert (table.rows(), table.version) == (BASE, version)

    @pytest.mark.parametrize(
        ("fields", "value"),
        [("b: int", (7,)), ("b: int, a: int", (7, 5)), ("a: int, b: int, c: int", (5, 7, 9))],
        ids=["lost", "reordered", "gained"],
    )
    def test_a_struct_of_another_shape(
        self, spark: SparkSession, tmp_path: Path, fields: str, value: tuple[int, ...]
    ) -> None:
        made = Table(spark, tmp_path, {})
        made.run(
            (1, "a", (5, 6)), (2, "a", (5, 6)), shape="id int, p string, s struct<a: int, b: int>"
        )
        scope = {"where": "p = 'a' AND s.b < 8"}
        drift = {"drift": {"columns": "add"}}
        shape = f"id int, p string, s struct<{fields}>"
        made.run((1, "a", value), scope=scope, write=HARD, shape=shape, target=drift)
        [(key, _, stored)] = made.rows()
        assert (key, stored["b"]) == (1, 7)

    def test_a_load_by_parameter(self, table: Table) -> None:
        load = {"mode": "incremental_parameter"}
        table.run((1, "a", 2), scope=WHERE_A, write=HARD, load=load)
        assert table.rows() == [(1, "a", 2), (3, "b", 1), (4, None, 1)]
        with pytest.raises(ExecutionError) as caught:
            table.run((1, "a", 2), write=HARD, load=load)
        assert _code(caught) == "C488"


PEOPLE = "t string, id int, v string"
MEMBERS = [("x", 1, "one"), ("x", 2, "two"), ("y", 1, "one"), ("y", 2, "two")]
BY_T = {"columns": ["t"]}
WHERE_X = {"where": "t = 'x'"}


@pytest.fixture(params=[False, True], ids=["type 1", "history"])
def people(request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path) -> Table:
    dimension = {
        "business_key": ["t", "id"],
        "surrogate_key": {"name": "sk", "columns": ["t", "id"]},
        "track_history": request.param,
    }
    made = Table(spark, tmp_path, {"dimension": dimension})
    return made


class TestDimensionDeletes:
    DELETE = {"on_no_match_source": "hard_delete"}
    FLAG = {"on_no_match_source": "soft_delete", "soft_delete_column": "gone"}

    def test_an_unknown_count_is_left_out(
        self, people: Table, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._run(people, *MEMBERS, scope=None, write=self.DELETE)
        monkeypatch.setattr(TargetHandle, "commit_metrics_after", lambda *_, **__: None)
        self._run(people, ("x", 1, "one"), scope=WHERE_X, write=self.DELETE)
        assert people.scope_attributes() == {"form": "where"}

    def _run(self, people: Table, *rows: tuple[Any, ...], scope: Any, write: dict) -> None:
        body = {"write": {**write, **({"scope": scope} if scope else {})}}
        source = str(people.root / f"source{next(people.runs)}")
        people.spark.createDataFrame(list(rows), PEOPLE).write.format("delta").save(source)
        thread = {
            "name": "t",
            "config_version": "2.0",
            "sources": {"s": {"type": "delta", "alias": source}},
            "target": people.target,
            **body,
        }
        people.collector = SpanCollector("t" * 32)
        execute_thread(people.spark, Thread.model_validate(thread), collector=people.collector)

    def _members(self, people: Table, columns: str) -> list[tuple[Any, ...]]:
        df = people.spark.read.format("delta").load(people.path)
        return sorted((tuple(r) for r in df.select(*columns.split()).collect()), key=str)

    @pytest.mark.parametrize("scope", [WHERE_X, BY_T], ids=["where", "columns"])
    def test_only_members_in_the_scope_are_removed(self, people: Table, scope: dict) -> None:
        self._run(people, *MEMBERS, scope=None, write=self.DELETE)
        self._run(people, ("x", 1, "one"), scope=scope, write=self.DELETE)
        assert self._members(people, "t id") == [("x", 1), ("y", 1), ("y", 2)]
        assert people.scope_attributes()["rows_removed"] == 1

    @pytest.mark.parametrize("scope", [WHERE_X, BY_T], ids=["where", "columns"])
    def test_only_members_in_the_scope_are_flagged(self, people: Table, scope: dict) -> None:
        self._run(people, *MEMBERS, scope=None, write=self.FLAG)
        self._run(people, ("x", 1, "one"), scope=scope, write=self.FLAG)
        flagged = [row[:2] for row in self._members(people, "t id gone") if row[2]]
        assert flagged == [("x", 2)]

    def test_an_empty_batch(self, people: Table) -> None:
        self._run(people, *MEMBERS, scope=None, write=self.DELETE)
        self._run(people, scope=BY_T, write=self.DELETE)
        assert len(self._members(people, "t id")) == 4
        self._run(people, scope=WHERE_X, write=self.DELETE)
        assert self._members(people, "t id") == [("y", 1), ("y", 2)]

    @pytest.mark.guarantee(
        "merge.scoped-deletes-stay-inside", control="leave out the brackets around the condition"
    )
    @pytest.mark.parametrize("people", [True], ids=["history"], indirect=True)
    def test_closed_versions_stay(self, people: Table) -> None:
        self._run(people, *MEMBERS, scope=None, write=self.DELETE)
        self._run(people, ("x", 2, "changed"), *MEMBERS[2:], scope=None, write=self.FLAG)
        before = [r for r in self._members(people, "t id v _is_current") if not r[3]]
        assert before
        # Without brackets, the second half of this condition would reach closed versions
        scope = {"where": "t = 'y' OR t = 'x'"}
        self._run(people, ("y", 1, "one"), scope=scope, write=self.DELETE)
        after = self._members(people, "t id v _is_current")
        assert [r for r in after if not r[3]] == before
        assert [r[:2] for r in after if r[3]] == [("y", 1)]

    def test_system_members_stay(self, people: Table) -> None:
        people.target["dimension"]["seed_system_members"] = True
        scope = {"where": "t IS NOT NULL OR t IS NULL"}
        self._run(people, *MEMBERS, scope=scope, write=self.DELETE)
        seeded = len(self._members(people, "t id"))
        assert seeded > 4
        self._run(people, ("x", 1, "one"), scope=scope, write=self.DELETE)
        assert len(self._members(people, "t id")) == seeded - 3

    def test_a_refused_batch_leaves_no_members(self, people: Table) -> None:
        people.target["dimension"]["seed_system_members"] = True
        with pytest.raises(ExecutionError) as caught:
            self._run(people, *MEMBERS, scope=WHERE_X, write=self.DELETE)
        assert _code(caught) == "E148"
        assert not DeltaTable.isDeltaTable(people.spark, people.path)

    def test_a_refused_batch_changes_nothing(self, people: Table) -> None:
        self._run(people, *MEMBERS, scope=None, write=self.DELETE)
        version = people.version
        with pytest.raises(ExecutionError) as caught:
            self._run(people, ("y", 1, "new"), scope=WHERE_X, write=self.DELETE)
        assert (_code(caught), people.version) == ("E148", version)


EXAMPLE = Path(__file__).parents[3] / "examples" / "fact_account_snapshot.thread"


@pytest.fixture()
def snapshot(spark: SparkSession, tmp_path: Path) -> Iterator[Path]:
    """A project with the periodic snapshot example, and its source table."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS raw")
    spark.sql("CREATE SCHEMA IF NOT EXISTS curated")
    tables = ("raw.account_balances", "curated.fact_account_snapshot")
    for name in tables:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
    rows = [("2027-01", 1, 10), ("2027-01", 2, 20), ("2027-02", 1, 11)]
    source = spark.createDataFrame(rows, "period string, account_id int, balance int")
    source.write.format("delta").saveAsTable(tables[0])
    root = write_project(tmp_path / "project")
    shutil.copy(EXAMPLE, root)
    yield root
    for name in tables:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_the_periodic_snapshot_example(spark: SparkSession, snapshot: Path) -> None:
    def run(period: str) -> RunResult:
        return Context(spark, project=snapshot, params={"period": period}).run(EXAMPLE.name)

    def load(period: str) -> list[tuple[Any, ...]]:
        assert run(period).status == "success"
        return sorted(tuple(row) for row in spark.table("curated.fact_account_snapshot").collect())

    load("2027-01")
    both = load("2027-02")
    assert both == [("2027-01", 1, 10), ("2027-01", 2, 20), ("2027-02", 1, 11)]
    assert load("2027-01") == both
    spark.sql("DELETE FROM raw.account_balances WHERE account_id = 2")
    assert load("2027-01") == [("2027-01", 1, 10), ("2027-02", 1, 11)]
    # A month without rows is stopped by the gate, or its own rows would be removed
    spark.sql("DELETE FROM raw.account_balances WHERE period = '2027-02'")
    stopped = run("2027-02")
    assert (stopped.status, "Q101" in {d.code for d in stopped.diagnostics}) == ("failure", True)
    assert spark.table("curated.fact_account_snapshot").count() == 2
