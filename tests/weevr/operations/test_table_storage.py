"""Every path that creates a target table applies what the target declares."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import Row, SparkSession

from documents import thread_body, weave_body, write_named, write_project
from weevr.config import load_config
from weevr.context import Context
from weevr.delta import table_ref
from weevr.engine.executor import execute_thread
from weevr.engine.result import ThreadResult
from weevr.engine.runner import failed_thread_node
from weevr.errors import ExecutionError
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.warp import WarpBinding, WarpConfig
from weevr.model.write import WriteConfig
from weevr.operations.table_storage import (
    TableLayout,
    check_storage,
    create_table,
)
from weevr.operations.target_handle import CommitStamp, TableState, TargetHandle
from weevr.operations.writers import write_target
from weevr.telemetry.collector import SpanCollector

SCHEMA = "id long, name string, day string"
MERGE = {"mode": "merge", "match_keys": ["id"]}
TYPE_1 = {"business_key": ["id"], "surrogate_key": {"name": "sk", "columns": ["id"]}}
SCD2 = {
    **TYPE_1,
    "track_history": True,
    "change_detection": {"names": {"columns": ["name"], "on_change": "version"}},
}
CDC = {
    "mode": "cdc",
    "cdc": {"operation_column": "op", "insert_value": "I", "update_value": "U"},
    "watermark_column": "seq",
    "watermark_type": "long",
}
SEED = {"on": "first_write", "rows": [{"id": 0, "name": "seed", "day": "d"}]}
WARP = [
    {"name": "id", "type": "bigint"},
    {"name": "name", "type": "string"},
    {"name": "day", "type": "string"},
]
ROUTES: dict[str, dict[str, Any]] = {
    "standard": {"write": {"mode": "append"}},
    "overwrite": {"write": {"mode": "overwrite"}},
    "cdc": {"write": MERGE, "load": CDC},
    "type-1": {"target": {"dimension": TYPE_1}},
    "scd2": {"target": {"dimension": SCD2}},
    "seed": {"write": MERGE, "target": {"seed": SEED}},
    "warp-init": {"write": MERGE, "target": {"warp_init": True}},
}
SETTINGS = {
    "deletion_vectors": False,
    "optimize_write": True,
    "properties": {"delta.logRetentionDuration": "interval 60 days", "team.owner": "it's `us`"},
}
PROPERTIES = {
    "delta.enableDeletionVectors": "false",
    "delta.autoOptimize.optimizeWrite": "true",
    "delta.logRetentionDuration": "interval 60 days",
    "team.owner": "it's `us`",
}


@dataclass
class Made:
    """One route over its own source, and its target by path or by alias."""

    spark: SparkSession
    root: Path
    route: str
    target_at: str
    target: dict[str, Any] = field(default_factory=dict)
    runs: int = 0
    result: ThreadResult | None = None

    def thread(self) -> Thread:
        blocks = ROUTES[self.route]
        key = "path" if "/" in self.target_at else "alias"
        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": str(self.root / "source")}},
                **{k: v for k, v in blocks.items() if k != "target"},
                "target": {key: self.target_at, **blocks.get("target", {}), **self.target},
            }
        )
        if self.route == "warp-init":
            warp = WarpConfig.model_validate({"config_version": "2.0", "columns": WARP})
            root = str(self.root)
            thread.bind_warp(WarpBinding(warp=warp, warp_file=None, thread_dir=root, writable=True))
        return thread

    def run(self, *rows: tuple, schema: str = SCHEMA) -> int | None:
        self.runs += 1
        if self.route == "cdc":
            schema += ", op string, seq long"
            rows = tuple((*row, "U", self.runs) for row in rows)
        frame = self.spark.createDataFrame(list(rows), schema)
        writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        writer.save(str(self.root / "source"))
        self.result = result = execute_thread(self.spark, self.thread())
        return result.rows_written

    def storage_codes(self) -> list[str]:
        assert self.result is not None and self.result.telemetry is not None
        return [d.code for d in self.result.telemetry.diagnostics if d.code.startswith("S2")]

    def detail(self) -> Row:
        return self.spark.sql(f"DESCRIBE DETAIL {table_ref(self.target_at)}").collect()[0]

    def history(self) -> list[Row]:
        rows = self.spark.sql(f"DESCRIBE HISTORY {table_ref(self.target_at)}").collect()
        return sorted(rows, key=lambda row: row["version"])

    def names(self) -> set[str]:
        frame = self.spark.sql(f"SELECT name FROM {table_ref(self.target_at)}")
        return {row["name"] for row in frame.collect()}


@pytest.fixture(params=["path", "alias"])
def location(request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path) -> str:
    if request.param == "path":
        return str(tmp_path / "target")
    spark.sql(f"CREATE DATABASE made LOCATION '{tmp_path / 'made.db'}'")
    request.addfinalizer(lambda: spark.sql("DROP DATABASE IF EXISTS made CASCADE"))
    return "made.target"


@pytest.fixture(params=list(ROUTES))
def made(
    request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path, location: str
) -> Made:
    return Made(spark, tmp_path, request.param, location)


@pytest.mark.spark
class TestEveryRoute:
    def test_a_clustered_table_has_all_it_declares(
        self, made: Made, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        made.target = {"storage": {**SETTINGS, "cluster_by": ["Name", "id"]}}
        written = made.run((1, "a", "d1"), (2, "b", "d1"))
        assert written == 2
        detail = made.detail()
        assert detail["properties"].items() >= PROPERTIES.items()
        assert [c.lower() for c in detail["clusteringColumns"]] == ["name", "id"]
        # A run that changes a row reads and writes the same table.
        made.run((1, "a2", "d1"), (2, "b", "d1"))
        assert {"a2", "b"} <= made.names()
        assert [c.lower() for c in made.detail()["clusteringColumns"]] == ["name", "id"]
        assert not (tmp_path / "made.target").exists()

    def test_a_partitioned_table_is_partitioned(self, made: Made) -> None:
        made.target = {"partition_by": ["day"]}
        made.run((1, "a", "d1"))
        assert made.detail()["partitionColumns"] == ["day"]
        made.run((1, "a2", "d1"))
        assert "a2" in made.names()

    def test_without_storage_nothing_is_set(self, made: Made) -> None:
        made.run((1, "a", "d1"))
        detail = made.detail()
        # A CDC target also keeps its watermark in its properties.
        added = {name for name in detail["properties"] if not name.startswith("weevr.watermark.")}
        assert added == set() and detail["clusteringColumns"] == []
        assert "CLUSTER BY" not in {row["operation"] for row in made.history()}

    def test_the_first_commit_holds_the_table_and_the_stamp(self, made: Made) -> None:
        made.target = {"storage": {"deletion_vectors": False, "cluster_by": ["id"]}}
        made.run((1, "a", "d1"))
        first, second = made.history()[:2]
        assert second["operation"] == "CLUSTER BY"
        # Delta records no stamp on a table that is created by name and must not exist yet.
        unstamped = "/" not in made.target_at and made.route not in ("standard", "overwrite", "cdc")
        if not unstamped:
            assert json.loads(first["userMetadata"])["thread"] == "t"


@pytest.mark.spark
def test_a_seeded_table_records_the_watermark_only_with_the_data(
    spark: SparkSession, tmp_path: Path
) -> None:
    made = Made(spark, tmp_path, "standard", str(tmp_path / "target"), {"seed": SEED})
    frame = spark.createDataFrame([(1, "a", "d", 5)], f"{SCHEMA}, seq long")
    frame.write.format("delta").save(str(tmp_path / "source"))
    body = made.thread().model_dump(exclude_unset=True, by_alias=True)
    load = {
        "mode": "incremental_watermark",
        "watermark_column": "seq",
        "watermark_type": "long",
    }
    execute_thread(spark, Thread.model_validate({**body, "load": load}))
    stamps = [json.loads(row["userMetadata"]) for row in made.history() if row["userMetadata"]]
    assert ["hwm" in stamp for stamp in stamps] == [False, True]


@pytest.mark.spark
class TestRejectedSettings:
    def _create(self, spark: SparkSession, path: Path, storage: dict[str, Any]) -> None:
        target = Target.model_validate({"path": str(path), "storage": storage})
        sources = {"storage.properties.delta.nope": "weave, w.weave"}
        frame = spark.createDataFrame([(1, "a")], "id long, name string")
        create_table(spark, frame, str(path), TableLayout.of(target, sources))

    def test_an_unknown_property_names_itself_and_its_file(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        storage = {"deletion_vectors": False, "properties": {"delta.nope": "1"}}
        with pytest.raises(ExecutionError) as exc_info:
            self._create(spark, tmp_path / "t", storage)
        message = str(exc_info.value)
        assert "delta.nope = '1' from target.storage.properties.delta.nope" in message
        assert "(weave, w.weave)" in message
        assert "enableDeletionVectors" not in message
        assert not (tmp_path / "t").exists()

    def test_a_wrong_value_names_its_property(self, spark: SparkSession, tmp_path: Path) -> None:
        # Delta's own message has only the value.
        properties = {"delta.logRetentionDuration": "soon", "delta.appendOnly": "false"}
        with pytest.raises(ExecutionError, match="delta.logRetentionDuration = 'soon'") as info:
            self._create(spark, tmp_path / "t", {"properties": properties})
        assert "appendOnly" not in str(info.value)

    def test_a_value_delta_only_quotes_names_its_property(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        properties = {"delta.columnMapping.mode": "bogus", "delta.appendOnly": "false"}
        with pytest.raises(ExecutionError, match="delta.columnMapping.mode = 'bogus'") as info:
            self._create(spark, tmp_path / "t", {"properties": properties})
        assert "appendOnly" not in str(info.value)

    def test_an_unrelated_error_blames_no_property(self, spark: SparkSession) -> None:
        # ``name`` and ``supported`` are ordinary words in Spark's messages.
        properties = {
            "delta.columnMapping.mode": "name",
            "delta.feature.columnMapping": "supported",
        }
        target = Target.model_validate({"alias": "x.y", "storage": {"properties": properties}})
        with pytest.raises(Exception, match="no_such_schema") as info:
            create_table(spark, spark.range(1), "no_such_schema.t", TableLayout.of(target))
        assert "Delta rejected" not in str(info.value)

    def test_a_clustering_column_the_output_lacks_stops_before_the_write(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        with pytest.raises(ExecutionError, match="lacks: region"):
            self._create(spark, tmp_path / "t", {"cluster_by": ["id", "region"]})
        assert not (tmp_path / "t").exists()

    def test_a_failed_second_step_keeps_the_rows(self, spark: SparkSession, tmp_path: Path) -> None:
        # Delta clusters by four columns at most, and says so only after the write.
        frame = spark.createDataFrame([(1,) * 5], "a int, b int, c int, d int, e int")
        storage = {"cluster_by": list("abcde")}
        path = str(tmp_path / "t")
        layout = TableLayout.of(Target.model_validate({"path": path, "storage": storage}))
        with pytest.raises(ExecutionError, match="was created with its rows"):
            create_table(spark, frame, path, layout)
        assert spark.read.format("delta").load(path).count() == 1

    def test_an_existing_table_is_never_replaced(self, spark: SparkSession, location: str) -> None:
        frame = spark.createDataFrame([(1, "a")], "id long, name string")
        create_table(spark, frame, location)
        with pytest.raises(Exception, match="(?i)exist"):
            create_table(spark, frame.limit(0), location)
        assert spark.sql(f"SELECT * FROM {table_ref(location)}").count() == 1

    def test_names_are_quoted(self, spark: SparkSession, tmp_path: Path) -> None:
        path = str(tmp_path / "it`s")
        frame = spark.createDataFrame([(1, (2,))], "`a``b` long, s struct<`c-d`: int>")
        storage = {"cluster_by": ["a`b", "s.c-d"], "properties": {"it's": "a\\b'c"}}
        layout = TableLayout.of(Target.model_validate({"path": path, "storage": storage}))
        create_table(spark, frame, path, layout)
        detail = spark.sql(f"DESCRIBE DETAIL {table_ref(path)}").collect()[0]
        assert detail["properties"] == {"it's": "a\\b'c"}
        assert len(detail["clusteringColumns"]) == 2


@pytest.mark.spark
class TestExistingTables:
    CHANGED = {
        "deletion_vectors": False,
        "cluster_by": ["id"],
        "properties": {"delta.logRetentionDuration": "interval 60 days", "team.owner": "us"},
    }

    def test_each_difference_is_reported_and_nothing_changes(self, made: Made) -> None:
        made.run((1, "a", "d1"))
        before = made.detail()
        made.target = {"storage": self.CHANGED}
        made.run((1, "a2", "d1"))
        assert made.storage_codes() == ["S202"] * 4
        after = made.detail()
        assert after["clusteringColumns"] == before["clusteringColumns"]
        assert "delta.enableDeletionVectors" not in after["properties"]
        assert "a2" in made.names()

    def test_reconcile_alters_the_table_once(self, made: Made) -> None:
        made.run((1, "a", "d1"))
        made.target = {"storage": {**self.CHANGED, "reconcile": True}}
        assert made.run((1, "a2", "d1"), (2, "b", "d1")) == 2
        assert made.storage_codes() == ["S203"] * 4
        assert "a2" in made.names()
        made.run((1, "a3", "d1"))
        assert made.storage_codes() == []
        properties = made.detail()["properties"]
        assert properties["delta.enableDeletionVectors"] == "false"
        assert properties["team.owner"] == "us"
        assert made.detail()["clusteringColumns"] == ["id"]

    def test_a_table_just_created_matches(self, made: Made) -> None:
        made.target = {"storage": self.CHANGED}
        made.run((1, "a", "d1"))
        assert made.storage_codes() == []
        made.run((1, "a2", "d1"))
        assert made.storage_codes() == []


@pytest.mark.spark
class TestCheck:
    @pytest.fixture()
    def table(self, spark: SparkSession, tmp_path: Path) -> str:
        path = str(tmp_path / "t")
        frame = spark.createDataFrame([(1, "a")], "id long, name string")
        storage = {"optimize_write": True, "cluster_by": ["id", "name"]}
        create_table(spark, frame, path, self._layout(storage))
        return path

    @staticmethod
    def _layout(storage: dict[str, Any]) -> TableLayout:
        target = Target.model_validate({"alias": "a.b", "storage": storage})
        return TableLayout.of(target, {"storage.auto_compact": "project, weevr.yaml"})

    @pytest.mark.parametrize(
        "storage",
        [
            {"optimize_write": True},
            {"cluster_by": ["ID", "Name"]},
            {"properties": {"DELTA.autooptimize.OPTIMIZEWRITE": "TRUE"}},
            {"reconcile": True},
        ],
        ids=["same", "clustering-case", "property-case", "nothing-declared"],
    )
    def test_a_match_reports_nothing(
        self, spark: SparkSession, table: str, storage: dict[str, Any]
    ) -> None:
        assert check_storage(spark, table, self._layout(storage)) == []

    def test_a_difference_says_what_why_and_how_to_fix_it(
        self, spark: SparkSession, table: str
    ) -> None:
        [found] = check_storage(spark, table, self._layout({"auto_compact": True}))
        assert found.code == "S202" and found.expected == ("'true'", "not set")
        assert "(project, weevr.yaml)" in found.message
        change = "SET TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'true')"
        statement = f"ALTER TABLE {table_ref(table)} {change}"
        assert statement in found.message
        spark.sql(statement)
        assert check_storage(spark, table, self._layout({"auto_compact": True})) == []

    @pytest.mark.parametrize(
        "properties",
        [
            {"delta.feature.deletionVectors": "supported"},
            {"delta.columnMapping.mode": "name"},
        ],
        ids=["feature", "column-mapping"],
    )
    def test_what_delta_keeps_in_the_protocol_settles(
        self, spark: SparkSession, tmp_path: Path, properties: dict[str, str]
    ) -> None:
        layout = self._layout({"properties": properties})
        frame = spark.range(1)
        new, old = str(tmp_path / "new"), str(tmp_path / "old")
        create_table(spark, frame, new, layout)
        assert check_storage(spark, new, layout, reconcile=True) == []
        create_table(spark, frame, old)
        changed = check_storage(spark, old, layout, reconcile=True)
        assert [d.code for d in changed] == ["S203"]
        assert check_storage(spark, old, layout, reconcile=True) == []

    def test_a_column_with_a_dot_can_be_clustered(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        path = str(tmp_path / "dot")
        mapping = {"properties": {"delta.columnMapping.mode": "name"}}
        frame = spark.createDataFrame([(1, (2,))], "`a.b` long, s struct<c: int>")
        create_table(spark, frame, path, self._layout(mapping))
        layout = self._layout({"cluster_by": ["a.b", "s.c"]})
        assert [d.code for d in check_storage(spark, path, layout, reconcile=True)] == ["S203"]
        assert check_storage(spark, path, layout) == []

    def test_clustering_order_counts(self, spark: SparkSession, table: str) -> None:
        [found] = check_storage(spark, table, self._layout({"cluster_by": ["name", "id"]}))
        assert found.expected == ("[name, id]", "[id, name]")

    def test_a_partitioned_table_can_not_be_clustered_in_place(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        path = str(tmp_path / "p")
        frame = spark.createDataFrame([(1, "a")], "id long, name string")
        create_table(spark, frame, path, TableLayout(partition_by=("name",)))
        layout = self._layout({"cluster_by": ["id"]})
        [found] = check_storage(spark, path, layout)
        assert "partitioned by name" in found.message and "ALTER TABLE" not in found.message
        with pytest.raises(ExecutionError, match="storage.cluster_by"):
            check_storage(spark, path, layout, reconcile=True)

    def test_a_rejected_change_names_its_setting(self, spark: SparkSession, table: str) -> None:
        layout = self._layout({"properties": {"delta.logRetentionDuration": "soon"}})
        with pytest.raises(ExecutionError, match="properties.delta.logRetentionDuration"):
            check_storage(spark, table, layout, reconcile=True)

    def test_unreadable_settings_are_reported(self, spark: SparkSession, tmp_path: Path) -> None:
        layout = self._layout({"v_order": True})
        for reconcile in (False, True):
            [found] = check_storage(spark, str(tmp_path / "none"), layout, reconcile=reconcile)
            assert found.code == "S204"

    def test_the_table_is_read_once_and_only_when_something_is_declared(
        self, spark: SparkSession, table: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        reads: list[str] = []
        read = TableState.read
        monkeypatch.setattr(
            TableState, "read", lambda spark, path: reads.append(path) or read(spark, path)
        )
        check_storage(spark, table, self._layout({"reconcile": True}))
        check_storage(spark, table, TableLayout())
        assert reads == []
        check_storage(spark, table, self._layout({"v_order": True, "cluster_by": ["name"]}))
        assert reads == [table]


@pytest.mark.spark
def test_a_rejected_change_stops_the_thread_before_the_write(
    spark: SparkSession, tmp_path: Path
) -> None:
    made = Made(spark, tmp_path, "standard", str(tmp_path / "target"))
    made.run((1, "a", "d1"))
    bad = {"delta.logRetentionDuration": "soon"}
    made.target = {"storage": {"reconcile": True, "auto_compact": True, "properties": bad}}
    collector = SpanCollector("0" * 32)
    with pytest.raises(ExecutionError, match="logRetentionDuration"):
        execute_thread(spark, made.thread(), collector=collector)
    assert made.names() == {"a"}
    # The change before the rejected one was made, so it is reported.
    node = failed_thread_node(collector, None, [])
    assert node is not None
    [changed] = [d for d in node.diagnostics if d.code == "S203"]
    assert "auto_compact" in changed.message


@pytest.mark.spark
@pytest.mark.parametrize(
    "layout", [{"partition_by": ["day"]}, {"storage": {"cluster_by": ["day"]}}]
)
def test_a_warp_without_the_layouts_columns_is_named(
    spark: SparkSession, tmp_path: Path, layout: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(f"{__name__}.WARP", WARP[:2])
    made = Made(spark, tmp_path, "warp-init", str(tmp_path / "target"), layout)
    with pytest.raises(ExecutionError, match="add them to the warp"):
        made.run((1, "a", "d1"))
    assert not (tmp_path / "target").exists()


@pytest.mark.spark
@pytest.mark.parametrize("route", ["type-1", "scd2"])
def test_a_dimension_never_replaces_a_table_its_probe_missed(
    spark: SparkSession, tmp_path: Path, location: str, route: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    made = Made(spark, tmp_path, route, location)
    made.run((1, "a", "d1"))

    def fail(spark: SparkSession, path: str) -> bool:
        raise RuntimeError("no answer")

    monkeypatch.setattr("weevr.delta.probe_delta_table_exists", fail)
    with pytest.raises(ExecutionError):
        made.run((2, "b", "d1"))
    assert made.names() == {"a"}


@pytest.mark.spark
def test_validate_reports_the_same_and_changes_nothing(spark: SparkSession, tmp_path: Path) -> None:
    storage = {"auto_compact": True, "reconcile": True}
    write_project(tmp_path, defaults={"target": {"storage": storage}})
    source, there = str(tmp_path / "source"), str(tmp_path / "there")
    for path in (source, there):
        spark.range(1).write.format("delta").save(path)
    for name, target in (("a", there), ("b", str(tmp_path / "absent"))):
        body = thread_body("x.y")
        body["sources"] = {"main": {"type": "delta", "alias": source}}
        body["target"] = {"path": target}
        write_named(tmp_path, f"{name}.thread", body)
    weave = write_named(tmp_path, "w.weave", weave_body([{"ref": "a.thread"}, {"ref": "b.thread"}]))
    result = Context(spark, project=tmp_path).run(weave.name, mode="validate")
    [found] = [d for d in result.diagnostics if d.code.startswith("S2")]
    assert (result.status, found.code, found.node) == ("success", "S202", "a")
    assert "(project, weevr.yaml)" in found.message
    detail = spark.sql(f"DESCRIBE DETAIL {table_ref(there)}").collect()[0]
    assert "delta.autoOptimize.autoCompact" not in detail["properties"]


@pytest.mark.spark
class TestOverwriteKeepsClustering:
    def _overwrite(
        self,
        spark: SparkSession,
        location: str,
        rows: list[tuple],
        columns: str = "id long, name string",
        **target: Any,
    ) -> int | None:
        key = "path" if "/" in location else "alias"
        return write_target(
            spark,
            spark.createDataFrame(rows, columns),
            Target.model_validate({key: location, **target}),
            WriteConfig(mode="overwrite"),
            location,
            stamp=CommitStamp(run_id="r", thread="t"),
        )

    def _last(self, spark: SparkSession, location: str) -> tuple[int, str, list[str]]:
        history = spark.sql(f"DESCRIBE HISTORY {table_ref(location)} LIMIT 1").collect()[0]
        detail = spark.sql(f"DESCRIBE DETAIL {table_ref(location)}").collect()[0]
        return history["version"], history["userMetadata"], detail["clusteringColumns"]

    def test_in_one_stamped_commit_with_the_right_count(
        self, spark: SparkSession, location: str
    ) -> None:
        self._overwrite(spark, location, [(1, "a")], storage={"cluster_by": ["id"]})
        batches: list[tuple[list[tuple], str, dict[str, Any]]] = [
            ([(2, "b"), (3, "c")], "id long, name string", {}),
            ([], "id long, name string", {}),
            ([(4, "d", 1)], "id long, name string, n int", {"drift": {"columns": "add"}}),
            # What the target declares doesn't matter here: changing it is reconcile's job.
            ([(5, "e", 1)], "id long, name string, n int", {"storage": {"cluster_by": ["name"]}}),
        ]
        for step, (rows, columns, target) in enumerate(batches, start=2):
            assert self._overwrite(spark, location, rows, columns, **target) == len(rows)
            version, stamp, clustering = self._last(spark, location)
            assert (version, clustering) == (step, ["id"])
            assert json.loads(stamp)["run_id"] == "r"
            assert spark.sql(f"SELECT * FROM {table_ref(location)}").count() == len(rows)

    @pytest.mark.parametrize("sent", ["id long", "name string"], ids=["other", "clustered"])
    def test_with_a_column_the_batch_lacks(
        self, spark: SparkSession, tmp_path: Path, location: str, sent: str
    ) -> None:
        made = Made(spark, tmp_path, "overwrite", location, {"storage": {"cluster_by": ["id"]}})
        made.run((1, "a"), schema="id long, name string")
        assert made.run((2,) if sent.startswith("id") else ("b",), schema=sent) == 1
        assert made.detail()["clusteringColumns"] == ["id"]
        assert made.history()[-1]["operation"] != "CLUSTER BY"

    def test_an_empty_batch_on_an_empty_table_counts_zero(
        self, spark: SparkSession, location: str
    ) -> None:
        self._overwrite(spark, location, [], storage={"cluster_by": ["id"]})
        assert self._overwrite(spark, location, []) == 0

    def test_an_unclustered_table_is_overwritten_as_before(
        self, spark: SparkSession, location: str
    ) -> None:
        self._overwrite(spark, location, [(1, "a")])
        assert self._overwrite(spark, location, [(2, "b")]) == 1
        history = spark.sql(f"DESCRIBE HISTORY {table_ref(location)} LIMIT 1").collect()[0]
        assert "predicate" not in (history["operationParameters"] or {})

    def test_the_table_is_read_once_with_storage(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        made = Made(spark, tmp_path, "overwrite", str(tmp_path / "target"))
        made.target = {"storage": {"cluster_by": ["id"]}}
        made.run((1, "a", "d1"))
        reads: list[str] = []
        read = TableState.read
        monkeypatch.setattr(
            TableState, "read", lambda spark, path: reads.append(path) or read(spark, path)
        )
        made.run((2, "b", "d1"))
        assert reads == [made.target_at]

    def test_an_unreadable_table_is_still_overwritten(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = str(tmp_path / "t")
        self._overwrite(spark, path, [(1, "a")])

        def fail(spark: SparkSession, target_path: str) -> TableState:
            raise RuntimeError("no metadata")

        monkeypatch.setattr(TableState, "read", fail)
        assert not TargetHandle(spark, path).is_clustered()
        assert self._overwrite(spark, path, [(2, "b")]) == 1


def test_each_setting_has_its_property() -> None:
    storage = {"v_order": False, "auto_compact": True, "properties": {"delta.x": "1"}}
    layout = TableLayout.of(Target.model_validate({"alias": "a.b", "storage": storage}))
    assert layout.properties() == {
        "delta.parquet.vorder.enabled": ("false", "storage.v_order"),
        "delta.autoOptimize.autoCompact": ("true", "storage.auto_compact"),
        "delta.x": ("1", "storage.properties.delta.x"),
    }


def test_a_loaded_thread_knows_where_its_settings_come_from(tmp_path: Path) -> None:
    write_project(tmp_path, defaults={"target": {"storage": {"v_order": True}}})
    thread = load_config(write_named(tmp_path, "t.thread", thread_body("out.a")))
    assert isinstance(thread, Thread)
    layout = TableLayout.of_thread(thread)
    assert layout.described("storage.v_order") == "target.storage.v_order (project, weevr.yaml)"
