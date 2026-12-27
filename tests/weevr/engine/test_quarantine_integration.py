"""Rejected rows through whole runs: what is kept, where, and what stops a thread."""

from __future__ import annotations

import contextlib
import datetime as dt
import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql import Row, SparkSession

from documents import project_yaml, write_document, write_project
from quarantine_store import local_store, quarantine_folders, quarantine_lines, quarantined
from spark_helpers import dataframe_class
from weevr.config.remote import RemoteSource
from weevr.config.sources import InMemorySource
from weevr.context import Context
from weevr.delta import delta_table_exists
from weevr.engine.executor import execute_thread
from weevr.errors import ExecutionError, SchemaDriftError
from weevr.model.project import RunStore
from weevr.model.telemetry import RunStoreSinkDeclaration
from weevr.model.thread import Thread
from weevr.operations import quarantine

pytestmark = pytest.mark.spark

POSITIVE = {"name": "positive", "expr": "v > 0"}
EVEN = {"name": "even", "expr": "id % 2 = 0", "severity": "warn"}


def _rows(spark: SparkSession, path: Path | str, *rows: tuple, columns: str = "id int, v int"):
    """Replace a source table's rows."""
    frame = spark.createDataFrame(list(rows), columns)
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(path))


def _body(source: Path, target: Path | str, *rules: dict[str, Any]) -> dict[str, Any]:
    return {
        "config_version": "2.0",
        "sources": {"main": {"type": "delta", "alias": str(source)}},
        "validations": list(rules or (POSITIVE,)),
        "target": {"path": str(target)},
        "write": {"mode": "overwrite"},
    }


def _thread(source: Path, target: Path | str, *rules: dict[str, Any]) -> Thread:
    return Thread.model_validate({"name": "orders", **_body(source, target, *rules)})


def _ids(rows: list[Row]) -> list[int]:
    return sorted(row["id"] for row in rows)


class TestKeptAcrossRuns:
    @pytest.mark.guarantee(
        "validation.error-rows-quarantined",
        control="a later run replaces the rows an earlier one kept",
    )
    def test_two_runs_leave_two_sets(self, spark: SparkSession, tmp_path: Path) -> None:
        root = write_project(tmp_path / "p.weevr")
        write_document(root / "orders.thread", _body(tmp_path / "src", tmp_path / "tgt"))
        context = Context(spark, str(root))
        store = context.run_store
        assert store is not None
        for bad in (1, 2):
            _rows(spark, tmp_path / "src", (bad, -bad), (9, 9))
            assert context.run("orders.thread", correlation_id=f"job-{bad}").status == "success"

        first, second = quarantine_lines(spark, store)
        assert [str(path) for path in quarantine_folders(store)] == sorted(
            [first["path"], second["path"]]
        )
        for line, bad in ((first, 1), (second, 2)):
            (row,) = spark.read.parquet(line["path"]).collect()
            assert (row["id"], row["v"]) == (bad, -bad)
            assert row["__reasons"] == [("positive", "v > 0")]
            assert (line["rows"], line["kind"], line["correlation_id"]) == (1, "rule", f"job-{bad}")
            assert (line["target"], line["node_path"]) == (str(tmp_path / "tgt"), "orders")

    @pytest.mark.default_sinks
    def test_the_line_joins_to_the_run_s_history(self, spark: SparkSession, tmp_path: Path) -> None:
        """Two weaves of a loom run a thread of the same name, and both keep their rows."""
        _rows(spark, tmp_path / "src", (1, -1), (2, 2))
        body = _body(tmp_path / "src", "unused")
        root = write_project(tmp_path / "p.weevr")
        audit = {"_run": "'${run.id}'"}
        for weave in ("north", "south"):
            (root / weave).mkdir()
            target = {"path": str(tmp_path / weave), "audit_columns": audit}
            write_document(root / weave / "orders.thread", {**body, "target": target})
            write_document(
                root / f"{weave}.weave",
                {"config_version": "2.0", "threads": [{"ref": f"{weave}/orders.thread"}]},
            )
        weaves = [{"ref": f"{weave}.weave"} for weave in ("north", "south")]
        write_document(root / "daily.loom", {"config_version": "2.0", "weaves": weaves})
        context = Context(spark, str(root))
        assert context.run("daily.loom").status == "success"

        store = context.run_store
        assert store is not None
        lines = quarantine_lines(spark, store)
        assert {line["node_path"] for line in lines} == {
            "daily/north/orders",
            "daily/south/orders",
        }
        assert len({line["path"] for line in lines}) == 2
        history = spark.read.format("delta").load(store.tables["execution_history"].path)
        (run,) = history.collect()
        assert {line["run_id"] for line in lines} == {run["run_id"]}
        for line in lines:
            loaded = spark.read.format("delta").load(line["target"]).collect()
            assert {row["_run"] for row in loaded} == {line["audit_run_id"]}

    def test_threads_of_a_weave_quarantine_together(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = write_project(tmp_path / "p.weevr")
        names = ("a", "b", "c")
        for name in names:
            _rows(spark, tmp_path / f"src_{name}", (1, -1), (2, 2))
            body = _body(tmp_path / f"src_{name}", tmp_path / f"tgt_{name}")
            write_document(root / f"{name}.thread", body)
        threads = [{"ref": f"{name}.thread"} for name in names]
        write_document(root / "all.weave", {"config_version": "2.0", "threads": threads})
        context = Context(spark, str(root))
        assert context.run("all.weave").status == "success"
        store = context.run_store
        assert store is not None
        assert {line["thread"] for line in quarantine_lines(spark, store)} == set(names)


class TestWhatIsKept:
    def test_a_row_failing_two_rules_is_kept_once(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        store = local_store(tmp_path)
        _rows(spark, tmp_path / "src", (1, -1), (2, -2), (4, 4))
        thread = _thread(tmp_path / "src", tmp_path / "tgt", POSITIVE, EVEN)
        result = execute_thread(spark, thread, quarantine_store=store)

        saved = {row["id"]: row["__reasons"] for row in quarantined(spark, store).collect()}
        assert saved == {
            1: [("positive", "v > 0"), ("even", "id % 2 = 0")],
            2: [("positive", "v > 0")],
        }
        (line,) = quarantine_lines(spark, store)
        assert line["rows"] == 2
        assert json.loads(line["reasons"]) == [
            {"name": "positive", "rows": 2, "severity": "error"},
            {"name": "even", "rows": 1, "severity": "warn"},
        ]
        assert result.telemetry is not None and result.telemetry.rows_quarantined == 2

    def test_a_run_without_rejects_writes_nothing(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        store = local_store(tmp_path)
        _rows(spark, tmp_path / "src", (1, 1))
        thread = _thread(tmp_path / "src", tmp_path / "tgt")
        execute_thread(spark, thread, quarantine_store=store)
        assert (quarantine_folders(store), quarantine_lines(spark, store)) == ([], [])

    def test_preview_writes_nothing(self, spark: SparkSession, tmp_path: Path) -> None:
        _rows(spark, tmp_path / "src", (1, -1), (2, 2))
        root = write_project(tmp_path / "p.weevr")
        write_document(root / "orders.thread", _body(tmp_path / "src", tmp_path / "tgt"))
        context = Context(spark, str(root))
        result = context.run("orders.thread", mode="preview")
        assert result.preview_data is not None
        assert _ids(result.preview_data["orders"].collect()) == [2]
        assert context.run_store is not None
        assert quarantine_folders(context.run_store) == []

    def test_an_alias_target_is_named_by_its_alias(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        store = local_store(tmp_path)
        _rows(spark, tmp_path / "src", (1, -1), (2, 2))
        body = _body(tmp_path / "src", "unused")
        body["target"] = {"alias": "default.quarantine_alias_target"}
        try:
            thread = Thread.model_validate({"name": "orders", **body})
            execute_thread(spark, thread, quarantine_store=store)
            (line,) = quarantine_lines(spark, store)
            assert line["target"] == "default.quarantine_alias_target"
        finally:
            spark.sql("DROP TABLE IF EXISTS default.quarantine_alias_target")

    def test_a_connection_target_is_named_by_its_location(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        loaded: list[list[int]] = []

        def written(_: Any, frame: Any, *__: Any, **___: Any) -> int:
            loaded.append(_ids(frame.collect()))
            return 1

        monkeypatch.setattr("weevr.engine.executor.write_target", written)
        store = local_store(tmp_path)
        _rows(spark, tmp_path / "src", (1, -1), (2, 2))
        lake = {"type": "onelake", "workspace": "ws-guid-1234", "lakehouse": "lh-guid-5678"}
        body = {
            **_body(tmp_path / "src", "unused"),
            "name": "orders",
            "connections": {"lake": lake},
        }
        body["target"] = {"connection": "lake", "table": "orders"}
        execute_thread(spark, Thread.model_validate(body), quarantine_store=store)
        (line,) = quarantine_lines(spark, store)
        assert line["target"].startswith("abfss://ws-guid-1234@")
        assert line["target"].endswith("/Tables/orders")
        assert loaded == [[2]]

    @pytest.mark.parametrize("fails", [False, True])
    def test_rejects_cached_for_the_sample_are_released(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fails: bool
    ) -> None:
        released: list[list[str]] = []
        frames = dataframe_class()
        unpersist = frames.unpersist

        def spy(frame: Any, blocking: bool = False) -> Any:
            released.append(frame.columns)
            return unpersist(frame, blocking)

        def fail(*_: Any) -> None:
            raise OSError("storage is full")

        monkeypatch.setattr(frames, "unpersist", spy)
        if fails:
            monkeypatch.setattr("weevr.operations.quarantine.append_rows", fail)
        _rows(spark, tmp_path / "src", (1, -1), (2, 2))
        thread = _thread(tmp_path / "src", tmp_path / "tgt")
        outcome = pytest.raises(ExecutionError) if fails else contextlib.nullcontext()
        with outcome:
            execute_thread(
                spark, thread, quarantine_store=local_store(tmp_path), capture_samples=True
            )
        assert ["id", "v", "__reasons"] in released

    def test_the_sample_has_the_folder_s_columns(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class _Records:
            def __init__(self, rows: list[Row]) -> None:
                self._rows = rows

            def to_dict(self, _: str) -> list[dict[str, Any]]:
                return [row.asDict() for row in self._rows]

        frames = dataframe_class()
        monkeypatch.setattr(frames, "toPandas", lambda frame: _Records(frame.collect()))
        store = local_store(tmp_path)
        _rows(spark, tmp_path / "src", (1, -1), (2, 2))
        thread = _thread(tmp_path / "src", tmp_path / "tgt")
        result = execute_thread(spark, thread, quarantine_store=store, capture_samples=True)
        assert result.samples is not None
        (sample,) = result.samples["quarantine"]
        (row,) = quarantined(spark, store).collect()
        assert sample == row.asDict()

    def test_saving_rejects_counts_nothing(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        counts: list[int] = []
        frames = dataframe_class()
        count = frames.count
        monkeypatch.setattr(frames, "count", lambda frame: counts.append(1) or count(frame))
        _rows(spark, tmp_path / "src", (1, -1), (2, 2))
        thread = _thread(tmp_path / "src", tmp_path / "tgt")
        execute_thread(spark, thread, quarantine_store=local_store(tmp_path))
        assert counts == []


class TestTheTargetIsLeftAlone:
    """Rows that can't be kept stop the thread before the target is written."""

    @pytest.fixture
    def thread(self, spark: SparkSession, tmp_path: Path) -> Thread:
        _rows(spark, tmp_path / "src", (1, -1), (2, 2))
        return _thread(tmp_path / "src", tmp_path / "tgt")

    def _stopped(self, spark: SparkSession, thread: Thread, store: Any) -> ExecutionError:
        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread, quarantine_store=store)
        assert not delta_table_exists(spark, str(thread.target.path))
        return exc_info.value

    def test_without_a_run_store(self, spark: SparkSession, thread: Thread) -> None:
        error = self._stopped(spark, thread, None)
        assert [d.code for d in error.diagnostics] == ["E134"]
        assert error.thread_name == "orders"

    def test_without_a_run_store_clean_rows_load(
        self, spark: SparkSession, thread: Thread, tmp_path: Path
    ) -> None:
        _rows(spark, tmp_path / "src", (2, 2))
        assert execute_thread(spark, thread).status == "success"

    def test_when_the_folder_cannot_be_written(
        self, spark: SparkSession, thread: Thread, tmp_path: Path
    ) -> None:
        store = local_store(tmp_path)
        assert store.location is not None
        blocked = Path(store.location.quarantine_files)
        blocked.parent.mkdir(parents=True)
        blocked.write_text("in the way")
        error = self._stopped(spark, thread, store)
        assert [d.code for d in error.diagnostics] == ["E135"]
        assert quarantine_lines(spark, store) == []

    def test_when_the_line_cannot_be_written(
        self,
        spark: SparkSession,
        thread: Thread,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fail(*_: Any) -> None:
            raise OSError("storage is full")

        monkeypatch.setattr(quarantine, "append_rows", fail)
        error = self._stopped(spark, thread, local_store(tmp_path))
        assert [d.code for d in error.diagnostics] == ["E135"]

    def test_a_column_named_reasons_stops_only_a_thread_with_rejects(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        store = local_store(tmp_path)
        columns = "id int, v int, __reasons string"
        thread = _thread(tmp_path / "src", tmp_path / "tgt")
        _rows(spark, tmp_path / "src", (2, 2, "mine"), columns=columns)
        assert execute_thread(spark, thread, quarantine_store=store).status == "success"
        _rows(spark, tmp_path / "src", (3, -3, "mine"), columns=columns)
        with pytest.raises(SchemaDriftError) as exc_info:
            execute_thread(spark, thread, quarantine_store=store)
        assert [d.code for d in exc_info.value.diagnostics] == ["E127"]
        assert _ids(spark.read.format("delta").load(str(tmp_path / "tgt")).collect()) == [2]
        assert quarantine_folders(store) == []

    def test_a_store_that_cannot_be_resolved_fails_only_threads_with_rejects(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = write_project(tmp_path / "p.weevr")
        write_document(root / "orders.thread", _body(tmp_path / "src", tmp_path / "tgt"))
        context = Context(spark, str(root), run_store=RunStore(connection="nowhere"))
        _rows(spark, tmp_path / "src", (2, 2))
        assert context.run("orders.thread").status == "success"
        _rows(spark, tmp_path / "src", (1, -1), (3, 3))
        result = context.run("orders.thread")
        assert result.status == "failure"
        (found,) = [d for d in result.diagnostics if d.code == "E134"]
        assert "nowhere" in found.message
        assert _ids(spark.read.format("delta").load(str(tmp_path / "tgt")).collect()) == [2]


@pytest.mark.parametrize(
    ("root", "said"),
    [
        (InMemorySource({"weevr.yaml": project_yaml().encode()}), "held in memory"),
        (RemoteSource("s3a://bucket/sales", MagicMock()), "'s3a://bucket/sales' implies no"),
    ],
    ids=["in-memory", "remote"],
)
def test_the_reason_for_no_run_store_names_the_project_s_root(
    spark: SparkSession, root: Any, said: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    context = Context(spark, str(write_project(tmp_path / "p.weevr")))
    monkeypatch.setattr(context, "_project_root", root)
    found = context._quarantine_store("job-7")
    assert found.location is None and found.correlation_id == "job-7"
    assert found.missing is not None and said in found.missing
    sink = {"kept": RunStoreSinkDeclaration(type="run_store")}
    _, _, (skipped,) = context._run_store_sinks(sink, "execute")
    assert skipped.code == "E122" and said in skipped.message


def test_rejected_rows_load_again_from_their_folder(spark: SparkSession, tmp_path: Path) -> None:
    """The documented recipe: a thread takes the folder as a parquet source."""
    root = write_project(tmp_path / "p.weevr")
    columns = "id int, v int, at timestamp"
    at = dt.datetime(2026, 1, 2, 10, 30, 0, 123456)
    _rows(spark, tmp_path / "src", (1, -1, at), (2, 2, at), columns=columns)
    write_document(root / "orders.thread", _body(tmp_path / "src", tmp_path / "tgt"))
    write_document(
        root / "reload.thread",
        {
            "config_version": "2.0",
            "params": {"folder": {"name": "folder", "type": "string", "required": True}},
            "sources": {"rejected": {"type": "parquet", "path": "${param.folder}"}},
            "steps": [
                {"drop": {"columns": ["__reasons"]}},
                {"derive": {"columns": {"v": "abs(v)"}}},
            ],
            "validations": [POSITIVE],
            "target": {"path": str(tmp_path / "tgt")},
            "write": {"mode": "append"},
        },
    )
    context = Context(spark, str(root))
    assert context.run("orders.thread").status == "success"
    store = context.run_store
    assert store is not None
    (line,) = quarantine_lines(spark, store)

    again = Context(spark, str(root), params={"folder": line["path"]})
    result = again.run("reload.thread")
    assert result.status == "success", result.diagnostics
    loaded = spark.read.format("delta").load(str(tmp_path / "tgt")).orderBy("id").collect()
    assert [tuple(row) for row in loaded] == [(1, 1, at), (2, 2, at)]
    assert len(quarantine_lines(spark, store)) == 1
