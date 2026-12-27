"""Saving rejected rows: a Parquet folder per set and a line in the ``quarantine`` table."""

from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from documents import TEST_PROJECT_ID
from quarantine_store import local_store, quarantine_folders, quarantine_lines
from weevr.config.run_store import RunStoreLocation, TableLocation
from weevr.errors import ExecutionError, SchemaDriftError
from weevr.operations import quarantine
from weevr.operations.quarantine import QuarantineStore, Rejects, save_rejects
from weevr.telemetry.quarantine import QuarantineReason
from weevr.telemetry.sinks.rows import append_rows

ONE_REASON = "array(named_struct('name', 'positive', 'detail', 'v > 0')) AS __reasons"


def _rejects(frame: DataFrame, rows: int = 1) -> Rejects:
    return Rejects(
        frame=frame,
        kind="rule",
        rows=rows,
        reasons=(QuarantineReason(name="positive", rows=rows, severity="error"),),
    )


def _save(spark: SparkSession, store: QuarantineStore | None, rejects: Rejects) -> str:
    return save_rejects(
        spark, store, rejects, thread="orders", target="lake.orders", audit_run_id="audit-1"
    )


@pytest.mark.spark
class TestSaveRejects:
    def test_the_line_describes_the_folder(self, spark: SparkSession, tmp_path: Path) -> None:
        store = replace(local_store(tmp_path), correlation_id="job-7")
        folder = _save(spark, store, _rejects(spark.sql(f"SELECT 1 id, -5 v, {ONE_REASON}")))

        (line,) = quarantine_lines(spark, store)
        assert line["path"] == folder
        assert [str(path) for path in quarantine_folders(store)] == [folder]
        assert (line["run_id"], line["audit_run_id"]) == ("audit-1", "audit-1")
        assert (line["correlation_id"], line["node_path"]) == ("job-7", "orders")
        assert (line["project_id"], line["project_name"]) == (TEST_PROJECT_ID, "test")
        assert (line["thread"], line["target"], line["kind"]) == ("orders", "lake.orders", "rule")
        assert line["rows"] == 1
        assert json.loads(line["reasons"]) == [{"name": "positive", "rows": 1, "severity": "error"}]
        saved = spark.read.parquet(folder)
        described = StructType.fromJson(json.loads(line["row_schema"]))
        assert described.simpleString() == saved.schema.simpleString()

    def test_every_type_comes_back_the_same(self, spark: SparkSession, tmp_path: Path) -> None:
        frame = spark.sql(
            "SELECT 1 id, null always_null, array(null) nulls, "
            "named_struct('x', null, 'y', 1) part, "
            "timestamp'2026-01-02 10:30:00.123456' at, date'1500-01-01' day, "
            f"cast(1.10 as decimal(38, 10)) amount, X'00FF' raw, double('NaN') ratio, {ONE_REASON}"
        )
        folder = _save(spark, local_store(tmp_path), _rejects(frame))
        saved = spark.read.parquet(folder)
        assert saved.dtypes == frame.dtypes
        assert str(saved.collect()) == str(frame.collect())

    def test_each_write_gets_a_folder_of_its_own(self, spark: SparkSession, tmp_path: Path) -> None:
        store = local_store(tmp_path)
        rejects = _rejects(spark.sql(f"SELECT 1 id, {ONE_REASON}"))
        assert _save(spark, store, rejects) != _save(spark, store, rejects)
        assert len(quarantine_folders(store)) == len(quarantine_lines(spark, store)) == 2

    def test_an_existing_folder_is_never_replaced(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = local_store(tmp_path)
        monkeypatch.setattr(quarantine, "_folder_name", lambda *_: "taken")
        folder = _save(spark, store, _rejects(spark.sql(f"SELECT 1 id, {ONE_REASON}")))
        with pytest.raises(ExecutionError) as exc_info:
            _save(spark, store, _rejects(spark.sql(f"SELECT 2 id, {ONE_REASON}")))
        assert [d.code for d in exc_info.value.diagnostics] == ["E135"]
        assert [row["id"] for row in spark.read.parquet(folder).collect()] == [1]
        assert len(quarantine_lines(spark, store)) == 1

    def test_a_table_that_cannot_be_written_is_e135(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def fail(*_: Any) -> None:
            raise OSError("storage is full")

        monkeypatch.setattr(quarantine, "append_rows", fail)
        with pytest.raises(ExecutionError, match="storage is full") as exc_info:
            _save(
                spark,
                local_store(tmp_path),
                _rejects(spark.sql(f"SELECT 1 id, {ONE_REASON}")),
            )
        assert [d.code for d in exc_info.value.diagnostics] == ["E135"]

    def test_a_column_named_like_ours_is_refused(self, spark: SparkSession, tmp_path: Path) -> None:
        store = local_store(tmp_path)
        frame = spark.sql(f"SELECT 1 id, 'mine' AS __REASONS, {ONE_REASON}")
        with pytest.raises(SchemaDriftError) as exc_info:
            _save(spark, store, _rejects(frame))
        (found,) = exc_info.value.diagnostics
        assert (found.code, found.expected) == ("E127", ("__REASONS",))
        assert quarantine_folders(store) == []

    def test_threads_that_create_the_table_together_all_get_their_line(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = local_store(tmp_path)
        barrier = threading.Barrier(3)
        started = threading.local()

        def together(*args: Any) -> None:
            if not getattr(started, "yes", False):
                started.yes = True
                barrier.wait(timeout=60)
            append_rows(*args)

        monkeypatch.setattr(quarantine, "append_rows", together)
        frame = spark.sql(f"SELECT 1 id, {ONE_REASON}")
        with ThreadPoolExecutor(3) as pool:
            folders = list(pool.map(lambda _: _save(spark, store, _rejects(frame)), range(3)))
        assert {line["path"] for line in quarantine_lines(spark, store)} == set(folders)
        assert len(set(folders)) == 3


class TestNoRunStore:
    @pytest.mark.parametrize(
        ("store", "said"),
        [
            (None, "no Run Store"),
            (QuarantineStore(None, missing="connection 'lake' is not declared"), "'lake'"),
        ],
    )
    def test_e134_says_why_and_how_to_set_one(
        self, store: QuarantineStore | None, said: str
    ) -> None:
        frame = MagicMock(spec=DataFrame, columns=["id", "__reasons"])
        with pytest.raises(ExecutionError) as exc_info:
            _save(MagicMock(spec=SparkSession), store, _rejects(frame, rows=2))
        (found,) = exc_info.value.diagnostics
        assert found.code == "E134"
        assert said in found.message and "2 rows" in found.message
        assert found.hint is not None and "run_store" in found.hint


class TestPaths:
    """Where the folder and the table go, with the writes replaced."""

    LAKE = "abfss://ws@onelake.dfs.fabric.microsoft.com/lake"

    @staticmethod
    def _location(base: str) -> RunStoreLocation:
        location = local_store(Path("/work")).location
        assert location is not None
        table = TableLocation("quarantine", f"{base}/Tables/weevr_test/quarantine", None)
        return replace(
            location,
            base=base,
            tables=MappingProxyType({"quarantine": table}),
            quarantine_files=f"{base}/Files/weevr_test/quarantine",
        )

    def _written(
        self, monkeypatch: pytest.MonkeyPatch, base: str, conf: dict[str, str]
    ) -> tuple[str, str]:
        tables: list[str] = []
        monkeypatch.setattr(quarantine, "append_rows", lambda _, path, rows: tables.append(path))
        spark = MagicMock(spec=SparkSession)
        spark.conf.get.side_effect = lambda key, default=None: conf.get(key, default)
        frame = MagicMock(spec=DataFrame, columns=["id", "__reasons"])
        frame.schema.json.return_value = "{}"
        folder = _save(spark, QuarantineStore(self._location(base)), _rejects(frame))
        frame.write.mode.assert_called_once_with("error")
        frame.write.mode.return_value.parquet.assert_called_once_with(folder)
        return folder, tables[0]

    def test_a_onelake_store_is_written_by_its_uri(self, monkeypatch: pytest.MonkeyPatch) -> None:
        folder, table = self._written(monkeypatch, self.LAKE, {})
        assert folder.startswith(f"{self.LAKE}/Files/weevr_test/quarantine/")
        assert table == f"{self.LAKE}/Tables/weevr_test/quarantine"

    def test_the_default_lakehouse_is_written_by_its_uri(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conf = {"trident.workspace.id": "w-1", "trident.lakehouse.id": "l-1"}
        folder, table = self._written(monkeypatch, "/lakehouse/default", conf)
        root = "abfss://w-1@onelake.dfs.fabric.microsoft.com/l-1"
        assert folder.startswith(f"{root}/Files/weevr_test/quarantine/")
        assert table == f"{root}/Tables/weevr_test/quarantine"

    def test_an_unmounted_lakehouse_is_e135(self, monkeypatch: pytest.MonkeyPatch) -> None:
        with pytest.raises(ExecutionError, match="No lakehouse is mounted") as exc_info:
            self._written(monkeypatch, "/lakehouse/default", {})
        assert [d.code for d in exc_info.value.diagnostics] == ["E135"]

    def test_the_folder_name_is_safe_for_any_thread_name(self) -> None:
        name = quarantine._folder_name("sales/öst orders", "rule")
        assert "/" not in name and " " not in name


class TestConflictRetry:
    def _append(self, monkeypatch: pytest.MonkeyPatch, failures: list[Exception]) -> int:
        calls: list[int] = []

        def append(*_: Any) -> None:
            calls.append(1)
            if failures:
                raise failures.pop(0)

        monkeypatch.setattr(quarantine, "append_rows", append)
        monkeypatch.setattr("weevr.operations.quarantine.time.sleep", lambda _: None)
        quarantine._append_line(MagicMock(spec=SparkSession), "/t", MagicMock())
        return len(calls)

    def test_a_conflicting_commit_is_tried_again(self, monkeypatch: pytest.MonkeyPatch) -> None:
        conflict = RuntimeError("io.delta.exceptions.ProtocolChangedException: changed")
        assert self._append(monkeypatch, [conflict, conflict]) == 3

    def test_any_other_failure_is_not(self, monkeypatch: pytest.MonkeyPatch) -> None:
        failures: list[Exception] = [OSError("storage is full"), OSError("not reached")]
        with pytest.raises(OSError, match="storage is full"):
            self._append(monkeypatch, failures)
        assert len(failures) == 1

    def test_it_gives_up(self, monkeypatch: pytest.MonkeyPatch) -> None:
        conflicts: list[Exception] = [
            RuntimeError("io.delta.exceptions.MetadataChangedException") for _ in range(20)
        ]
        with pytest.raises(RuntimeError, match="MetadataChanged"):
            self._append(monkeypatch, conflicts)
