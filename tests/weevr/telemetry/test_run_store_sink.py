"""Run files and execution history in the Run Store, and run files written to OneLake."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from documents import TEST_PROJECT_ID, parts_from_tree, write_document, write_project
from weevr.config.sources import InMemorySource
from weevr.context import Context
from weevr.telemetry.environment import FabricRunContext, RunEnvironment, SparkRuntime
from weevr.telemetry.history import ExecutionHistoryRow
from weevr.telemetry.sinks.file import LocalFileWriter
from weevr.telemetry.sinks.remote_files import HadoopFileWriter, run_files_target
from weevr.telemetry.sinks.run_store import history_schema
from weevr.telemetry.summary import RunSummary, RunTotals, SummaryError

OTHER_PROJECT = "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b"


# ---------------------------------------------------------------------------
# The execution_history row
# ---------------------------------------------------------------------------


class TestExecutionHistoryRow:
    def test_flattens_the_summary(self) -> None:
        summary = RunSummary(
            run_id="r" * 32,
            config_name="t",
            config_kind="thread",
            status="failure",
            totals=RunTotals(threads=1, threads_failed=1, rows_read=5),
            error=SummaryError(path="t", code="E103", message="boom"),
            environment=RunEnvironment(
                spark=SparkRuntime(spark_version="4.1.1"),
                fabric=FabricRunContext(workspace_id="ws"),
            ),
        )
        row = ExecutionHistoryRow.from_summary(
            summary, project_id=TEST_PROJECT_ID, run_files="/runs/x"
        )
        assert (row.project_id, row.run_id, row.status) == (TEST_PROJECT_ID, "r" * 32, "failure")
        assert (row.threads_failed, row.rows_read, row.error_code) == (1, 5, "E103")
        assert (row.spark_version, row.fabric_workspace_id) == ("4.1.1", "ws")
        assert row.run_files == "/runs/x"

    def test_a_run_without_a_tree_takes_the_given_run_id(self) -> None:
        summary = RunSummary(config_name="t", config_kind="thread", status="failure")
        row = ExecutionHistoryRow.from_summary(summary, project_id=TEST_PROJECT_ID, run_id="x")
        assert row.run_id == "x"
        assert row.spark_version is None

    def test_every_column_is_nullable(self) -> None:
        assert all(not f.is_required() for f in ExecutionHistoryRow.model_fields.values())

    def test_spark_schema_follows_the_row(self) -> None:
        schema = history_schema()
        assert schema.fieldNames() == list(ExecutionHistoryRow.model_fields)
        assert all(field.nullable for field in schema.fields)
        types = {f.name: f.dataType.typeName() for f in schema.fields}
        assert (types["started_at"], types["rows_read"], types["duration_ms"]) == (
            "timestamp",
            "long",
            "double",
        )
        assert (types["native_enabled"], types["project_id"]) == ("boolean", "string")


# ---------------------------------------------------------------------------
# Where run files go, and how
# ---------------------------------------------------------------------------


def _fabric_spark() -> Any:
    spark = MagicMock(spec=SparkSession)
    confs = {"trident.workspace.id": "ws-id", "trident.lakehouse.id": "lh-id"}
    spark.conf.get.side_effect = lambda key, default=None: confs.get(key, default)
    return spark


class TestRunFilesTarget:
    def test_a_local_path_is_written_locally(self, tmp_path: Path) -> None:
        path, writer = run_files_target(MagicMock(spec=SparkSession), str(tmp_path))
        assert (path, type(writer)) == (str(tmp_path), LocalFileWriter)

    @pytest.mark.parametrize(
        "path",
        ["abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/runs", "Files/runs", "file:/x"],
    )
    def test_uris_and_relative_paths_go_through_hadoop(self, path: str) -> None:
        resolved, writer = run_files_target(MagicMock(spec=SparkSession), path)
        assert (resolved, type(writer)) == (path, HadoopFileWriter)

    def test_the_default_lakehouse_is_written_by_its_abfss_path(self) -> None:
        path, writer = run_files_target(_fabric_spark(), "/lakehouse/default/Files/weevr_p/runs")
        assert path == "abfss://ws-id@onelake.dfs.fabric.microsoft.com/lh-id/Files/weevr_p/runs"
        assert isinstance(writer, HadoopFileWriter)


def _fake_hadoop(*, rename: bool, exists: bool) -> tuple[Any, Any]:
    spark = MagicMock()
    fs = MagicMock()
    fs.exists.return_value = exists
    fs.rename.return_value = rename
    spark._jvm.org.apache.hadoop.fs.Path.return_value.getFileSystem.return_value = fs
    return spark, fs


class TestHadoopFileWriterProtocol:
    def test_an_existing_file_is_deleted_before_the_rename(self) -> None:
        spark, fs = _fake_hadoop(rename=True, exists=True)
        HadoopFileWriter(spark).write("abfss://ws@h/lh/Files/x.json", b"{}")
        assert fs.create.called
        assert fs.delete.called
        assert fs.rename.called

    def test_a_refused_rename_raises(self) -> None:
        spark, _ = _fake_hadoop(rename=False, exists=False)
        with pytest.raises(OSError):
            HadoopFileWriter(spark).write("abfss://ws@h/lh/Files/x.json", b"{}")

    def test_a_failed_write_removes_the_temporary_file(self) -> None:
        spark, fs = _fake_hadoop(rename=True, exists=False)
        fs.create.return_value.write.side_effect = RuntimeError("stream broke")
        with pytest.raises(RuntimeError):
            HadoopFileWriter(spark).write("abfss://ws@h/lh/Files/x.json", b"{}")
        assert fs.delete.called
        assert not fs.rename.called

    def test_a_large_document_is_written_in_slices(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("weevr.telemetry.sinks.remote_files.WRITE_CHUNK_BYTES", 4)
        spark, fs = _fake_hadoop(rename=True, exists=False)
        HadoopFileWriter(spark).write("abfss://ws@h/lh/Files/x.json", b"0123456789")
        slices = [bytes(c.args[0]) for c in fs.create.return_value.write.call_args_list]
        assert slices == [b"0123", b"4567", b"89"]


# ---------------------------------------------------------------------------
# Spark: the Hadoop writer on the local filesystem, and runs through Context
# ---------------------------------------------------------------------------


@pytest.mark.spark
class TestHadoopFileWriter:
    def test_writes_and_replaces(self, spark: SparkSession, tmp_path: Path) -> None:
        target = tmp_path / "deep" / "file.json"
        writer = HadoopFileWriter(spark)
        writer.write(target.as_uri(), b"one")
        writer.write(target.as_uri(), b"two")
        assert target.read_bytes() == b"two"
        assert [p.name for p in target.parent.iterdir() if not p.name.endswith(".crc")] == [
            "file.json"
        ]


_THREAD = (
    'config_version: "2.0"\nname: t\n'
    'sources:\n  main:\n    type: delta\n    alias: "{source}"\n'
    'target:\n  path: "{target}"\nwrite:\n  mode: overwrite\n'
)


def _project(
    spark: SparkSession, base: Path, telemetry: str, *, source_exists: bool = True
) -> Path:
    source = base / "tables" / "src"
    if source_exists:
        spark.createDataFrame([(1, "x")], ["id", "v"]).write.format("delta").save(str(source))
    root = write_project(base / "p.weevr")
    with (root / "weevr.yaml").open("a", encoding="utf-8") as out:
        out.write(telemetry)
    write_document(root / "t.thread", _THREAD.format(source=source, target=base / "tables" / "out"))
    return root


_RUN_STORE = "telemetry:\n  sinks:\n    store:\n      type: run_store\n"


def _history(spark: SparkSession, root: Path) -> list[Any]:
    path = root / ".weevr" / "run_store" / "Tables" / "weevr_test" / "execution_history"
    return spark.read.format("delta").load(str(path)).collect()


def _run_folders(root: Path) -> list[Path]:
    runs = root / ".weevr" / "run_store" / "Files" / "weevr_test" / "runs"
    return sorted(runs.iterdir())


@pytest.mark.spark
class TestRunStoreSink:
    def test_an_execute_run_writes_files_and_one_history_row(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        result = Context(spark, str(root)).run("t.thread")

        assert result.status == "success"
        (folder,) = _run_folders(root)
        summary = result.run_summary
        assert summary is not None and summary.run_id is not None
        assert re.fullmatch(rf"\d{{8}}T\d{{6}}Z_{summary.run_id}", folder.name)
        assert sorted(p.name for p in folder.iterdir()) == ["run-summary.json", "telemetry.json"]
        written = json.loads((folder / "run-summary.json").read_text(encoding="utf-8"))
        assert written["run_id"] == summary.run_id
        assert [(a.kind, a.name) for a in summary.artifacts] == [
            ("file", "run-summary.json"),
            ("file", "telemetry.json"),
            ("table", "execution_history"),
        ]
        (row,) = _history(spark, root)
        assert (row["project_id"], row["run_id"], row["status"]) == (
            TEST_PROJECT_ID,
            summary.run_id,
            "success",
        )
        assert row["run_files"] == str(folder)

    def test_every_run_appends_a_row(self, spark: SparkSession, tmp_path: Path) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        ctx = Context(spark, str(root))
        ctx.run("t.thread")
        ctx.run("t.thread")
        assert len(_history(spark, root)) == 2
        assert len(_run_folders(root)) == 2

    def test_a_failed_run_still_writes_files_and_the_row(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = _project(spark, tmp_path, _RUN_STORE, source_exists=False)
        result = Context(spark, str(root)).run("t.thread")

        assert result.status == "failure"
        (folder,) = _run_folders(root)
        written = json.loads((folder / "run-summary.json").read_text(encoding="utf-8"))
        assert written["status"] == "failure"
        (row,) = _history(spark, root)
        assert (row["status"], row["project_id"]) == ("failure", TEST_PROJECT_ID)

    def test_other_modes_write_nothing(self, spark: SparkSession, tmp_path: Path) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        result = Context(spark, str(root)).run("t.thread", mode="validate")
        assert result.status == "success"
        assert not (root / ".weevr").exists()

    def test_a_file_sink_defaults_to_the_run_store(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = _project(spark, tmp_path, "telemetry:\n  sinks:\n    files:\n      type: file\n")
        result = Context(spark, str(root)).run("t.thread")
        (folder,) = _run_folders(root)
        assert sorted(p.name for p in folder.iterdir()) == ["run-summary.json", "telemetry.json"]
        assert result.run_summary is not None
        assert [a.kind for a in result.run_summary.artifacts] == ["file", "file"]

    def test_a_file_sink_with_a_path(self, spark: SparkSession, tmp_path: Path) -> None:
        out = tmp_path / "out"
        telemetry = f'telemetry:\n  sinks:\n    files:\n      type: file\n      path: "{out}"\n'
        root = _project(spark, tmp_path, telemetry)
        Context(spark, str(root)).run("t.thread")
        (folder,) = out.iterdir()
        assert (folder / "telemetry.json").is_file()

    def test_an_unwritable_path_is_isolated(self, spark: SparkSession, tmp_path: Path) -> None:
        blocker = tmp_path / "blocker"
        blocker.write_text("not a folder", encoding="utf-8")
        telemetry = f'telemetry:\n  sinks:\n    files:\n      type: file\n      path: "{blocker}"\n'
        root = _project(spark, tmp_path, telemetry)
        result = Context(spark, str(root)).run("t.thread")
        assert result.status == "success"
        assert "E120" in [d.code for d in result._run_time_diagnostics()]

    def test_no_run_store_skips_run_files_once(self, spark: SparkSession, tmp_path: Path) -> None:
        both = (
            "telemetry:\n  sinks:\n    store:\n      type: run_store\n"
            "    files:\n      type: file\n"
        )
        root = _project(spark, tmp_path, both)
        ctx = Context(spark, InMemorySource(parts_from_tree(root)))
        result = ctx.run("t.thread")
        assert result.status == "success"
        codes = [d.code for d in result._run_time_diagnostics()]
        assert codes.count("E122") == 1
        assert "E120" not in codes
        assert result.run_summary is not None
        assert result.run_summary.artifacts == []

    def test_validate_flags_a_store_holding_another_project(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = _project(spark, tmp_path, "")
        table = root / ".weevr" / "run_store" / "Tables" / "weevr_test" / "execution_history"
        row = ExecutionHistoryRow(project_id=OTHER_PROJECT, started_at=datetime.now(UTC))
        spark.createDataFrame([tuple(row.model_dump().values())], history_schema()).write.format(
            "delta"
        ).save(str(table))

        result = Context(spark, str(root)).run("t.thread", mode="validate")
        assert "S201" in [d.code for d in result.diagnostics]

    def test_validate_accepts_a_store_of_this_project(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        ctx = Context(spark, str(root))
        ctx.run("t.thread")
        result = ctx.run("t.thread", mode="validate")
        assert "S201" not in [d.code for d in result.diagnostics]
