"""Run files and execution history in the Run Store, and run files written to OneLake."""

from __future__ import annotations

import json
import re
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from documents import TEST_PROJECT_ID, parts_from_tree, write_document, write_project
from weevr.config.sources import InMemorySource
from weevr.context import Context
from weevr.telemetry.checks import CheckResult, ValidationResultRow
from weevr.telemetry.environment import FabricRunContext, RunEnvironment, SparkRuntime
from weevr.telemetry.history import ExecutionHistoryRow
from weevr.telemetry.sink import CheckResultSink, RunContextInfo
from weevr.telemetry.sinks.file import LocalFileWriter
from weevr.telemetry.sinks.remote_files import HadoopFileWriter, run_files_target
from weevr.telemetry.sinks.rows import row_schema
from weevr.telemetry.sinks.run_store import RunStoreSink, history_schema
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
# The validation_results row, and when the sink writes it
# ---------------------------------------------------------------------------


def _check(**fields: Any) -> CheckResult:
    base: dict[str, Any] = {
        "check_kind": "gate",
        "check_type": "row_count",
        "severity": "warn",
        "status": "failed",
        "blocking": False,
    }
    return CheckResult(**{**base, **fields})


def _info(mode: str = "execute") -> RunContextInfo:
    return RunContextInfo.model_validate(
        {
            "run_id": "r" * 32,
            "trace_id": "r" * 32,
            "mode": mode,
            "config_kind": "thread",
            "config_name": "t",
            "started_at": datetime.now(UTC),
        }
    )


class TestValidationResultRow:
    def test_flattens_a_check_with_its_run(self) -> None:
        summary = RunSummary(
            run_id="r" * 32, config_name="t", config_kind="thread", status="failure"
        )
        check = _check(
            measured_value={"after": 3},
            threshold=5,
            check_columns=["id", "größe"],
            node_kind="thread",
            node_path="t",
        )
        row = ValidationResultRow.from_check(check, summary, project_id=TEST_PROJECT_ID)
        assert (row.run_id, row.project_id, row.config_name) == ("r" * 32, TEST_PROJECT_ID, "t")
        assert (row.measured_value, row.threshold, row.check_columns) == (
            '{"after": 3}',
            "5",
            '["id", "größe"]',
        )
        assert (row.node_path, row.evaluated_at) == ("t", check.evaluated_at)

    def test_a_value_the_check_lacks_stays_null(self) -> None:
        summary = RunSummary(config_name="t", config_kind="thread", status="success")
        row = ValidationResultRow.from_check(
            _check(), summary, project_id=TEST_PROJECT_ID, run_id="x"
        )
        assert (row.run_id, row.measured_value, row.check_columns) == ("x", None, None)

    def test_every_check_field_is_a_column(self) -> None:
        assert set(CheckResult.model_fields) <= set(ValidationResultRow.model_fields)

    def test_every_column_is_nullable(self) -> None:
        assert all(not f.is_required() for f in ValidationResultRow.model_fields.values())
        assert all(field.nullable for field in row_schema(ValidationResultRow).fields)


class TestWrites:
    """What ``close`` attempts, with the writers replaced."""

    @pytest.fixture
    def written(self, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
        """The rows appended, by table name; ``fail`` names the writes that raise."""
        out: dict[str, Any] = {"fail": set()}

        def _append(spark: Any, path: str, rows: Any) -> None:
            table = Path(path).name
            out[table] = list(rows)
            if table in out["fail"]:
                raise RuntimeError(f"{table} failed")

        monkeypatch.setattr("weevr.telemetry.sinks.run_store._append_rows", _append)
        return out

    @staticmethod
    def _sink(tmp_path: Path, mode: str = "execute") -> RunStoreSink:
        spark = MagicMock(spec=SparkSession)
        store = Context(spark, str(write_project(tmp_path / "p.weevr"))).run_store
        assert store is not None
        sink = RunStoreSink(spark, store)
        sink.open(_info(mode))
        return sink

    @staticmethod
    def _summary(mode: Any = "execute") -> RunSummary:
        return RunSummary(config_name="t", config_kind="thread", status="success", mode=mode)

    def test_the_sink_takes_checks(self, tmp_path: Path) -> None:
        assert isinstance(self._sink(tmp_path), CheckResultSink)

    def test_no_checks_no_table(self, tmp_path: Path, written: dict[str, Any]) -> None:
        sink = self._sink(tmp_path)
        assert "validation_results" not in [a.name for a in sink.artifacts()]
        sink.close(self._summary())
        assert "validation_results" not in written
        assert len(written["execution_history"]) == 1

    def test_a_reused_sink_starts_each_run_empty(
        self, tmp_path: Path, written: dict[str, Any]
    ) -> None:
        sink = self._sink(tmp_path)
        sink.receive_check(_check())
        sink.receive_check(_check())
        sink.close(self._summary())
        first_run = written.pop("validation_results")
        assert len(first_run) == 2
        sink.open(_info())
        sink.close(self._summary())
        assert "validation_results" not in written

    @pytest.mark.parametrize("mode", ["validate", "plan", "preview"])
    def test_other_modes_keep_nothing(
        self, tmp_path: Path, written: dict[str, Any], mode: str
    ) -> None:
        sink = self._sink(tmp_path, mode)
        sink.receive_check(_check())
        assert sink.artifacts() == []
        sink.close(self._summary(mode))
        assert written == {"fail": set()}

    @pytest.mark.parametrize(
        ("fail", "first"),
        [
            ({"execution_history"}, "execution_history"),
            ({"validation_results"}, "validation_results"),
            ({"execution_history", "validation_results"}, "execution_history"),
            ({"files", "validation_results"}, "files"),
        ],
    )
    def test_each_write_is_attempted_and_the_first_failure_raised(
        self,
        tmp_path: Path,
        written: dict[str, Any],
        monkeypatch: pytest.MonkeyPatch,
        fail: set[str],
        first: str,
    ) -> None:
        sink = self._sink(tmp_path)
        written["fail"] = fail
        if "files" in fail:

            def _broken(self: Any, summary: Any) -> None:
                raise RuntimeError("files failed")

            monkeypatch.setattr("weevr.telemetry.sinks.file.FileSink.close", _broken)
        sink.receive_check(_check())
        with pytest.raises(RuntimeError) as exc_info:
            sink.close(self._summary())
        assert str(exc_info.value) == f"{first} failed"
        assert {"execution_history", "validation_results"} <= set(written)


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


_RULE = "validations:\n  - name: known\n    expr: v = '{value}'\n    on_failure: {on_failure}\n"
_COUNT = "assertions:\n  - type: row_count\n    min: 1\n"
_GATE = (
    "pre_steps:\n  - type: quality_gate\n    name: hard\n    check: expression\n    expr: 1 = 0\n"
)


def _results_table(root: Path) -> Path:
    return root / ".weevr" / "run_store" / "Tables" / "weevr_test" / "validation_results"


def _results(spark: SparkSession, root: Path) -> list[Any]:
    frame = spark.read.format("delta").load(str(_results_table(root)))
    return frame.orderBy("evaluated_at").collect()


def _add_to_thread(root: Path, text: str) -> None:
    with (root / "t.thread").open("a", encoding="utf-8") as out:
        out.write(text)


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


@pytest.mark.spark
class TestValidationResults:
    def test_a_run_appends_a_row_per_check(self, spark: SparkSession, tmp_path: Path) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        _add_to_thread(root, _RULE.format(value="y", on_failure="warn") + _COUNT)
        result = Context(spark, str(root)).run("t.thread", correlation_id="job-7")

        assert result.status == "success"
        rule, count = _results(spark, root)
        (history,) = _history(spark, root)
        for row in (rule, count):
            assert (row["run_id"], row["project_id"], row["correlation_id"], row["node_path"]) == (
                history["run_id"],
                TEST_PROJECT_ID,
                "job-7",
                "t",
            )
        assert (rule["check_kind"], rule["check_name"], rule["status"], rule["rows_failed"]) == (
            "validation",
            "known",
            "failed",
            1,
        )
        assert (count["check_kind"], count["check_type"], count["status"]) == (
            "assertion",
            "row_count",
            "passed",
        )
        assert result.run_summary is not None
        [table] = [a for a in result.run_summary.artifacts if a.name == "validation_results"]
        assert (table.kind, table.uri) == ("table", str(_results_table(root)))

    @pytest.mark.parametrize(
        ("block", "name"),
        [(_GATE, "hard"), (_RULE.format(value="y", on_failure="abort"), "known")],
        ids=["gate", "aborting_rule"],
    )
    def test_a_stopped_run_writes_the_check_that_stopped_it(
        self, spark: SparkSession, tmp_path: Path, block: str, name: str
    ) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        _add_to_thread(root, block)
        assert Context(spark, str(root)).run("t.thread").status == "failure"
        (row,) = _results(spark, root)
        assert (row["check_name"], row["status"], row["blocking"]) == (name, "failed", True)

    def test_a_run_without_checks_creates_no_table(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        Context(spark, str(root)).run("t.thread")
        assert not _results_table(root).exists()

    def test_runs_append_and_a_dropped_table_comes_back(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        _add_to_thread(root, _COUNT)
        ctx = Context(spark, str(root))
        ctx.run("t.thread")
        ctx.run("t.thread")
        assert len({row["run_id"] for row in _results(spark, root)}) == 2
        shutil.rmtree(_results_table(root))
        ctx.run("t.thread")
        assert len(_results(spark, root)) == 1

    def test_a_table_lacking_a_column_takes_the_append(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        _add_to_thread(root, _COUNT)
        spark.createDataFrame([("old",)], ["run_id"]).write.format("delta").save(
            str(_results_table(root))
        )
        result = Context(spark, str(root)).run("t.thread")
        assert "E120" not in [d.code for d in result._run_time_diagnostics()]
        assert {row["run_id"] == "old": row["status"] for row in _results(spark, root)} == {
            True: None,
            False: "passed",
        }

    def test_a_write_that_fails_leaves_the_run_and_its_history(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        _add_to_thread(root, _COUNT)
        table = _results_table(root)
        table.parent.mkdir(parents=True)
        table.write_text("in the way", encoding="utf-8")
        result = Context(spark, str(root)).run("t.thread")
        assert result.status == "success"
        assert "E120" in [d.code for d in result._run_time_diagnostics()]
        assert len(_history(spark, root)) == 1

    @pytest.mark.parametrize("mode", ["validate", "plan", "preview"])
    def test_other_modes_write_nothing(
        self, spark: SparkSession, tmp_path: Path, mode: str
    ) -> None:
        root = _project(spark, tmp_path, _RUN_STORE)
        _add_to_thread(root, _RULE.format(value="y", on_failure="warn") + _COUNT + _GATE)
        Context(spark, str(root)).run("t.thread", mode=mode)
        assert not (root / ".weevr").exists()
