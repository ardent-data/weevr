"""The delta sink: records and one summary row appended to a configured table."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from documents import write_document, write_project
from weevr.context import Context
from weevr.model.execution import LogLevel
from weevr.telemetry.delta_row import DeltaSinkRow
from weevr.telemetry.record import EventName, TelemetryRecord
from weevr.telemetry.sink import RunContextInfo, TelemetrySink
from weevr.telemetry.sinks.delta import FLUSH_RECORDS, DeltaSink, TargetTableError
from weevr.telemetry.sinks.rows import row_schema
from weevr.telemetry.summary import RunSummary, SummaryError

RUN_ID = "a" * 32
STARTED = datetime(2026, 12, 4, 15, 30, 12, tzinfo=UTC)


def _info() -> RunContextInfo:
    return RunContextInfo(
        run_id=RUN_ID,
        trace_id=RUN_ID,
        mode="execute",
        config_kind="thread",
        config_name="t",
        project_id="p-1",
        started_at=STARTED,
    )


def _record(index: int = 0) -> TelemetryRecord:
    return TelemetryRecord(
        timestamp=STARTED,
        observed_timestamp=STARTED,
        body=f"line {index}",
        attributes={"weevr.index": index},
        trace_id=RUN_ID,
        event_name=EventName.LOG,
    )


def _summary(**overrides: Any) -> RunSummary:
    fields: dict[str, Any] = {
        "run_id": RUN_ID,
        "config_name": "t",
        "config_kind": "thread",
        "status": "success",
    }
    fields.update(overrides)
    return RunSummary.model_validate(fields)


def _rows(spark: SparkSession, path: Path) -> list[Any]:
    return spark.read.format("delta").load(str(path)).collect()


class TestDeltaSinkRow:
    def test_every_column_is_nullable(self) -> None:
        assert all(not f.is_required() for f in DeltaSinkRow.model_fields.values())

    def test_a_record_row_carries_json_text_for_body_and_attributes(self) -> None:
        row = DeltaSinkRow.from_record(_record(2), run_id=RUN_ID, project_id="p-1")
        assert (row.kind, row.run_id, row.project_id) == ("record", RUN_ID, "p-1")
        assert row.body is not None and json.loads(row.body) == "line 2"
        assert row.attributes is not None
        assert json.loads(row.attributes)["weevr.index"] == 2
        assert (row.event_name, row.status) == ("log", None)

    def test_a_record_without_a_body_has_a_null_body(self) -> None:
        record = TelemetryRecord(timestamp=STARTED, event_name=EventName.RUN_STARTED)
        assert DeltaSinkRow.from_record(record).body is None

    def test_a_summary_row_carries_the_outcome(self) -> None:
        summary = _summary(status="failure", error=SummaryError(path="t", code="E103", message="x"))
        row = DeltaSinkRow.from_summary(summary, project_id="p-1")
        assert (row.kind, row.status, row.error_code, row.project_id) == (
            "summary",
            "failure",
            "E103",
            "p-1",
        )
        assert row.event_name is None


@pytest.mark.spark
class TestDeltaSink:
    def test_is_a_telemetry_sink(self, spark: SparkSession, tmp_path: Path) -> None:
        sink = DeltaSink(spark, str(tmp_path / "t"))
        assert isinstance(sink, TelemetrySink)
        assert (sink.name, sink.level) == ("delta", "standard")

    def test_records_buffer_and_append_once_at_close(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        path = tmp_path / "t"
        sink = DeltaSink(spark, str(path), name="tele")
        sink.open(_info())
        for index in range(3):
            sink.emit(_record(index))
        assert not path.exists()

        sink.close(_summary())

        rows = _rows(spark, path)
        assert sorted(r["kind"] for r in rows) == ["record", "record", "record", "summary"]
        assert {r["run_id"] for r in rows} == {RUN_ID}
        assert {r["project_id"] for r in rows} == {"p-1"}
        assert len(list((path / "_delta_log").glob("*.json"))) == 1

    def test_flushes_every_batch_of_records(self, spark: SparkSession, tmp_path: Path) -> None:
        assert FLUSH_RECORDS == 1000
        path = tmp_path / "t"
        sink = DeltaSink(spark, str(path), flush_every=2)
        sink.open(_info())
        for index in range(5):
            sink.emit(_record(index))
        assert len(_rows(spark, path)) == 4

        sink.close(_summary())

        assert len(_rows(spark, path)) == 6

    def test_a_run_appends_to_what_is_there(self, spark: SparkSession, tmp_path: Path) -> None:
        path = tmp_path / "t"
        for _ in range(2):
            sink = DeltaSink(spark, str(path))
            sink.open(_info())
            sink.close(_summary())
        assert len(_rows(spark, path)) == 2

    def test_the_table_schema_follows_the_row_and_is_nullable(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        path = tmp_path / "t"
        sink = DeltaSink(spark, str(path))
        sink.open(_info())
        sink.close(_summary())
        schema = spark.read.format("delta").load(str(path)).schema
        assert schema.fieldNames() == list(DeltaSinkRow.model_fields)
        assert all(field.nullable for field in schema.fields)
        assert schema == row_schema(DeltaSinkRow)

    def test_appends_to_a_table_written_with_fewer_columns(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        path = tmp_path / "t"
        spark.createDataFrame([("record", RUN_ID)], ["kind", "run_id"]).write.format("delta").save(
            str(path)
        )
        sink = DeltaSink(spark, str(path))
        sink.open(_info())
        sink.close(_summary())
        rows = _rows(spark, path)
        assert len(rows) == 2
        assert sorted(r["kind"] for r in rows) == ["record", "summary"]

    def test_appends_to_a_named_table(self, spark: SparkSession) -> None:
        table = "delta_sink_named_table"
        try:
            sink = DeltaSink(spark, table)
            sink.open(_info())
            sink.emit(_record())
            sink.close(_summary())
            assert spark.table(table).count() == 2
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {table}")

    def test_a_failed_write_raises_from_close(self, spark: SparkSession) -> None:
        sink = DeltaSink(spark, "/lakehouse/no_such_lakehouse_mounted/Tables/t")
        sink.open(_info())
        sink.emit(_record())
        with pytest.raises(FileNotFoundError):
            sink.close(_summary())

    def test_a_failed_flush_drops_its_batch_and_the_sink_goes_on(self, spark: SparkSession) -> None:
        sink = DeltaSink(spark, "/lakehouse/no_such_lakehouse_mounted/Tables/t", flush_every=1)
        sink.open(_info())
        for _ in range(2):
            with pytest.raises(FileNotFoundError):
                sink.emit(_record())

    def test_refuses_a_table_that_is_a_target(self, spark: SparkSession, tmp_path: Path) -> None:
        path = tmp_path / "t"
        sink = DeltaSink(spark, str(path), targets=lambda: {str(path)})
        with pytest.raises(TargetTableError):
            sink.open(_info())
        sink.emit(_record())
        sink.close(_summary())
        assert not path.exists()

    def test_an_unrelated_target_does_not_refuse(self, spark: SparkSession, tmp_path: Path) -> None:
        path = tmp_path / "t"
        sink = DeltaSink(spark, str(path), targets=lambda: {str(tmp_path / "other")})
        sink.open(_info())
        sink.close(_summary())
        assert len(_rows(spark, path)) == 1

    def test_a_trailing_slash_is_the_same_table(self, spark: SparkSession, tmp_path: Path) -> None:
        path = tmp_path / "t"
        sink = DeltaSink(spark, f"{path}/", targets=lambda: {str(path)})
        with pytest.raises(TargetTableError):
            sink.open(_info())

    def test_a_failure_computing_the_targets_refuses_the_table(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        path = tmp_path / "t"

        def unresolvable() -> set[str]:
            raise RuntimeError("catalog unavailable")

        sink = DeltaSink(spark, str(path), targets=unresolvable)
        with pytest.raises(RuntimeError):
            sink.open(_info())
        sink.emit(_record())
        sink.close(_summary())
        assert not path.exists()

    def test_a_table_name_in_another_case_is_the_same_table(self, spark: SparkSession) -> None:
        sink = DeltaSink(spark, "Schema.Tele", targets=lambda: {"alias:schema.tele"})
        with pytest.raises(TargetTableError):
            sink.open(_info())

    def test_the_targets_are_read_once_per_open(self, spark: SparkSession, tmp_path: Path) -> None:
        calls: list[int] = []

        def targets() -> set[str]:
            calls.append(1)
            return set()

        sink = DeltaSink(spark, str(tmp_path / "t"), targets=targets)
        sink.open(_info())
        sink.emit(_record())
        sink.close(_summary())
        assert len(calls) == 1

    def test_a_level_below_standard_is_kept(self, spark: SparkSession, tmp_path: Path) -> None:
        sink = DeltaSink(spark, str(tmp_path / "t"), level=LogLevel.DEBUG)
        assert sink.level == "debug"

    def test_an_invalid_level_is_refused(self, spark: SparkSession, tmp_path: Path) -> None:
        with pytest.raises(ValueError):
            DeltaSink(spark, str(tmp_path / "t"), level="loud")


_THREAD = (
    'config_version: "2.0"\nname: t\n'
    'sources:\n  main:\n    type: delta\n    alias: "{source}"\n'
    'target:\n  path: "{target}"\nwrite:\n  mode: overwrite\n'
)


def _project(spark: SparkSession, base: Path, table: Path, target: Path, exports: str = "") -> Path:
    source = base / "tables" / "src"
    spark.createDataFrame([(1, "x")], ["id", "v"]).write.format("delta").save(str(source))
    root = write_project(base / "p.weevr")
    telemetry = f'telemetry:\n  sinks:\n    tele:\n      type: delta\n      table: "{table}"\n'
    with (root / "weevr.yaml").open("a", encoding="utf-8") as out:
        out.write(telemetry)
    write_document(root / "t.thread", _THREAD.format(source=source, target=target) + exports)
    return root


@pytest.mark.spark
class TestDeclaredDeltaSink:
    def test_a_run_appends_its_records_and_summary(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        table = tmp_path / "telemetry_table"
        root = _project(spark, tmp_path, table, tmp_path / "tables" / "out")
        result = Context(spark, str(root)).run("t.thread")

        assert result.status == "success"
        rows = _rows(spark, table)
        kinds = [r["kind"] for r in rows]
        assert kinds.count("summary") == 1
        assert kinds.count("record") > 1
        assert {r["event_name"] for r in rows if r["kind"] == "record"} >= {
            "run_started",
            "run_completed",
        }

    def test_a_table_that_is_a_target_is_refused_and_the_run_unaffected(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        table = tmp_path / "tables" / "out"
        root = _project(spark, tmp_path, table, table)
        result = Context(spark, str(root)).run("t.thread")

        assert result.status == "success"
        assert "E120" in [d.code for d in result._run_time_diagnostics()]
        assert "kind" not in spark.read.format("delta").load(str(table)).columns

    def test_a_failing_write_is_isolated(self, spark: SparkSession, tmp_path: Path) -> None:
        blocker = tmp_path / "blocker"
        blocker.write_text("not a folder", encoding="utf-8")
        root = _project(spark, tmp_path, blocker / "t", tmp_path / "tables" / "out")
        result = Context(spark, str(root)).run("t.thread")
        assert result.status == "success"
        assert "E120" in [d.code for d in result._run_time_diagnostics()]

    def test_a_table_that_is_an_export_is_refused(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        table = tmp_path / "exported"
        exports = f'exports:\n  - name: copy\n    type: delta\n    path: "{table}"\n'
        root = _project(spark, tmp_path, table, tmp_path / "tables" / "out", exports)
        result = Context(spark, str(root)).run("t.thread")

        assert result.status == "success"
        assert "E120" in [d.code for d in result._run_time_diagnostics()]
        assert "kind" not in spark.read.format("delta").load(str(table)).columns
