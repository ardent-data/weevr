"""The run environment: what each run records about where and as whom it ran.

The reader is tested against a stub session (a dict-backed ``spark.conf``)
and a stub ``notebookutils`` module; outside Fabric ``notebookutils`` does
not import and every Fabric field reads null. A session that raises on every
read must still yield an environment.
"""

from __future__ import annotations

import logging
import sys
import types
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import SparkSession

from documents import write_document, write_project
from telemetry_attributes import attribute_problems
from weevr.context import Context
from weevr.engine.environment import (
    CURATED_SPARK_CONF,
    RunEnvironmentRecorder,
    read_ansi,
    read_environment,
)
from weevr.model.execution import LogLevel
from weevr.model.telemetry import TelemetryConfig
from weevr.result import ExecutionMode, RunResult
from weevr.telemetry.attributes import attribute_spec
from weevr.telemetry.environment import RunEnvironment, RunUser
from weevr.telemetry.record import AttributeTier, EventName, TelemetryRecord
from weevr.telemetry.redaction import REDACTED
from weevr.telemetry.sink import RunContextInfo, identity_attributes
from weevr.telemetry.summary import RunSummary

FABRIC_CONF = {
    "spark.app.id": "application_1_0001",
    "spark.synapse.vhd.name": "13d8619272c233.vhd",
    "spark.native.enabled": "true",
    "spark.fabric.resourceProfile": "writeHeavy",
    "spark.sql.ansi.enabled": "false",
    "spark.driver.cores": "8",
    "spark.driver.memory": "56g",
    "spark.executor.instances": "2",
    "spark.executor.cores": "8",
    "spark.executor.memory": "56g",
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.minExecutors": "1",
    "spark.dynamicAllocation.maxExecutors": "9",
    "spark.task.cpus": "1",
    "spark.sql.shuffle.partitions": "200",
    "spark.microsoft.delta.optimizeWrite.enabled": "true",
    "spark.custom.setting": "on",
    "fs.azure.account.key.lake.dfs.core.windows.net": "s3cr3t-value",
    "spark.driver.extraJavaOptions": "-Xmx4g -Dpassword=hunter2 -Duser.timezone=UTC",
    "spark.synapse.diagnostic.emitter.a.connectionString": (
        "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=root;SharedAccessKey=abc"
    ),
    "spark.synapse.diagnostic.emitter.b.endpoint": "https://u:pw@host.example/ingest",
}


class NoSuchElementException(Exception):  # noqa: N818 - Spark's name
    """What Spark raises for an unset setting."""


RUNTIME_CONTEXT = {
    "activityId": "act-1",
    "currentNotebookId": "item-1",
    "currentNotebookName": "nb_orders",
    "currentRunId": None,
    "currentWorkspaceId": "ws-1",
    "currentWorkspaceName": "Sales",
    "isForInteractive": True,
    "isForPipeline": False,
    "parentRunId": None,
    "rootRunId": None,
    "userId": "user-1",
    "userName": "Ada Lovelace",
}


class _Conf:
    """A dict-backed ``spark.conf``: ``get`` raises for unset keys, like Spark's."""

    def __init__(self, values: dict[str, str]) -> None:
        self.values = dict(values)

    def get(self, key: str, *default: Any) -> str:
        if key in self.values:
            return self.values[key]
        if default:
            return default[0]
        raise NoSuchElementException(key)

    def set(self, key: str, value: str) -> None:
        self.values[key] = value

    @property
    def getAll(self) -> dict[str, str]:  # noqa: N802 - Spark's name
        return dict(self.values)


class _Session:
    """A stub session: its conf, its version, and no SparkContext."""

    def __init__(self, conf: dict[str, str] | None = None) -> None:
        self.conf = _Conf(conf if conf is not None else FABRIC_CONF)
        self.version = "4.1.1"

    @property
    def sparkContext(self) -> Any:  # noqa: N802 - Spark's name
        raise RuntimeError("no SparkContext under Spark Connect")


class _Broken:
    """A session whose every read raises."""

    def __getattr__(self, name: str) -> Any:
        raise RuntimeError(f"session gone: {name}")


def _notebookutils(context: dict[str, Any]) -> types.ModuleType:
    module = types.ModuleType("notebookutils")
    module.runtime = types.SimpleNamespace(context=context)  # type: ignore[attr-defined]
    return module


@pytest.fixture
def in_fabric(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Make ``notebookutils`` importable, holding a copy of the runtime context."""
    context = dict(RUNTIME_CONTEXT)
    monkeypatch.setitem(sys.modules, "notebookutils", _notebookutils(context))
    return context


@pytest.fixture
def outside_fabric(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make ``notebookutils`` fail to import, as it does outside Fabric."""
    monkeypatch.setitem(sys.modules, "notebookutils", None)


# ---------------------------------------------------------------------------
# The reader
# ---------------------------------------------------------------------------


class TestReadEnvironment:
    def test_records_the_spark_and_runtime_facts(self, in_fabric: dict[str, Any]) -> None:
        env = read_environment(_Session())
        spark = env.spark
        assert spark.application_id == "application_1_0001"
        assert spark.spark_version == "4.1.1"
        assert spark.python_version == ".".join(map(str, sys.version_info[:3]))
        assert spark.image == "13d8619272c233.vhd"
        assert spark.native_enabled is True
        assert spark.resource_profile == "writeHeavy"
        assert spark.ansi_enabled_at_start is False
        assert spark.ansi_enabled_at_end is None

    def test_records_the_fabric_run_context(self, in_fabric: dict[str, Any]) -> None:
        fabric = read_environment(_Session()).fabric
        assert (fabric.workspace_id, fabric.workspace_name) == ("ws-1", "Sales")
        assert (fabric.item_id, fabric.item_name) == ("item-1", "nb_orders")
        assert (fabric.is_for_interactive, fabric.is_for_pipeline) == (True, False)
        assert fabric.activity_id == "act-1"
        assert (fabric.current_run_id, fabric.parent_run_id, fabric.root_run_id) == (
            None,
            None,
            None,
        )

    def test_records_pipeline_run_ids_and_string_flags(self, in_fabric: dict[str, Any]) -> None:
        in_fabric.update(
            currentRunId="run-3",
            parentRunId="run-2",
            rootRunId="run-1",
            isForInteractive="false",
            isForPipeline="true",
        )
        fabric = read_environment(_Session()).fabric
        assert (fabric.current_run_id, fabric.parent_run_id, fabric.root_run_id) == (
            "run-3",
            "run-2",
            "run-1",
        )
        assert (fabric.is_for_interactive, fabric.is_for_pipeline) == (False, True)

    def test_an_empty_name_reads_null(self, in_fabric: dict[str, Any]) -> None:
        in_fabric["currentNotebookName"] = ""  # a Spark Job Definition's
        assert read_environment(_Session()).fabric.item_name is None

    def test_trident_confs_are_the_fallback_for_ids(self, in_fabric: dict[str, Any]) -> None:
        for key in ("currentWorkspaceId", "currentNotebookId", "activityId"):
            del in_fabric[key]
        conf = {
            **FABRIC_CONF,
            "trident.workspace.id": "ws-t",
            "trident.artifact.id": "item-t",
            "trident.activity.id": "act-t",
        }
        fabric = read_environment(_Session(conf)).fabric
        assert (fabric.workspace_id, fabric.item_id, fabric.activity_id) == (
            "ws-t",
            "item-t",
            "act-t",
        )

    def test_the_runtime_context_wins_over_trident(self, in_fabric: dict[str, Any]) -> None:
        conf = {**FABRIC_CONF, "trident.workspace.id": "ws-t"}
        assert read_environment(_Session(conf)).fabric.workspace_id == "ws-1"

    def test_records_executor_sizing(self, in_fabric: dict[str, Any]) -> None:
        sizing = read_environment(_Session()).sizing
        assert (sizing.driver_cores, sizing.driver_memory) == ("8", "56g")
        assert (sizing.executor_instances, sizing.executor_cores, sizing.executor_memory) == (
            "2",
            "8",
            "56g",
        )
        assert sizing.dynamic_allocation_enabled == "true"
        assert sizing.dynamic_allocation_min_executors == "1"
        assert sizing.dynamic_allocation_max_executors == "9"
        assert sizing.task_cpus == "1"

    def test_records_the_user_from_the_runtime_context(self, in_fabric: dict[str, Any]) -> None:
        assert read_environment(_Session()).user == RunUser(id="user-1", name="Ada Lovelace")

    def test_user_identity_off_records_no_user(self, in_fabric: dict[str, Any]) -> None:
        assert read_environment(_Session(), user_identity=False).user is None

    def test_outside_fabric_the_fabric_fields_and_user_read_null(
        self, outside_fabric: None
    ) -> None:
        env = read_environment(_Session({}))
        assert env.fabric.model_dump() == dict.fromkeys(env.fabric.model_dump())
        assert env.user is None
        assert env.spark.image is None
        assert env.spark.native_enabled is None
        assert env.sizing.model_dump() == dict.fromkeys(env.sizing.model_dump())

    def test_a_session_that_raises_on_every_read_still_yields_an_environment(
        self, in_fabric: dict[str, Any]
    ) -> None:
        env = read_environment(_Broken(), spark_conf=["spark.custom.setting"], conf_dump=True)
        assert env.spark.application_id is None
        assert env.spark.spark_version is None
        assert env.spark.ansi_enabled_at_start is None
        assert set(env.spark_conf.values()) == {None}
        assert env.spark_conf_dump == {}
        assert env.fabric.workspace_id == "ws-1"  # the runtime context still reads

    def test_a_raising_runtime_context_reads_null(self, monkeypatch: pytest.MonkeyPatch) -> None:
        module = types.ModuleType("notebookutils")
        module.runtime = _Broken()  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "notebookutils", module)
        env = read_environment(_Session())
        assert env.fabric.workspace_id is None
        assert env.user is None

    def test_a_mock_session_reads_null_not_mocks(self, outside_fabric: None) -> None:
        env = read_environment(MagicMock(spec=SparkSession), conf_dump=True)
        assert env.spark.spark_version is None
        assert set(env.spark_conf.values()) == {None}
        assert env.spark_conf_dump == {}


class TestCuratedSparkConf:
    def test_the_curated_set_is_a_constant_of_setting_names(self) -> None:
        assert isinstance(CURATED_SPARK_CONF, tuple)
        assert len(set(CURATED_SPARK_CONF)) == len(CURATED_SPARK_CONF)
        assert "spark.sql.shuffle.partitions" in CURATED_SPARK_CONF
        assert "spark.sql.adaptive.enabled" in CURATED_SPARK_CONF

    def test_every_curated_setting_is_recorded_and_unset_ones_are_null(
        self, outside_fabric: None
    ) -> None:
        conf = read_environment(_Session()).spark_conf
        assert list(conf) == list(CURATED_SPARK_CONF)
        assert conf["spark.sql.shuffle.partitions"] == "200"
        assert conf["spark.microsoft.delta.optimizeWrite.enabled"] == "true"
        assert conf["spark.sql.adaptive.enabled"] is None

    def test_spark_conf_extends_the_curated_set(self, outside_fabric: None) -> None:
        conf = read_environment(
            _Session(), spark_conf=["spark.custom.setting", "spark.unset", CURATED_SPARK_CONF[0]]
        ).spark_conf
        assert list(conf) == [*CURATED_SPARK_CONF, "spark.custom.setting", "spark.unset"]
        assert conf["spark.custom.setting"] == "on"
        assert conf["spark.unset"] is None


class TestConfDump:
    def test_off_by_default(self, outside_fabric: None) -> None:
        assert read_environment(_Session()).spark_conf_dump is None

    def test_holds_every_setting_redacted(self, outside_fabric: None) -> None:
        dump = read_environment(_Session(), conf_dump=True).spark_conf_dump
        assert dump is not None
        assert dump["spark.custom.setting"] == "on"
        assert dump["fs.azure.account.key.lake.dfs.core.windows.net"] == REDACTED
        assert "s3cr3t-value" not in str(dump)

    def test_masks_secrets_inside_values(self, outside_fabric: None) -> None:
        dump = read_environment(_Session(), conf_dump=True).spark_conf_dump
        assert dump is not None
        assert dump["spark.driver.extraJavaOptions"] == (
            f"-Xmx4g -Dpassword={REDACTED} -Duser.timezone=UTC"
        )
        assert dump["spark.synapse.diagnostic.emitter.a.connectionString"].endswith(
            f"SharedAccessKey={REDACTED}"
        )
        assert dump["spark.synapse.diagnostic.emitter.b.endpoint"] == (
            f"https://u:{REDACTED}@host.example/ingest"
        )
        for secret in ("hunter2", "=abc", ":pw@"):
            assert secret not in str(dump)

    def test_the_curated_map_is_not_value_masked(self, outside_fabric: None) -> None:
        conf = read_environment(_Session(), spark_conf=["spark.driver.extraJavaOptions"]).spark_conf
        assert conf["spark.driver.extraJavaOptions"] == FABRIC_CONF["spark.driver.extraJavaOptions"]


class TestReadFailuresLeaveATrace:
    def test_a_raising_session_logs_each_failed_read_at_debug(
        self, outside_fabric: None, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.DEBUG, logger="weevr.engine.environment"):
            read_environment(_Broken())
        failed = [r for r in caplog.records if r.levelno == logging.DEBUG and r.exc_info]
        assert failed
        assert any("spark.app.id" in r.getMessage() for r in failed)

    def test_an_unset_setting_and_outside_fabric_log_nothing(
        self, outside_fabric: None, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.DEBUG, logger="weevr.engine.environment"):
            read_environment(_Session({}))
        assert [r for r in caplog.records if r.exc_info] == []


class TestReadAnsi:
    def test_reads_the_setting(self) -> None:
        assert read_ansi(_Session({"spark.sql.ansi.enabled": "true"})) is True
        assert read_ansi(_Session({"spark.sql.ansi.enabled": "false"})) is False

    def test_reads_null_when_it_cannot(self) -> None:
        assert read_ansi(_Session({})) is None
        assert read_ansi(_Broken()) is None


# ---------------------------------------------------------------------------
# The recorder: one run's environment, start to end
# ---------------------------------------------------------------------------


class TestRecorder:
    def test_records_ansi_at_start_and_at_end(self, outside_fabric: None) -> None:
        session = _Session({"spark.sql.ansi.enabled": "false"})
        recorder = RunEnvironmentRecorder(session)
        recorder.start(TelemetryConfig())
        session.conf.set("spark.sql.ansi.enabled", "true")
        env = recorder.finish()
        assert (env.spark.ansi_enabled_at_start, env.spark.ansi_enabled_at_end) == (False, True)

    def test_reads_once(self, outside_fabric: None) -> None:
        session = _Session()
        recorder = RunEnvironmentRecorder(session)
        first = recorder.start(TelemetryConfig())
        session.conf.set("spark.sql.shuffle.partitions", "8")
        assert recorder.start(TelemetryConfig()) is first
        assert recorder.finish() is recorder.finish()

    def test_applies_the_settings(self, in_fabric: dict[str, Any]) -> None:
        settings = TelemetryConfig(
            spark_conf=["spark.custom.setting"], spark_conf_dump=True, user_identity=False
        )
        env = RunEnvironmentRecorder(_Session()).start(settings)
        assert env.spark_conf["spark.custom.setting"] == "on"
        assert env.spark_conf_dump is not None
        assert env.user is None

    def test_debug_dumps_the_conf(self, outside_fabric: None) -> None:
        env = RunEnvironmentRecorder(_Session()).start(TelemetryConfig(), debug=True)
        assert env.spark_conf_dump is not None

    def test_a_run_that_never_loaded_records_no_user(self, in_fabric: dict[str, Any]) -> None:
        env = RunEnvironmentRecorder(_Session()).finish()
        assert env.user is None
        assert env.fabric.workspace_id == "ws-1"

    def test_never_raises(self) -> None:
        recorder = RunEnvironmentRecorder(_Broken())
        assert recorder.start(TelemetryConfig()).spark.spark_version is None
        assert recorder.finish().spark.ansi_enabled_at_end is None


# ---------------------------------------------------------------------------
# Where the environment goes: attributes and tiers
# ---------------------------------------------------------------------------


def _full() -> RunEnvironment:
    return read_environment(_Session(), spark_conf=["spark.custom.setting"], conf_dump=True)


class TestAttributes:
    def test_bounded_attributes_are_published_tier_one(self, in_fabric: dict[str, Any]) -> None:
        attributes = _full().bounded_attributes()
        for name in (
            "weevr.spark.image",
            "weevr.spark.native_enabled",
            "weevr.spark.resource_profile",
            "weevr.spark.ansi_enabled",
            "weevr.fabric.workspace.id",
            "weevr.fabric.is_for_interactive",
            "weevr.fabric.is_for_pipeline",
            "weevr.user.id",
            "weevr.user.name",
        ):
            assert name in attributes, name
        for name in attributes:
            spec = attribute_spec(name)
            assert spec is not None, name
            assert spec.tier is AttributeTier.BOUNDED, name
        span = MagicMock(attributes=attributes, links=[], events=[])
        span.name = "thread:t"
        assert attribute_problems(spans=[span]) == []

    def test_null_facts_are_left_out(self, outside_fabric: None) -> None:
        attributes = read_environment(_Session({})).bounded_attributes()
        assert not any(name.startswith(("weevr.fabric.", "weevr.user.")) for name in attributes)
        assert None not in attributes.values()

    def test_the_maps_are_tier_two_record_attributes(self, in_fabric: dict[str, Any]) -> None:
        attributes = _full().record_attributes()
        for name in ("weevr.spark.sizing", "weevr.spark.conf", "weevr.spark.conf_dump"):
            spec = attribute_spec(name)
            assert spec is not None, name
            assert spec.tier is AttributeTier.UNBOUNDED, name
        assert attributes["weevr.spark.conf"]["spark.custom.setting"] == "on"
        assert attributes["weevr.spark.sizing"]["executor_memory"] == "56g"
        assert set(_full().bounded_attributes()) <= set(attributes)

    def test_identity_attributes_are_published_and_skip_unknowns(self) -> None:
        info = RunContextInfo(
            run_id="0" * 32,
            trace_id="0" * 32,
            mode="execute",
            config_kind="thread",
            config_name="t",
            project_name="p",
            config_version="2.0",
            started_at=datetime(2026, 12, 4, tzinfo=UTC),
        )
        attributes = info.identity_attributes()
        assert attributes == {"weevr.project.name": "p", "weevr.config.version": "2.0"}
        for name in identity_attributes(
            project_id="i", project_name="p", engine_version="e", config_version="c"
        ):
            spec = attribute_spec(name)
            assert spec is not None, name
            assert spec.tier is AttributeTier.BOUNDED, name

    def test_no_user_means_no_user_attribute(self, in_fabric: dict[str, Any]) -> None:
        env = read_environment(_Session(), user_identity=False)
        assert not any(name.startswith("weevr.user.") for name in env.record_attributes())


# ---------------------------------------------------------------------------
# Through a run: run_started, run_completed, the summary and the tree
# ---------------------------------------------------------------------------


class RecordingSink:
    """Keeps every record and summary."""

    def __init__(self) -> None:
        self.name = "rec"
        self.level = "debug"
        self.records: list[TelemetryRecord] = []
        self.closed: list[RunSummary] = []

    def open(self, run: Any) -> None:
        pass

    def emit(self, record: TelemetryRecord) -> None:
        self.records.append(record)

    def close(self, summary: RunSummary) -> None:
        self.closed.append(summary)

    def record(self, event: EventName) -> TelemetryRecord:
        (found,) = [r for r in self.records if r.event_name is event]
        return found


def _mock_session() -> MagicMock:
    """A session a Context accepts, reading the stub's settings."""
    session = MagicMock(spec=SparkSession)
    session.conf = _Conf(FABRIC_CONF)
    session.version = "4.1.1"
    return session


def _loaded(telemetry: TelemetryConfig) -> MagicMock:
    return MagicMock(
        config_type="thread",
        config_name="t",
        diagnostics=[],
        model=MagicMock(config_version="2.0"),
        document=MagicMock(telemetry=telemetry),
    )


def _run(tmp_path: Path, telemetry: TelemetryConfig) -> tuple[RecordingSink, RunResult]:
    sink = RecordingSink()
    ctx = Context(
        spark=_mock_session(),
        project=str(write_project(tmp_path / "test.weevr")),
        sinks=[sink],
    )
    executed = RunResult(
        status="success", mode=ExecutionMode.EXECUTE, config_type="thread", config_name="t"
    )
    with (
        patch.object(ctx, "_load", return_value=_loaded(telemetry)),
        patch.object(ctx, "_run_execute", return_value=executed),
    ):
        result = ctx.run("threads/t.thread")
    return sink, result


class TestThroughARun:
    def test_run_started_carries_the_environment(
        self, tmp_path: Path, in_fabric: dict[str, Any]
    ) -> None:
        sink, _ = _run(tmp_path, TelemetryConfig(spark_conf=["spark.custom.setting"]))
        started = sink.record(EventName.RUN_STARTED).attributes
        assert started["weevr.spark.image"] == "13d8619272c233.vhd"
        assert started["weevr.user.name"] == "Ada Lovelace"
        assert started["weevr.spark.conf"]["spark.custom.setting"] == "on"
        assert started["weevr.config.version"] == "2.0"
        assert started["weevr.project.name"] == "test"
        assert "weevr.spark.conf_dump" not in started
        assert attribute_problems(records=sink.records) == []

    def test_the_summary_carries_the_environment(
        self, tmp_path: Path, in_fabric: dict[str, Any]
    ) -> None:
        sink, result = _run(tmp_path, TelemetryConfig())
        assert result.run_summary is not None
        env = result.run_summary.environment
        assert env is not None
        assert env.fabric.workspace_id == "ws-1"
        assert env.spark.ansi_enabled_at_end is False
        (closed,) = sink.closed
        assert closed.environment == env
        completed = sink.record(EventName.RUN_COMPLETED).attributes
        assert completed["weevr.spark.ansi_enabled"] is False

    def test_user_identity_off_removes_the_user_from_every_output(
        self, tmp_path: Path, in_fabric: dict[str, Any]
    ) -> None:
        sink, result = _run(tmp_path, TelemetryConfig(user_identity=False))
        for record in sink.records:
            assert not any(name.startswith("weevr.user.") for name in record.attributes)
        assert result.run_summary is not None
        assert result.run_summary.environment is not None
        assert result.run_summary.environment.user is None
        dumped = [s.model_dump_json() for s in (*sink.closed, result.run_summary)]
        assert not any("Ada Lovelace" in text or "user-1" in text for text in dumped)

    def test_debug_dumps_the_conf_on_run_started(
        self, tmp_path: Path, outside_fabric: None
    ) -> None:
        sink, _ = _run(tmp_path, TelemetryConfig(level=LogLevel.DEBUG))
        dump = sink.record(EventName.RUN_STARTED).attributes["weevr.spark.conf_dump"]
        assert dump["fs.azure.account.key.lake.dfs.core.windows.net"] == REDACTED

    def test_a_run_whose_load_fails_still_starts_without_a_user(
        self, tmp_path: Path, in_fabric: dict[str, Any]
    ) -> None:
        sink = RecordingSink()
        ctx = Context(
            spark=_mock_session(),
            project=str(write_project(tmp_path / "test.weevr")),
            sinks=[sink],
        )
        ctx.run("threads/missing.thread", mode="validate")
        assert sink.records[0].event_name is EventName.RUN_STARTED
        started = sink.records[0].attributes
        assert started["weevr.fabric.workspace.id"] == "ws-1"
        assert not any(name.startswith("weevr.user.") for name in started)


# ---------------------------------------------------------------------------
# A real execute run
# ---------------------------------------------------------------------------


def _thread_text(name: str, tables: Path, telemetry: str) -> str:
    return (
        'config_version: "2.0"\n'
        f"name: {name}\n"
        f'sources:\n  main:\n    type: delta\n    alias: "{tables / "src"}"\n'
        f'target:\n  path: "{tables / "out"}"\n'
        "write:\n  mode: overwrite\n" + telemetry
    )


@pytest.mark.spark
class TestExecuteRun:
    @pytest.fixture
    def project(self, spark: SparkSession, tmp_path: Path) -> Path:
        tables = tmp_path / "tables"
        spark.createDataFrame([(1, "x")], ["id", "v"]).write.format("delta").save(
            str(tables / "src")
        )
        root = write_project(tmp_path / "env.weevr")
        write_document(root / "with_user.thread", _thread_text("with_user", tables, ""))
        write_document(
            root / "without_user.thread",
            _thread_text("without_user", tables, "telemetry:\n  user_identity: false\n"),
        )
        return root

    def test_the_tree_records_the_environment_and_its_resource(
        self, spark: SparkSession, project: Path, in_fabric: dict[str, Any]
    ) -> None:
        sink = RecordingSink()
        result = Context(spark, str(project), sinks=[sink]).run("with_user.thread")
        assert result.status == "success"
        tree = result.telemetry
        assert tree is not None
        assert tree.environment is not None
        assert tree.environment.user == RunUser(id="user-1", name="Ada Lovelace")
        assert tree.environment.spark.spark_version == spark.version
        assert tree.environment.spark.ansi_enabled_at_end is not None
        resource = tree.resource.attributes
        assert resource["weevr.spark.version"] == spark.version
        assert resource["weevr.config.version"] == "2.0"
        assert resource["weevr.project.name"] == "test"
        assert resource["weevr.fabric.workspace.id"] == "ws-1"
        root = tree.root.span.attributes
        assert root["weevr.fabric.is_for_interactive"] is True
        assert root["weevr.user.id"] == "user-1"
        assert attribute_problems(spans=tree.to_spans(), records=sink.records) == []

    def test_user_identity_off_leaves_no_user_anywhere(
        self, spark: SparkSession, project: Path, in_fabric: dict[str, Any]
    ) -> None:
        sink = RecordingSink()
        result = Context(spark, str(project), sinks=[sink]).run("without_user.thread")
        assert result.status == "success"
        assert result.telemetry is not None
        assert result.run_summary is not None
        outputs = [
            result.telemetry.model_dump_json(),
            result.run_summary.model_dump_json(),
            *(s.model_dump_json() for s in sink.closed),
            *(r.model_dump_json() for r in sink.records),
        ]
        assert not any("Ada Lovelace" in text or "user-1" in text for text in outputs)
        assert not any("weevr.user." in text for text in outputs)
