"""Tests for Context construction, load(), run() execute mode, and filtering."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import SparkSession

from documents import (
    TEST_PROJECT_ID,
    project_yaml,
    thread_body,
    weave_body,
    write_document,
    write_named,
    write_project,
)
from weevr.config.connection_registry import SessionSeed
from weevr.context import Context
from weevr.delta import resolve_delta_table
from weevr.diagnostics import Diagnostic, Severity
from weevr.errors import ConfigError, DataValidationError, ExecutionError
from weevr.model.source import Source
from weevr.model.target import Target
from weevr.model.telemetry import TelemetryConfig
from weevr.model.thread import Thread
from weevr.result import ExecutionMode, RunResult
from weevr.telemetry.tree import ThreadNode

# ---------------------------------------------------------------------------
# Unit tests — no Spark required
# ---------------------------------------------------------------------------


class TestContextValidation:
    def test_invalid_spark_type(self) -> None:
        with pytest.raises(TypeError, match="SparkSession"):
            Context(spark="not a session", project="dummy")  # type: ignore[arg-type]

    def test_invalid_log_level(self) -> None:
        mock_spark = MagicMock(spec=SparkSession)
        with pytest.raises(ValueError, match="log_level"), pytest.warns(DeprecationWarning):
            Context(spark=mock_spark, project="dummy", log_level="nope")

    def test_valid_construction(self, tmp_path: Path) -> None:
        mock_spark = MagicMock(spec=SparkSession)
        project_dir = write_project(tmp_path / "test.weevr")
        with pytest.warns(DeprecationWarning):
            ctx = Context(
                spark=mock_spark, project=str(project_dir), params={"a": "1"}, log_level="minimal"
            )
        assert ctx.spark is mock_spark
        assert ctx.params == {"a": "1"}
        assert ctx.log_level.value == "minimal"
        assert str(ctx.project.id) == TEST_PROJECT_ID

    def test_direct_path_resolution(self, tmp_path: Path) -> None:
        """Direct .weevr path resolves correctly."""
        from weevr.config.sources import LocalSource

        mock_spark = MagicMock(spec=SparkSession)
        project_dir = write_project(tmp_path / "myproject.weevr")
        ctx = Context(spark=mock_spark, project=str(project_dir))
        assert isinstance(ctx.project_root, LocalSource)
        assert str(ctx.project_root) == str(project_dir)

    def test_directory_without_weevr_suffix(self, tmp_path: Path) -> None:
        """Any directory holding weevr.yaml is a project; the suffix is convention only."""
        project_dir = write_project(tmp_path / "Sales.Project", name="sales")
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project_dir))
        assert str(ctx.project_root) == str(project_dir)
        assert ctx.project.name == "sales"

    def test_relative_directory(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        write_project(tmp_path / "sales")
        monkeypatch.chdir(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project="sales")
        assert str(ctx.project_root) == "sales"

    def test_directory_without_weevr_yaml_fails(self, tmp_path: Path) -> None:
        project_dir = tmp_path / "test.weevr"
        project_dir.mkdir()
        with pytest.raises(ConfigError) as exc_info:
            Context(spark=MagicMock(spec=SparkSession), project=str(project_dir))
        [diag] = exc_info.value.diagnostics
        assert diag.code == "C209"
        assert list(diag.expected or ()) == [str(project_dir / "weevr.yaml")]

    def test_missing_directory_fails(self) -> None:
        with pytest.raises(ConfigError) as exc_info:
            Context(spark=MagicMock(spec=SparkSession), project="/path/without/extension")
        [diag] = exc_info.value.diagnostics
        assert diag.code == "C209"
        assert list(diag.expected or ()) == ["/path/without/extension/weevr.yaml"]

    def test_invalid_weevr_yaml_fails_at_construction(self, tmp_path: Path) -> None:
        project_dir = tmp_path / "p"
        project_dir.mkdir()
        (project_dir / "weevr.yaml").write_text('kind: project\nconfig_version: "2.0"\n')
        with pytest.raises(ConfigError) as exc_info:
            Context(spark=MagicMock(spec=SparkSession), project=str(project_dir))
        assert {d.file for d in exc_info.value.diagnostics} == {str(project_dir / "weevr.yaml")}

    def test_onelake_wins_over_same_named_local_directory(
        self,
        remote_project: list[str],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A cwd folder named like the project doesn't shadow the workspace + lakehouse tier."""
        from weevr.config.remote import RemoteSource

        write_project(tmp_path / "myproject")
        monkeypatch.chdir(tmp_path)
        ctx = Context(
            spark=MagicMock(spec=SparkSession),
            project="myproject",
            workspace="ws-id",
            lakehouse="lh-id",
        )
        assert isinstance(ctx.project_root, RemoteSource)

    def test_onelake_resolution(self, remote_project: list[str]) -> None:
        """Workspace + lakehouse produces ABFS path, then probes it for weevr.yaml."""
        from weevr.config.remote import RemoteSource

        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(
            spark=mock_spark,
            project="myproject",
            workspace="ws-id",
            lakehouse="lh-id",
        )
        expected = "abfss://ws-id@onelake.dfs.fabric.microsoft.com/lh-id/Files/myproject.weevr"
        assert isinstance(ctx.project_root, RemoteSource)
        # Critical: double slash after the scheme is preserved (regression
        # for the original abfss:/ bug).
        assert str(ctx.project_root) == expected
        assert "abfss://" in str(ctx.project_root)
        assert remote_project == [f"{expected}/weevr.yaml"]

    def test_onelake_resolution_with_weevr_suffix(self, remote_project: list[str]) -> None:
        """Workspace + lakehouse strips .weevr suffix to avoid double extension."""
        from weevr.config.remote import RemoteSource

        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(
            spark=mock_spark,
            project="myproject.weevr",
            workspace="ws-id",
            lakehouse="lh-id",
        )
        expected = "abfss://ws-id@onelake.dfs.fabric.microsoft.com/lh-id/Files/myproject.weevr"
        assert isinstance(ctx.project_root, RemoteSource)
        assert str(ctx.project_root) == expected

    def test_onelake_without_weevr_yaml_fails(self) -> None:
        from weevr.config.remote import RemoteSource

        with (
            patch.object(RemoteSource, "exists", return_value=False),
            pytest.raises(ConfigError) as exc_info,
        ):
            Context(
                spark=MagicMock(spec=SparkSession),
                project="myproject",
                workspace="ws-id",
                lakehouse="lh-id",
            )
        [diag] = exc_info.value.diagnostics
        assert diag.code == "C209"
        assert list(diag.expected or ()) == [
            "abfss://ws-id@onelake.dfs.fabric.microsoft.com/lh-id/Files/myproject.weevr/weevr.yaml"
        ]

    @pytest.mark.parametrize("project", ["myproject", "myproject.weevr"])
    def test_default_lakehouse(self, project: str) -> None:
        """Default lakehouse resolution takes a simple name, with or without the suffix."""
        from weevr.config.sources import LocalSource

        mock_spark = MagicMock(spec=SparkSession)
        expected = Path("/lakehouse/default/Files/myproject.weevr")
        with _default_lakehouse_project(expected):
            ctx = Context(spark=mock_spark, project=project)
        assert isinstance(ctx.project_root, LocalSource)
        assert str(ctx.project_root) == str(expected)

    def test_missing_project_raises(self) -> None:
        """A name with no default-lakehouse project fails, listing the path probed."""
        mock_spark = MagicMock(spec=SparkSession)
        with pytest.raises(ConfigError) as exc_info:
            Context(spark=mock_spark, project="nonexistent")
        [diag] = exc_info.value.diagnostics
        assert diag.code == "C209"
        probed = "/lakehouse/default/Files/nonexistent.weevr/weevr.yaml"
        assert list(diag.expected or ()) == [probed]

    def test_direct_path_under_default_lakehouse_gets_the_direct_path_hint(self) -> None:
        """The hint follows the tier that resolved the directory, not its path prefix."""

        def c209(project: str) -> Diagnostic:
            with pytest.raises(ConfigError) as exc_info:
                Context(spark=MagicMock(spec=SparkSession), project=project)
            [diag] = exc_info.value.diagnostics
            assert diag.code == "C209"
            return diag

        under_prefix = c209("/lakehouse/default/Files/direct.weevr")
        assert list(under_prefix.expected or ()) == [
            "/lakehouse/default/Files/direct.weevr/weevr.yaml"
        ]
        assert under_prefix.hint == c209("/elsewhere/direct.weevr").hint
        assert under_prefix.hint != c209("direct").hint


@contextmanager
def _default_lakehouse_project(root: Path) -> Iterator[None]:
    """Make ``root``'s weevr.yaml readable without a real default lakehouse."""
    from weevr.config.sources import LocalSource

    marker = root / "weevr.yaml"
    real_exists = LocalSource.exists
    real_read = LocalSource.read_text

    def _exists(self: LocalSource) -> bool:
        return self.path == marker or real_exists(self)

    def _read(self: LocalSource) -> str:
        return project_yaml() if self.path == marker else real_read(self)

    with (
        patch.object(LocalSource, "exists", _exists),
        patch.object(LocalSource, "read_text", _read),
    ):
        yield


@pytest.fixture
def remote_project() -> Iterator[list[str]]:
    """Give every remote project directory a weevr.yaml; yields the paths read."""
    from weevr.config.remote import RemoteSource

    read: list[str] = []

    def _read(self: RemoteSource) -> str:
        read.append(str(self))
        return project_yaml()

    with (
        patch.object(RemoteSource, "exists", return_value=True),
        patch.object(RemoteSource, "read_text", _read),
    ):
        yield read


class TestRemoteConfigPathRegression:
    """Regression tests for the abfss:// double-slash bug in Tier 2 resolution.

    Before the ConfigSource refactor, ``Context._project_root`` was an
    ``abfss://`` string but every downstream call site funneled it through
    ``Path()``, which collapses ``abfss://`` to ``abfss:/`` and routes the
    read through Python's built-in ``open()``. This test pins both the
    string preservation and the JVM-routed read path.
    """

    URI_PROJECT = (
        "abfss://467e2424-7117-4d9e-a02b-b25ade3b3e1e@onelake.dfs.fabric.microsoft.com"
        "/d1356ede-c76c-4abb-ae26-aaaabd74e84f/Files/spartech-data-lake.weevr"
    )

    def test_resolve_config_path_preserves_double_slash(self, remote_project: list[str]) -> None:
        """_resolve_config_path on a Tier 2 Context returns a remote location.

        The returned location's string form must contain ``abfss://`` (two
        slashes), not ``abfss:/`` — the original symptom of the bug.
        """
        from weevr.config.remote import RemoteSource

        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(
            spark=mock_spark,
            project="spartech-data-lake",
            workspace="467e2424-7117-4d9e-a02b-b25ade3b3e1e",
            lakehouse="d1356ede-c76c-4abb-ae26-aaaabd74e84f",
        )

        resolved = ctx._resolve_config_path("silver.loom")

        assert isinstance(resolved, RemoteSource)
        # The literal substring "abfss://" must appear — single-slash
        # mangling would show as "abfss:/4" or similar.
        assert "abfss://" in str(resolved)
        assert str(resolved) == self.URI_PROJECT + "/silver.loom"

    def test_load_routes_through_remote_location(self, remote_project: list[str]) -> None:
        """Tier 2 Context.load feeds parse_yaml a RemoteSource, not a Path.

        We patch ``RemoteSource.read_text`` to return a minimal loom
        YAML and assert the pipeline walks to the qualified-key step
        without falling through ``open()``.
        """
        from weevr.config.remote import RemoteSource

        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(
            spark=mock_spark,
            project="spartech-data-lake",
            workspace="ws-id",
            lakehouse="lh-id",
        )

        loom_yaml = "kind: loom\nconfig_version: '2.0'\nname: silver\nweaves: []\n"

        with (
            patch.object(RemoteSource, "read_text", return_value=loom_yaml),
            patch.object(RemoteSource, "exists", return_value=True),
        ):
            resolved = ctx.load("silver.loom")

        assert resolved.config_type == "loom"
        assert resolved.config_name == "silver"


class TestRunValidation:
    def test_invalid_mode(self, tmp_path: Path) -> None:
        mock_spark = MagicMock(spec=SparkSession)
        project_dir = write_project(tmp_path / "test.weevr")
        ctx = Context(spark=mock_spark, project=str(project_dir))
        with pytest.raises(ValueError, match="Invalid mode"):
            ctx.run("some/path.yaml", mode="bogus")

    def test_tags_and_threads_exclusive(self, tmp_path: Path) -> None:
        mock_spark = MagicMock(spec=SparkSession)
        project_dir = write_project(tmp_path / "test.weevr")
        ctx = Context(spark=mock_spark, project=str(project_dir))
        with pytest.raises(ValueError, match="mutually exclusive"):
            ctx.run("some/path.yaml", tags=["t1"], threads=["t2"])


class TestRunErrorHandling:
    def test_execution_error_returns_failure_result(self, tmp_path: Path) -> None:
        mock_spark = MagicMock(spec=SparkSession)
        project_dir = write_project(tmp_path / "test.weevr")
        ctx = Context(spark=mock_spark, project=str(project_dir))

        with (
            patch.object(ctx, "_load") as mock_load,
            patch.object(ctx, "_run_execute", side_effect=ExecutionError("Spark write failed")),
        ):
            mock_load.return_value = MagicMock(
                config_type="thread",
                config_name="dim_test",
                model=MagicMock(config_version="2.0"),
                document=MagicMock(telemetry=TelemetryConfig()),
            )
            result = ctx.run(str(tmp_path / "threads" / "dim_test.yaml"))

        assert isinstance(result, RunResult)
        assert result.status == "failure"
        assert result.mode == ExecutionMode.EXECUTE
        assert result.config_type == "thread"
        assert result.config_name == "dim_test"
        assert result.duration_ms >= 0
        # The failure is an error diagnostic, never a warning string.
        assert result.warnings == []
        assert [d.code for d in result.diagnostics] == ["E103"]
        assert result.diagnostics[0].expected == ("ExecutionError",)
        assert result.telemetry is None
        assert result.run_summary is not None
        assert result.run_summary.status == "failure"
        assert [d.code for d in result.run_summary.diagnostics] == ["E103"]

    @pytest.mark.parametrize("mode", ["execute", "plan", "preview"])
    def test_coded_failure_keeps_its_codes(self, tmp_path: Path, mode: str) -> None:
        from weevr.diagnostics import diagnostic

        mock_spark = MagicMock(spec=SparkSession)
        project_dir = write_project(tmp_path / "test.weevr")
        ctx = Context(spark=mock_spark, project=str(project_dir))
        load_warning = diagnostic("P121", "Param 'x' is supplied but unused")
        coded = DataValidationError("bad rule", diagnostics=[diagnostic("Q201", "bad rule")])
        runner = {"execute": "_run_execute", "plan": "_run_plan", "preview": "_run_preview"}

        with (
            patch.object(ctx, "_load") as mock_load,
            patch.object(ctx, runner[mode], side_effect=coded),
        ):
            mock_load.return_value = MagicMock(
                config_type="thread",
                config_name="t",
                diagnostics=[load_warning],
                model=MagicMock(config_version="2.0"),
                document=MagicMock(telemetry=TelemetryConfig()),
            )
            result = ctx.run("threads/t.thread", mode=mode)

        assert result.status == "failure"
        assert [d.code for d in result.diagnostics] == ["P121", "Q201"]
        assert result.warnings == []


class TestFilterThreads:
    @pytest.fixture()
    def thread_map(self) -> dict[str, Thread]:
        return {
            "dim_customer": Thread(
                name="dim_customer",
                config_version="2.0",
                sources={"main": Source(type="delta", alias="raw_customers")},
                target=Target(path="/data/dim_customer"),
                tags=["dimension", "core"],
            ),
            "dim_product": Thread(
                name="dim_product",
                config_version="2.0",
                sources={"main": Source(type="delta", alias="raw_products")},
                target=Target(path="/data/dim_product"),
                tags=["dimension"],
            ),
            "fact_sales": Thread(
                name="fact_sales",
                config_version="2.0",
                sources={"main": Source(type="delta", alias="raw_sales")},
                target=Target(path="/data/fact_sales"),
                tags=["fact"],
            ),
        }

    def test_no_filter_returns_all(self, thread_map: dict[str, Thread]) -> None:
        filtered, warnings = Context._filter_threads(thread_map)
        assert filtered == thread_map
        assert warnings == []

    def test_filter_by_thread_names(self, thread_map: dict[str, Thread]) -> None:
        filtered, warnings = Context._filter_threads(
            thread_map, thread_names=["dim_customer", "fact_sales"]
        )
        assert set(filtered.keys()) == {"dim_customer", "fact_sales"}
        assert warnings == []

    def test_filter_by_tags(self, thread_map: dict[str, Thread]) -> None:
        filtered, warnings = Context._filter_threads(thread_map, tags=["dimension"])
        assert set(filtered.keys()) == {"dim_customer", "dim_product"}
        assert warnings == []

    def test_filter_by_tags_intersection(self, thread_map: dict[str, Thread]) -> None:
        filtered, warnings = Context._filter_threads(thread_map, tags=["core"])
        assert set(filtered.keys()) == {"dim_customer"}
        assert warnings == []

    def test_filter_no_match_returns_warning(self, thread_map: dict[str, Thread]) -> None:
        filtered, warnings = Context._filter_threads(thread_map, thread_names=["nonexistent"])
        assert filtered == {}
        assert [d.code for d in warnings] == ["E115"]
        assert warnings[0].severity == "warning"

    def test_filter_by_tags_no_match(self, thread_map: dict[str, Thread]) -> None:
        filtered, warnings = Context._filter_threads(thread_map, tags=["nonexistent_tag"])
        assert filtered == {}
        assert [d.code for d in warnings] == ["E115"]


class TestLoomDeclaredParamsViaContext:
    """``Context.load()`` resolves loom-level ``${param.x}`` from runtime params."""

    def _setup_loom_project(self, tmp_path: Path) -> Path:
        project = write_project(tmp_path / "silver.weevr")
        thread_dir = project / "threads"
        thread_dir.mkdir()
        write_document(
            thread_dir / "stub.thread",
            'config_version: "2.0"\n'
            "sources:\n  data:\n    type: delta\n    alias: raw\n"
            "target:\n  alias: out\n",
        )
        write_document(
            project / "stub.weave",
            'config_version: "2.0"\nthreads:\n  - ref: threads/stub.thread\n',
        )
        loom_file = project / "spartech_silver.loom"
        write_document(
            loom_file,
            """
config_version: "2.0"

weaves:
  - ref: stub.weave

params:
  workspace_id:
    name: workspace_id
    type: string
    required: true
  mirror_db_id:
    name: mirror_db_id
    type: string
    required: true

connections:
  bronze:
    type: onelake
    workspace: "${param.workspace_id}"
    lakehouse: "${param.mirror_db_id}"
""",
        )
        return project

    def test_context_load_resolves_loom_params(self, tmp_path: Path) -> None:
        """Bug-report scenario via Context.load: workspace/lakehouse pulled from runtime params."""
        project = self._setup_loom_project(tmp_path)
        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(
            spark=mock_spark,
            project=str(project),
            params={
                "workspace_id": "ws-aaaa-bbbb",
                "mirror_db_id": "lh-1234-5678",
            },
        )
        loaded = ctx.load("spartech_silver.loom")
        loom = loaded.model
        assert loom.connections is not None  # type: ignore[union-attr]
        bronze = loom.connections["bronze"]  # type: ignore[union-attr]
        assert bronze.workspace == "ws-aaaa-bbbb"
        assert bronze.lakehouse == "lh-1234-5678"

    def test_context_load_required_param_missing_raises(self, tmp_path: Path) -> None:
        """Required loom-declared param missing at Context level surfaces ConfigSchemaError."""
        from weevr.errors import ConfigSchemaError

        project = self._setup_loom_project(tmp_path)
        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(spark=mock_spark, project=str(project))
        with pytest.raises(ConfigSchemaError) as exc_info:
            ctx.load("spartech_silver.loom")
        assert "workspace_id" in str(exc_info.value)


_STRICT_THREAD = """\
config_version: "2.0"
sources:
  data:
    type: delta
    alias: raw.customers
target:
  alias: "out.${param.x}"
"""


class TestContextStrictParams:
    """``Context(strict_params=...)`` overrides every document's setting."""

    @staticmethod
    def _context(
        tmp_path: Path,
        body: str,
        strict_params: bool | None,
        params: dict[str, Any] | None = None,
    ) -> Context:
        project = write_project(tmp_path / "strict.weevr")
        write_document(project / "t.thread", body)
        return Context(
            spark=MagicMock(spec=SparkSession),
            project=str(project),
            params=params or {"x": "a"},
            strict_params=strict_params,
        )

    def test_true_escalates_a_lenient_document(self, tmp_path: Path) -> None:
        ctx = self._context(tmp_path, _STRICT_THREAD, strict_params=True)
        with pytest.raises(ConfigError) as info:
            ctx.load("t.thread")
        assert [d.code for d in info.value.diagnostics] == ["P120"]

    def test_false_relaxes_a_strict_document(self, tmp_path: Path) -> None:
        body = _STRICT_THREAD + "strict_params: true\n"
        loaded = self._context(tmp_path, body, strict_params=False).load("t.thread")
        assert [d.code for d in loaded.diagnostics] == ["P120"]
        assert not loaded.diagnostics[0].is_error

    def test_unset_leaves_the_document_setting(self, tmp_path: Path) -> None:
        body = _STRICT_THREAD + "strict_params: true\n"
        with pytest.raises(ConfigError):
            self._context(tmp_path, body, strict_params=None).load("t.thread")

    def test_context_param_a_config_does_not_use_warns(self, tmp_path: Path) -> None:
        body = _STRICT_THREAD + "params:\n  x: {name: x, type: string}\n"
        ctx = self._context(tmp_path, body, strict_params=None, params={"x": "a", "b": "c"})
        (warning,) = ctx.load("t.thread").diagnostics
        assert (warning.code, warning.expected, warning.is_error) == ("P121", ("b",), False)

    def test_context_param_a_config_does_not_use_fails_strict(self, tmp_path: Path) -> None:
        body = _STRICT_THREAD + "params:\n  x: {name: x, type: string}\n"
        ctx = self._context(tmp_path, body, strict_params=True, params={"x": "a", "b": "c"})
        with pytest.raises(ConfigError) as info:
            ctx.load("t.thread")
        assert [(d.code, d.expected) for d in info.value.diagnostics] == [("P121", ("b",))]

    def test_validate_records_the_error(self, tmp_path: Path) -> None:
        ctx = self._context(tmp_path, _STRICT_THREAD, strict_params=True)
        result = ctx.run("t.thread", mode="validate")
        assert result.status == "failure"
        assert "P120" in {d.code for d in result.diagnostics}


_MANIFEST_THREAD = """\
config_version: "2.0"
params:
  x: {name: x, type: string}
sources:
  s: {type: delta, alias: raw.t}
target:
  alias: "out.${param.x}"
"""


class TestValidateParamManifest:
    """Validate mode attaches the param manifest whether or not the load succeeds."""

    @staticmethod
    def _context(tmp_path: Path, params: dict[str, Any] | None = None) -> Context:
        project = write_project(tmp_path / "manifest.weevr")
        write_document(project / "t.thread", _MANIFEST_THREAD)
        write_document(project / "w.weave", {"config_version": "2.0", "threads": [{"ref": "x"}]})
        return Context(spark=MagicMock(spec=SparkSession), project=str(project), params=params)

    def test_set_when_the_load_succeeds(self, tmp_path: Path) -> None:
        result = self._context(tmp_path, {"x": "a"}).run("t.thread", mode="validate")
        assert "P101" not in {d.code for d in result.diagnostics}
        assert result.param_manifest is not None
        assert result.param_manifest.executable == "t"
        assert result.param_manifest.invoker_required == ("x",)

    def test_set_when_a_required_param_is_missing(self, tmp_path: Path) -> None:
        result = self._context(tmp_path).run("t.thread", mode="validate")
        assert result.status == "failure"
        assert "P101" in {d.code for d in result.diagnostics}
        assert result.param_manifest is not None
        assert [p.name for p in result.param_manifest.declared] == ["x"]
        assert result.param_manifest.invoker_required == ("x",)

    def test_none_when_the_documents_cannot_be_read(self, tmp_path: Path) -> None:
        result = self._context(tmp_path).run("w.weave", mode="validate")
        assert result.status == "failure"
        assert result.param_manifest is None

    def test_not_set_outside_validate(self, tmp_path: Path) -> None:
        result = RunResult(
            status="success", mode=ExecutionMode.PLAN, config_type="t", config_name="t"
        )
        assert result.param_manifest is None


_ATTR_THREAD = """\
config_version: "2.0"
sources:
  data:
    type: delta
    alias: raw.customers
target:
  path: Tables/customers
"""


class TestContextLoadErrorFileAttribution:
    """Context.load errors name the file the problem was found in."""

    @staticmethod
    def _ctx(project: Path) -> Context:
        return Context(spark=MagicMock(spec=SparkSession), project=str(project))

    @staticmethod
    def _project(tmp_path: Path, files: dict[str, str]) -> Path:
        project = write_project(tmp_path / "attr.weevr")
        for name, text in files.items():
            write_document(project / name, text)
        return project

    def test_schema_error_names_thread(self, tmp_path: Path) -> None:
        """A schema-shape error in the loaded thread names it."""
        from weevr.errors import ConfigSchemaError

        project = self._project(
            tmp_path,
            {"shape.thread": 'config_version: "2.0"\nsources: [a]\ntarget:\n  path: T/x\n'},
        )
        with pytest.raises(ConfigSchemaError) as exc_info:
            self._ctx(project).load("shape.thread")
        assert exc_info.value.file_path == str(project / "shape.thread")

    def test_version_error_names_thread(self, tmp_path: Path) -> None:
        """An unsupported version in the loaded thread names it."""
        from weevr.errors import ConfigVersionError

        project = self._project(tmp_path, {"ver.thread": _ATTR_THREAD.replace('"2.0"', '"9.0"')})
        with pytest.raises(ConfigVersionError) as exc_info:
            self._ctx(project).load("ver.thread")
        assert exc_info.value.file_path == str(project / "ver.thread")

    def test_template_thread_error_keeps_hint_and_names_thread(self, tmp_path: Path) -> None:
        """A template thread's variable error keeps its hint, key and file."""
        from weevr.errors import VariableResolutionError

        project = self._project(
            tmp_path,
            {"tpl.thread": _ATTR_THREAD.replace("raw.customers", "${param.region}")},
        )
        with pytest.raises(VariableResolutionError) as exc_info:
            self._ctx(project).load("tpl.thread")
        assert "template" in exc_info.value.message
        assert exc_info.value.config_key == "param.region"
        assert exc_info.value.file_path == str(project / "tpl.thread")

    def test_foreach_error_names_thread(self, tmp_path: Path) -> None:
        """A malformed foreach block names the thread."""
        project = self._project(
            tmp_path,
            {
                "macro.thread": _ATTR_THREAD
                + "steps:\n  - foreach:\n      values: []\n      as: col\n"
                + "      steps:\n        - filter:\n            expr: x\n"
            },
        )
        with pytest.raises(ConfigError, match="foreach") as exc_info:
            self._ctx(project).load("macro.thread")
        assert exc_info.value.file_path == str(project / "macro.thread")

    def test_referenced_thread_schema_error_names_thread(self, tmp_path: Path) -> None:
        """A schema error in a ref'd thread names the thread, not the weave."""
        from weevr.errors import ConfigSchemaError

        project = self._project(
            tmp_path,
            {
                "shape.thread": 'config_version: "2.0"\nsources: [a]\ntarget:\n  path: T/x\n',
                "w.weave": 'config_version: "2.0"\nthreads:\n  - ref: shape.thread\n',
            },
        )
        with pytest.raises(ConfigSchemaError) as exc_info:
            self._ctx(project).load("w.weave")
        assert exc_info.value.file_path == str(project / "shape.thread")

    def test_referenced_thread_hydration_error_names_thread(self, tmp_path: Path) -> None:
        """A ref'd thread failing hydration names the thread, not the weave."""
        from weevr.errors import ModelValidationError

        project = self._project(
            tmp_path,
            {
                "bad.thread": _ATTR_THREAD + "write:\n  mode: bogus\n",
                "w.weave": 'config_version: "2.0"\nthreads:\n  - ref: bad.thread\n',
            },
        )
        with pytest.raises(ModelValidationError) as exc_info:
            self._ctx(project).load("w.weave")
        assert exc_info.value.file_path == str(project / "bad.thread")

    def test_referenced_weave_hydration_error_names_weave(self, tmp_path: Path) -> None:
        """A ref'd weave failing hydration names the weave, not the loom."""
        from weevr.errors import ModelValidationError

        project = self._project(
            tmp_path,
            {
                "t.thread": _ATTR_THREAD,
                "w.weave": 'config_version: "2.0"\nthreads:\n  - ref: t.thread\n'
                "lookups:\n  lk:\n    not_a_field: true\n",
                "top.loom": 'config_version: "2.0"\nweaves:\n  - ref: w.weave\n',
            },
        )
        with pytest.raises(ModelValidationError) as exc_info:
            self._ctx(project).load("top.loom")
        assert exc_info.value.file_path == str(project / "w.weave")

    def test_inline_thread_hydration_error_names_enclosing_weave(self, tmp_path: Path) -> None:
        """An inline thread failing hydration names the weave that defines it."""
        from weevr.errors import ModelValidationError

        inline = (
            '  - name: t\n    config_version: "2.0"\n'
            "    sources:\n      data:\n        type: delta\n"
            "        alias: raw.c\n    target:\n      path: T/c\n"
            "    write:\n      mode: bogus\n"
        )
        project = self._project(
            tmp_path,
            {
                "w.weave": 'config_version: "2.0"\nthreads:\n' + inline,
                "top.loom": 'config_version: "2.0"\nweaves:\n  - ref: w.weave\n',
            },
        )
        with pytest.raises(ModelValidationError) as exc_info:
            self._ctx(project).load("top.loom")
        assert exc_info.value.file_path == str(project / "w.weave")


_FOREACH_THREAD = (
    _ATTR_THREAD
    + "steps:\n  - foreach:\n      values: [a, b]\n      as: col\n"
    + '      steps:\n        - filter:\n            expr: "{col} > 0"\n'
)


class TestContextLoadChildForeach:
    """foreach blocks expand in threads a weave or loom references."""

    @staticmethod
    def _ctx(project: Path) -> Context:
        return Context(spark=MagicMock(spec=SparkSession), project=str(project))

    @staticmethod
    def _project(tmp_path: Path, files: dict[str, str]) -> Path:
        project = write_project(tmp_path / "fe.weevr")
        for name, text in files.items():
            write_document(project / name, text)
        return project

    @staticmethod
    def _filter_exprs(thread: Thread) -> list[str]:
        return [step.filter.expr for step in thread.steps]  # type: ignore[union-attr]

    def test_weave_expands_referenced_thread_foreach(self, tmp_path: Path) -> None:
        """A referenced thread's foreach expands into concrete steps."""
        project = self._project(
            tmp_path,
            {
                "fe.thread": _FOREACH_THREAD,
                "w.weave": 'config_version: "2.0"\nthreads:\n  - ref: fe.thread\n',
            },
        )
        thread = self._ctx(project).load("w.weave").document.weave_threads()["w"]["fe"]
        assert self._filter_exprs(thread) == ["a > 0", "b > 0"]

    def test_loom_expands_referenced_thread_foreach(self, tmp_path: Path) -> None:
        """The same holds two levels down."""
        project = self._project(
            tmp_path,
            {
                "fe.thread": _FOREACH_THREAD,
                "w.weave": 'config_version: "2.0"\nthreads:\n  - ref: fe.thread\n',
                "top.loom": 'config_version: "2.0"\nweaves:\n  - ref: w.weave\n',
            },
        )
        resolved = self._ctx(project).load("top.loom")
        thread = resolved.document.weave_threads()["w"]["fe"]
        assert self._filter_exprs(thread) == ["a > 0", "b > 0"]

    def test_foreach_values_from_entry_params(self, tmp_path: Path) -> None:
        """foreach values supplied through a weave entry's params expand."""
        thread = _FOREACH_THREAD.replace("values: [a, b]", "values: ${param.cols}")
        project = self._project(
            tmp_path,
            {
                "fe.thread": thread,
                "w.weave": 'config_version: "2.0"\nthreads:\n  - ref: fe.thread\n'
                "    params:\n      cols: [x, y, z]\n",
            },
        )
        resolved = self._ctx(project).load("w.weave")
        assert self._filter_exprs(resolved.document.weave_threads()["w"]["fe"]) == [
            "x > 0",
            "y > 0",
            "z > 0",
        ]

    def test_malformed_foreach_in_referenced_thread_names_thread(self, tmp_path: Path) -> None:
        """A bad foreach block in a referenced thread names that thread."""
        project = self._project(
            tmp_path,
            {
                "fe.thread": _FOREACH_THREAD.replace("values: [a, b]", "values: []"),
                "w.weave": 'config_version: "2.0"\nthreads:\n  - ref: fe.thread\n',
            },
        )
        with pytest.raises(ConfigError, match="foreach block at step index") as exc_info:
            self._ctx(project).load("w.weave")
        assert exc_info.value.file_path == str(project / "fe.thread")

    def test_referenced_steps_match_direct_load(self, tmp_path: Path) -> None:
        """Parity: a thread's steps are the same loaded directly or through a weave."""
        project = self._project(
            tmp_path,
            {
                "fe.thread": _FOREACH_THREAD,
                "w.weave": 'config_version: "2.0"\nthreads:\n  - ref: fe.thread\n',
            },
        )
        ctx = self._ctx(project)
        direct = ctx.load("fe.thread").model
        assert isinstance(direct, Thread)
        via_weave = ctx.load("w.weave").document.weave_threads()["w"]["fe"]
        assert via_weave.steps == direct.steps


# A loom params block declaring ``src``.
_LOOM_SRC = "params:\n  src: {name: src, type: string, default: raw.events}\n"


class TestContextLoadInlineWeave:
    """A loom's inline weave hydrates, cascades, and plans like a weave file."""

    _LOOM = """\
config_version: "2.0"
defaults:
  write:
    mode: append
weaves:
  - name: inline_ops
    config_version: "2.0"
    condition:
      when: "true"
    threads:
      - ref: regional.thread
        as: orders_east
        params:
          region: east
      - name: ops_audit
        config_version: "2.0"
        sources:
          events:
            type: delta
            alias: raw.events
        target:
          alias: ops.audit
        dependencies:
          - orders_east
"""

    _REGIONAL = """\
config_version: "2.0"
params:
  region:
    name: region
    type: string
    required: true
sources:
  orders:
    type: delta
    alias: stg.orders
target:
  alias: "gold.orders_${param.region}"
"""

    @staticmethod
    def _load(tmp_path: Path):
        project = write_project(tmp_path / "inline.weevr")
        write_document(project / "x.loom", TestContextLoadInlineWeave._LOOM)
        write_document(project / "regional.thread", TestContextLoadInlineWeave._REGIONAL)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        return ctx.load("x.loom")

    def test_inline_weave_threads_hydrate(self, tmp_path: Path) -> None:
        """Both the referenced and the inline thread come back hydrated."""
        loaded = self._load(tmp_path)
        threads = loaded.document.weave_threads()["inline_ops"]
        assert set(threads) == {"orders_east", "ops_audit"}
        assert threads["orders_east"].target.alias == "gold.orders_east"

    def test_loom_defaults_cascade_into_inline_weave(self, tmp_path: Path) -> None:
        """Loom defaults reach threads of an inline weave."""
        loaded = self._load(tmp_path)
        assert loaded.document.weave_threads()["inline_ops"]["ops_audit"].write.mode == "append"

    def test_inline_weave_keeps_entry_condition(self, tmp_path: Path) -> None:
        """The weave entry's condition is preserved on the loom model."""
        loaded = self._load(tmp_path)
        assert loaded.model.weaves[0].condition.when == "true"

    @staticmethod
    def _load_declared(tmp_path: Path, loom_params: str, params: dict | None = None):
        loom = (
            'config_version: "2.0"\n' + loom_params + "weaves:\n"
            '  - name: inline_ops\n    config_version: "2.0"\n'
            "    params:\n      tbl: {name: tbl, type: string, default: ops.from_weave}\n"
            "    threads:\n"
            '      - name: ops_audit\n        config_version: "2.0"\n'
            "        sources:\n          events:\n            type: delta\n"
            '            alias: "${param.src}"\n        target:\n'
            '          alias: "${param.tbl}"\n'
        )
        project = write_project(tmp_path / "defaults.weevr")
        write_document(project / "x.loom", loom)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project), params=params)
        return ctx.load("x.loom").document.weave_threads()["inline_ops"]["ops_audit"]

    def test_inline_weave_params_resolve_variables(self, tmp_path: Path) -> None:
        """The inline weave's own params resolve; loom params still reach it."""
        thread = self._load_declared(tmp_path, _LOOM_SRC)
        assert thread.target.alias == "ops.from_weave"
        assert thread.sources["events"].alias == "raw.events"

    def test_inline_weave_defaults_override_loom_defaults(self, tmp_path: Path) -> None:
        """A weave param default wins over a loom param default of the same name."""
        thread = self._load_declared(
            tmp_path, _LOOM_SRC + "  tbl: {name: tbl, type: string, default: ops.from_loom}\n"
        )
        assert thread.target.alias == "ops.from_weave"

    def test_runtime_param_overrides_inline_weave_default(self, tmp_path: Path) -> None:
        """Runtime params still take priority over the inline weave's param defaults."""
        thread = self._load_declared(tmp_path, _LOOM_SRC, params={"tbl": "ops.from_run"})
        assert thread.target.alias == "ops.from_run"

    def test_inline_weave_plans(self, tmp_path: Path) -> None:
        """The inline weave gets an execution plan honouring its dependencies."""
        plans = self._load(tmp_path).execution_plan
        assert [p.weave_name for p in plans] == ["inline_ops"]
        assert plans[0].execution_order == [["orders_east"], ["ops_audit"]]


# ---------------------------------------------------------------------------
# Integration tests — require Spark
# ---------------------------------------------------------------------------


LH_GUID = "22222222-2222-2222-2222-222222222222"


def _messages(diagnostics: list[Diagnostic]) -> list[str]:
    """The messages of the given diagnostics."""
    return [d.message for d in diagnostics]


def _errors(result: RunResult) -> list[str] | None:
    """The messages of a result's error diagnostics; ``None`` when there are none."""
    return [d.message for d in result.diagnostics if d.is_error] or None


def _preview_failures(result: RunResult) -> dict[str, Diagnostic]:
    """The preview's ``E118`` diagnostics, keyed by the thread that failed."""
    return {d.node or "": d for d in result.diagnostics if d.code == "E118"}


def _project_dir(tmp_path: Path) -> Path:
    """Create and return a .weevr project directory in tmp_path."""
    return write_project(tmp_path / "test.weevr")


def _create_thread_yaml(base: Path, name: str, src_alias: str, tgt_path: str) -> Path:
    """Create a minimal thread config at base/threads/<name>.thread."""
    thread_dir = base / "threads"
    thread_dir.mkdir(parents=True, exist_ok=True)
    file_path = thread_dir / f"{name}.thread"
    write_document(
        file_path,
        f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{src_alias}"
target:
  path: "{tgt_path}"
write:
  mode: overwrite
""",
    )
    return file_path


def _create_weave_yaml(base: Path, name: str, thread_names: list[str]) -> Path:
    """Create a minimal weave config referencing threads by ref path."""
    weave_dir = base / "weaves"
    weave_dir.mkdir(parents=True, exist_ok=True)
    file_path = weave_dir / f"{name}.weave"
    threads_yaml = "\n".join(f'  - ref: "threads/{t}.thread"' for t in thread_names)
    write_document(
        file_path,
        f"""\
config_version: "2.0"
threads:
{threads_yaml}
""",
    )
    return file_path


def _create_loom_yaml(base: Path, name: str, weave_names: list[str]) -> Path:
    """Create a minimal loom config referencing weaves by ref path."""
    loom_dir = base / "looms"
    loom_dir.mkdir(parents=True, exist_ok=True)
    file_path = loom_dir / f"{name}.loom"
    weaves_yaml = "\n".join(f'  - ref: "weaves/{w}.weave"' for w in weave_names)
    write_document(
        file_path,
        f"""\
config_version: "2.0"
weaves:
{weaves_yaml}
""",
    )
    return file_path


@pytest.fixture(scope="module")
def one_row_src(spark: SparkSession, module_delta_path) -> str:
    """Read-only one-row Delta source shared across the module."""
    path = module_delta_path("one_row_src")
    spark.createDataFrame([{"id": 1}]).write.format("delta").save(path)
    return path


@pytest.fixture(scope="module")
def id_val_src(spark: SparkSession, module_delta_path) -> str:
    """Read-only ``id``/``val`` Delta source shared across the module."""
    path = module_delta_path("id_val_src")
    spark.createDataFrame([{"id": 1, "val": "a"}]).write.format("delta").save(path)
    return path


@pytest.mark.spark
class TestContextLoad:
    def test_load_thread(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt_path = str(tmp_path / "tgt_data")

        thread_yaml = _create_thread_yaml(tmp_path, "dim_test", one_row_src, tgt_path)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        loaded = ctx.load(thread_yaml)

        assert loaded.config_type == "thread"
        assert loaded.name == "dim_test"
        assert loaded.execution_plan is None

    def test_load_weave(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt = str(tmp_path / "tgt_w")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "t1", one_row_src, tgt)
        weave_yaml = _create_weave_yaml(project, "test_weave", ["t1"])
        ctx = Context(spark=spark, project=project)
        loaded = ctx.load(weave_yaml)

        assert loaded.config_type == "weave"
        assert loaded.config_name == "test_weave"
        assert loaded.execution_plan is not None

    def test_load_loom(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt = str(tmp_path / "tgt_l")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "t1", one_row_src, tgt)
        _create_weave_yaml(project, "w1", ["t1"])
        loom_yaml = _create_loom_yaml(project, "test_loom", ["w1"])
        ctx = Context(spark=spark, project=project)
        loaded = ctx.load(loom_yaml)

        assert loaded.config_type == "loom"
        assert loaded.config_name == "test_loom"
        assert loaded.execution_plan is not None


@pytest.mark.spark
class TestContextRunExecute:
    def test_run_execute_thread(self, spark: SparkSession, tmp_path: Path, id_val_src: str) -> None:
        tgt = str(tmp_path / "tgt_exec")

        thread_yaml = _create_thread_yaml(tmp_path, "t_exec", id_val_src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(thread_yaml)

        assert isinstance(result, RunResult)
        assert result.status == "success"
        assert result.mode == ExecutionMode.EXECUTE
        assert result.config_type == "thread"
        assert result.detail is not None
        assert result.duration_ms >= 0

    def test_run_execute_thread_unknown_rows_warning_reaches_run_result(
        self, spark: SparkSession, tmp_path: Path, id_val_src: str, monkeypatch
    ) -> None:
        """An unattributable write count surfaces on RunResult.warnings."""
        from weevr.operations.target_handle import TargetHandle

        tgt = str(tmp_path / "tgt_unattr")
        monkeypatch.setattr(
            TargetHandle, "commit_metrics_after", lambda self, pre, stamp=None: None
        )

        thread_yaml = _create_thread_yaml(tmp_path, "t_unattr", id_val_src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(thread_yaml)
        monkeypatch.undo()

        assert result.status == "success"
        assert result.detail is not None
        assert result.detail.rows_written is None
        assert result.telemetry is not None
        assert [d.code for d in result.telemetry.root.diagnostics] == ["E119"]
        assert result.warnings == [result.telemetry.root.diagnostics[0].message]

    def test_thread_run_failure_is_a_failed_node_and_a_result_error(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """A thread run that raises: the failed node holds the error, the result lists it once."""
        project = _project_dir(tmp_path)
        thread_yaml = _create_thread_yaml(
            project, "t_broken", "no_such_table_a8", str(tmp_path / "tgt_broken")
        )
        result = Context(spark=spark, project=project).run(thread_yaml)

        assert result.status == "failure"
        assert result.telemetry is not None
        root = result.telemetry.root
        assert isinstance(root, ThreadNode)
        assert root.span.status == "ERROR"
        node_errors = [d for d in root.diagnostics if d.is_error]
        assert [d.code for d in node_errors] == ["E103"]
        result_errors = [d for d in result.diagnostics if d.is_error]
        assert [d.code for d in result_errors] == ["E103"]
        assert result_errors[0] is node_errors[0]
        assert result.warnings == []
        assert result.summary().count(str(node_errors[0])) == 1

    def test_failed_thread_in_weave_holds_its_error_on_its_node(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "t_ok", one_row_src, str(tmp_path / "tgt_ok"))
        bad = _create_thread_yaml(project, "t_bad", "no_such_table_a8", str(tmp_path / "tgt_bad"))
        # Let the healthy thread run even though its sibling fails.
        bad.write_text(bad.read_text() + "failure:\n  on_failure: continue\n")
        weave_yaml = _create_weave_yaml(project, "w_mixed", ["t_ok", "t_bad"])
        result = Context(spark=spark, project=project).run(weave_yaml)

        assert result.status == "partial", result.diagnostics
        assert result.telemetry is not None
        failed = result.telemetry.root.threads["t_bad"]  # type: ignore[union-attr]
        assert [d.code for d in failed.diagnostics] == ["E103"]
        assert result.telemetry.root.threads["t_ok"].diagnostics == []  # type: ignore[union-attr]
        result_errors = [d for d in result.diagnostics if d.is_error]
        assert [d.code for d in result_errors] == ["E103"]
        assert result_errors[0] is failed.diagnostics[0]
        assert result.warnings == []
        summary = result.summary()
        assert summary.count("E103") == 1
        assert summary.count("[t_bad]") == 0

    def test_aliased_entry_condition_gates_the_thread(
        self, spark: SparkSession, tmp_path: Path, id_val_src: str
    ) -> None:
        """An as-aliased entry's condition must actually be evaluated —
        conditions are keyed by effective name, not raw entry name."""
        tgt = str(tmp_path / "tgt_alias_cond")
        absent_gate = str(tmp_path / "gate_never_created")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "t_base", id_val_src, tgt)
        weave_dir = project / "weaves"
        weave_dir.mkdir(parents=True, exist_ok=True)
        weave_yaml = weave_dir / "walias.weave"
        write_document(
            weave_yaml,
            f"""\
config_version: "2.0"
threads:
  - ref: "threads/t_base.thread"
    as: "gated_variant"
    condition:
      when: "table_exists('{absent_gate}')"
""",
        )
        ctx = Context(spark=spark, project=project)
        result = ctx.run(weave_yaml)

        assert result.status == "success"
        assert result.detail is not None
        assert "gated_variant" in result.detail.threads_skipped
        from weevr.delta import delta_table_exists

        assert delta_table_exists(spark, tgt) is False  # the write never ran

    def test_run_execute_weave(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt = str(tmp_path / "tgt_wexec")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "tw1", one_row_src, tgt)
        weave_yaml = _create_weave_yaml(project, "wexec", ["tw1"])
        ctx = Context(spark=spark, project=project)
        result = ctx.run(weave_yaml)

        assert result.status == "success"
        assert result.mode == ExecutionMode.EXECUTE
        assert result.config_type == "weave"
        assert result.detail is not None

    def test_run_execute_loom(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt = str(tmp_path / "tgt_lexec")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "tl1", one_row_src, tgt)
        _create_weave_yaml(project, "wl1", ["tl1"])
        loom_yaml = _create_loom_yaml(project, "lexec", ["wl1"])
        ctx = Context(spark=spark, project=project)
        result = ctx.run(loom_yaml)

        assert result.status == "success"
        assert result.mode == ExecutionMode.EXECUTE
        assert result.config_type == "loom"
        assert result.detail is not None

    def test_context_reusable(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt1 = str(tmp_path / "tgt_reuse1")
        tgt2 = str(tmp_path / "tgt_reuse2")

        yaml1 = _create_thread_yaml(tmp_path / "proj1", "r1", one_row_src, tgt1)
        yaml2 = _create_thread_yaml(tmp_path / "proj2", "r2", one_row_src, tgt2)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))

        r1 = ctx.run(yaml1)
        r2 = ctx.run(yaml2)

        assert r1.status == "success"
        assert r2.status == "success"
        assert r1.config_name != r2.config_name

    def test_weave_level_lookups_passed_through(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        """Weave-level lookups are forwarded from context to execute_weave."""
        tgt = str(tmp_path / "tgt_lkp")
        lkp = str(tmp_path / "lkp_src")
        spark.createDataFrame([{"id": 1, "label": "test"}]).write.format("delta").save(lkp)

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "tw_lkp", one_row_src, tgt)

        # Create a weave with a lookups section
        weave_dir = project / "weaves"
        weave_dir.mkdir(parents=True, exist_ok=True)
        weave_file = weave_dir / "wlkp.weave"
        write_document(
            weave_file,
            f"""\
config_version: "2.0"
lookups:
  labels:
    source:
      type: delta
      alias: "{lkp}"
threads:
  - ref: "threads/tw_lkp.thread"
""",
        )
        ctx = Context(spark=spark, project=project)
        result = ctx.run(weave_file)

        assert result.status == "success"
        assert result.config_type == "weave"

    def test_filter_zero_matches_returns_success_with_warning(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        tgt = str(tmp_path / "tgt_filt")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "tf1", one_row_src, tgt)
        weave_yaml = _create_weave_yaml(project, "wfilt", ["tf1"])
        ctx = Context(spark=spark, project=project)
        result = ctx.run(weave_yaml, threads=["nonexistent"])

        assert result.status == "success"
        assert [d.code for d in result.diagnostics if d.code == "E115"] == ["E115"]
        assert result.warnings == ["No threads matched filter"]


@pytest.mark.spark
class TestValidateMode:
    def test_validate_valid_thread(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        tgt = str(tmp_path / "tgt_val")

        yaml_path = _create_thread_yaml(tmp_path, "vt1", one_row_src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="validate")

        assert result.status == "success"
        assert result.mode == ExecutionMode.VALIDATE
        assert _errors(result) is None

    def test_validate_valid_weave(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        tgt = str(tmp_path / "tgt_vw")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "vt2", one_row_src, tgt)
        weave_yaml = _create_weave_yaml(project, "vw1", ["vt2"])
        ctx = Context(spark=spark, project=project)
        result = ctx.run(weave_yaml, mode="validate")

        assert result.status == "success"
        assert _errors(result) is None

    def test_validate_duplicate_target_threads(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        """Two unordered threads writing one target fail validation, not execution."""
        tgt = str(tmp_path / "tgt_dup")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "load_jan", one_row_src, tgt)
        _create_thread_yaml(project, "load_feb", one_row_src, tgt)
        weave_yaml = _create_weave_yaml(project, "vdup", ["load_jan", "load_feb"])
        ctx = Context(spark=spark, project=project)
        result = ctx.run(weave_yaml, mode="validate")

        assert result.status == "failure"
        (conflict,) = [d for d in result.diagnostics if d.code == "D102"]
        assert conflict.expected is not None
        assert {"load_jan", "load_feb"} <= set(conflict.expected)

    def test_validate_missing_source(self, spark: SparkSession, tmp_path: Path) -> None:
        tgt = str(tmp_path / "tgt_miss")
        yaml_path = _create_thread_yaml(tmp_path, "vmiss", "/nonexistent/path", tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="validate")

        assert result.status == "failure"
        errors = _errors(result)
        assert errors is not None
        assert any("not found" in e for e in errors)

    def test_validate_accepts_condition_gated_same_target_writers(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        """Writers of one target all carrying conditions validate cleanly —
        the conditions assert mutual exclusion."""
        tgt = str(tmp_path / "tgt_cdup")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "load_full", one_row_src, tgt)
        _create_thread_yaml(project, "load_incr", one_row_src, tgt)
        weave_dir = project / "weaves"
        weave_dir.mkdir(parents=True, exist_ok=True)
        weave_yaml = weave_dir / "vcdup.weave"
        write_document(
            weave_yaml,
            f"""\
config_version: "2.0"
threads:
  - ref: "threads/load_full.thread"
    condition:
      when: "table_empty('{tgt}')"
  - ref: "threads/load_incr.thread"
    condition:
      when: "not table_empty('{tgt}')"
""",
        )
        ctx = Context(spark=spark, project=project)
        result = ctx.run(weave_yaml, mode="validate")

        assert result.status == "success"
        assert _errors(result) is None


@pytest.mark.spark
class TestPlanMode:
    def test_plan_thread(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt = str(tmp_path / "tgt_pt")

        yaml_path = _create_thread_yaml(tmp_path, "pt1", one_row_src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="plan")

        assert result.status == "success"
        assert result.mode == ExecutionMode.PLAN
        assert result.execution_plan is None  # threads have no plan

    def test_plan_weave(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt = str(tmp_path / "tgt_pw")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "pw1", one_row_src, tgt)
        weave_yaml = _create_weave_yaml(project, "wpln", ["pw1"])
        ctx = Context(spark=spark, project=project)
        result = ctx.run(weave_yaml, mode="plan")

        assert result.status == "success"
        assert result.execution_plan is not None
        assert len(result.execution_plan) == 1
        assert result.execution_plan[0].weave_name == "wpln"

    def test_plan_loom(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt = str(tmp_path / "tgt_pl")

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "pl1", one_row_src, tgt)
        _create_weave_yaml(project, "wpl1", ["pl1"])
        loom_yaml = _create_loom_yaml(project, "lpln", ["wpl1"])
        ctx = Context(spark=spark, project=project)
        result = ctx.run(loom_yaml, mode="plan")

        assert result.status == "success"
        assert result.execution_plan is not None
        assert len(result.execution_plan) == 1


@pytest.mark.spark
class TestPreviewMode:
    def test_preview_limits_rows(self, spark: SparkSession, tmp_path: Path) -> None:
        src = str(tmp_path / "src_prev")
        tgt = str(tmp_path / "tgt_prev")
        data = [{"id": i, "val": f"v{i}"} for i in range(100)]
        spark.createDataFrame(data).write.format("delta").save(src)

        yaml_path = _create_thread_yaml(tmp_path, "prev1", src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview", sample_rows=10)

        assert result.status == "success"
        assert result.mode == ExecutionMode.PREVIEW
        assert result.preview_data is not None
        assert "prev1" in result.preview_data
        assert result.preview_data["prev1"].count() <= 10

    def test_preview_no_writes(self, spark: SparkSession, tmp_path: Path, one_row_src: str) -> None:
        tgt = str(tmp_path / "tgt_nw")

        yaml_path = _create_thread_yaml(tmp_path, "prev2", one_row_src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        ctx.run(yaml_path, mode="preview")

        # Target should NOT exist after preview
        assert not Path(tgt).exists() or not any(Path(tgt).iterdir())

    @staticmethod
    def _keyed_thread(tmp_path: Path, tgt: str, columns: str = "") -> Path:
        """A thread that appends rows keyed by ``id`` from ``<tmp_path>/src``."""
        yaml_path = tmp_path / "threads" / "keyed.thread"
        yaml_path.parent.mkdir(parents=True, exist_ok=True)
        write_document(
            yaml_path,
            f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{tmp_path / "src"}"
keys:
  surrogate_key:
    name: sk
    columns: [id]
target:
  path: "{tgt}"
{columns}
write:
  mode: append
""",
        )
        return yaml_path

    @pytest.mark.parametrize("declared", [False, True], ids=["table", "declared"])
    def test_preview_shows_the_keys_a_run_writes(
        self, spark: SparkSession, tmp_path: Path, declared: bool
    ) -> None:
        tgt = str(tmp_path / "tgt")
        columns = ""
        if declared:
            # No table yet: the mapping alone gives the type.
            columns = "  columns:\n    id:\n      type: double"
        else:
            spark.sql(f"CREATE TABLE delta.`{tgt}` (id double, sk string) USING delta")
        spark.sql("SELECT 7 AS id").write.format("delta").save(str(tmp_path / "src"))
        yaml_path = self._keyed_thread(tmp_path, tgt, columns)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))

        preview = ctx.run(yaml_path, mode="preview")
        assert preview.status == "success", preview.diagnostics
        shown = (preview.preview_data or {})["keyed"].collect()[0]["sk"]
        assert ctx.run(yaml_path).status == "success"
        assert spark.read.format("delta").load(tgt).collect()[0]["sk"] == shown

    def test_preview_of_a_table_the_warp_will_create(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        tgt = str(tmp_path / "tgt")
        spark.sql("SELECT 7 AS id").write.format("delta").save(str(tmp_path / "src"))
        yaml_path = self._keyed_thread(tmp_path, tgt, "  warp: keyed\n  warp_init: true")
        write_document(
            yaml_path.with_name("keyed.warp"),
            """\
config_version: "2.0"
columns:
  - {name: id, type: double}
  - {name: sk, type: string}
""",
        )
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        preview = ctx.run(yaml_path, mode="preview")
        shown = (preview.preview_data or {})["keyed"].collect()[0]["sk"]
        assert not Path(tgt).exists()
        assert ctx.run(yaml_path).status == "success"
        assert spark.read.format("delta").load(tgt).collect()[0]["sk"] == shown

    def test_preview_never_checks_the_stored_keys(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        # Keys of the arriving type under a double column, which stop a run.
        tgt = str(tmp_path / "tgt")
        spark.sql("SELECT 7 AS id").write.format("delta").save(str(tmp_path / "src"))
        yaml_path = self._keyed_thread(tmp_path, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        assert ctx.run(yaml_path).status == "success"
        table = spark.read.format("delta").load(tgt)
        writer = table.selectExpr("CAST(id AS double) AS id", "sk").write.format("delta")
        writer.mode("overwrite").option("overwriteSchema", "true").save(tgt)

        assert ctx.run(yaml_path, mode="preview").status == "success"
        stopped = ctx.run(yaml_path)
        assert stopped.status == "failure"
        assert "E136" in [d.code for d in stopped.diagnostics]

    def test_preview_works_when_the_target_cannot_be_read(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def unreadable(*_: object, **__: object) -> None:
            raise RuntimeError("no access")

        spark.sql("SELECT 7 AS id").write.format("delta").save(str(tmp_path / "src"))
        explicit = "  mapping_mode: explicit\n  columns:\n    id: {}\n    sk: {}"
        yaml_path = self._keyed_thread(tmp_path, str(tmp_path / "tgt"), explicit)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        monkeypatch.setattr("weevr.operations.writers.existing_target_schema", unreadable)
        assert ctx.run(yaml_path, mode="preview").status == "success"


@pytest.mark.spark
class TestColumnSetWiring:
    """Smoke tests verifying column_sets flow through Context.run() to the engine."""

    def test_param_sourced_column_set_rename(self, spark: SparkSession, tmp_path: Path) -> None:
        """A param-backed column_set declared on a weave renames columns end-to-end."""
        src = str(tmp_path / "src_cs")
        tgt = str(tmp_path / "tgt_cs")
        spark.createDataFrame([{"old_col": 1, "other": 2}]).write.format("delta").save(src)

        project = _project_dir(tmp_path)

        # Thread with a rename step that references a column set by name
        thread_dir = project / "threads"
        thread_dir.mkdir(parents=True, exist_ok=True)
        thread_file = thread_dir / "cs_thread.thread"
        write_document(
            thread_file,
            f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{src}"
steps:
  - rename:
      column_set: my_mapping
target:
  path: "{tgt}"
write:
  mode: overwrite
""",
        )

        # Weave with a param-sourced column_set definition
        weave_dir = project / "weaves"
        weave_dir.mkdir(parents=True, exist_ok=True)
        weave_file = weave_dir / "cs_weave.weave"
        write_document(
            weave_file,
            """\
config_version: "2.0"
column_sets:
  my_mapping:
    param: col_map
threads:
  - ref: "threads/cs_thread.thread"
""",
        )

        # Runtime params supply the mapping dict
        ctx = Context(
            spark=spark,
            project=project,
            params={"col_map": {"old_col": "new_col"}},
        )
        result = ctx.run(weave_file)

        assert result.status == "success", result.warnings
        assert result.config_type == "weave"

        output = spark.read.format("delta").load(tgt)
        assert "new_col" in output.columns
        assert "old_col" not in output.columns


# ---------------------------------------------------------------------------
# Execution log-level wiring — argument > effective YAML > standard
# ---------------------------------------------------------------------------


def _stub_execution_project(
    tmp_path: Path,
    *,
    loom_extra: str = "",
    weave_extra: str = "",
    thread_extra: str = "",
) -> Path:
    """Minimal thread/weave/loom project for execution-settings tests."""
    project = write_project(tmp_path / "stub.weevr")
    (project / "threads").mkdir()
    write_document(
        project / "threads" / "stub.thread",
        'config_version: "2.0"\n'
        "sources:\n  data:\n    type: delta\n    alias: raw\n"
        "target:\n  alias: out\n" + thread_extra,
    )
    write_document(
        project / "stub.weave",
        'config_version: "2.0"\nthreads:\n  - ref: threads/stub.thread\n' + weave_extra,
    )
    write_document(
        project / "stub.loom", 'config_version: "2.0"\nweaves:\n  - ref: stub.weave\n' + loom_extra
    )
    return project


class TestRunRecordsProject:
    """Run output carries the project root and identity the Context used."""

    def test_plan_result_shows_root_and_identity(self, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        result = ctx.run("stub.weave", mode="plan")
        assert result.project == ctx.project
        assert result.project_root == str(project)
        summary = result.summary()
        assert str(project) in summary
        assert TEST_PROJECT_ID in summary

    def test_load_exposes_project(self, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        loaded = ctx.load("stub.loom")
        assert loaded.project == ctx.project
        assert loaded.project_root == str(project)


class TestContextRunStore:
    """``Context.run_store``: the project's Run Store, with the Context override first."""

    def _project(self, tmp_path: Path, run_store: dict | None = None) -> Path:
        project = _stub_execution_project(tmp_path)
        body: dict = {"config_version": "2.0", "id": TEST_PROJECT_ID, "name": "sales"}
        if run_store is not None:
            body["run_store"] = run_store
        write_document(project / "weevr.yaml", body, kind="project")
        return project

    def test_local_project_defaults_to_its_tooling_space(self, tmp_path: Path) -> None:
        project = self._project(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        store = ctx.run_store
        assert store is not None
        assert store.base == f"{project}/.weevr/run_store"
        assert store.schema == "weevr_sales"
        assert str(store.project_id) == TEST_PROJECT_ID

    def test_weevr_yaml_settings_apply(self, tmp_path: Path) -> None:
        project = self._project(tmp_path, {"layout": "shared", "schema": "weevr_ops"})
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        assert ctx.run_store is not None
        assert ctx.run_store.layout == "shared"
        assert ctx.run_store.schema == "weevr_ops"

    def test_context_argument_overrides_weevr_yaml(self, tmp_path: Path) -> None:
        from weevr.model.project import RunStore

        project = self._project(tmp_path, {"layout": "shared", "schema": "weevr_ops"})
        ctx = Context(
            spark=MagicMock(spec=SparkSession),
            project=str(project),
            run_store=RunStore(schema="mine"),
        )
        assert ctx.run_store is not None
        assert ctx.run_store.layout == "per_project"
        assert ctx.run_store.schema == "mine"

    def test_run_store_must_be_run_store_settings(self, tmp_path: Path) -> None:
        project = self._project(tmp_path)
        with pytest.raises(TypeError, match="run_store"):
            Context(
                spark=MagicMock(spec=SparkSession),
                project=str(project),
                run_store={"layout": "shared"},  # type: ignore[arg-type]
            )

    def test_connection_unknown_before_any_load_is_r201(self, tmp_path: Path) -> None:
        project = self._project(tmp_path, {"connection": "central"})
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        with pytest.raises(ConfigError) as exc_info:
            _ = ctx.run_store
        [diag] = exc_info.value.diagnostics
        assert diag.code == "R201"

    def test_connection_resolves_through_the_loaded_config(self, tmp_path: Path) -> None:
        project = self._project(tmp_path, {"connection": "central"})
        write_document(
            project / "stub.loom",
            'config_version: "2.0"\nweaves:\n  - ref: stub.weave\n'
            "connections:\n  central:\n    type: onelake\n"
            "    workspace: ops-ws\n    lakehouse: central-lh\n",
        )
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        ctx.load("stub.loom")
        assert ctx.run_store is not None
        assert (
            ctx.run_store.base
            == "abfss://ops-ws@onelake.dfs.fabric.microsoft.com/central-lh.Lakehouse"
        )

    def test_loading_a_config_without_connections_keeps_the_registry(self, tmp_path: Path) -> None:
        project = self._project(tmp_path, {"connection": "central"})
        write_document(
            project / "stub.loom",
            'config_version: "2.0"\nweaves:\n  - ref: stub.weave\n'
            "connections:\n  central:\n    type: onelake\n"
            "    workspace: ops-ws\n    lakehouse: central-lh\n",
        )
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        ctx.load("stub.loom")
        ctx.load("stub.weave")
        assert ctx.run_store is not None
        assert (
            ctx.run_store.base
            == "abfss://ops-ws@onelake.dfs.fabric.microsoft.com/central-lh.Lakehouse"
        )

    def _project_with_connection(self, tmp_path: Path, workspace: str, **extra: Any) -> Path:
        project = _stub_execution_project(tmp_path)
        body: dict = {
            "config_version": "2.0",
            "id": TEST_PROJECT_ID,
            "name": "sales",
            "run_store": {"connection": "central"},
            "connections": {
                "central": {"type": "onelake", "workspace": workspace, "lakehouse": "proj-lh"}
            },
            **extra,
        }
        write_document(project / "weevr.yaml", body, kind="project")
        return project

    def test_project_connection_resolves_before_any_load(self, tmp_path: Path) -> None:
        project = self._project_with_connection(tmp_path, "proj-ws")
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        assert ctx.run_store is not None
        assert (
            ctx.run_store.base
            == "abfss://proj-ws@onelake.dfs.fabric.microsoft.com/proj-lh.Lakehouse"
        )

    def test_project_connection_reads_context_params(self, tmp_path: Path) -> None:
        ws = {"ws": {"name": "ws", "type": "string", "required": False, "default": "dev-ws"}}
        project = self._project_with_connection(tmp_path, "${param.ws}", params=ws)
        default = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        assert default.run_store is not None
        assert default.run_store.base.startswith("abfss://dev-ws@")
        ctx = Context(
            spark=MagicMock(spec=SparkSession), project=str(project), params={"ws": "prod-ws"}
        )
        assert ctx.run_store is not None
        assert ctx.run_store.base.startswith("abfss://prod-ws@")

    def test_only_the_named_project_connection_is_resolved(self, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path)
        body: dict = {
            "config_version": "2.0",
            "id": TEST_PROJECT_ID,
            "name": "sales",
            "run_store": {"connection": "central"},
            "connections": {
                "central": {"type": "onelake", "workspace": "proj-ws", "lakehouse": "proj-lh"},
                "broken": {
                    "type": "onelake",
                    "workspace": "${param.missing}",
                    "lakehouse": "lh",
                },
            },
        }
        write_document(project / "weevr.yaml", body, kind="project")
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        assert ctx.run_store is not None
        assert (
            ctx.run_store.base
            == "abfss://proj-ws@onelake.dfs.fabric.microsoft.com/proj-lh.Lakehouse"
        )

    @pytest.mark.parametrize(
        ("has_schemas", "layout", "table"),
        [
            (True, "per_project", "weevr_sales/execution_history"),
            (None, "per_project", "weevr_sales/execution_history"),
            (False, "per_project", "weevr_sales_execution_history"),
            (True, "shared", "weevr/execution_history"),
            (False, "shared", "weevr_execution_history"),
        ],
    )
    def test_the_lakehouse_decides_the_table_form(
        self, tmp_path: Path, has_schemas: bool | None, layout: str, table: str
    ) -> None:
        settings = {"connection": "central", "layout": layout}
        project = self._project_with_connection(tmp_path, "proj-ws", run_store=settings)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        with patch("weevr.config.fabric.lakehouse_has_schemas", return_value=has_schemas):
            store = ctx.run_store
        assert store is not None
        assert store.schema_enabled is (has_schemas is not False)
        assert store.tables["execution_history"].path == f"{store.base}/Tables/{table}"
        results = table.replace("execution_history", "validation_results")
        assert store.tables["validation_results"].path == f"{store.base}/Tables/{results}"

    def test_the_lakehouse_is_asked_once_per_base(self, tmp_path: Path) -> None:
        project = self._project_with_connection(tmp_path, "proj-ws")
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        with patch("weevr.config.fabric.lakehouse_has_schemas", return_value=False) as detect:
            forms = [ctx.run_store.schema_enabled for _ in range(3)]  # type: ignore[union-attr]
        assert forms == [False, False, False]
        detect.assert_called_once()
        assert detect.call_args.args[1] == ctx.run_store.base  # type: ignore[union-attr]

    def test_an_unknown_answer_is_asked_again(self, tmp_path: Path) -> None:
        project = self._project_with_connection(tmp_path, "proj-ws")
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        answers = [None, False, True]
        with patch("weevr.config.fabric.lakehouse_has_schemas", side_effect=answers) as detect:
            forms = [ctx.run_store.schema_enabled for _ in range(3)]  # type: ignore[union-attr]
        assert forms == [True, False, False]
        assert detect.call_count == 2

    def test_a_local_store_keeps_the_schema_form(self, tmp_path: Path) -> None:
        project = self._project(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        store = ctx.run_store
        assert store is not None
        assert store.schema_enabled is True
        assert store.tables["execution_history"].path.endswith("/weevr_sales/execution_history")

    def test_loaded_config_connection_wins_by_name(self, tmp_path: Path) -> None:
        project = self._project_with_connection(tmp_path, "proj-ws")
        write_document(
            project / "stub.loom",
            'config_version: "2.0"\nweaves:\n  - ref: stub.weave\n'
            "connections:\n  central:\n    type: onelake\n"
            "    workspace: ops-ws\n    lakehouse: central-lh\n",
        )
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        ctx.load("stub.loom")
        assert ctx.run_store is not None
        assert (
            ctx.run_store.base
            == "abfss://ops-ws@onelake.dfs.fabric.microsoft.com/central-lh.Lakehouse"
        )


class TestLogLevelWiring:
    """The console level ladder: argument > WEEVR_LOG_LEVEL > telemetry.level > standard."""

    @pytest.fixture(autouse=True)
    def _no_env_level(self, monkeypatch) -> None:
        monkeypatch.delenv("WEEVR_LOG_LEVEL", raising=False)

    def _ctx(self, project: Path, **kwargs) -> Context:
        mock_spark = MagicMock(spec=SparkSession)
        if "log_level" not in kwargs:
            return Context(spark=mock_spark, project=str(project), **kwargs)
        with pytest.warns(DeprecationWarning, match="telemetry.level"):
            return Context(spark=mock_spark, project=str(project), **kwargs)

    @staticmethod
    def _patch_modes(monkeypatch, ctx: Context, seen_levels: list) -> None:
        """Stub all four mode handlers, recording the applied level on entry."""
        from weevr.model.execution import LogLevel as LL

        def _stub(*args, **kwargs):
            seen_levels.append(ctx.log_level)
            return RunResult(
                status="success",
                mode=ExecutionMode.EXECUTE,
                config_type="weave",
                config_name="stub",
            )

        assert isinstance(ctx.log_level, LL)
        monkeypatch.setattr(ctx, "_run_execute", _stub)
        monkeypatch.setattr(ctx, "_run_validate", _stub)
        monkeypatch.setattr(ctx, "_run_plan", _stub)
        monkeypatch.setattr(ctx, "_run_preview", _stub)

    def test_omitted_argument_is_provisional_standard(self, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path)
        ctx = self._ctx(project)
        assert ctx.log_level.value == "standard"

    def test_invalid_argument_still_raises(self) -> None:
        mock_spark = MagicMock(spec=SparkSession)
        with pytest.raises(ValueError, match="log_level"), pytest.warns(DeprecationWarning):
            Context(spark=mock_spark, project="dummy", log_level="nope")

    @pytest.mark.parametrize("mode", ["execute", "validate", "plan", "preview"])
    def test_yaml_applies_in_every_mode(self, tmp_path: Path, monkeypatch, mode: str) -> None:
        """Effective YAML level is applied before mode dispatch, all modes."""
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  level: minimal\n")
        ctx = self._ctx(project)
        seen: list = []
        self._patch_modes(monkeypatch, ctx, seen)

        ctx.run("stub.weave", mode=mode)

        assert [lv.value for lv in seen] == ["minimal"]
        assert ctx.log_level.value == "minimal"

    @pytest.mark.parametrize("mode", ["execute", "validate", "plan", "preview"])
    def test_argument_beats_yaml(self, tmp_path: Path, monkeypatch, mode: str) -> None:
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  level: minimal\n")
        ctx = self._ctx(project, log_level="verbose")
        seen: list = []
        self._patch_modes(monkeypatch, ctx, seen)

        ctx.run("stub.weave", mode=mode)

        assert [lv.value for lv in seen] == ["verbose"]
        assert ctx.log_level.value == "verbose"

    def test_default_when_neither(self, tmp_path: Path, monkeypatch) -> None:
        project = _stub_execution_project(tmp_path)
        ctx = self._ctx(project)
        seen: list = []
        self._patch_modes(monkeypatch, ctx, seen)

        ctx.run("stub.weave", mode="validate")

        assert [lv.value for lv in seen] == ["standard"]

    def test_loom_yaml_level_applies(self, tmp_path: Path, monkeypatch) -> None:
        project = _stub_execution_project(tmp_path, loom_extra="telemetry:\n  level: debug\n")
        ctx = self._ctx(project)
        seen: list = []
        self._patch_modes(monkeypatch, ctx, seen)

        ctx.run("stub.loom", mode="validate")

        assert [lv.value for lv in seen] == ["debug"]

    def test_thread_yaml_applies_to_a_standalone_thread(self, tmp_path: Path, monkeypatch) -> None:
        """A standalone thread run uses the thread's own telemetry.level."""
        project = _stub_execution_project(tmp_path, thread_extra="telemetry:\n  level: minimal\n")
        ctx = self._ctx(project)
        seen: list = []
        self._patch_modes(monkeypatch, ctx, seen)

        ctx.run("threads/stub.thread", mode="validate")

        assert [lv.value for lv in seen] == ["minimal"]

    def test_load_applies_effective_level(self, tmp_path: Path) -> None:
        """load() applies the effective YAML level, same as run()."""
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  level: minimal\n")
        ctx = self._ctx(project)

        ctx.load("stub.weave")

        assert ctx.log_level.value == "minimal"

    def test_load_argument_still_beats_yaml(self, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  level: minimal\n")
        ctx = self._ctx(project, log_level="verbose")

        ctx.load("stub.weave")

        assert ctx.log_level.value == "verbose"

    def test_environment_beats_yaml(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setenv("WEEVR_LOG_LEVEL", "debug")
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  level: minimal\n")
        ctx = self._ctx(project)
        seen: list = []
        self._patch_modes(monkeypatch, ctx, seen)

        ctx.run("stub.weave", mode="validate")

        assert [lv.value for lv in seen] == ["debug"]

    def test_argument_beats_environment(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setenv("WEEVR_LOG_LEVEL", "debug")
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  level: minimal\n")
        ctx = self._ctx(project, log_level="verbose")
        seen: list = []
        self._patch_modes(monkeypatch, ctx, seen)

        ctx.run("stub.weave", mode="validate")

        assert [lv.value for lv in seen] == ["verbose"]

    def test_environment_level_is_case_insensitive(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setenv("WEEVR_LOG_LEVEL", " Verbose ")
        ctx = self._ctx(_stub_execution_project(tmp_path))
        assert ctx.log_level.value == "verbose"

    def test_empty_environment_is_unset(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setenv("WEEVR_LOG_LEVEL", "")
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  level: minimal\n")
        ctx = self._ctx(project)
        ctx.load("stub.weave")
        assert ctx.log_level.value == "minimal"

    def test_invalid_environment_raises(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setenv("WEEVR_LOG_LEVEL", "loud")
        with pytest.raises(ValueError, match="WEEVR_LOG_LEVEL"):
            self._ctx(_stub_execution_project(tmp_path))

    def test_project_level_applies(self, tmp_path: Path, monkeypatch) -> None:
        project = _stub_execution_project(tmp_path)
        (project / "weevr.yaml").write_text(
            (project / "weevr.yaml").read_text() + "telemetry:\n  level: verbose\n"
        )
        ctx = self._ctx(project)
        ctx.load("stub.weave")
        assert ctx.log_level.value == "verbose"

    def test_no_argument_no_deprecation_warning(self, tmp_path: Path) -> None:
        import warnings as warnings_module

        with warnings_module.catch_warnings():
            warnings_module.simplefilter("error", DeprecationWarning)
            self._ctx(_stub_execution_project(tmp_path))


# ---------------------------------------------------------------------------
# Trace gating — standalone weave and thread runs
# ---------------------------------------------------------------------------


class _Unmounted(Exception):
    """A sink's own construction failure."""


class _Sink:
    """A sink that keeps every record."""

    name = "keeping"
    level = "debug"

    def __init__(self) -> None:
        self.records: list[Any] = []

    def open(self, run: Any) -> None:
        """Ignore the run identity."""

    def emit(self, record: Any) -> None:
        """Keep the record."""
        self.records.append(record)

    def close(self, summary: Any) -> None:
        """Ignore the summary."""


@pytest.fixture
def _mirror_off():
    """Turn the records mirror logger off: with no sink, the run then has no consumer."""
    records = logging.getLogger("weevr.telemetry.records")
    records.setLevel(logging.CRITICAL + 1)
    yield
    records.setLevel(logging.NOTSET)


class TestStandaloneTraceGating:
    def _weave_result(self):
        from weevr.engine.result import WeaveResult

        return WeaveResult(
            status="success",
            weave_name="stub",
            thread_results=[],
            threads_skipped=[],
            duration_ms=1,
        )

    def _thread_result(self):
        from weevr.engine.result import ThreadResult

        return ThreadResult(
            status="success",
            thread_name="stub",
            rows_written=0,
            write_mode="overwrite",
            target_path="/data/out",
        )

    @patch("weevr.context.execute_weave")
    @pytest.mark.usefixtures("_mirror_off")
    def test_standalone_weave_spans_false_creates_no_collector(
        self, mock_weave, tmp_path: Path
    ) -> None:
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  spans: false\n")
        mock_weave.return_value = self._weave_result()
        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(spark=mock_spark, project=str(project))

        result = ctx.run("stub.weave")

        assert result.status == "success"
        assert result.telemetry is None
        assert mock_weave.call_args.kwargs["collector"] is None

    @patch("weevr.context.execute_weave")
    def test_standalone_weave_traces_by_default(self, mock_weave, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path)
        mock_weave.return_value = self._weave_result()
        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(spark=mock_spark, project=str(project))

        result = ctx.run("stub.weave")

        assert result.status == "success"
        assert mock_weave.call_args.kwargs["collector"] is not None

    @patch("weevr.context.execute_thread")
    def test_standalone_thread_collects_spans_by_default(self, mock_thread, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path)
        mock_thread.return_value = self._thread_result()
        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(spark=mock_spark, project=str(project))

        result = ctx.run("threads/stub.thread")

        assert result.status == "success"
        assert mock_thread.call_args.kwargs["collector"] is not None

    @patch("weevr.context.execute_thread")
    @pytest.mark.usefixtures("_mirror_off")
    def test_standalone_thread_spans_false_creates_no_collector(
        self, mock_thread, tmp_path: Path
    ) -> None:
        project = _stub_execution_project(tmp_path, thread_extra="telemetry:\n  spans: false\n")
        mock_thread.return_value = self._thread_result()
        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(spark=mock_spark, project=str(project))

        result = ctx.run("threads/stub.thread")

        assert result.status == "success"
        assert result.telemetry is None
        assert mock_thread.call_args.kwargs["collector"] is None

    @patch("weevr.context.execute_thread")
    def test_spans_false_still_reports_to_the_logging_mirror(
        self, mock_thread, tmp_path: Path
    ) -> None:
        """With spans off and no sink, the mirror logger at its default level still listens."""
        project = _stub_execution_project(tmp_path, thread_extra="telemetry:\n  spans: false\n")
        mock_thread.return_value = self._thread_result()
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))

        result = ctx.run("threads/stub.thread")

        assert result.telemetry is None
        collector = mock_thread.call_args.kwargs["collector"]
        assert collector is not None
        assert collector.dispatch is not None

    @patch("weevr.context.execute_weave")
    def test_spans_false_with_sinks_still_streams(self, mock_weave, tmp_path: Path) -> None:
        """With spans off, a run with sinks keeps a collector carrying the dispatcher."""
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  spans: false\n")
        mock_weave.return_value = self._weave_result()
        sink = _Sink()
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project), sinks=[sink])

        result = ctx.run("stub.weave")

        assert result.telemetry is None
        collector = mock_weave.call_args.kwargs["collector"]
        assert collector is not None
        assert collector.dispatch is not None


class TestTelemetryBlockAtRunTime:
    """The run reads the loaded config's telemetry: sinks beside the Context's, redaction."""

    def _weave_result(self):
        from weevr.engine.result import WeaveResult

        return WeaveResult(
            status="success",
            weave_name="stub",
            thread_results=[],
            threads_skipped=[],
            duration_ms=1,
        )

    @patch("weevr.context.execute_weave")
    def test_context_sinks_receive_records_beside_resolved_sink_declarations(
        self, mock_weave, tmp_path: Path
    ) -> None:
        project = _stub_execution_project(
            tmp_path, weave_extra="telemetry:\n  sinks:\n    files:\n      type: file\n"
        )
        mock_weave.return_value = self._weave_result()
        sink = _Sink()
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project), sinks=[sink])

        assert ctx.run("stub.weave").status == "success"

        assert [r.event_name.value for r in sink.records][-1] == "run_completed"
        assert set(ctx.load("stub.weave").document.telemetry.sinks or {}) == {"files"}

    @patch("weevr.context.execute_weave")
    def test_redaction_off_warns_once_on_the_result(self, mock_weave, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  redact: false\n")
        mock_weave.return_value = self._weave_result()
        sink = _Sink()
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project), sinks=[sink])

        result = ctx.run("stub.weave")

        assert [d.code for d in result.run_level_diagnostics] == ["E123"]
        assert [d.code for d in result.run_summary.diagnostics] == ["E123"]
        streamed = [r.attributes.get("weevr.diagnostic.code") for r in sink.records]
        assert streamed.count("E123") == 1

    @patch("weevr.context.execute_weave")
    def test_redaction_off_turns_the_sinks_redactor_off(self, mock_weave, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path, weave_extra="telemetry:\n  redact: false\n")
        mock_weave.return_value = self._weave_result()
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project), sinks=[_Sink()])
        seen: list[bool] = []

        def _run_execute(loaded: Any, **kwargs: Any) -> RunResult:
            seen.append(kwargs["dispatch"].redactor.enabled)
            return RunResult(
                status="success",
                mode=ExecutionMode.EXECUTE,
                config_type="weave",
                config_name="stub",
            )

        with patch.object(ctx, "_run_execute", side_effect=_run_execute):
            ctx.run("stub.weave")
        assert seen == [False]

    @patch("weevr.context.execute_weave")
    def test_redaction_on_by_default(self, mock_weave, tmp_path: Path) -> None:
        mock_weave.return_value = self._weave_result()
        project = _stub_execution_project(tmp_path)
        result = Context(spark=MagicMock(spec=SparkSession), project=str(project)).run("stub.weave")
        assert "E123" not in [d.code for d in result.run_level_diagnostics]


def _json_events(out: str) -> list[str]:
    """The ``event_name`` of each JSON line written to stdout, in order."""
    return [json.loads(line)["event_name"] for line in out.splitlines() if line.startswith("{")]


def _run_files(project: Path) -> list[Path]:
    """The ``run-summary.json`` files under the project's local Run Store."""
    return sorted((project / ".weevr" / "run_store").rglob("run-summary.json"))


@pytest.mark.default_sinks
class TestDefaultSinks:
    """With no telemetry configured, a run reports to its invocation's default sinks."""

    def _weave_result(self):
        from weevr.engine.result import WeaveResult

        return WeaveResult(
            status="success",
            weave_name="stub",
            thread_results=[],
            threads_skipped=[],
            duration_ms=1,
        )

    @pytest.fixture(autouse=True)
    def _headless(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("weevr.telemetry.defaults.in_ipython_kernel", lambda: False)

    @patch("weevr.context.execute_weave")
    def test_a_headless_run_writes_json_lines_and_run_files(
        self, mock_weave, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        mock_weave.return_value = self._weave_result()
        project = _stub_execution_project(tmp_path)
        result = Context(spark=MagicMock(spec=SparkSession), project=str(project)).run("stub.weave")
        events = _json_events(capsys.readouterr().out)
        assert (events[0], events[-1]) == ("run_started", "run_completed")
        [summary] = _run_files(project)
        assert json.loads(summary.read_text())["status"] == "success"
        assert result.run_summary is not None
        names = [artifact.name for artifact in result.run_summary.artifacts]
        assert "execution_history" in names
        assert "E122" not in [d.code for d in result.run_level_diagnostics]

    @patch("weevr.context.execute_weave")
    def test_an_in_memory_project_skips_the_run_store_without_e122(
        self, mock_weave, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from documents import parts_from_tree
        from weevr.config import InMemorySource

        mock_weave.return_value = self._weave_result()
        project = _stub_execution_project(tmp_path)
        source = InMemorySource(parts_from_tree(project))
        result = Context(spark=MagicMock(spec=SparkSession), project=source).run("stub.weave")
        assert result.status == "success"
        assert "E122" not in [d.code for d in result.run_level_diagnostics]
        assert _json_events(capsys.readouterr().out)[-1] == "run_completed"

    @patch("weevr.context.execute_weave")
    def test_a_declared_run_store_in_memory_still_warns_e122(
        self, mock_weave, tmp_path: Path
    ) -> None:
        from documents import parts_from_tree
        from weevr.config import InMemorySource

        mock_weave.return_value = self._weave_result()
        project = _stub_execution_project(
            tmp_path, weave_extra="telemetry:\n  sinks:\n    history:\n      type: run_store\n"
        )
        source = InMemorySource(parts_from_tree(project))
        result = Context(spark=MagicMock(spec=SparkSession), project=source).run("stub.weave")
        assert [d.code for d in result.run_level_diagnostics].count("E122") == 1

    @patch("weevr.context.execute_weave")
    def test_declared_sinks_join_the_defaults(
        self, mock_weave, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        mock_weave.return_value = self._weave_result()
        elsewhere = tmp_path / "elsewhere"
        project = _stub_execution_project(
            tmp_path,
            weave_extra=f"telemetry:\n  sinks:\n    copy:\n      type: file\n"
            f"      path: {elsewhere.as_posix()}\n",
        )
        Context(spark=MagicMock(spec=SparkSession), project=str(project)).run("stub.weave")
        assert len(_run_files(project)) == 1
        assert len(list(elsewhere.rglob("run-summary.json"))) == 1
        assert _json_events(capsys.readouterr().out).count("run_completed") == 1

    @patch("weevr.context.execute_weave")
    def test_a_declared_sink_of_a_defaults_name_replaces_it(
        self, mock_weave, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        mock_weave.return_value = self._weave_result()
        elsewhere = tmp_path / "elsewhere"
        project = _stub_execution_project(
            tmp_path,
            weave_extra="telemetry:\n  sinks:\n"
            "    stdout:\n      type: stdout\n      level: minimal\n"
            f"    run_store:\n      type: file\n      path: {elsewhere.as_posix()}\n",
        )
        Context(spark=MagicMock(spec=SparkSession), project=str(project)).run("stub.weave")
        assert _run_files(project) == []
        assert len(list(elsewhere.rglob("run-summary.json"))) == 1
        assert _json_events(capsys.readouterr().out) == []

    @patch("weevr.context.execute_weave")
    def test_a_context_sink_of_a_defaults_name_replaces_it(
        self, mock_weave, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        mock_weave.return_value = self._weave_result()
        project = _stub_execution_project(tmp_path)
        sink = _Sink()
        sink.name = "stdout"
        Context(spark=MagicMock(spec=SparkSession), project=str(project), sinks=[sink]).run(
            "stub.weave"
        )
        assert _json_events(capsys.readouterr().out) == []
        assert sink.records[-1].event_name.value == "run_completed"
        assert len(_run_files(project)) == 1

    @pytest.mark.parametrize("tier", ["project", "weave"])
    @patch("weevr.context.execute_weave")
    def test_defaults_off_leaves_only_the_declared_sinks(
        self, mock_weave, tier: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        mock_weave.return_value = self._weave_result()
        if tier == "weave":
            project = _stub_execution_project(
                tmp_path, weave_extra="telemetry:\n  defaults: false\n"
            )
        else:
            project = _stub_execution_project(tmp_path)
            write_project(project, telemetry={"defaults": False})
        sink = _Sink()
        Context(spark=MagicMock(spec=SparkSession), project=str(project), sinks=[sink]).run(
            "stub.weave"
        )
        assert _json_events(capsys.readouterr().out) == []
        assert _run_files(project) == []
        assert sink.records[-1].event_name.value == "run_completed"

    @patch("weevr.context.execute_weave")
    def test_a_notebook_run_shows_the_cell_and_writes_the_driver_log(
        self,
        mock_weave,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        mock_weave.return_value = self._weave_result()
        monkeypatch.setattr("weevr.telemetry.defaults.in_ipython_kernel", lambda: True)
        project = _stub_execution_project(tmp_path)
        logged: list[tuple[str, str]] = []
        jvm_logger = MagicMock()
        jvm_logger.info.side_effect = lambda line: logged.append(("info", line))
        spark = MagicMock(spec=SparkSession)
        spark._jvm = MagicMock()
        spark._jvm.org.apache.logging.log4j.LogManager.getLogger.return_value = jvm_logger

        result = Context(spark=spark, project=str(project)).run("stub.weave")

        out = capsys.readouterr().out
        assert out.strip() and _json_events(out) == []
        events = [json.loads(line)["event_name"] for _, line in logged]
        assert (events[0], events[-1]) == ("run_started", "run_completed")
        assert len(_run_files(project)) == 1
        assert "E121" not in [d.code for d in result.run_level_diagnostics]

    @patch("weevr.context.execute_weave")
    def test_a_notebook_without_a_driver_jvm_falls_back_to_stdout_with_e121(
        self,
        mock_weave,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        mock_weave.return_value = self._weave_result()
        monkeypatch.setattr("weevr.telemetry.defaults.in_ipython_kernel", lambda: True)
        project = _stub_execution_project(tmp_path)
        result = Context(spark=MagicMock(spec=SparkSession), project=str(project)).run("stub.weave")
        assert [d.code for d in result.run_level_diagnostics].count("E121") == 1
        assert [d.code for d in result.run_summary.diagnostics].count("E121") == 1
        out = capsys.readouterr().out
        events = _json_events(out)
        assert (events[-1], events.count("run_completed")) == ("run_completed", 1)
        cell_lines = [line for line in out.splitlines() if line and not line.startswith("{")]
        assert cell_lines, "the cell sink shows progression beside the fallback's JSON lines"

    @pytest.mark.parametrize("mode", ["execute", "validate"])
    def test_a_config_that_fails_to_load_still_reaches_the_defaults(
        self, mode: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        project = _stub_execution_project(tmp_path)
        write_document(project / "broken.weave", 'config_version: "2.0"\nthreads: 5\n')
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        if mode == "execute":
            with pytest.raises(ConfigError):
                ctx.run("broken.weave", correlation_id="job-7")
        else:
            assert ctx.run("broken.weave", mode=mode, correlation_id="job-7").status == "failure"
        events = _json_events(capsys.readouterr().out)
        assert events[-1] == "run_completed"
        assert (events.count("run_started"), events.count("run_completed")) == (1, 1)
        files = _run_files(project)
        assert len(files) == (1 if mode == "execute" else 0)
        if files:
            summary = json.loads(files[0].read_text())
            assert summary["status"] == "failure"
            assert (summary["source_kind"], summary["correlation_id"]) == ("local", "job-7")


@pytest.mark.default_sinks
class TestDefaultSinksAreIsolated:
    """A default sink that fails never takes the run's other sinks with it."""

    @pytest.fixture(autouse=True)
    def _headless(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("weevr.telemetry.defaults.in_ipython_kernel", lambda: False)

    def _weave_result(self):
        from weevr.engine.result import WeaveResult

        return WeaveResult(
            status="success",
            weave_name="stub",
            thread_results=[],
            threads_skipped=[],
            duration_ms=1,
        )

    @patch("weevr.context.RunStoreSink", side_effect=_Unmounted("no lakehouse mounted"))
    @patch("weevr.context.execute_weave")
    def test_a_sink_that_fails_to_build_is_e120_and_the_rest_report(
        self, mock_weave, _store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        mock_weave.return_value = self._weave_result()
        elsewhere = tmp_path / "elsewhere"
        project = _stub_execution_project(
            tmp_path,
            weave_extra=f"telemetry:\n  sinks:\n    copy:\n      type: file\n"
            f"      path: {elsewhere.as_posix()}\n",
        )
        sink = _Sink()
        result = Context(
            spark=MagicMock(spec=SparkSession), project=str(project), sinks=[sink]
        ).run("stub.weave")
        assert result.status == "success"
        failures = [d for d in result.run_level_diagnostics if d.code == "E120"]
        assert [d.expected for d in failures] == [("_Unmounted",)]
        assert result.run_summary is not None and result.run_summary.sink_errors == 1
        assert sink.records[-1].event_name.value == "run_completed"
        assert _json_events(capsys.readouterr().out)[-1] == "run_completed"
        assert len(list(elsewhere.rglob("run-summary.json"))) == 1

    def test_a_failed_load_honours_the_projects_telemetry_block(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        project = _stub_execution_project(tmp_path)
        write_project(project, telemetry={"defaults": False})
        write_document(project / "broken.weave", 'config_version: "2.0"\nthreads: 5\n')
        sink = _Sink()
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project), sinks=[sink])
        with pytest.raises(ConfigError):
            ctx.run("broken.weave")
        assert _json_events(capsys.readouterr().out) == []
        assert _run_files(project) == []
        assert sink.records[-1].event_name.value == "run_completed"

    def test_a_failed_load_takes_the_projects_sink_names(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        project = _stub_execution_project(tmp_path)
        write_project(
            project, telemetry={"sinks": {"stdout": {"type": "stdout", "level": "minimal"}}}
        )
        write_document(project / "broken.weave", 'config_version: "2.0"\nthreads: 5\n')
        with pytest.raises(ConfigError):
            Context(spark=MagicMock(spec=SparkSession), project=str(project)).run("broken.weave")
        events = _json_events(capsys.readouterr().out)
        assert "run_started" not in events and "run_completed" not in events
        assert len(_run_files(project)) == 1

    @patch("weevr.context.execute_weave")
    def test_unreadable_telemetry_settings_fall_back_to_the_defaults(
        self,
        mock_weave,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        mock_weave.return_value = self._weave_result()
        project = _stub_execution_project(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        with (
            patch.object(Context, "_telemetry_settings", side_effect=RuntimeError("bad tree")),
            caplog.at_level(logging.ERROR, logger="weevr.context"),
        ):
            result = ctx.run("stub.weave")
        assert result.status == "success"
        assert [r.levelno for r in caplog.records if r.name == "weevr.context"] == [logging.ERROR]
        events = _json_events(capsys.readouterr().out)
        assert (events.count("run_started"), events.count("run_completed")) == (1, 1)
        assert len(_run_files(project)) == 1


# ---------------------------------------------------------------------------
# Execution-scope warnings at config resolution
# ---------------------------------------------------------------------------


class TestExecutionScopeWarnings:
    def _run_validate(self, project: Path, path: str, caplog) -> list[str]:
        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(spark=mock_spark, project=str(project))
        with caplog.at_level(logging.WARNING, logger="weevr.context"):
            ctx.run(path, mode="validate")
        return [r.message for r in caplog.records if r.message.startswith("WARN:")]

    def test_defaults_execution_warns_once(self, tmp_path: Path, caplog) -> None:
        project = _stub_execution_project(
            tmp_path, loom_extra="defaults:\n  execution:\n    log_level: debug\n"
        )
        warnings = self._run_validate(project, "stub.loom", caplog)
        scoped = [w for w in warnings if "defaults.execution" in w]
        assert len(scoped) == 1
        assert "log_level" in scoped[0]

    def test_authored_thread_block_warns(self, tmp_path: Path, caplog) -> None:
        project = _stub_execution_project(
            tmp_path, thread_extra="execution:\n  capture_samples: true\n"
        )
        warnings = self._run_validate(project, "stub.loom", caplog)
        assert any("stub" in w and "execution block" in w for w in warnings)

    def test_spans_true_under_a_spanless_loom_warns(self, tmp_path: Path, caplog) -> None:
        project = _stub_execution_project(
            tmp_path,
            loom_extra="telemetry:\n  spans: false\n",
            weave_extra="telemetry:\n  spans: true\n",
        )
        warnings = self._run_validate(project, "stub.loom", caplog)
        assert any("spans: true" in w and "stub" in w for w in warnings)

    def test_clean_project_warns_nothing(self, tmp_path: Path, caplog) -> None:
        project = _stub_execution_project(tmp_path)
        warnings = self._run_validate(project, "stub.loom", caplog)
        assert warnings == []

    def test_execute_mode_also_warns(self, tmp_path: Path, caplog) -> None:
        project = _stub_execution_project(
            tmp_path, loom_extra="defaults:\n  execution:\n    trace: false\n"
        )
        mock_spark = MagicMock(spec=SparkSession)
        ctx = Context(spark=mock_spark, project=str(project))
        with (
            patch("weevr.context.execute_loom") as mock_loom,
            caplog.at_level(logging.WARNING, logger="weevr.context"),
        ):
            from weevr.engine.result import LoomResult

            mock_loom.return_value = LoomResult(
                status="success", loom_name="stub", weave_results=[], duration_ms=1
            )
            ctx.run("stub.loom", mode="execute")
        assert any("defaults.execution" in r.message for r in caplog.records)

    def test_standalone_weave_run_warns_for_authored_thread_block(
        self, tmp_path: Path, caplog
    ) -> None:
        project = _stub_execution_project(
            tmp_path, thread_extra="execution:\n  capture_samples: true\n"
        )
        warnings = self._run_validate(project, "stub.weave", caplog)
        assert any("execution block" in w and "capture_samples" in w for w in warnings)

    def test_standalone_thread_run_warns_for_own_block(self, tmp_path: Path, caplog) -> None:
        project = _stub_execution_project(
            tmp_path, thread_extra="execution:\n  max_parallel_threads: 2\n"
        )
        warnings = self._run_validate(project, "threads/stub.thread", caplog)
        assert any("execution block" in w and "max_parallel_threads" in w for w in warnings)


def _sample_without_pandas(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let preview's sampling action run where pandas is not installed.

    ``toPandas`` is replaced by a ``collect`` behind a ``to_dict("records")``
    stand-in: still a real Spark action over the observed plan, so the
    observations it fulfils are the ones the preview harvests.
    """
    from spark_helpers import dataframe_class

    class _Frame:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def to_dict(self, orient: str) -> list[dict[str, Any]]:
            return self._rows

    def _collect(self):  # type: ignore[no-untyped-def]
        return _Frame([row.asDict() for row in self.collect()])

    monkeypatch.setattr(dataframe_class(), "toPandas", _collect)


@pytest.mark.spark
class TestPreviewStepStats:
    """Preview harvests sample-scoped step statistics into metadata."""

    @pytest.mark.parametrize("step_rows", [False, True])
    def test_preview_map_stats_sample_scoped(
        self,
        spark: SparkSession,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        step_rows: bool,
    ) -> None:
        # Uses a warning map step: preview does not materialize
        # lookups (pre-existing limitation), so resolve steps cannot run
        # there — map stats exercise the same harvest path.
        src = str(tmp_path / "src_pstats")
        tgt = str(tmp_path / "tgt_pstats")
        spark.createDataFrame(
            [{"id": i, "code": "A" if i % 2 == 0 else "X"} for i in range(40)]
        ).write.format("delta").save(src)

        thread_dir = tmp_path / "threads"
        thread_dir.mkdir(parents=True, exist_ok=True)
        yaml_path = thread_dir / "pstats.thread"
        write_document(
            yaml_path,
            f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{src}"
steps:
  - map:
      column: code
      values:
        A: alpha
      on_unmapped: warn
target:
  path: "{tgt}"
write:
  mode: overwrite
telemetry:
  step_rows: {"true" if step_rows else "false"}
""",
        )
        _sample_without_pandas(monkeypatch)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview", sample_rows=10)

        assert result.status == "success", result.warnings
        meta = result.preview_metadata or {}
        steps = meta.get("pstats", {}).get("steps", [])
        assert [(step.index, step.type) for step in steps] == [(0, "map")]
        stats = steps[0].extras
        assert "code" in stats
        # Sample-scoped: the count reflects the 10-row sample, not the
        # 40-row source (which holds 20 unmapped rows)
        assert 0 < stats["code"]["unmapped_count"] <= 10
        assert [d.code for d in result.diagnostics if d.step_type == "map"] == ["E126"]
        if step_rows:
            # Sample-scoped too: at most the 10 sampled rows
            assert steps[0].rows_in is not None and 0 < steps[0].rows_in <= 10
            assert steps[0].rows_out == steps[0].rows_in
        else:
            # Per-step counting is opt-in
            assert (steps[0].rows_in, steps[0].rows_out) == (None, None)

    def test_preview_without_stat_steps_has_no_key(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        tgt = str(tmp_path / "tgt_pnostats")

        yaml_path = _create_thread_yaml(tmp_path, "pnostats", one_row_src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview")

        assert result.status == "success"
        meta = result.preview_metadata or {}
        assert "steps" not in meta.get("pnostats", {})

    def test_preview_harvest_degrades_when_sampling_fails(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # No sampling action means unfulfilled observations: the harvest is
        # skipped, the preview stays intact, and the thread is never demoted
        # to errors.
        from spark_helpers import dataframe_class

        DataFrame = dataframe_class()

        def _boom(self):  # type: ignore[no-untyped-def]
            raise RuntimeError("sampling unavailable")

        monkeypatch.setattr(DataFrame, "toPandas", _boom)

        src = str(tmp_path / "src_pdeg")
        tgt = str(tmp_path / "tgt_pdeg")
        spark.createDataFrame([{"id": 1, "code": "X"}]).write.format("delta").save(src)
        thread_dir = tmp_path / "threads"
        thread_dir.mkdir(parents=True, exist_ok=True)
        yaml_path = thread_dir / "pdeg.thread"
        write_document(
            yaml_path,
            f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{src}"
steps:
  - map:
      column: code
      values:
        A: alpha
      on_unmapped: warn
target:
  path: "{tgt}"
write:
  mode: overwrite
""",
        )
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview")

        assert result.status == "success", result.warnings
        meta = (result.preview_metadata or {}).get("pdeg", {})
        assert "samples" not in meta
        assert "steps" not in meta
        assert result.preview_data is not None and "pdeg" in result.preview_data
        # The failed sample is recorded, not silent.
        e112 = [d for d in result.diagnostics if d.code == "E112"]
        assert [(d.node, d.expected) for d in e112] == [("pdeg", ("RuntimeError",))]

    def test_preview_row_count_failure_records_e112(
        self,
        spark: SparkSession,
        tmp_path: Path,
        one_row_src: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # A failed row count degrades to a missing key, recorded as E112.
        from spark_helpers import dataframe_class

        DataFrame = dataframe_class()

        def _boom(self):  # type: ignore[no-untyped-def]
            raise RuntimeError("count unavailable")

        _sample_without_pandas(monkeypatch)
        monkeypatch.setattr(DataFrame, "count", _boom)
        tgt = str(tmp_path / "tgt_prc112")
        yaml_path = _create_thread_yaml(tmp_path, "prc112", one_row_src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview")

        assert result.status == "success", result.warnings
        assert "row_count" not in (result.preview_metadata or {}).get("prc112", {})
        e112 = [d for d in result.diagnostics if d.code == "E112"]
        assert [(d.node, d.expected) for d in e112] == [("prc112", ("RuntimeError",))]

    def test_preview_harvest_failure_records_e112(
        self,
        spark: SparkSession,
        tmp_path: Path,
        one_row_src: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # A failed step-stats harvest is a coded warning carrying the
        # exception class, never a bare log line; the thread still previews.
        from weevr.operations.pipeline import ObservationRegistry

        def _boom(self, reader=None):  # type: ignore[no-untyped-def]
            raise RuntimeError("harvest unavailable")

        monkeypatch.setattr(ObservationRegistry, "harvest_steps", _boom)
        _sample_without_pandas(monkeypatch)
        tgt = str(tmp_path / "tgt_pe112")
        yaml_path = _create_thread_yaml(tmp_path, "pe112", one_row_src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview")

        assert result.status == "success", result.warnings
        e112 = [d for d in result.diagnostics if d.code == "E112"]
        assert len(e112) == 1
        assert e112[0].expected == ("RuntimeError",)
        assert e112[0].node == "pe112"
        assert "steps" not in (result.preview_metadata or {}).get("pe112", {})


@pytest.mark.spark
class TestValidateModeSourceProbes:
    """Validate-mode existence probes: same reports, zero Spark jobs."""

    def _thread_with_source(self, stype: str, location: str, tgt: str) -> Thread:
        source: dict = {"type": stype}
        if stype == "delta":
            source["alias"] = location
        else:
            source["path"] = location
        return Thread.model_validate(
            {
                "name": "probe_t",
                "config_version": "2.0",
                "sources": {"main": source},
                "target": {"path": tgt},
            }
        )

    def test_validate_mode_probe_matrix(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        csv_src = tmp_path / "probe.csv"
        csv_src.write_text("id,val\n1,a\n")
        json_src = tmp_path / "probe.json"
        json_src.write_text('{"id": 1}\n')
        tgt = str(tmp_path / "probe_tgt")

        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        present = {
            "d": self._thread_with_source("delta", one_row_src, tgt),
            "c": self._thread_with_source("csv", str(csv_src), tgt),
            "j": self._thread_with_source("json", str(json_src), tgt),
        }
        assert _messages(ctx._source_existence_diagnostics(present)) == []

        missing = {
            "d": self._thread_with_source("delta", str(tmp_path / "no_delta"), tgt),
            "c": self._thread_with_source("csv", str(tmp_path / "no.csv"), tgt),
            "j": self._thread_with_source("json", str(tmp_path / "no.json"), tgt),
        }
        errors = _messages(ctx._source_existence_diagnostics(missing))
        assert len(errors) == 3
        assert all("not found" in e for e in errors)

    def test_validate_mode_probes_launch_zero_jobs(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str, job_counter
    ) -> None:
        csv_src = tmp_path / "zerojob.csv"
        csv_src.write_text("id,val\n1,a\n2,b\n")
        json_src = tmp_path / "zerojob.json"
        json_src.write_text('{"id": 1}\n{"id": 2}\n')
        tgt = str(tmp_path / "zerojob_tgt")

        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        threads = {
            "d": self._thread_with_source("delta", one_row_src, tgt),
            "c": self._thread_with_source("csv", str(csv_src), tgt),
            "j": self._thread_with_source("json", str(json_src), tgt),
        }
        with job_counter() as jc:
            assert _messages(ctx._source_existence_diagnostics(threads)) == []
        assert jc.jobs == 0

    @staticmethod
    def _connection_thread(tgt: str, *, connection: str = "lake") -> Thread:
        return Thread.model_validate(
            {
                "name": "probe_t",
                "config_version": "2.0",
                "connections": {
                    "lake": {"type": "onelake", "workspace": "ws", "lakehouse": "lh"},
                },
                "sources": {"main": {"connection": connection, "table": "orders"}},
                "target": {"path": tgt},
            }
        )

    @pytest.mark.parametrize(
        "body",
        [
            {
                "connections": {
                    "lake": {"type": "onelake", "workspace": "Sales-Prod", "lakehouse": LH_GUID}
                },
                "sources": {"main": {"connection": "lake", "table": "orders"}},
            },
            {"sources": {"main": {"table": "orders"}}},
            {"sources": {"main": {"connection": "nope", "table": "orders"}}},
        ],
        ids=["mixed-forms", "unseeded-default", "undefined"],
    )
    def test_location_errors_reported_elsewhere_are_not_probed(
        self, tmp_path: Path, body: dict
    ) -> None:
        # R205 comes from the session check and R201 from the load, once each.
        ctx = Context(spark=MagicMock(spec=SparkSession), project=_project_dir(tmp_path))
        thread = Thread.model_validate(
            {"name": "probe_t", "config_version": "2.0", "target": {"path": "/tmp/t"}, **body}
        )
        assert ctx._source_existence_diagnostics({"t": thread}) == []

    def test_validate_reports_session_dependent_sources_as_r205(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        project = _project_dir(tmp_path)
        path = write_document(
            project / "seeded.thread",
            'config_version: "2.0"\nsources:\n  main:\n    table: orders\n'
            "target:\n  path: /tmp/out_seeded\n",
        )
        result = Context(spark=spark, project=project).run(path, mode="validate")
        (info,) = [d for d in result.diagnostics or [] if d.code == "R205"]
        assert info.severity is Severity.INFO
        assert result.status == "success"

    def test_validate_reports_an_undefined_connection_once(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        project = _project_dir(tmp_path)
        path = write_document(
            project / "undef.thread",
            'config_version: "2.0"\nsources:\n  main:\n    connection: nope\n'
            "    table: orders\ntarget:\n  path: /tmp/out_undef\n",
        )
        result = Context(spark=spark, project=project).run(path, mode="validate")
        assert [d.code for d in result.diagnostics or [] if d.code.startswith("R2")] == ["R202"]

    def test_connection_source_that_exists_passes(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str, job_counter
    ) -> None:
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        threads = {"t": self._connection_thread(str(tmp_path / "tgt"))}
        with (
            patch("weevr.context.ConnectionRegistry.location", return_value=one_row_src),
            job_counter() as jc,
        ):
            assert _messages(ctx._source_existence_diagnostics(threads)) == []
        assert jc.jobs == 0

    def test_missing_connection_table_is_reported(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        missing = str(tmp_path / "no_table")
        threads = {"t": self._connection_thread(str(tmp_path / "tgt"))}
        with patch("weevr.context.ConnectionRegistry.location", return_value=missing):
            errors = _messages(ctx._source_existence_diagnostics(threads))
        assert len(errors) == 1
        assert all(text in errors[0] for text in ("'main'", "'t'", "not found", missing))

    @pytest.mark.parametrize("source_type", ["csv", "delta"])
    def test_failed_probe_is_not_reported_as_missing(
        self, spark: SparkSession, tmp_path: Path, source_type: str
    ) -> None:
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        location = "nosuchscheme://bucket/orders"
        tgt = str(tmp_path / "tgt")
        threads = {"t": self._thread_with_source(source_type, location, tgt)}
        errors = _messages(ctx._source_existence_diagnostics(threads))
        assert len(errors) == 1
        assert "could not be verified" in errors[0]
        assert "not found" not in errors[0]
        assert location in errors[0]

    def test_missing_sources_carry_not_found_code(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        tgt = str(tmp_path / "tgt")
        missing_delta = str(tmp_path / "no_delta")
        missing_csv = str(tmp_path / "no.csv")
        threads = {
            "d": self._thread_with_source("delta", missing_delta, tgt),
            "c": self._thread_with_source("csv", missing_csv, tgt),
        }
        diags = ctx._source_existence_diagnostics(threads)
        assert [d.code for d in diags] == ["S101", "S101"]
        assert [d.node for d in diags] == ["d", "c"]
        assert all(d.category.value == "platform" and d.is_error for d in diags)
        assert all(d.resolved_path == "/sources/main" for d in diags)
        assert missing_delta in diags[0].message
        assert missing_csv in diags[1].message

    @pytest.mark.parametrize("source_type", ["csv", "delta"])
    def test_failed_probe_carries_probe_failed_code(
        self, spark: SparkSession, tmp_path: Path, source_type: str
    ) -> None:
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        threads = {
            "t": self._thread_with_source(
                source_type, "nosuchscheme://bucket/orders", str(tmp_path / "tgt")
            )
        }
        (diag,) = ctx._source_existence_diagnostics(threads)
        assert diag.code == "S102"
        assert diag.node == "t"

    def test_shared_connection_location_is_probed_once(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        thread = self._connection_thread(str(tmp_path / "tgt"))
        with (
            patch("weevr.context.ConnectionRegistry.location", return_value=one_row_src),
            patch.object(ctx, "_source_location_exists", return_value=True) as probe,
        ):
            _messages(ctx._source_existence_diagnostics({"a": thread, "b": thread}))
        probe.assert_called_once_with("delta", one_row_src)

    def test_validate_mode_existing_but_empty_directory_counts_as_present(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """Existence, not readability: an empty directory passes the probe.

        The old reader-based probe failed schema inference here and
        reported the source missing; the job-free probe answers the
        existence question only.
        """
        empty_dir = tmp_path / "empty_csv_dir"
        empty_dir.mkdir()
        tgt = str(tmp_path / "empty_dir_tgt")

        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        threads = {"c": self._thread_with_source("csv", str(empty_dir), tgt)}
        assert _messages(ctx._source_existence_diagnostics(threads)) == []


def _in_run_weave(project: Path, src: str, lake: Path, weave: str = "orders") -> Path:
    """Weave where fact_orders reads the table silver_orders writes (not yet created)."""
    _create_thread_yaml(project, "silver_orders", src, str(lake / "silver_orders"))
    _create_thread_yaml(project, "fact_orders", str(lake / "silver_orders"), str(lake / "fact"))
    return _create_weave_yaml(project, weave, ["silver_orders", "fact_orders"])


@pytest.mark.spark
class TestValidateInRunSources:
    """Sources another thread in the run writes are not required to exist yet."""

    def test_fresh_environment_weave_validates(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        weave = _in_run_weave(project, one_row_src, tmp_path / "lake")
        result = Context(spark=spark, project=project).run(weave, mode="validate")

        assert result.status == "success", _errors(result)
        assert _errors(result) is None

    def test_missing_external_source_still_fails(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        _create_thread_yaml(project, "silver_orders", one_row_src, str(lake / "silver_orders"))
        _create_thread_yaml(project, "fact_orders", str(lake / "silver_orders"), str(lake / "f"))
        _create_thread_yaml(project, "dim_x", str(tmp_path / "no_such_table"), str(lake / "d"))
        weave = _create_weave_yaml(project, "mixed", ["silver_orders", "fact_orders", "dim_x"])
        result = Context(spark=spark, project=project).run(weave, mode="validate")

        assert result.status == "failure"
        errors = _errors(result)
        assert errors is not None
        assert len(errors) == 1
        assert "dim_x" in errors[0]
        assert "not found" in errors[0]

    def test_loom_reads_earlier_weave_target(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        _create_thread_yaml(project, "silver_orders", one_row_src, str(lake / "silver_orders"))
        _create_thread_yaml(project, "fact_orders", str(lake / "silver_orders"), str(lake / "f"))
        _create_weave_yaml(project, "silver", ["silver_orders"])
        _create_weave_yaml(project, "gold", ["fact_orders"])
        loom = _create_loom_yaml(project, "nightly", ["silver", "gold"])
        result = Context(spark=spark, project=project).run(loom, mode="validate")

        assert result.status == "success", _errors(result)

    def test_connection_form_reader_of_connection_form_writer(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        conns = {"lake": {"type": "onelake", "workspace": "ws", "lakehouse": "lh"}}
        writer = Thread.model_validate(
            {
                "name": "writer",
                "config_version": "2.0",
                "connections": conns,
                "sources": {"main": {"type": "delta", "alias": one_row_src}},
                "target": {"connection": "lake", "table": "shared"},
            }
        )
        reader = Thread.model_validate(
            {
                "name": "reader",
                "config_version": "2.0",
                "connections": conns,
                "sources": {"main": {"connection": "lake", "table": "shared"}},
                "target": {"path": str(tmp_path / "out")},
            }
        )
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        assert (
            _messages(ctx._source_existence_diagnostics({"writer": writer, "reader": reader})) == []
        )

    def test_thread_reading_its_own_target_is_still_probed(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        own = str(tmp_path / "lake" / "self_merge")
        yaml_path = _create_thread_yaml(tmp_path, "self_merge", own, own)
        result = Context(spark=spark, project=_project_dir(tmp_path)).run(
            yaml_path, mode="validate"
        )

        assert result.status == "failure"
        errors = _errors(result)
        assert errors is not None
        assert any("not found" in e for e in errors)


@pytest.mark.spark
class TestPreviewInRunSources:
    """Threads waiting on a table the run hasn't written yet are skipped, not failed."""

    def test_fresh_environment_skips_downstream_thread(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        weave = _in_run_weave(project, one_row_src, lake)
        result = Context(spark=spark, project=project).run(weave, mode="preview")

        assert result.status == "success", result.warnings
        assert result.preview_data is not None
        assert set(result.preview_data) == {"silver_orders"}
        skips = [w for w in result.warnings if "fact_orders" in w]
        assert len(skips) == 1
        assert str(lake / "silver_orders") in skips[0]
        assert "silver_orders" in skips[0].replace(str(lake / "silver_orders"), "")
        assert "skipped" in skips[0]

    def test_lookup_sourced_from_in_run_target_skips(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        _create_thread_yaml(project, "dim_customer", one_row_src, str(lake / "dim_customer"))
        write_document(
            project / "threads" / "fact_sales.thread",
            f"""\
config_version: "2.0"
lookups:
  customers:
    source:
      type: delta
      alias: "{lake / "dim_customer"}"
sources:
  main:
    type: delta
    alias: "{one_row_src}"
  dim:
    lookup: customers
target:
  path: "{lake / "fact_sales"}"
write:
  mode: overwrite
""",
        )
        weave = _create_weave_yaml(project, "sales", ["dim_customer", "fact_sales"])
        result = Context(spark=spark, project=project).run(weave, mode="preview")

        assert result.status == "success", result.warnings
        assert result.preview_data is not None
        assert set(result.preview_data) == {"dim_customer"}
        assert any("fact_sales" in w and "dim_customer" in w for w in result.warnings)

    def test_resolve_step_lookup_from_in_run_target_skips(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        _create_thread_yaml(project, "dim_customer", one_row_src, str(lake / "dim_customer"))
        write_document(
            project / "threads" / "fact_sales.thread",
            f"""\
config_version: "2.0"
lookups:
  customers:
    source:
      type: delta
      alias: "{lake / "dim_customer"}"
sources:
  main:
    type: delta
    alias: "{one_row_src}"
steps:
  - resolve:
      name: customer_sk
      lookup: customers
      match: id
      pk: id
target:
  path: "{lake / "fact_sales"}"
write:
  mode: overwrite
""",
        )
        weave = _create_weave_yaml(project, "sales", ["dim_customer", "fact_sales"])
        result = Context(spark=spark, project=project).run(weave, mode="preview")

        assert result.status == "success", result.warnings
        assert result.preview_data is not None
        assert set(result.preview_data) == {"dim_customer"}
        assert any("fact_sales" in w and "dim_customer" in w for w in result.warnings)

    def test_mutual_in_run_readers_all_skipped(self, spark: SparkSession, tmp_path: Path) -> None:
        # A cycle (validate and plan reject it) skips every thread: nothing
        # failed, nothing previewed, one warning per thread
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        _create_thread_yaml(project, "a", str(lake / "b_out"), str(lake / "a_out"))
        _create_thread_yaml(project, "b", str(lake / "a_out"), str(lake / "b_out"))
        weave = _create_weave_yaml(project, "loop", ["a", "b"])
        result = Context(spark=spark, project=project).run(weave, mode="preview")

        assert result.status == "success"
        assert result.preview_data is None
        skips = [w for w in result.warnings if "skipped" in w]
        assert len(skips) == 2
        assert any("'a'" in w for w in skips)
        assert any("'b'" in w for w in skips)

    def test_failed_probe_is_logged_and_read_normally(
        self,
        spark: SparkSession,
        tmp_path: Path,
        one_row_src: str,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        weave = _in_run_weave(project, one_row_src, lake)
        ctx = Context(spark=spark, project=project)
        with (
            patch.object(ctx, "_source_location_exists", side_effect=RuntimeError("no access")),
            caplog.at_level(logging.WARNING, logger="weevr.context"),
        ):
            result = ctx.run(weave, mode="preview")

        assert any(
            str(lake / "silver_orders") in r.getMessage() and "no access" in r.getMessage()
            for r in caplog.records
        )
        # Not skipped: the normal read runs and reports the missing table
        assert result.status == "partial"
        assert "fact_orders" in _preview_failures(result)

    def test_existing_in_run_table_is_read(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        spark.createDataFrame([{"id": 7}]).write.format("delta").save(str(lake / "silver_orders"))
        weave = _in_run_weave(project, one_row_src, lake)
        result = Context(spark=spark, project=project).run(weave, mode="preview")

        assert result.status == "success", result.warnings
        assert result.preview_data is not None
        assert set(result.preview_data) == {"silver_orders", "fact_orders"}
        assert not any("skipped" in w for w in result.warnings)

    def test_filter_excluding_producer_reports_missing_table(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        weave = _in_run_weave(project, one_row_src, tmp_path / "lake")
        result = Context(spark=spark, project=project).run(
            weave, mode="preview", threads=["fact_orders"]
        )

        assert result.status == "failure"
        assert "fact_orders" in _preview_failures(result)

    def test_tags_filter_excluding_producer_reports_missing_table(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        weave = _in_run_weave(project, one_row_src, tmp_path / "lake")
        fact = project / "threads" / "fact_orders.thread"
        write_document(fact, fact.read_text() + "tags:\n  - fact\n")
        result = Context(spark=spark, project=project).run(weave, mode="preview", tags=["fact"])

        assert result.preview_data is None
        assert result.status == "failure"
        assert "fact_orders" in _preview_failures(result)

    def test_genuine_failure_elsewhere_is_still_partial(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        _create_thread_yaml(project, "silver_orders", one_row_src, str(lake / "silver_orders"))
        _create_thread_yaml(project, "fact_orders", str(lake / "silver_orders"), str(lake / "f"))
        _create_thread_yaml(project, "broken", str(tmp_path / "no_such_table"), str(lake / "b"))
        weave = _create_weave_yaml(project, "mixed", ["silver_orders", "fact_orders", "broken"])
        result = Context(spark=spark, project=project).run(weave, mode="preview")

        assert result.status == "partial"
        assert result.preview_data is not None
        assert set(result.preview_data) == {"silver_orders"}
        assert "broken" in _preview_failures(result)
        assert any("fact_orders" in w and "skipped" in w for w in result.warnings)

    def test_failed_producer_and_skipped_reader_is_failure(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        # Every thread is either skipped or failed: nothing previewed
        project = _project_dir(tmp_path)
        lake = tmp_path / "lake"
        weave = _in_run_weave(project, str(tmp_path / "no_such_table"), lake)
        result = Context(spark=spark, project=project).run(weave, mode="preview")

        assert result.status == "failure"
        assert result.preview_data is None
        assert "silver_orders" in _preview_failures(result)
        assert any("fact_orders" in w and "skipped" in w for w in result.warnings)


@pytest.mark.spark
class TestPreviewRenderPurity:
    """Preview rendering is pure formatting over metadata captured at build."""

    def test_render_and_rerender_fire_zero_jobs(
        self, spark: SparkSession, tmp_path: Path, job_counter
    ) -> None:
        src = str(tmp_path / "src_purity")
        tgt = str(tmp_path / "tgt_purity")
        data = [{"id": i, "val": f"v{i}"} for i in range(25)]
        spark.createDataFrame(data).write.format("delta").save(src)

        yaml_path = _create_thread_yaml(tmp_path, "prevp1", src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview", sample_rows=50)

        assert result.preview_metadata is not None
        assert result.preview_metadata["prevp1"]["row_count"] == 25

        with job_counter() as jc:
            html_first = result._repr_html_()
            html_second = result._repr_html_()
        assert jc.jobs == 0
        assert html_first is not None
        assert "(unavailable)" not in html_first
        assert ">25<" in html_first
        assert html_first == html_second

    def test_count_capture_failure_degrades_cleanly(
        self, spark: SparkSession, tmp_path: Path, id_val_src: str, monkeypatch
    ) -> None:
        """A failed count leaves the preview intact, never demotes to errors."""
        from spark_helpers import dataframe_class

        DataFrame = dataframe_class()

        tgt = str(tmp_path / "tgt_degrade")
        yaml_path = _create_thread_yaml(tmp_path, "prevd1", id_val_src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))

        def refuse_count(self, *args, **kwargs):
            raise RuntimeError("count blocked for degrade test")

        monkeypatch.setattr(DataFrame, "count", refuse_count)
        result = ctx.run(yaml_path, mode="preview")

        assert result.status == "success"
        assert _preview_failures(result) == {}
        assert result.preview_metadata is not None
        meta = result.preview_metadata["prevd1"]
        assert "row_count" not in meta
        assert "output_schema" in meta

        html_out = result._repr_html_()
        assert html_out is not None
        assert "(unavailable)" in html_out
        assert "Output Schema" in html_out or "output_schema" not in html_out


@pytest.mark.spark
class TestPreviewValidationSkipsResults:
    """Preview never pays for validation results it discards."""

    def _thread_yaml_with_validations(self, base: Path, name: str, src: str, tgt: str) -> Path:
        thread_dir = base / "threads"
        thread_dir.mkdir(parents=True, exist_ok=True)
        file_path = thread_dir / f"{name}.thread"
        write_document(
            file_path,
            f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{src}"
validations:
  - name: positive_val
    expr: "id IS NULL OR id >= 0"
    on_failure: quarantine
  - name: id_present
    expr: "id IS NOT NULL"
    on_failure: abort
target:
  path: "{tgt}"
write:
  mode: overwrite
""",
        )
        return file_path

    def test_preview_skips_results_aggregation_and_splits(
        self, spark: SparkSession, tmp_path: Path, monkeypatch
    ) -> None:
        from weevr.operations import validation as validation_mod

        src = str(tmp_path / "src_valprev")
        tgt = str(tmp_path / "tgt_valprev")
        rows = [{"id": 1}, {"id": -2}, {"id": None}]
        spark.createDataFrame(rows, "id INT").write.format("delta").save(src)

        def refuse(*args, **kwargs):
            raise AssertionError("preview must not compute validation results")

        monkeypatch.setattr(validation_mod, "_compute_results", refuse)
        yaml_path = self._thread_yaml_with_validations(tmp_path, "valprev1", src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview")

        assert result.status == "success"
        assert result.preview_data is not None
        # Error-split view even though the fatal rule fails on the sample:
        # the -2 row (error rule) is split out; the NULL row (fatal) stays.
        ids = {r["id"] for r in result.preview_data["valprev1"].collect()}
        assert ids == {1, None}

    def test_preview_fails_on_an_unevaluable_error_rule(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        src = str(tmp_path / "src_valbroken")
        tgt = str(tmp_path / "tgt_valbroken")
        spark.createDataFrame([{"id": 1}], "id INT").write.format("delta").save(src)
        thread_dir = tmp_path / "threads"
        thread_dir.mkdir(parents=True, exist_ok=True)
        yaml_path = thread_dir / "valbroken.thread"
        write_document(
            yaml_path,
            f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{src}"
validations:
  - name: renamed_col
    expr: "amount_usd > 0"
    on_failure: quarantine
target:
  path: "{tgt}"
write:
  mode: overwrite
""",
        )
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview")

        assert result.status == "failure"
        [failure] = _preview_failures(result).values()
        assert failure.expected == ("DataValidationError",)
        assert result.warnings == []

    def test_preview_shows_data_with_an_unevaluable_warn_rule(
        self, spark: SparkSession, tmp_path: Path, caplog
    ) -> None:
        caplog.set_level("WARNING", logger="weevr.operations.validation")
        src = str(tmp_path / "src_valwarn")
        tgt = str(tmp_path / "tgt_valwarn")
        spark.createDataFrame([{"id": 1}, {"id": 2}], "id INT").write.format("delta").save(src)
        thread_dir = tmp_path / "threads"
        thread_dir.mkdir(parents=True, exist_ok=True)
        yaml_path = thread_dir / "valwarn.thread"
        write_document(
            yaml_path,
            f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{src}"
validations:
  - name: renamed_col
    expr: "amount_usd > 0"
    on_failure: warn
target:
  path: "{tgt}"
write:
  mode: overwrite
""",
        )
        ctx = Context(spark=spark, project=_project_dir(tmp_path))
        result = ctx.run(yaml_path, mode="preview")

        assert result.status == "success"
        assert result.preview_data is not None
        assert result.preview_data["valwarn"].count() == 2
        assert any("renamed_col" in r.getMessage() for r in caplog.records)


@pytest.mark.spark
class TestPreviewPartialMetadata:
    """Each preview metadata key degrades independently."""

    def test_sample_capture_failure_keeps_count(
        self, spark: SparkSession, tmp_path: Path, monkeypatch
    ) -> None:
        from spark_helpers import dataframe_class

        DataFrame = dataframe_class()

        src = str(tmp_path / "src_partial")
        tgt = str(tmp_path / "tgt_partial")
        rows = [{"id": i} for i in range(3)]
        spark.createDataFrame(rows, "id INT").write.format("delta").save(src)
        yaml_path = _create_thread_yaml(tmp_path, "prevs1", src, tgt)
        ctx = Context(spark=spark, project=_project_dir(tmp_path))

        def refuse_pandas(self, *args, **kwargs):
            raise RuntimeError("sample capture blocked")

        monkeypatch.setattr(DataFrame, "toPandas", refuse_pandas)
        result = ctx.run(yaml_path, mode="preview")

        assert result.status == "success"
        assert result.preview_metadata is not None
        meta = result.preview_metadata["prevs1"]
        assert meta["row_count"] == 3
        assert "samples" not in meta

        html_out = result._repr_html_()
        assert html_out is not None
        assert ">3<" in html_out


@pytest.mark.spark
class TestHierarchyVariablesAtExecution:
    """Hierarchy variables in a YAML config load, then resolve when the thread runs.

    Runs through a loom, which supplies loom, weave, and thread names to the thread.
    """

    def test_export_path_and_audit_column_resolve(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        tgt = str(tmp_path / "tgt_hier")
        archive = tmp_path / "archive"
        thread_dir = project / "threads"
        thread_dir.mkdir()
        write_document(
            thread_dir / "orders.thread",
            f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{one_row_src}"
target:
  path: "{tgt}"
  audit_columns:
    _src_thread: "'${{thread.name}}'"
write:
  mode: overwrite
exports:
  - name: archive
    type: parquet
    path: "{archive}/${{loom.name}}/${{weave.name}}/${{thread.name}}"
""",
        )
        _create_weave_yaml(project, "daily", ["orders"])
        loom_yaml = _create_loom_yaml(project, "nightly", ["daily"])

        result = Context(spark=spark, project=project).run(loom_yaml)

        assert result.status == "success"
        written = spark.read.format("delta").load(tgt).collect()
        assert [r["_src_thread"] for r in written] == ["orders"]
        exported = spark.read.parquet(str(archive / "nightly" / "daily" / "orders"))
        assert exported.count() == 1


@pytest.mark.spark
class TestRunNamesOutsideLoom:
    """Weave and loom names a thread sees when run outside a loom."""

    @staticmethod
    def _orders_thread(project: Path, src: str, tgt: str, archive: Path) -> None:
        thread_dir = project / "threads"
        thread_dir.mkdir(parents=True, exist_ok=True)
        write_document(
            thread_dir / "orders.thread",
            f"""\
config_version: "2.0"
sources:
  main:
    type: delta
    alias: "{src}"
target:
  path: "{tgt}"
  audit_columns:
    _weave: "'${{weave.name}}'"
write:
  mode: overwrite
exports:
  - name: archive
    type: parquet
    path: "{archive}/w=${{weave.name}}/${{thread.name}}"
""",
        )

    @staticmethod
    def _stamp(spark: SparkSession, path: str) -> dict:
        raw = resolve_delta_table(spark, path).history(1).select("userMetadata").collect()[0][0]
        return json.loads(raw)

    def test_standalone_weave_run_uses_the_weave_name(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        tgt = str(tmp_path / "tgt_weave_run")
        archive = tmp_path / "archive"
        self._orders_thread(project, one_row_src, tgt, archive)
        weave_yaml = _create_weave_yaml(project, "daily", ["orders"])

        result = Context(spark=spark, project=project).run(weave_yaml)

        assert result.status == "success"
        assert [r["_weave"] for r in spark.read.format("delta").load(tgt).collect()] == ["daily"]
        assert spark.read.parquet(str(archive / "w=daily" / "orders")).count() == 1
        assert self._stamp(spark, tgt)["weave"] == "daily"

    def test_standalone_thread_run_has_no_weave(
        self, spark: SparkSession, tmp_path: Path, one_row_src: str
    ) -> None:
        project = _project_dir(tmp_path)
        tgt = str(tmp_path / "tgt_thread_run")
        archive = tmp_path / "archive"
        self._orders_thread(project, one_row_src, tgt, archive)

        result = Context(spark=spark, project=project).run(project / "threads" / "orders.thread")

        assert result.status == "success"
        assert [r["_weave"] for r in spark.read.format("delta").load(tgt).collect()] == [""]
        assert spark.read.parquet(str(archive / "w=" / "orders")).count() == 1
        stamp = self._stamp(spark, tgt)
        assert "weave" not in stamp
        assert "loom" not in stamp


@pytest.mark.spark
class TestPreviewLookups:
    """Preview sees the lookups a real run sees, and resolves against all of them."""

    SAMPLE = 5
    RESOLVE = {"name": "code_sk", "lookup": "dim", "match": "code", "pk": "sk"}

    @pytest.fixture()
    def orders(self, spark: SparkSession, tmp_path: Path) -> str:
        path = str(tmp_path / "orders")
        rows = [(i, f"c{i}") for i in range(200)]
        spark.createDataFrame(rows, ["id", "code"]).write.format("delta").save(path)
        return path

    @staticmethod
    def _dim(spark: SparkSession, tmp_path: Path, name: str = "dim", base: int = 1000) -> str:
        """200 codes, stored in reverse so a sampled lookup can't match sampled orders."""
        path = str(tmp_path / name)
        rows = [(f"c{i}", base + i) for i in reversed(range(200))]
        spark.createDataFrame(rows, ["code", "sk"]).coalesce(1).write.format("delta").save(path)
        return path

    @staticmethod
    def _write(project: Path, thread: dict, weave: dict | None = None, loom: dict | None = None):
        body = {"config_version": "2.0", "target": {"path": str(project / "tgt")}, **thread}
        write_document(project / "fact.thread", json.dumps(body))
        weave_body = {"config_version": "2.0", "threads": [{"ref": "fact.thread"}], **(weave or {})}
        write_document(project / "w.weave", json.dumps(weave_body))
        loom_body = {"config_version": "2.0", "weaves": [{"ref": "w.weave"}], **(loom or {})}
        write_document(project / "l.loom", json.dumps(loom_body))

    def _preview(self, spark: SparkSession, project: Path, entry: str) -> RunResult:
        ctx = Context(spark=spark, project=project)
        return ctx.run(entry, mode="preview", sample_rows=self.SAMPLE)

    def _thread(self, orders: str, **extra: dict) -> dict:
        sources = {"main": {"type": "delta", "alias": orders}}
        return {"sources": sources, "steps": [{"resolve": self.RESOLVE}], **extra}

    def _sks(self, result: RunResult, name: str = "fact") -> list[int]:
        assert result.preview_data is not None, result.warnings
        return [r.code_sk for r in result.preview_data[name].collect()]

    def test_resolve_matches_the_full_lookup(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        dim = {"source": {"type": "delta", "alias": self._dim(spark, tmp_path)}}
        self._write(project, self._thread(orders, lookups={"dim": dim}))
        sks = self._sks(self._preview(spark, project, "fact.thread"))
        assert len(sks) == self.SAMPLE
        assert all(sk >= 1000 for sk in sks)

    def test_lookup_bound_source_is_sampled(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        dim = {"source": {"type": "delta", "alias": self._dim(spark, tmp_path)}}
        thread = {"sources": {"main": {"lookup": "dim"}}, "lookups": {"dim": dim}}
        self._write(project, thread)
        result = self._preview(spark, project, "fact.thread")
        assert result.preview_data is not None, result.warnings
        assert result.preview_data["fact"].count() == self.SAMPLE
        assert result.preview_data["fact"].columns == ["code", "sk"]

    def test_resolve_sees_the_full_frame_of_a_bound_source(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        dim = {"source": {"type": "delta", "alias": self._dim(spark, tmp_path)}}
        sources = {"main": {"type": "delta", "alias": orders}, "dim": {"lookup": "dim"}}
        self._write(project, self._thread(orders, sources=sources, lookups={"dim": dim}))
        assert all(sk >= 1000 for sk in self._sks(self._preview(spark, project, "fact.thread")))

    @pytest.mark.parametrize(
        ("entry", "scopes", "base"),
        [
            ("w.weave", ("weave",), 2000),
            ("l.loom", ("loom",), 3000),
            ("l.loom", ("loom", "weave"), 2000),
            ("l.loom", ("loom", "weave", "thread"), 1000),
        ],
        ids=["weave", "loom", "weave-over-loom", "thread-over-weave"],
    )
    def test_visibility_and_precedence(
        self,
        spark: SparkSession,
        tmp_path: Path,
        orders: str,
        entry: str,
        scopes: tuple[str, ...],
        base: int,
    ) -> None:
        project = _project_dir(tmp_path)
        lookup = {
            scope: {
                "dim": {"source": {"type": "delta", "alias": self._dim(spark, tmp_path, scope, b)}}
            }
            for scope, b in (("thread", 1000), ("weave", 2000), ("loom", 3000))
            if scope in scopes
        }
        thread = self._thread(
            orders, **({"lookups": lookup["thread"]} if "thread" in lookup else {})
        )
        self._write(
            project,
            thread,
            weave={"lookups": lookup["weave"]} if "weave" in lookup else None,
            loom={"lookups": lookup["loom"]} if "loom" in lookup else None,
        )
        sks = self._sks(self._preview(spark, project, entry))
        assert sks
        assert all(base <= sk < base + 1000 for sk in sks)

    def test_narrow_pipeline_applies(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        dim = {
            "source": {"type": "delta", "alias": self._dim(spark, tmp_path)},
            "key": ["code"],
            "values": ["sk"],
            "filter": "sk < 0",
        }
        self._write(project, self._thread(orders, lookups={"dim": dim}))
        assert all(sk < 0 for sk in self._sks(self._preview(spark, project, "fact.thread")))

    def test_lookup_source_through_a_connection(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        dim_path = self._dim(spark, tmp_path)
        lake = {"type": "onelake", "workspace": "ws", "lakehouse": "lh"}
        dim = {"source": {"connection": "lake", "table": "dim"}}
        self._write(project, self._thread(orders, lookups={"dim": dim}, connections={"lake": lake}))
        with patch(
            "weevr.config.connection_registry.ConnectionRegistry.location", return_value=dim_path
        ):
            sks = self._sks(self._preview(spark, project, "fact.thread"))
        assert all(sk >= 1000 for sk in sks)

    def test_failing_lookup_stays_on_its_thread(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        broken = {"source": {"type": "delta", "alias": str(tmp_path / "missing")}}
        self._write(project, self._thread(orders, lookups={"dim": broken}))
        healthy = {
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": orders}},
            "target": {"path": str(project / "tgt2")},
        }
        write_document(project / "ok.thread", json.dumps(healthy))
        threads = [{"ref": "fact.thread"}, {"ref": "ok.thread"}]
        write_document(
            project / "w.weave", json.dumps({"config_version": "2.0", "threads": threads})
        )
        result = self._preview(spark, project, "w.weave")
        assert result.preview_data is not None
        assert "ok" in result.preview_data
        assert "fact" not in result.preview_data
        assert result.status == "partial"
        assert list(_preview_failures(result)) == ["fact"]


@pytest.mark.spark
class TestPreviewWithBlocks:
    """Preview runs a thread's with: CTEs against its sampled sources."""

    SAMPLE = 5

    @pytest.fixture()
    def orders(self, spark: SparkSession, tmp_path: Path) -> str:
        path = str(tmp_path / "orders")
        rows = [(i, f"c{i}") for i in range(200)]
        spark.createDataFrame(rows, ["id", "code"]).write.format("delta").save(path)
        return path

    @staticmethod
    def _cte(expr: str = "id >= 0", source: str = "main") -> dict:
        return {"from": source, "steps": [{"filter": {"expr": expr}}]}

    @staticmethod
    def _thread(orders: str, with_: dict, *, reads: str = "kept") -> dict:
        return {
            "sources": {"main": {"type": "delta", "alias": orders}},
            "with": with_,
            "steps": [{"union": {"sources": [reads]}}],
        }

    def _preview(self, spark: SparkSession, project: Path, entry: str) -> RunResult:
        ctx = Context(spark=spark, project=project)
        return ctx.run(entry, mode="preview", sample_rows=self.SAMPLE)

    def test_cte_is_applied(self, spark: SparkSession, tmp_path: Path, orders: str) -> None:
        project = _project_dir(tmp_path)
        thread = self._thread(orders, {"kept": self._cte("id < 0")})
        TestPreviewLookups._write(project, thread)
        result = self._preview(spark, project, "fact.thread")
        assert result.status == "success", result.warnings
        assert result.preview_data["fact"].count() == self.SAMPLE

    def test_cte_reads_the_sampled_source(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        TestPreviewLookups._write(project, self._thread(orders, {"kept": self._cte()}))
        result = self._preview(spark, project, "fact.thread")
        assert result.preview_data["fact"].count() == 2 * self.SAMPLE

    def test_later_cte_reads_an_earlier_one(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        with_ = {"first": self._cte(), "kept": self._cte("id < 0", source="first")}
        TestPreviewLookups._write(project, self._thread(orders, with_))
        result = self._preview(spark, project, "fact.thread")
        assert result.status == "success", result.warnings
        assert result.preview_data["fact"].count() == self.SAMPLE

    def test_cte_reads_a_lookup_bound_source(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        dim = {"source": {"type": "delta", "alias": TestPreviewLookups._dim(spark, tmp_path)}}
        thread = {
            "sources": {"main": {"lookup": "dim"}},
            "lookups": {"dim": dim},
            "with": {"kept": self._cte("sk >= 0")},
            "steps": [{"union": {"sources": ["kept"]}}],
        }
        TestPreviewLookups._write(project, thread)
        result = self._preview(spark, project, "fact.thread")
        assert result.status == "success", result.warnings
        assert result.preview_data["fact"].count() == 2 * self.SAMPLE

    def test_resolve_in_a_cte_sees_the_full_lookup(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        dim = {"source": {"type": "delta", "alias": TestPreviewLookups._dim(spark, tmp_path)}}
        thread = {
            "sources": {"main": {"type": "delta", "alias": orders}},
            "lookups": {"dim": dim},
            "with": {
                "kept": {"from": "main", "steps": [{"resolve": TestPreviewLookups.RESOLVE}]},
            },
            "steps": [
                {"select": {"columns": ["id"]}},
                {
                    "join": {
                        "source": "kept",
                        "on": [{"left": "id", "right": "id"}],
                        "type": "inner",
                    }
                },
            ],
        }
        TestPreviewLookups._write(project, thread)
        result = self._preview(spark, project, "fact.thread")
        assert result.preview_data is not None, result.warnings
        sks = [r.code_sk for r in result.preview_data["fact"].collect()]
        assert len(sks) == self.SAMPLE
        assert all(sk >= 1000 for sk in sks)

    def test_failing_cte_stays_with_its_thread(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        project = _project_dir(tmp_path)
        target = {"path": str(project / "tgt")}
        bad = self._thread(orders, {"kept": self._cte("no_such_column = 1")})
        good = self._thread(orders, {"kept": self._cte()})
        for name, thread in (("bad", bad), ("good", good)):
            body = {"config_version": "2.0", "target": target, **thread}
            write_document(project / f"{name}.thread", json.dumps(body))
        threads = [{"ref": "bad.thread"}, {"ref": "good.thread"}]
        write_document(
            project / "w.weave", json.dumps({"config_version": "2.0", "threads": threads})
        )
        result = self._preview(spark, project, "w.weave")
        assert result.status == "partial"
        assert "good" in result.preview_data
        assert list(_preview_failures(result)) == ["bad"]

    def test_cte_resolution_passes_no_collector(
        self, spark: SparkSession, tmp_path: Path, orders: str
    ) -> None:
        """The resolver's only count action is gated on a collector."""
        from weevr.engine.executor import resolve_with_block

        project = _project_dir(tmp_path)
        TestPreviewLookups._write(project, self._thread(orders, {"kept": self._cte()}))
        with patch("weevr.context.resolve_with_block", wraps=resolve_with_block) as resolver:
            self._preview(spark, project, "fact.thread")
        resolver.assert_called_once()
        assert resolver.call_args.kwargs.get("collector") is None


@pytest.mark.spark
class TestNamingOnJoinedColumns:
    """A join overlap under target.naming fails rather than losing a column."""

    def test_overlap_fails_and_writes_nothing(self, spark: SparkSession, tmp_path: Path) -> None:
        left, right = str(tmp_path / "left"), str(tmp_path / "right")
        spark.createDataFrame([(1, 10)], ["id", "amount"]).write.format("delta").save(left)
        spark.createDataFrame([(1, 20)], ["id", "amount"]).write.format("delta").save(right)
        target = tmp_path / "tgt"
        project = _project_dir(tmp_path)
        thread = {
            "config_version": "2.0",
            "sources": {
                "a": {"type": "delta", "alias": left},
                "b": {"type": "delta", "alias": right},
            },
            "steps": [
                {
                    "join": {
                        "source": "b",
                        "type": "inner",
                        "on": [{"left": "id", "right": "id"}],
                    }
                }
            ],
            "target": {"path": str(target), "naming": {"columns": "snake_case"}},
        }
        write_document(project / "t.thread", json.dumps(thread))
        result = Context(spark=spark, project=project).run("t.thread")
        assert result.status == "failure"
        assert not target.exists()
        assert "prefix" in result.summary()


class TestLoadProvenance:
    """``Context.load`` returns the tree with each node's param provenance."""

    def test_runtime_param_recorded_at_the_root(self, tmp_path: Path) -> None:
        project = write_project(tmp_path / "p.weevr")
        thread = {
            "config_version": "2.0",
            "params": {"r": {"name": "r", "type": "string"}},
            "sources": {"s": {"type": "delta", "alias": "raw.t"}},
            "target": {"alias": "o.t"},
        }
        write_document(project / "t.thread", thread)
        spark = MagicMock(spec=SparkSession)
        spark.conf.get.side_effect = lambda key: ""
        loaded = Context(spark, str(project), params={"r": "v"}).load("t.thread")
        assert loaded.document.provenance.params["r"].source == "runtime"


class TestContextFromSource:
    """A ConfigSource is a project root as given; string and path tiers are unchanged."""

    def _source(self, tmp_path: Path):
        from documents import parts_from_tree
        from weevr.config import InMemorySource

        return InMemorySource(parts_from_tree(_stub_execution_project(tmp_path)))

    def test_source_is_the_project_root(self, tmp_path: Path) -> None:
        source = self._source(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=source)
        assert ctx.project_root is source
        assert str(ctx.project.id) == TEST_PROJECT_ID

    def test_source_without_weevr_yaml_is_c209(self) -> None:
        from weevr.config import InMemorySource

        with pytest.raises(ConfigError) as exc_info:
            Context(spark=MagicMock(spec=SparkSession), project=InMemorySource({"a.thread": b""}))
        assert "C209" in [d.code for d in exc_info.value.diagnostics]

    @pytest.mark.parametrize(("workspace", "lakehouse"), [("ws", None), (None, "lh")])
    def test_source_with_onelake_names_is_a_type_error(
        self, tmp_path: Path, workspace: str | None, lakehouse: str | None
    ) -> None:
        with pytest.raises(TypeError, match="workspace"):
            Context(
                spark=MagicMock(spec=SparkSession),
                project=self._source(tmp_path),
                workspace=workspace,
                lakehouse=lakehouse,
            )

    def test_plan_from_memory_records_source_kind(self, tmp_path: Path) -> None:
        ctx = Context(spark=MagicMock(spec=SparkSession), project=self._source(tmp_path))
        result = ctx.run("stub.weave", mode="plan")
        assert result.status == "success"
        assert result.source_kind == "in_memory"
        assert result.project_root == "memory:/"

    def test_folder_run_records_local_kind(self, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        assert ctx.run("stub.weave", mode="plan").source_kind == "local"

    def test_in_memory_project_has_no_run_store(self, tmp_path: Path) -> None:
        ctx = Context(spark=MagicMock(spec=SparkSession), project=self._source(tmp_path))
        assert ctx.run_store is None


@pytest.mark.spark
class TestContextExecuteFromSource:
    """A project held in memory executes; every root span says where it loaded from."""

    def _source(self, tmp_path: Path, src: str, tgt: str):
        from documents import parts_from_tree
        from weevr.config import InMemorySource

        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "t_mem", src, tgt)
        _create_weave_yaml(project, "w_mem", ["t_mem"])
        _create_loom_yaml(project, "l_mem", ["w_mem"])
        return InMemorySource(parts_from_tree(project))

    @pytest.mark.parametrize(
        "ref", ["threads/t_mem.thread", "weaves/w_mem.weave", "looms/l_mem.loom"]
    )
    def test_execute_from_memory(
        self, spark: SparkSession, tmp_path: Path, id_val_src: str, ref: str
    ) -> None:
        source = self._source(tmp_path, id_val_src, str(tmp_path / "tgt_mem"))
        ctx = Context(spark=spark, project=source)
        result = ctx.run(ref)
        assert result.status == "success", result.summary()
        assert result.source_kind == "in_memory"
        assert result.telemetry is not None
        assert result.telemetry.source_kind == "in_memory"
        assert result.telemetry.trace_id == result.telemetry.root.span.trace_id
        assert result.telemetry.root.kind == ref.split("/")[0][:-1]
        assert result.telemetry.root.span.attributes["weevr.source_kind"] == "in_memory"

    def test_validate_from_memory(self, spark: SparkSession, tmp_path: Path, id_val_src: str):
        source = self._source(tmp_path, id_val_src, str(tmp_path / "tgt_mem_v"))
        result = Context(spark=spark, project=source).run("looms/l_mem.loom", mode="validate")
        assert result.status == "success", result.summary()
        assert result.source_kind == "in_memory"


class TestWarpVisibility:
    """Plan and validate show each thread's warp and how it was found."""

    _WARP = 'kind: warp\nconfig_version: "2.0"\ncolumns:\n  - name: id\n    type: string\n'

    def _project(self, tmp_path: Path, thread_extra: str = "") -> Path:
        project = _stub_execution_project(tmp_path, thread_extra=thread_extra)
        write_document(project / "threads" / "out.warp", self._WARP)
        write_document(project / "named.warp", self._WARP)
        return project

    def test_plan_shows_auto_discovered_warp(self, tmp_path: Path) -> None:
        from weevr.config.warp import WarpUse

        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(self._project(tmp_path)))
        result = ctx.run("stub.weave", mode="plan")
        assert result.warp_uses == {"stub": WarpUse("auto", "threads/out.warp")}
        assert "Warps:" in result.summary()
        assert "stub: auto threads/out.warp" in result.summary()

    def test_plan_shows_explicit_warp(self, tmp_path: Path) -> None:
        from weevr.config.warp import WarpUse

        project = self._project(tmp_path)
        thread = project / "threads" / "stub.thread"
        thread.write_text(thread.read_text().replace("alias: out\n", "alias: out\n  warp: named\n"))
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        result = ctx.run("stub.weave", mode="plan")
        assert result.warp_uses == {"stub": WarpUse("explicit", "named.warp")}

    def test_thread_without_warp_shows_none(self, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        result = ctx.run("stub.weave", mode="plan")
        assert result.warp_uses == {"stub": None}
        assert "stub: none" in result.summary()


class TestOrphanWarpValidation:
    """Validate warns C315 for unused warps; on by default only where reads are cheap."""

    _WARP = 'kind: warp\nconfig_version: "2.0"\ncolumns:\n  - name: id\n    type: string\n'

    def _validate(self, ctx: Context, **kwargs: Any) -> RunResult:
        with patch.object(Context, "_source_existence_diagnostics", return_value=[]):
            return ctx.run("stub.weave", mode="validate", **kwargs)

    def _project(self, tmp_path: Path) -> Path:
        project = _stub_execution_project(tmp_path)
        write_document(project / "stray.warp", self._WARP)
        return project

    def test_local_validate_warns_by_default(self, tmp_path: Path) -> None:
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(self._project(tmp_path)))
        result = self._validate(ctx)
        [diag] = [d for d in result.diagnostics if d.code == "C315"]
        assert diag.file is not None and diag.file.endswith("stray.warp")
        assert result.status == "success"

    def test_opt_out(self, tmp_path: Path) -> None:
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(self._project(tmp_path)))
        result = self._validate(ctx, orphan_warps=False)
        assert [d for d in result.diagnostics if d.code == "C315"] == []

    def test_remote_skipped_by_default_and_forced_on(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from weevr.config import LocalSource

        project = self._project(tmp_path)
        source = LocalSource(project)
        monkeypatch.setattr(LocalSource, "kind", property(lambda self: "remote"))
        ctx = Context(spark=MagicMock(spec=SparkSession), project=source)
        skipped = self._validate(ctx)
        assert [d for d in skipped.diagnostics if d.code == "C315"] == []
        assert [d.code for d in skipped.diagnostics if d.code == "E116"] == ["E116"]
        assert len(skipped.warnings) == 1
        forced = self._validate(ctx, orphan_warps=True)
        assert [d.code for d in forced.diagnostics if d.code == "C315"] == ["C315"]


class TestCorrelationId:
    """An orchestrator's run id travels onto the result and the root span."""

    def test_recorded_in_every_mode_without_spark(self, tmp_path: Path) -> None:
        project = _stub_execution_project(tmp_path)
        ctx = Context(spark=MagicMock(spec=SparkSession), project=str(project))
        plan = ctx.run("stub.weave", mode="plan", correlation_id="job-42")
        assert plan.correlation_id == "job-42"
        with patch.object(Context, "_source_existence_diagnostics", return_value=[]):
            validate = ctx.run("stub.weave", mode="validate", correlation_id="job-42")
        assert validate.correlation_id == "job-42"

    def test_absent_means_none(self, tmp_path: Path) -> None:
        ctx = Context(
            spark=MagicMock(spec=SparkSession), project=str(_stub_execution_project(tmp_path))
        )
        assert ctx.run("stub.weave", mode="plan").correlation_id is None

    def test_non_string_is_a_type_error(self, tmp_path: Path) -> None:
        ctx = Context(
            spark=MagicMock(spec=SparkSession), project=str(_stub_execution_project(tmp_path))
        )
        with pytest.raises(TypeError, match="correlation_id"):
            ctx.run("stub.weave", mode="plan", correlation_id=42)  # type: ignore[arg-type]


@pytest.mark.spark
class TestCorrelationIdOnSpans:
    """Execute runs carry the id on the root span; absent, the attribute is not set."""

    @pytest.mark.parametrize("correlation_id", ["airflow-run-7", None])
    def test_root_span_attribute(
        self, spark: SparkSession, tmp_path: Path, id_val_src: str, correlation_id: str | None
    ) -> None:
        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "t_corr", id_val_src, str(tmp_path / "tgt_corr"))
        result = Context(spark=spark, project=project).run(
            "threads/t_corr.thread", correlation_id=correlation_id
        )
        assert result.status == "success"
        assert result.correlation_id == correlation_id
        assert result.telemetry is not None
        assert result.telemetry.correlation_id == correlation_id
        attributes = result.telemetry.root.span.attributes
        if correlation_id is None:
            assert "weevr.correlation_id" not in attributes
        else:
            assert attributes["weevr.correlation_id"] == correlation_id


class TestRunSummaryOutsideExecute:
    """Only execute runs get a run summary; a failure before the tree still gets one."""

    def test_none_in_plan_mode(self, tmp_path: Path) -> None:
        ctx = Context(
            spark=MagicMock(spec=SparkSession), project=str(_stub_execution_project(tmp_path))
        )
        assert ctx.run("stub.weave", mode="plan").run_summary is None

    def test_failure_before_the_tree(self, tmp_path: Path) -> None:
        ctx = Context(
            spark=MagicMock(spec=SparkSession), project=str(_stub_execution_project(tmp_path))
        )
        with patch.object(ctx, "_run_execute", side_effect=ExecutionError("abort")):
            result = ctx.run("stub.weave", correlation_id="job-9")
        summary = result.run_summary
        assert summary is not None
        assert summary.status == "failure"
        assert summary.run_id is None
        assert (summary.config_kind, summary.config_name) == ("weave", "stub")
        assert summary.correlation_id == "job-9"
        assert summary.project_id == TEST_PROJECT_ID
        assert summary.config_version == "2.0"
        assert summary.error is not None and summary.error.code == "E103"
        assert summary.diagnostic_counts.error == 1


@pytest.mark.spark
class TestRunSummaryAndProvenance:
    """An execute run's tree carries load provenance; its summary is derived from it."""

    def test_thread_run(self, spark: SparkSession, tmp_path: Path, id_val_src: str) -> None:
        from documents import lake_connection

        project = write_project(
            tmp_path / "test.weevr", connections={"lake": lake_connection("ws")}
        )
        path = _create_thread_yaml(project, "t_sum", id_val_src, str(tmp_path / "tgt_sum"))
        path.write_text(
            path.read_text() + "params:\n  env: {name: env, type: string, default: dev}\n"
        )
        result = Context(spark=spark, project=project).run(
            "threads/t_sum.thread", correlation_id="job-1"
        )
        assert result.status == "success"
        assert result.telemetry is not None
        root = result.telemetry.root
        assert isinstance(root, ThreadNode)
        assert root.status == "success"
        assert root.param_provenance is not None
        assert root.param_provenance["env"].source == "default"
        assert root.span.attributes["weevr.registry.connections.lake.tier"] == "project"

        summary = result.run_summary
        assert summary is not None
        assert summary.run_id == result.telemetry.trace_id
        assert summary.status == "success"
        assert summary.project_id == TEST_PROJECT_ID
        assert summary.config_version == "2.0"
        assert summary.engine_version == result.telemetry.scope.version  # type: ignore[union-attr]
        [thread] = summary.threads
        assert thread.target == root.target_path
        assert thread.write_mode == "overwrite"
        assert thread.mode_reason == "full"
        assert summary.totals.rows_written == 1

    def test_failed_thread_run(self, spark: SparkSession, tmp_path: Path) -> None:
        project = _project_dir(tmp_path)
        _create_thread_yaml(project, "t_bad", str(tmp_path / "missing_src"), str(tmp_path / "t"))
        result = Context(spark=spark, project=project).run("threads/t_bad.thread")
        assert result.status == "failure"
        summary = result.run_summary
        assert summary is not None
        assert summary.status == "failure"
        assert summary.error is not None
        assert summary.error.path == "t_bad"
        assert summary.error.code is not None
        [thread] = summary.threads
        assert thread.status == "failure"
        assert thread.error is not None


class TestSessionSeed:
    """The connection registry's session seed is read once per Context."""

    def _spark(self, conf: dict[str, str]) -> MagicMock:
        spark = MagicMock(spec=SparkSession)
        spark.conf.get.side_effect = lambda key, default=None: conf.get(key, default)
        return spark

    def test_read_once(self, tmp_path: Path) -> None:
        ctx = Context(spark=self._spark({}), project=_project_dir(tmp_path))
        with patch("weevr.config.fabric.build_session_seed", return_value=None) as build:
            ctx._session_seed()
            ctx._session_seed()
        build.assert_called_once()

    def test_attached_lakehouse(self, tmp_path: Path) -> None:
        conf = {"trident.workspace.id": "ws", "trident.lakehouse.id": "lh"}
        ctx = Context(spark=self._spark(conf), project=_project_dir(tmp_path))
        assert ctx._session_seed() == SessionSeed(workspace="ws", lakehouse="lh")

    def test_context_arguments_when_no_lakehouse_is_attached(self, tmp_path: Path) -> None:
        ctx = Context(spark=self._spark({}), project=_project_dir(tmp_path))
        ctx._seed_arguments = ("kw-ws", "kw-lh")  # as Context(workspace=, lakehouse=) sets
        assert ctx._session_seed() == SessionSeed(workspace="kw-ws", lakehouse="kw-lh")


class TestPlanShowsDriftSettings:
    """A plan says which drift settings apply and where each was declared."""

    def _plan(self, tmp_path: Path, **project: Any) -> RunResult:
        write_project(tmp_path, **project)
        write_named(tmp_path, "t.thread", thread_body("out.a"))
        write_named(tmp_path, "w.weave", weave_body([{"ref": "t.thread"}]))
        return Context(MagicMock(spec=SparkSession), project=tmp_path).run("w.weave", mode="plan")

    def test_an_inherited_setting_names_its_file(self, tmp_path: Path) -> None:
        result = self._plan(tmp_path, defaults={"target": {"drift": {"columns": "add"}}})
        line = (
            "drift: tables=create (default), columns=add (project, weevr.yaml), "
            "data_type=abort (default)"
        )
        assert line in result.explain()
        assert "add (project, weevr.yaml)" in result._repr_html_()

    def test_defaults_are_shown_as_defaults(self, tmp_path: Path) -> None:
        line = (
            "drift: tables=create (default), columns=discard (default), data_type=abort (default)"
        )
        assert line in self._plan(tmp_path).explain()

    def test_a_thread_planned_alone_shows_its_own(self, tmp_path: Path) -> None:
        write_project(tmp_path)
        body = thread_body("out.a")
        body["target"]["drift"] = {"columns": "abort"}
        write_named(tmp_path, "t.thread", body)
        context = Context(MagicMock(spec=SparkSession), project=tmp_path)
        result = context.run("t.thread", mode="plan")
        assert "columns=abort (thread, t.thread)" in result.explain()
        assert "abort (thread, t.thread)" in result._repr_html_()
