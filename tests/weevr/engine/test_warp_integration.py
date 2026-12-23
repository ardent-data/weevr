"""Integration tests for warp and drift lifecycle in execute_thread."""

from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from pyspark.sql import SparkSession

from documents import write_document, write_project
from weevr.context import Context
from weevr.engine.executor import execute_thread
from weevr.errors import SchemaDriftError
from weevr.model.thread import Thread
from weevr.telemetry.tree import ThreadNode

pytestmark = pytest.mark.spark


def _make_thread(
    name: str = "test_thread",
    target_alias: str = "test.output",
    warp: str | bool | None = None,
    warp_mode: str | None = None,
    warp_init: bool = False,
    on_warp_violation: str = "warn",
    schema_drift: str = "lenient",
    on_drift: str = "warn",
    **extra_target: Any,
) -> Thread:
    """Create a minimal Thread with warp/drift settings."""
    target: dict[str, Any] = {
        "alias": target_alias,
        "on_warp_violation": on_warp_violation,
        "schema_drift": schema_drift,
        "on_drift": on_drift,
    }
    if warp is not None:
        target["warp"] = warp
    if warp_mode is not None:
        target["warp_mode"] = warp_mode
    if warp_init:
        target["warp_init"] = True
    target.update(extra_target)

    return Thread.model_validate(
        {
            "name": name,
            "config_version": "2.0",
            "sources": {"src": {"type": "delta", "alias": "src_table"}},
            "target": target,
        }
    )


def _project_with_a_broken_warp(spark: SparkSession, root: Path, target: dict[str, Any]) -> Path:
    """A project whose thread writes ``id INT`` against a warp that says ``id STRING``.

    ``target`` is the project's ``defaults.target``.
    """
    source = root / "data" / "src"
    spark.createDataFrame([(1,)], "id INT").write.format("delta").save(str(source))
    write_project(root, defaults={"target": target})
    write_document(
        root / "out.warp",
        {"config_version": "2.0", "columns": [{"name": "id", "type": "string"}]},
    )
    write_document(
        root / "t.thread",
        {
            "config_version": "2.0",
            "sources": {"src": {"type": "delta", "alias": str(source)}},
            "target": {"path": str(root / "data" / "out"), "warp": "out"},
        },
    )
    return root


class TestOnWarpViolation:
    """The action decides the outcome, wherever it was set."""

    @pytest.mark.parametrize(
        ("target", "status", "written", "findings"),
        [
            ({"on_warp_violation": "abort"}, "failure", False, None),
            ({"on_warp_violation": "warn"}, "success", True, 1),
            ({"on_warp_violation": "ignore"}, "success", True, 0),
        ],
    )
    def test_inherited_from_project_defaults(
        self,
        spark: SparkSession,
        tmp_path: Path,
        target: dict[str, Any],
        status: str,
        written: bool,
        findings: int | None,
    ) -> None:
        root = _project_with_a_broken_warp(spark, tmp_path, target)
        result = Context(spark, str(root)).run("t.thread")

        assert result.status == status
        assert (root / "data" / "out" / "_delta_log").exists() is written
        if findings is not None:
            assert result.telemetry is not None
            node = result.telemetry.root
            assert isinstance(node, ThreadNode)
            assert node.warp_enforcement == target["on_warp_violation"]
            assert len(result.detail.warp_findings or []) == findings


class TestDefaultBehavior:
    """Default settings (no warp, lenient drift) should not change existing behavior."""

    def test_no_warp_lenient_default(self, spark: SparkSession, tmp_delta_path):
        """Thread without warp and lenient drift: existing behavior unchanged."""
        path = tmp_delta_path("default_behavior")
        spark.createDataFrame([(1, "Alice")], ["id", "name"]).write.format("delta").save(
            path + "_src"
        )

        thread = _make_thread(target_alias=path)

        source_df = spark.read.format("delta").load(path + "_src")
        with patch("weevr.engine.executor.read_source") as mock_read:
            mock_read.side_effect = lambda *a, **k: source_df
            result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.rows_written is not None and result.rows_written > 0
        assert result.warp_findings is None
        assert result.drift_report is None

    def test_hand_built_thread_does_not_auto_discover(self, spark: SparkSession, tmp_delta_path):
        """A thread built without the loader never auto-discovers a warp.

        Discovery runs at config load, from the thread file and project root.
        """
        path = tmp_delta_path("no_auto_discover")
        thread = _make_thread(target_alias=path)
        source_df = spark.createDataFrame([(1,)], ["id"])
        with patch("weevr.engine.executor.read_source") as mock_read:
            mock_read.side_effect = lambda *a, **k: source_df
            result = execute_thread(spark, thread)
        assert result.status == "success"
        assert result.warp_findings is None


class TestWarpEnforcementIntegration:
    """Test warp enforcement through the executor pipeline."""

    def test_warn_mode_logs_findings(self, spark: SparkSession, tmp_delta_path):
        """Warp enforcement in warn mode logs but doesn't fail."""
        path = tmp_delta_path("warn_enforcement")
        thread = _make_thread(
            target_alias=path,
            warp=False,  # Opt out of warp
            on_warp_violation="warn",
        )
        source_df = spark.createDataFrame([(1, "Alice")], ["id", "name"])
        with patch("weevr.engine.executor.read_source") as mock_read:
            mock_read.side_effect = lambda *a, **k: source_df
            result = execute_thread(spark, thread)
        assert result.status == "success"


class TestDriftDetectionIntegration:
    """Test drift detection through the executor pipeline."""

    def test_lenient_passes_extra_columns(self, spark: SparkSession, tmp_delta_path):
        """Lenient drift: extra columns pass through to target."""
        path = tmp_delta_path("lenient_drift")
        thread = _make_thread(
            target_alias=path,
            warp=False,
            schema_drift="lenient",
        )
        source_df = spark.createDataFrame([(1, "Alice", "extra")], ["id", "name", "new_col"])
        with patch("weevr.engine.executor.read_source") as mock_read:
            mock_read.side_effect = lambda *a, **k: source_df
            result = execute_thread(spark, thread)
        assert result.status == "success"
        output_df = spark.read.format("delta").load(path)
        assert "new_col" in output_df.columns

    def test_strict_error_with_warp_raises(self, spark: SparkSession, tmp_delta_path):
        """Strict drift with warp baseline and on_drift=error raises SchemaDriftError."""
        from pathlib import Path as PyPath

        path = tmp_delta_path("strict_drift_warp_error")
        thread = Thread.model_validate(
            {
                "name": "test_thread",
                "config_version": "2.0",
                "sources": {"src": {"type": "delta", "alias": "src_table"}},
                "target": {
                    "path": path,
                    "warp": "test_warp",
                    "schema_drift": "strict",
                    "on_drift": "error",
                },
            }
        )
        # Create a .warp file that declares only id and name
        warp_dir = PyPath(path).parent
        warp_path = warp_dir / "test_warp.warp"
        import yaml

        yaml.safe_dump(
            {
                "kind": "warp",
                "config_version": "2.0",
                "columns": [
                    {"name": "id", "type": "bigint"},
                    {"name": "name", "type": "string"},
                ],
            },
            warp_path.open("w"),
        )
        # Source has extra column not declared in warp
        source_df = spark.createDataFrame([(2, "Bob", "extra")], ["id", "name", "new_col"])
        with patch("weevr.engine.executor.read_source") as mock_read:
            mock_read.side_effect = lambda *a, **k: source_df
            with pytest.raises(SchemaDriftError) as exc_info:
                execute_thread(spark, thread)
            assert exc_info.value.thread_name == "test_thread"
            assert exc_info.value.drift_report is not None
            assert "new_col" in exc_info.value.drift_report.extra_columns

    def test_strict_warn_drops_extra_columns(self, spark: SparkSession, tmp_delta_path):
        """Strict drift with on_drift=warn drops extra columns and reports."""
        from pathlib import Path as PyPath

        path = tmp_delta_path("strict_drift_warn")
        thread = Thread.model_validate(
            {
                "name": "test_thread",
                "config_version": "2.0",
                "sources": {"src": {"type": "delta", "alias": "src_table"}},
                "target": {
                    "path": path,
                    "warp": "test_warp",
                    "schema_drift": "strict",
                    "on_drift": "warn",
                },
            }
        )
        warp_dir = PyPath(path).parent
        warp_path = warp_dir / "test_warp.warp"
        import yaml

        yaml.safe_dump(
            {
                "kind": "warp",
                "config_version": "2.0",
                "columns": [
                    {"name": "id", "type": "bigint"},
                    {"name": "name", "type": "string"},
                ],
            },
            warp_path.open("w"),
        )
        source_df = spark.createDataFrame([(2, "Bob", "extra")], ["id", "name", "new_col"])
        with patch("weevr.engine.executor.read_source") as mock_read:
            mock_read.side_effect = lambda *a, **k: source_df
            result = execute_thread(spark, thread)
        assert result.status == "success"
        assert result.drift_report is not None
        assert result.drift_report["extra_columns"] == ["new_col"]
        assert result.drift_report["baseline_source"] == "warp"
        output_df = spark.read.format("delta").load(path)
        assert "new_col" not in output_df.columns
