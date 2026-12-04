"""Tests for Fabric context provider."""

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from weevr.config.connection_registry import SessionSeed
from weevr.config.fabric import (
    build_fabric_context,
    build_session_seed,
    has_schema_folder,
    lakehouse_has_schemas,
)


class TestBuildFabricContext:
    """Test build_fabric_context extracts trident.* spark.conf properties."""

    def test_all_trident_keys_present(self):
        """Returns full context when all trident.* keys are in spark.conf."""
        spark = MagicMock()
        conf_data = {
            "trident.workspace.id": "ws-guid-1234",
            "trident.lakehouse.id": "lh-guid-5678",
            "trident.workspace.name": "my-workspace",
        }
        spark.conf.get.side_effect = lambda key, default=None: conf_data.get(key, default)

        result = build_fabric_context(spark)

        assert result == {
            "fabric.workspace_id": "ws-guid-1234",
            "fabric.lakehouse_id": "lh-guid-5678",
            "fabric.workspace_name": "my-workspace",
        }

    def test_some_trident_keys_missing(self):
        """Returns partial context with None for missing keys."""
        spark = MagicMock()
        conf_data = {
            "trident.workspace.id": "ws-guid-1234",
        }
        spark.conf.get.side_effect = lambda key, default=None: conf_data.get(key, default)

        result = build_fabric_context(spark)

        assert result["fabric.workspace_id"] == "ws-guid-1234"
        assert result["fabric.lakehouse_id"] is None
        assert result["fabric.workspace_name"] is None

    def test_no_trident_keys(self):
        """Returns all None values when no trident.* keys are present."""
        spark = MagicMock()
        spark.conf.get.side_effect = lambda key, default=None: None

        result = build_fabric_context(spark)

        assert result == {
            "fabric.workspace_id": None,
            "fabric.lakehouse_id": None,
            "fabric.workspace_name": None,
        }

    def test_spark_conf_get_raises_exception(self):
        """Returns None for all values when spark.conf.get raises an exception."""
        spark = MagicMock()
        spark.conf.get.side_effect = Exception("not set")

        result = build_fabric_context(spark)

        assert result == {
            "fabric.workspace_id": None,
            "fabric.lakehouse_id": None,
            "fabric.workspace_name": None,
        }


def _spark(**conf: str) -> MagicMock:
    keys = {"workspace": "trident.workspace.id", "lakehouse": "trident.lakehouse.id"}
    data = {keys[k]: v for k, v in conf.items()}
    spark = MagicMock()
    spark.conf.get.side_effect = lambda key, default=None: data.get(key, default)
    return spark


class TestBuildSessionSeed:
    """The registry's session seed: the attached lakehouse, else the Context arguments."""

    def test_attached_lakehouse(self):
        seed = build_session_seed(_spark(workspace="ws", lakehouse="lh"))
        assert seed == SessionSeed(workspace="ws", lakehouse="lh")

    def test_attached_lakehouse_beats_context_arguments(self):
        seed = build_session_seed(
            _spark(workspace="ws", lakehouse="lh"), workspace="kw-ws", lakehouse="kw-lh"
        )
        assert seed == SessionSeed(workspace="ws", lakehouse="lh")

    def test_context_arguments_without_an_attached_lakehouse(self):
        seed = build_session_seed(_spark(), workspace="kw-ws", lakehouse="kw-lh")
        assert seed == SessionSeed(workspace="kw-ws", lakehouse="kw-lh")

    def test_session_workspace_without_a_lakehouse_is_no_seed(self):
        assert build_session_seed(_spark(workspace="ws")) is None

    def test_nothing(self):
        assert build_session_seed(_spark()) is None


ABFSS = "abfss://ws@onelake.dfs.fabric.microsoft.com/lh"


def _fs_spark(existing: set[str]) -> MagicMock:
    """A session whose Hadoop FileSystem reports the ``existing`` URIs as present."""
    fs = MagicMock()
    fs.exists.side_effect = lambda path: path.uri in existing

    def _path(uri: str) -> MagicMock:
        path = MagicMock(uri=uri)
        path.getFileSystem.return_value = fs
        return path

    spark = MagicMock()
    spark._jvm.org.apache.hadoop.fs.Path.side_effect = _path
    return spark


class TestLakehouseHasSchemas:
    """Whether a Run Store base is a schema-enabled lakehouse: its ``Tables/dbo`` folder."""

    def test_a_dbo_folder_means_schemas(self) -> None:
        spark = _fs_spark({f"{ABFSS}/Tables", f"{ABFSS}/Tables/dbo"})
        assert lakehouse_has_schemas(spark, ABFSS) is True

    def test_tables_without_dbo_means_no_schemas(self) -> None:
        spark = _fs_spark({f"{ABFSS}/Tables"})
        assert lakehouse_has_schemas(spark, ABFSS) is False

    def test_a_table_named_dbo_is_unknown(self) -> None:
        dbo = f"{ABFSS}/Tables/dbo"
        spark = _fs_spark({f"{ABFSS}/Tables", dbo, f"{dbo}/_delta_log"})
        assert lakehouse_has_schemas(spark, ABFSS) is None

    def test_no_tables_folder_is_unknown(self) -> None:
        assert lakehouse_has_schemas(_fs_spark(set()), ABFSS) is None

    def test_the_default_lakehouse_mount_is_read_as_a_local_file(self) -> None:
        spark = _fs_spark({"file:/lakehouse/default/Tables"})
        assert lakehouse_has_schemas(spark, "/lakehouse/default") is False

    @pytest.mark.parametrize("base", ["/tmp/project/.weevr/run_store", "s3://bucket/x"])
    def test_any_other_base_is_unknown_without_asking(self, base: str) -> None:
        spark = MagicMock()
        assert lakehouse_has_schemas(spark, base) is None
        spark._jvm.org.apache.hadoop.fs.Path.assert_not_called()

    def test_a_failure_to_ask_is_unknown(self) -> None:
        spark = MagicMock()
        spark._jvm.org.apache.hadoop.fs.Path.side_effect = RuntimeError("no jvm")
        assert lakehouse_has_schemas(spark, ABFSS) is None


@pytest.mark.spark
class TestHasSchemaFolderSpark:
    """The Hadoop FileSystem check on a local lakehouse-like folder."""

    def test_both_forms(self, spark: Any, tmp_path: Path) -> None:
        (tmp_path / "Tables" / "weevr_sales_execution_history").mkdir(parents=True)
        assert has_schema_folder(spark, f"file:{tmp_path}") is False
        (tmp_path / "Tables" / "dbo").mkdir()
        assert has_schema_folder(spark, f"file:{tmp_path}") is True

    def test_a_table_named_dbo(self, spark: Any, tmp_path: Path) -> None:
        (tmp_path / "Tables" / "dbo" / "_delta_log").mkdir(parents=True)
        assert has_schema_folder(spark, f"file:{tmp_path}") is None

    def test_no_tables_folder(self, spark: Any, tmp_path: Path) -> None:
        assert has_schema_folder(spark, f"file:{tmp_path}") is None
