"""Tests for OneLake path builder utilities."""

from unittest.mock import MagicMock

import pytest

from weevr.config.onelake import is_guid, lakehouse_segment, onelake_root
from weevr.config.paths import build_onelake_path, resolve_fuse_path
from weevr.errors import ConfigLocationError
from weevr.model.connection import OneLakeConnection


def _make_connection(
    workspace: str = "ws-guid",
    lakehouse: str = "lh-guid",
    default_schema: str | None = None,
) -> OneLakeConnection:
    return OneLakeConnection(
        type="onelake",
        workspace=workspace,
        lakehouse=lakehouse,
        default_schema=default_schema,
    )


def _make_spark(
    workspace_id: str | None = "ws-guid",
    lakehouse_id: str | None = "lh-guid",
) -> MagicMock:
    mapping: dict[str, str] = {}
    if workspace_id is not None:
        mapping["trident.workspace.id"] = workspace_id
    if lakehouse_id is not None:
        mapping["trident.lakehouse.id"] = lakehouse_id

    spark = MagicMock()
    spark.conf.get.side_effect = lambda key, default=None: mapping.get(key, default)
    return spark


class TestBuildOneLakePath:
    """Tests for build_onelake_path."""

    def test_workspace_lakehouse_table(self):
        """Workspace + lakehouse + table produces correct abfss:// URI."""
        conn = _make_connection(workspace="ws-guid", lakehouse="lh-guid")
        result = build_onelake_path(conn, schema=None, table="my_table")
        assert result == (
            "abfss://ws-guid@onelake.dfs.fabric.microsoft.com/lh-guid.Lakehouse/Tables/my_table"
        )

    def test_default_schema_from_connection(self):
        """default_schema on connection is included in the URI."""
        conn = _make_connection(workspace="ws-guid", lakehouse="lh-guid", default_schema="gold")
        result = build_onelake_path(conn, schema=None, table="my_table")
        assert result == (
            "abfss://ws-guid@onelake.dfs.fabric.microsoft.com/lh-guid.Lakehouse/Tables/gold/my_table"
        )

    def test_source_schema_overrides_default_schema(self):
        """Schema argument takes precedence over connection.default_schema."""
        conn = _make_connection(workspace="ws-guid", lakehouse="lh-guid", default_schema="gold")
        result = build_onelake_path(conn, schema="silver", table="my_table")
        assert result == (
            "abfss://ws-guid@onelake.dfs.fabric.microsoft.com/lh-guid.Lakehouse/Tables/silver/my_table"
        )

    def test_no_default_schema_no_source_schema(self):
        """No schema anywhere produces URI without schema segment."""
        conn = _make_connection(workspace="ws-guid", lakehouse="lh-guid", default_schema=None)
        result = build_onelake_path(conn, schema=None, table="my_table")
        assert result == (
            "abfss://ws-guid@onelake.dfs.fabric.microsoft.com/lh-guid.Lakehouse/Tables/my_table"
        )


class TestResolveFusePath:
    """Tests for resolve_fuse_path."""

    def test_fuse_path_translated_to_abfss(self):
        """FUSE mount path is translated to abfss:// URI."""
        spark = _make_spark(workspace_id="ws-guid", lakehouse_id="lh-guid")
        result = resolve_fuse_path("/lakehouse/default/Tables/foo", spark)
        assert result == ("abfss://ws-guid@onelake.dfs.fabric.microsoft.com/lh-guid/Tables/foo")

    def test_abfss_path_passes_through_unchanged(self):
        """abfss:// path is returned as-is without any modification."""
        spark = _make_spark()
        path = "abfss://ws-guid@onelake.dfs.fabric.microsoft.com/lh-guid/Tables/foo"
        result = resolve_fuse_path(path, spark)
        assert result == path

    def test_fuse_path_missing_spark_conf_keys_returns_original(self):
        """FUSE path with missing trident.* keys returns the original path unchanged."""
        spark = _make_spark(workspace_id=None, lakehouse_id=None)
        path = "/lakehouse/default/Tables/foo"
        result = resolve_fuse_path(path, spark)
        assert result == path

    def test_regular_relative_path_passes_through(self):
        """A path that doesn't start with /lakehouse/ passes through unchanged."""
        spark = _make_spark()
        path = "some/relative/path/Tables/foo"
        result = resolve_fuse_path(path, spark)
        assert result == path


WS_GUID = "11111111-2222-3333-4444-555555555555"
LH_GUID = "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE"
HOST = "onelake.dfs.fabric.microsoft.com"


class TestNameOrGuidNormalization:
    """Connection values may be names or GUIDs; lakehouse names get the item suffix."""

    @pytest.mark.parametrize(
        ("workspace", "lakehouse", "expected_root"),
        [
            (WS_GUID, LH_GUID, f"abfss://{WS_GUID}@{HOST}/{LH_GUID}"),
            ("Contoso-Dev", "SalesLake", f"abfss://Contoso-Dev@{HOST}/SalesLake.Lakehouse"),
            (
                "Contoso-Dev",
                "SalesLake.Lakehouse",
                f"abfss://Contoso-Dev@{HOST}/SalesLake.Lakehouse",
            ),
        ],
    )
    def test_matrix(self, workspace: str, lakehouse: str, expected_root: str) -> None:
        conn = _make_connection(workspace=workspace, lakehouse=lakehouse)
        assert build_onelake_path(conn, schema=None, table="t") == f"{expected_root}/Tables/t"
        assert onelake_root(workspace, lakehouse) == expected_root

    @pytest.mark.parametrize(
        ("workspace", "lakehouse"),
        [(WS_GUID, "SalesLake"), (WS_GUID, "SalesLake.Lakehouse"), ("Contoso-Dev", LH_GUID)],
    )
    def test_mixed_forms_are_r207(self, workspace: str, lakehouse: str) -> None:
        with pytest.raises(ConfigLocationError) as exc_info:
            onelake_root(workspace, lakehouse)
        assert exc_info.value.diagnostics[0].code == "R207"

    def test_guid_detection_is_case_insensitive(self) -> None:
        assert is_guid(LH_GUID)
        assert is_guid(LH_GUID.lower())

    @pytest.mark.parametrize(
        "value", ["lh-guid", "11111111-2222-3333-4444-55555555555", "{" + WS_GUID + "}", ""]
    )
    def test_non_guid_shapes(self, value: str) -> None:
        assert not is_guid(value)

    def test_suffix_match_ignores_case(self) -> None:
        assert lakehouse_segment("SalesLake.lakehouse") == "SalesLake.lakehouse"
