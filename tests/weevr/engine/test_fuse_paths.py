"""/lakehouse/<mount>/... paths resolve the same way for reads, writes and exports."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from documents import write_document
from resolving import load_at, with_code
from weevr.config.connection_registry import ConnectionRegistry
from weevr.config.paths import resolve_fuse_path
from weevr.engine.executor import _resolve_target_path, _write_exports
from weevr.model import Thread

WS, LH = "ws-id", "lh-id"
MOUNTED = f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{LH}/Tables/out"


def _spark(session: bool = True) -> MagicMock:
    conf = {"trident.workspace.id": WS, "trident.lakehouse.id": LH} if session else {}
    spark = MagicMock()
    spark.conf.get.side_effect = lambda key, default=None: conf.get(key, default)
    return spark


def _thread(**blocks: Any) -> Thread:
    body: dict[str, Any] = {
        "name": "t",
        "config_version": "2.0",
        "sources": {"s": {"type": "delta", "alias": "/lakehouse/default/Tables/out"}},
        "target": {"path": "/lakehouse/default/Tables/out"},
    }
    body.update(blocks)
    return Thread.model_validate(body)


class TestTargetsAndExports:
    def test_target_writes_where_the_source_reads(self) -> None:
        spark = _spark()
        thread = _thread()
        target = _resolve_target_path(thread, ConnectionRegistry(), spark)
        assert target == MOUNTED
        assert target == resolve_fuse_path(thread.sources["s"].alias or "", spark)

    def test_without_a_session_the_path_is_unchanged(self) -> None:
        target = _resolve_target_path(_thread(), ConnectionRegistry(), _spark(session=False))
        assert target == "/lakehouse/default/Tables/out"

    def test_a_declared_default_does_not_retarget_a_mount_path(self) -> None:
        other = {"type": "onelake", "workspace": "elsewhere", "lakehouse": "Other"}
        thread = _thread(connections={"default": other})
        target = _resolve_target_path(thread, ConnectionRegistry(thread.connections), _spark())
        assert target == MOUNTED

    def test_export_path_is_resolved(self) -> None:
        export = {"name": "e", "type": "delta", "path": "/lakehouse/default/Tables/out"}
        thread = _thread(exports=[export])
        written = MagicMock(df=MagicMock(), rows_written=1)
        with patch("weevr.engine.executor.write_export") as write:
            write.return_value = MagicMock(status="success")
            _write_exports(_spark(), thread, written, MagicMock(), ConnectionRegistry())
        (call,) = write.call_args_list
        assert call.args[2].path == MOUNTED


class TestMountPathWarning:
    @pytest.mark.parametrize(
        ("blocks", "pointer"),
        [
            ({}, "/target/path"),
            (
                {
                    "target": {"alias": "out.t"},
                    "exports": [
                        {"name": "e", "type": "delta", "path": "/lakehouse/default/Tables/x"}
                    ],
                },
                "/exports/0/path",
            ),
        ],
    )
    def test_r206(self, tmp_path: Path, blocks: dict[str, Any], pointer: str) -> None:
        body: dict[str, Any] = {
            "config_version": "2.0",
            "sources": {"s": {"type": "delta", "alias": "ref.s"}},
            "target": {"path": "/lakehouse/default/Tables/out"},
        }
        body.update(blocks)
        loaded = load_at(write_document(tmp_path / "t.thread", body))
        (warning,) = with_code(loaded.diagnostics, "R206")
        assert warning.resolved_path == pointer

    def test_no_warning_for_relative_or_abfss_paths(self, tmp_path: Path) -> None:
        body = {
            "config_version": "2.0",
            "sources": {"s": {"type": "delta", "alias": "ref.s"}},
            "target": {"path": "Tables/out"},
        }
        assert not with_code(
            load_at(write_document(tmp_path / "t.thread", body)).diagnostics, "R206"
        )


class TestSourceErrorsKeepTheirCause:
    def test_unseeded_default_source_names_the_fixes(self) -> None:
        from weevr.errors import ExecutionError
        from weevr.model.source import Source
        from weevr.operations.readers import read_source

        source = Source.model_validate({"table": "orders"})
        with pytest.raises(ExecutionError) as exc_info:
            read_source(_spark(session=False), "s", source, registry=ConnectionRegistry())
        message = str(exc_info.value)
        assert "R203" in message
        assert "attach a lakehouse" in message


class TestMappingNarrowsAtTheResolvedLocation:
    def test_auto_mapping_uses_the_given_location(self) -> None:
        from weevr.model.target import Target
        from weevr.operations.writers import apply_target_mapping

        target = Target.model_validate({"connection": "lake", "table": "out"})
        df = MagicMock()
        df.columns = ["a", "b"]
        with patch("weevr.operations.writers.existing_target_columns", return_value=["a"]) as probe:
            apply_target_mapping(df, target, _spark(), location=MOUNTED)
        assert probe.call_args.args[1] == MOUNTED
        df.select.assert_called_once_with(["a"])
