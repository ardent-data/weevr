"""ConnectionRegistry: the one place a connection name resolves."""

from __future__ import annotations

import dataclasses

import pytest

from weevr.config.connection_registry import ConnectionRegistry
from weevr.errors.exceptions import ConfigLocationError
from weevr.model.connection import OneLakeConnection

WS = "11111111-1111-1111-1111-111111111111"
LH = "22222222-2222-2222-2222-222222222222"
HOST = "onelake.dfs.fabric.microsoft.com"


def _lake(**kw: str) -> OneLakeConnection:
    return OneLakeConnection.model_validate(
        {"type": "onelake", "workspace": WS, "lakehouse": LH, **kw}
    )


class TestResolve:
    def test_declared_name_resolves(self) -> None:
        registry = ConnectionRegistry({"lake": _lake()})
        assert registry.resolve("lake") == _lake()

    def test_names(self) -> None:
        registry = ConnectionRegistry({"b": _lake(), "a": _lake()})
        assert registry.names == frozenset({"a", "b"})
        assert "a" in registry
        assert "zzz" not in registry

    def test_unknown_name_is_r201_with_the_known_names(self) -> None:
        registry = ConnectionRegistry({"b": _lake(), "a": _lake()})
        with pytest.raises(ConfigLocationError) as exc_info:
            registry.resolve("missing")
        (diag,) = exc_info.value.diagnostics
        assert diag.code == "R201"
        assert diag.expected == ("a", "b")

    def test_empty_registry(self) -> None:
        with pytest.raises(ConfigLocationError) as exc_info:
            ConnectionRegistry().resolve("x")
        assert exc_info.value.diagnostics[0].code == "R201"
        assert ConnectionRegistry(None).names == frozenset()


class TestLocation:
    def test_table_path(self) -> None:
        registry = ConnectionRegistry({"lake": _lake(default_schema="raw")})
        assert registry.location("lake", None, "t") == f"abfss://{WS}@{HOST}/{LH}/Tables/raw/t"
        assert registry.location("lake", "s", "t") == f"abfss://{WS}@{HOST}/{LH}/Tables/s/t"

    def test_missing_table_is_c403(self) -> None:
        with pytest.raises(ConfigLocationError) as exc_info:
            ConnectionRegistry({"lake": _lake()}).location("lake", None, None)
        assert exc_info.value.diagnostics[0].code == "C403"

    def test_unknown_name_is_r201(self) -> None:
        with pytest.raises(ConfigLocationError) as exc_info:
            ConnectionRegistry().location("x", None, "t")
        assert exc_info.value.diagnostics[0].code == "R201"


class TestImmutability:
    def test_the_source_mapping_does_not_leak_in(self) -> None:
        source = {"lake": _lake()}
        registry = ConnectionRegistry(source)
        source["other"] = _lake()
        assert registry.names == frozenset({"lake"})

    def test_frozen(self) -> None:
        registry = ConnectionRegistry({"lake": _lake()})
        with pytest.raises(dataclasses.FrozenInstanceError):
            registry.connections = {}  # type: ignore[misc]
