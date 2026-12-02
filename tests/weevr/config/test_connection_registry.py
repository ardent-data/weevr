"""ConnectionRegistry: the one place a connection name resolves."""

from __future__ import annotations

import dataclasses

import pytest

from weevr.config.connection_registry import ConnectionRegistry, SessionSeed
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


class TestSessionWorkspace:
    """A connection may omit ``workspace``; it then means the session's workspace."""

    def _no_ws(self) -> OneLakeConnection:
        return OneLakeConnection.model_validate({"type": "onelake", "lakehouse": "SalesLake"})

    def test_workspace_is_optional(self) -> None:
        assert self._no_ws().workspace is None

    def test_seed_fills_an_omitted_workspace(self) -> None:
        registry = ConnectionRegistry({"lake": self._no_ws()}, seed=SessionSeed(workspace=WS))
        assert registry.resolve("lake").workspace == WS
        assert registry.location("lake", None, "t") == (
            f"abfss://{WS}@{HOST}/SalesLake.Lakehouse/Tables/t"
        )

    def test_a_declared_workspace_beats_the_seed(self) -> None:
        other = "33333333-3333-3333-3333-333333333333"
        registry = ConnectionRegistry({"lake": _lake()}, seed=SessionSeed(workspace=other))
        assert registry.resolve("lake").workspace == WS

    @pytest.mark.parametrize("seed", [None, SessionSeed(), SessionSeed(lakehouse=LH)])
    def test_no_session_workspace_is_r204(self, seed: SessionSeed | None) -> None:
        registry = ConnectionRegistry({"lake": self._no_ws()}, seed=seed)
        with pytest.raises(ConfigLocationError) as exc_info:
            registry.location("lake", None, "t")
        assert exc_info.value.diagnostics[0].code == "R204"

    def test_registry_keeps_its_seed(self) -> None:
        seed = SessionSeed(workspace=WS, lakehouse=LH)
        assert ConnectionRegistry(seed=seed).seed == seed


class TestDefaultConnection:
    """``default`` is seeded from the session and shadowed by a declaration."""

    def test_seeded_from_the_session(self) -> None:
        registry = ConnectionRegistry(seed=SessionSeed(workspace=WS, lakehouse=LH))
        assert "default" in registry
        assert registry.names == frozenset({"default"})
        assert registry.location("default", None, "t") == f"abfss://{WS}@{HOST}/{LH}/Tables/t"

    def test_none_means_default(self) -> None:
        registry = ConnectionRegistry(seed=SessionSeed(workspace=WS, lakehouse=LH))
        assert registry.resolve(None) == registry.resolve("default")
        assert registry.location(None, "s", "t") == f"abfss://{WS}@{HOST}/{LH}/Tables/s/t"

    def test_a_declaration_shadows_the_seed(self) -> None:
        other = "33333333-3333-3333-3333-333333333333"
        declared = OneLakeConnection(type="onelake", workspace=other, lakehouse="Mine")
        registry = ConnectionRegistry(
            {"default": declared}, seed=SessionSeed(workspace=WS, lakehouse=LH)
        )
        assert registry.location("default", None, "t") == (
            f"abfss://{other}@{HOST}/Mine.Lakehouse/Tables/t"
        )

    @pytest.mark.parametrize("seed", [None, SessionSeed(), SessionSeed(workspace=WS)])
    def test_unseeded_is_r203(self, seed: SessionSeed | None) -> None:
        registry = ConnectionRegistry({"lake": _lake()}, seed=seed)
        assert "default" not in registry
        with pytest.raises(ConfigLocationError) as exc_info:
            registry.resolve("default")
        assert exc_info.value.diagnostics[0].code == "R203"

    def test_seeded_lakehouse_without_workspace_is_r204(self) -> None:
        registry = ConnectionRegistry(seed=SessionSeed(lakehouse=LH))
        with pytest.raises(ConfigLocationError) as exc_info:
            registry.location("default", None, "t")
        assert exc_info.value.diagnostics[0].code == "R204"

    def test_unknown_name_lists_the_seeded_default(self) -> None:
        registry = ConnectionRegistry({"lake": _lake()}, seed=SessionSeed(WS, LH))
        with pytest.raises(ConfigLocationError) as exc_info:
            registry.resolve("x")
        assert exc_info.value.diagnostics[0].expected == ("default", "lake")
