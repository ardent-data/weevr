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


class TestNameAndGuidForms:
    """Workspace and lakehouse must both be names or both be GUIDs."""

    def test_workspace_is_required(self) -> None:
        with pytest.raises(ValueError):
            OneLakeConnection.model_validate({"type": "onelake", "lakehouse": "SalesLake"})

    @pytest.mark.parametrize(("workspace", "lakehouse"), [(WS, "SalesLake"), ("Sales-Prod", LH)])
    def test_mixed_forms_are_r207(self, workspace: str, lakehouse: str) -> None:
        conn = OneLakeConnection(type="onelake", workspace=workspace, lakehouse=lakehouse)
        registry = ConnectionRegistry({"lake": conn})
        for call in (lambda: registry.location("lake", None, "t"), lambda: registry.root("lake")):
            with pytest.raises(ConfigLocationError) as exc_info:
                call()
            assert exc_info.value.diagnostics[0].code == "R207"

    def test_names_pair_with_names(self) -> None:
        conn = OneLakeConnection(type="onelake", workspace="Sales-Prod", lakehouse="SalesLake")
        assert ConnectionRegistry({"lake": conn}).location("lake", None, "t") == (
            f"abfss://Sales-Prod@{HOST}/SalesLake.Lakehouse/Tables/t"
        )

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
        declared = OneLakeConnection(type="onelake", workspace="Other-WS", lakehouse="Mine")
        registry = ConnectionRegistry(
            {"default": declared}, seed=SessionSeed(workspace=WS, lakehouse=LH)
        )
        assert registry.location("default", None, "t") == (
            f"abfss://Other-WS@{HOST}/Mine.Lakehouse/Tables/t"
        )

    def test_unseeded_is_r203(self) -> None:
        registry = ConnectionRegistry({"lake": _lake()})
        assert "default" not in registry
        with pytest.raises(ConfigLocationError) as exc_info:
            registry.resolve("default")
        assert exc_info.value.diagnostics[0].code == "R203"

    def test_unknown_name_lists_the_seeded_default(self) -> None:
        registry = ConnectionRegistry({"lake": _lake()}, seed=SessionSeed(WS, LH))
        with pytest.raises(ConfigLocationError) as exc_info:
            registry.resolve("x")
        assert exc_info.value.diagnostics[0].expected == ("default", "lake")


class TestScoped:
    def test_keeps_the_seed_and_swaps_the_connections(self) -> None:
        seed = SessionSeed(workspace=WS, lakehouse=LH)
        loom = ConnectionRegistry({"a": _lake()}, seed=seed)
        thread = loom.scoped({"b": _lake()})
        assert thread.seed == seed
        assert thread.names == frozenset({"b", "default"})
