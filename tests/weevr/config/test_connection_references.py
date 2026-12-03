"""Connection names are checked when a config loads, before any Spark work."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from documents import lake_connection, write_document, write_project
from resolving import collected_at, load_at, load_failure, with_code
from weevr.config.connection_references import (
    connection_references,
    session_dependent_diagnostics,
)
from weevr.config.connection_registry import SessionSeed
from weevr.diagnostics import Severity

LAKE = {"lake": lake_connection("ws")}


def _thread(**blocks: Any) -> dict[str, Any]:
    """A thread body: a delta source and an alias target unless overridden."""
    body: dict[str, Any] = {
        "config_version": "2.0",
        "sources": {"main": {"type": "delta", "alias": "ref.src"}},
        "target": {"alias": "out.t"},
    }
    body.update(blocks)
    return body


def _weave(root: Path, thread: dict[str, Any], **blocks: Any) -> Path:
    """A weave with one inline thread ``t``."""
    body = {"config_version": "2.0", "threads": [{"name": "t", **thread}], **blocks}
    return write_document(root / "w.weave", body)


def _loom(root: Path, thread: dict[str, Any], weave: dict[str, Any], **blocks: Any) -> Path:
    """A loom with an inline weave ``w`` holding inline thread ``t``."""
    inner = {"name": "w", "config_version": "2.0", "threads": [{"name": "t", **thread}], **weave}
    body = {"config_version": "2.0", "weaves": [inner], **blocks}
    return write_document(root / "l.loom", body)


class TestUndefinedNamesFailAtLoad:
    @pytest.mark.parametrize(
        ("thread", "pointer"),
        [
            (_thread(sources={"s": {"connection": "nope", "table": "t"}}), "/sources/s/connection"),
            (_thread(target={"connection": "nope", "table": "t"}), "/target/connection"),
            (
                _thread(
                    exports=[{"name": "e", "type": "delta", "connection": "nope", "table": "t"}]
                ),
                "/exports/0/connection",
            ),
            (
                _thread(lookups={"dim": {"source": {"connection": "nope", "table": "d"}}}),
                "/lookups/dim/source/connection",
            ),
            (
                _thread(
                    column_sets={
                        "cs": {"source": {"type": "delta", "connection": "nope", "table": "m"}}
                    }
                ),
                "/column_sets/cs/source/connection",
            ),
        ],
    )
    def test_each_thread_site(self, tmp_path: Path, thread: dict[str, Any], pointer: str) -> None:
        error = load_failure(_weave(tmp_path, thread, connections=LAKE))
        (undefined,) = with_code(error.diagnostics, "R201")
        assert undefined.resolved_path == pointer
        assert undefined.node == "t"
        assert undefined.expected == ("lake",)
        assert undefined.is_error

    def test_weave_lookup(self, tmp_path: Path) -> None:
        lookups = {"dim": {"source": {"connection": "nope", "table": "d"}}}
        error = load_failure(_weave(tmp_path, _thread(), lookups=lookups))
        (undefined,) = with_code(error.diagnostics, "R201")
        assert undefined.node == "w"
        assert undefined.resolved_path == "/lookups/dim/source/connection"

    def test_loom_column_set(self, tmp_path: Path) -> None:
        column_sets = {"cs": {"source": {"type": "delta", "connection": "nope", "table": "m"}}}
        error = load_failure(_loom(tmp_path, _thread(), {}, column_sets=column_sets))
        (undefined,) = with_code(error.diagnostics, "R201")
        assert undefined.node == "l"

    def test_project_lookup(self, tmp_path: Path) -> None:
        write_project(tmp_path, lookups={"dim": {"source": {"connection": "nope", "table": "d"}}})
        error = load_failure(_weave(tmp_path, _thread()))
        (undefined,) = with_code(error.diagnostics, "R201")
        assert undefined.node == "project"
        assert undefined.file == str(tmp_path / "weevr.yaml")

    def test_a_loom_connection_is_visible_to_its_threads(self, tmp_path: Path) -> None:
        thread = _thread(sources={"s": {"connection": "lake", "table": "t"}})
        load_at(_loom(tmp_path, thread, {}, connections=LAKE))

    def test_a_project_connection_is_visible_everywhere(self, tmp_path: Path) -> None:
        write_project(tmp_path, connections=LAKE)
        lookups = {"dim": {"source": {"connection": "lake", "table": "d"}}}
        thread = _thread(target={"connection": "lake", "table": "t"})
        load_at(_loom(tmp_path, thread, {"lookups": lookups}))

    def test_a_weave_loaded_alone_cannot_see_a_loom_connection(self, tmp_path: Path) -> None:
        thread = _thread(sources={"s": {"connection": "loom_only", "table": "t"}})
        error = load_failure(_weave(tmp_path, thread))
        assert with_code(error.diagnostics, "R201")

    def test_collecting_load_keeps_the_tree(self, tmp_path: Path) -> None:
        thread = _thread(sources={"s": {"connection": "nope", "table": "t"}})
        document, _, errors = collected_at(_weave(tmp_path, thread))
        assert document is not None
        assert [d.code for d in errors] == ["R201"]


class TestDefaultAndStandalone:
    def test_default_is_never_a_load_error(self, tmp_path: Path) -> None:
        thread = _thread(
            sources={"s": {"table": "t"}}, target={"connection": "default", "table": "o"}
        )
        loaded = load_at(_weave(tmp_path, thread))
        assert not with_code(loaded.diagnostics, "R201")

    def test_standalone_thread_warns_r202(self, tmp_path: Path) -> None:
        path = write_document(
            tmp_path / "t.thread",
            _thread(sources={"s": {"connection": "from_weave", "table": "t"}}),
        )
        loaded = load_at(path)
        (warning,) = with_code(loaded.diagnostics, "R202")
        assert warning.severity is Severity.WARNING

    def test_standalone_thread_sees_project_connections(self, tmp_path: Path) -> None:
        write_project(tmp_path, connections=LAKE)
        path = write_document(
            tmp_path / "t.thread", _thread(sources={"s": {"connection": "lake", "table": "t"}})
        )
        assert not with_code(load_at(path).diagnostics, "R202")


class TestMixedForms:
    @pytest.mark.parametrize(
        ("workspace", "lakehouse"),
        [
            ("11111111-1111-1111-1111-111111111111", "SalesLake"),
            ("Sales-Prod", "22222222-2222-2222-2222-222222222222"),
        ],
    )
    def test_r207_at_load(self, tmp_path: Path, workspace: str, lakehouse: str) -> None:
        connections = {"lake": {"type": "onelake", "workspace": workspace, "lakehouse": lakehouse}}
        thread = _thread(sources={"s": {"connection": "lake", "table": "t"}})
        error = load_failure(_weave(tmp_path, thread, connections=connections))
        (mixed,) = with_code(error.diagnostics, "R207")
        assert mixed.resolved_path == "/sources/s/connection"

    def test_a_mixed_connection_nobody_uses_is_not_reported(self, tmp_path: Path) -> None:
        connections = {
            "lake": {
                "type": "onelake",
                "workspace": "Sales-Prod",
                "lakehouse": "11111111-1111-1111-1111-111111111111",
            }
        }
        load_at(_weave(tmp_path, _thread(), connections=connections))


class TestSessionDependent:
    def _document(self, tmp_path: Path) -> Any:
        connections = {"named": lake_connection("ws")}
        thread = _thread(
            sources={"a": {"table": "t"}, "b": {"connection": "named", "table": "t"}},
        )
        return load_at(_weave(tmp_path, thread, connections=connections)).document

    def test_without_a_session_each_default_reference_is_r205(self, tmp_path: Path) -> None:
        found = session_dependent_diagnostics(self._document(tmp_path), None)
        assert [d.code for d in found] == ["R205"]
        assert found[0].resolved_path == "/sources/a/connection"
        assert found[0].severity is Severity.INFO

    def test_with_a_session_nothing_to_report(self, tmp_path: Path) -> None:
        seed = SessionSeed(workspace="ws", lakehouse="lh")
        assert session_dependent_diagnostics(self._document(tmp_path), seed) == []

    def test_reference_scope_trail(self, tmp_path: Path) -> None:
        refs = connection_references(self._document(tmp_path))
        assert {r.scope for r in refs} == {("thread 't'", "weave 'w'", "project")}
