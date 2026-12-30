"""Connection names are checked when a config loads, before any Spark work."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from documents import (
    lake_connection,
    loom_body,
    parts_from_tree,
    string_specs,
    thread_body,
    weave_body,
    write_document,
    write_named,
    write_project,
)
from resolving import collected_at, load_at, load_failure, with_code
from weevr.config import InMemorySource, load_resolved
from weevr.config.connection_references import (
    connection_references,
    session_dependent_diagnostics,
)
from weevr.config.connection_registry import SessionSeed
from weevr.diagnostics import Diagnostic, Severity
from weevr.diagnostics.positions import build_position_map
from weevr.errors import ConfigError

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


NOPE = {"connection": "nope", "table": "t"}


def _found(path: Path, code: str = "R201") -> list[Diagnostic]:
    """The diagnostics with ``code`` a collecting load of ``path`` reports."""
    _, warnings, errors = collected_at(path)
    return with_code([*errors, *warnings], code)


def _assert_at(found: Diagnostic, file: Path, pointer: str) -> None:
    """``found`` is placed at ``pointer`` in ``file``, at the line and column written there."""
    assert (found.file, found.pointer) == (str(file), pointer)
    positions = build_position_map(file.read_text()).positions
    assert (found.line, found.column) == positions[pointer]
    assert found.location_fallback is False


class TestReferenceLocations:
    """``R201`` and ``R202`` name the line that holds the reference."""

    @pytest.mark.parametrize(
        ("blocks", "pointer"),
        [
            ({"sources": {"raw": NOPE}}, "/sources/raw/connection"),
            ({"target": NOPE}, "/target/connection"),
            ({"exports": [{"name": "e", "type": "delta", **NOPE}]}, "/exports/0/connection"),
            ({"lookups": {"d": {"source": NOPE}}}, "/lookups/d/source/connection"),
            (
                {"column_sets": {"c": {"source": {"type": "delta", **NOPE}}}},
                "/column_sets/c/source/connection",
            ),
        ],
        ids=["source", "target", "export", "lookup", "column-set"],
    )
    def test_a_thread_file_is_placed_alike_from_every_load(
        self, tmp_path: Path, blocks: dict[str, Any], pointer: str
    ) -> None:
        write_project(tmp_path)
        thread = write_named(tmp_path, "t.thread", thread_body(**blocks))
        weave = write_named(tmp_path, "w.weave", weave_body([{"ref": "t.thread"}]))
        loom = write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}]))
        for path, code in ((thread, "R202"), (weave, "R201"), (loom, "R201")):
            [found] = _found(path, code)
            _assert_at(found, thread, pointer)
            assert found.resolved_path == pointer

    def test_an_inline_thread_is_placed_in_its_weave(self, tmp_path: Path) -> None:
        write_project(tmp_path)
        threads = [
            {"name": "ok", **thread_body("out.ok")},
            {"name": "bad", **thread_body(sources={"raw": NOPE})},
        ]
        weave = write_named(tmp_path, "w.weave", weave_body(threads))
        loom = write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}]))
        for path in (weave, loom):
            [found] = _found(path)
            _assert_at(found, weave, "/threads/1/sources/raw/connection")
            assert found.resolved_path == "/sources/raw/connection"

    def test_an_inline_thread_of_an_inline_weave_is_placed_in_the_loom(
        self, tmp_path: Path
    ) -> None:
        write_project(tmp_path)
        inline = weave_body([{"name": "bad", **thread_body(sources={"raw": NOPE})}])
        loom = write_named(tmp_path, "l.loom", loom_body([{"name": "w", **inline}]))
        [found] = _found(loom)
        _assert_at(found, loom, "/weaves/0/threads/0/sources/raw/connection")

    @pytest.mark.parametrize("block", ["lookups", "column_sets"])
    @pytest.mark.parametrize("tier", ["project", "loom", "weave", "inline-weave"])
    def test_registries_above_a_thread(self, tmp_path: Path, tier: str, block: str) -> None:
        source = NOPE if block == "lookups" else {"type": "delta", **NOPE}
        bad = {block: {"d": {"source": source}}}
        project: dict[str, Any] = bad if tier == "project" else {}
        write_project(tmp_path, **project)
        write_named(tmp_path, "t.thread", thread_body())
        body = weave_body([{"ref": "t.thread"}], **(bad if "weave" in tier else {}))
        weave = write_named(tmp_path, "w.weave", body)
        entry = {"name": "w", **body} if tier == "inline-weave" else {"ref": "w.weave"}
        extra = bad if tier == "loom" else {}
        loom = write_named(tmp_path, "l.loom", loom_body([entry], **extra))
        file = {"project": tmp_path / "weevr.yaml", "weave": weave}.get(tier, loom)
        prefix = "/weaves/0" if tier == "inline-weave" else ""
        [found] = _found(loom)
        _assert_at(found, file, f"{prefix}/{block}/d/source/connection")

    def test_threads_of_one_name_in_two_weaves(self, tmp_path: Path) -> None:
        write_project(tmp_path)
        bad = {"name": "same", **thread_body(sources={"raw": NOPE})}
        first = write_named(tmp_path, "a.weave", weave_body([bad]))
        second = write_named(
            tmp_path, "b.weave", weave_body([{"name": "ok", **thread_body("out.ok")}, bad])
        )
        loom = write_named(tmp_path, "l.loom", loom_body([{"ref": "a.weave"}, {"ref": "b.weave"}]))
        one, two = _found(loom)
        _assert_at(one, first, "/threads/0/sources/raw/connection")
        _assert_at(two, second, "/threads/1/sources/raw/connection")

    @pytest.mark.parametrize("root", ["w.weave", "l.loom"])
    def test_two_threads_of_one_effective_name(self, tmp_path: Path, root: str) -> None:
        """The tree keeps the last of them, so that is the file named."""
        write_project(tmp_path)
        for folder in ("x", "y"):
            (tmp_path / folder).mkdir()
        write_named(tmp_path, "x/a.thread", {**thread_body("out.x"), "name": "b"})
        kept = write_named(tmp_path, "y/a.thread", thread_body(sources={"raw": NOPE}))
        refs = [{"ref": "x/a.thread"}, {"ref": "y/a.thread"}]
        write_named(tmp_path, "w.weave", weave_body(refs))
        write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}]))
        [found] = _found(tmp_path / root)
        _assert_at(found, kept, "/sources/raw/connection")

    def test_a_name_from_a_param_is_placed_at_the_reference(self, tmp_path: Path) -> None:
        write_project(tmp_path)
        body = thread_body(
            params=string_specs(c={"default": "nope"}),
            sources={"raw": {"connection": "${param.c}", "table": "t"}},
        )
        thread = write_named(tmp_path, "t.thread", body)
        [found] = _found(thread, "R202")
        positions = build_position_map(thread.read_text()).positions
        assert found.pointer == "/sources/raw/connection"
        assert (found.line, found.column) == positions["/sources/raw/connection"]
        assert found.location_fallback is True

    def test_a_project_in_memory_gets_the_pointer_alone(self, tmp_path: Path) -> None:
        write_project(tmp_path)
        write_named(tmp_path, "w.weave", weave_body([{"name": "t", **thread_body(target=NOPE)}]))
        source = InMemorySource(parts_from_tree(tmp_path))
        with pytest.raises(ConfigError) as info:
            load_resolved(source.join("w.weave"), project_root=source)
        [found] = with_code(info.value.diagnostics, "R201")
        assert (found.pointer, found.line) == ("/threads/0/target/connection", None)


def _export(name: str, **extra: Any) -> dict[str, Any]:
    """A delta export ``name``, valid unless ``extra`` says otherwise."""
    return {"name": name, "type": "delta", "table": "t", **extra}


class TestInheritedReferenceLocations:
    """A reference a ``defaults:`` block supplied is placed where that block wrote it."""

    @pytest.mark.parametrize("tier", ["project", "loom", "weave", "inline-weave"])
    @pytest.mark.parametrize(
        ("block", "source"),
        [("lookups", NOPE), ("column_sets", {"type": "delta", **NOPE})],
        ids=["lookups", "column-sets"],
    )
    def test_a_registry_default(
        self, tmp_path: Path, block: str, source: dict[str, Any], tier: str
    ) -> None:
        bad: dict[str, Any] = {"defaults": {block: {"d": {"source": source}}}}
        none: dict[str, Any] = {}
        write_project(tmp_path, **(bad if tier == "project" else none))
        write_named(tmp_path, "t.thread", thread_body())
        body = weave_body([{"ref": "t.thread"}], **(bad if "weave" in tier else none))
        weave = write_named(tmp_path, "w.weave", body)
        entry = {"name": "w", **body} if tier == "inline-weave" else {"ref": "w.weave"}
        extra = bad if tier == "loom" else none
        loom = write_named(tmp_path, "l.loom", loom_body([entry], **extra))
        file = {"project": tmp_path / "weevr.yaml", "weave": weave}.get(tier, loom)
        prefix = "/weaves/0" if tier == "inline-weave" else ""
        [found] = _found(loom)
        _assert_at(found, file, f"{prefix}/defaults/{block}/d/source/connection")
        assert found.resolved_path == f"/{block}/d/source/connection"

    @pytest.mark.parametrize(
        ("block", "value", "code", "path"),
        [
            ("sources", {"raw": NOPE}, "R201", "/sources/raw/connection"),
            ("target", NOPE, "R201", "/target/connection"),
            ("target", {"path": "/lakehouse/default/Tables/x"}, "R206", "/target/path"),
        ],
        ids=["sources", "target", "target-path"],
    )
    def test_an_inline_thread_without_the_block(
        self, tmp_path: Path, block: str, value: dict[str, Any], code: str, path: str
    ) -> None:
        defaults: dict[str, Any] = {block: value}
        write_project(tmp_path, defaults=defaults)
        body = {key: each for key, each in thread_body().items() if key != block}
        weave = write_named(tmp_path, "w.weave", weave_body([{"name": "t", **body}]))
        [found] = _found(weave, code)
        _assert_at(found, tmp_path / "weevr.yaml", f"/defaults{path}")
        assert found.resolved_path == path

    @pytest.mark.parametrize(
        ("bad", "code", "key"),
        [
            ({"connection": "nope"}, "R202", "connection"),
            ({"table": None, "path": "/lakehouse/default/Tables/x"}, "R206", "path"),
        ],
        ids=["connection", "path"],
    )
    def test_an_inherited_export(
        self, tmp_path: Path, bad: dict[str, Any], code: str, key: str
    ) -> None:
        fields = {k: v for k, v in _export("bad", **bad).items() if v is not None}
        exports = [_export("off", enabled=False), _export("ok"), fields]
        write_project(tmp_path, defaults={"exports": exports})
        thread = write_named(tmp_path, "t.thread", thread_body(exports=[_export("own")]))
        [found] = _found(thread, code)
        _assert_at(found, tmp_path / "weevr.yaml", f"/defaults/exports/2/{key}")
        assert found.resolved_path == f"/exports/1/{key}"

    @pytest.mark.parametrize("tier", ["loom", "weave", "inline-weave"])
    def test_an_inherited_export_of_each_tier(self, tmp_path: Path, tier: str) -> None:
        exports = [_export("ok"), _export("bad", connection="nope")]
        bad: dict[str, Any] = {"defaults": {"exports": exports}}
        none: dict[str, Any] = {}
        write_project(tmp_path)
        write_named(tmp_path, "t.thread", thread_body())
        body = weave_body([{"ref": "t.thread"}], **(bad if "weave" in tier else none))
        weave = write_named(tmp_path, "w.weave", body)
        entry = {"name": "w", **body} if tier == "inline-weave" else {"ref": "w.weave"}
        loom = write_named(
            tmp_path, "l.loom", loom_body([entry], **(bad if tier == "loom" else none))
        )
        prefix = "/weaves/0" if tier == "inline-weave" else ""
        [found] = _found(loom)
        _assert_at(
            found, weave if tier == "weave" else loom, f"{prefix}/defaults/exports/1/connection"
        )

    @pytest.mark.parametrize("name", ["1", "007"])
    def test_a_default_with_a_numeric_name(self, tmp_path: Path, name: str) -> None:
        defaults: dict[str, Any] = {"lookups": {name: {"source": NOPE}}}
        write_project(tmp_path, defaults=defaults)
        thread = write_named(tmp_path, "t.thread", thread_body())
        [found] = _found(thread, "R202")
        _assert_at(found, tmp_path / "weevr.yaml", f"/defaults/lookups/{name}/source/connection")

    def test_an_own_export_the_merge_moved(self, tmp_path: Path) -> None:
        write_project(tmp_path, defaults={"exports": [_export("a")]})
        exports = [_export("b"), _export("a", connection="nope")]
        thread = write_named(tmp_path, "t.thread", thread_body(exports=exports))
        [found] = _found(thread, "R202")
        assert found.resolved_path == "/exports/0/connection"
        _assert_at(found, thread, "/exports/1/connection")

    def test_an_own_export_shifted_by_inherited_ones(self, tmp_path: Path) -> None:
        write_project(tmp_path, defaults={"exports": [_export("a")]})
        body = {"name": "t", **thread_body(exports=[_export("b", connection="nope")])}
        weave = write_named(tmp_path, "w.weave", weave_body([body]))
        [found] = _found(weave)
        _assert_at(found, weave, "/threads/0/exports/0/connection")

    def test_an_own_export_named_by_a_param(self, tmp_path: Path) -> None:
        inherited = [_export("a", connection="nope")]
        write_project(tmp_path, defaults={"exports": inherited})
        body = thread_body(
            params=string_specs(n={"default": "a"}),
            exports=[_export("b"), _export("${param.n}", connection="nope")],
        )
        thread = write_named(tmp_path, "t.thread", body)
        [found] = _found(thread, "R202")
        _assert_at(found, thread, "/exports/1/connection")

    def test_the_nearest_tier_and_last_entry_of_a_name_win(self, tmp_path: Path) -> None:
        bad = _export("a", connection="nope")
        write_project(tmp_path, defaults={"exports": [bad]})
        write_named(tmp_path, "t.thread", thread_body())
        weave = write_named(
            tmp_path,
            "w.weave",
            weave_body([{"ref": "t.thread"}], defaults={"exports": [bad, _export("b"), bad]}),
        )
        [found] = _found(weave)
        _assert_at(found, weave, "/defaults/exports/2/connection")

    def test_a_param_reference_equal_to_a_default_stays_in_the_thread(self, tmp_path: Path) -> None:
        defaults: dict[str, Any] = {"lookups": {"d": {"source": NOPE}}}
        write_project(tmp_path, defaults=defaults)
        body = thread_body(
            params=string_specs(c={"default": "nope"}),
            lookups={"d": {"source": {"connection": "${param.c}", "table": "t"}}},
        )
        thread = write_named(tmp_path, "t.thread", body)
        [found] = _found(thread, "R202")
        assert (found.file, found.location_fallback) == (str(thread), True)

    def test_threads_sharing_a_default_agree_on_its_place(self, tmp_path: Path) -> None:
        defaults: dict[str, Any] = {"lookups": {"d": {"source": NOPE}}}
        write_project(tmp_path, defaults=defaults)
        write_named(tmp_path, "a.thread", thread_body("out.a"))
        write_named(tmp_path, "b.thread", thread_body("out.b"))
        weave = write_named(
            tmp_path, "w.weave", weave_body([{"ref": "a.thread"}, {"ref": "b.thread"}])
        )
        found = _found(weave)
        assert [d.node for d in found] == ["a", "b"]
        for each in found:
            _assert_at(each, tmp_path / "weevr.yaml", "/defaults/lookups/d/source/connection")


MIXED = lake_connection("ws", "11111111-1111-1111-1111-111111111111")
USES_LAKE: dict[str, Any] = {"sources": {"raw": {"connection": "lake", "table": "t"}}}


class TestMixedFormLocations:
    """``R207`` is placed at the declaration of the connection, not at a reference to it."""

    @pytest.mark.parametrize("tier", ["project", "loom", "weave", "inline-weave", "thread"])
    def test_each_declaring_tier(self, tmp_path: Path, tier: str) -> None:
        bad: dict[str, Any] = {"connections": {"lake": MIXED}}
        none: dict[str, Any] = {}
        write_project(tmp_path, **(bad if tier == "project" else none))
        extra = bad if tier == "thread" else none
        thread = write_named(tmp_path, "t.thread", thread_body(**USES_LAKE, **extra))
        body = weave_body([{"ref": "t.thread"}], **(bad if "weave" in tier else none))
        weave = write_named(tmp_path, "w.weave", body)
        entry = {"name": "w", **body} if tier == "inline-weave" else {"ref": "w.weave"}
        extra = bad if tier == "loom" else none
        loom = write_named(tmp_path, "l.loom", loom_body([entry], **extra))
        files = {"project": tmp_path / "weevr.yaml", "weave": weave, "thread": thread}
        prefix = "/weaves/0" if tier == "inline-weave" else ""
        [found] = _found(loom, "R207")
        _assert_at(found, files.get(tier, loom), f"{prefix}/connections/lake")
        assert (found.node, found.resolved_path) == ("t", "/sources/raw/connection")
        assert "'/sources/raw/connection'" in found.message

    def test_an_inline_thread_that_declares_it(self, tmp_path: Path) -> None:
        write_project(tmp_path)
        body = thread_body(**USES_LAKE, connections={"lake": MIXED})
        weave = write_named(tmp_path, "w.weave", weave_body([{"name": "t", **body}]))
        [found] = _found(weave, "R207")
        _assert_at(found, weave, "/threads/0/connections/lake")

    def test_one_declaration_used_twice_is_reported_once(self, tmp_path: Path) -> None:
        write_project(tmp_path, connections={"lake": MIXED})
        lookups = {"d": {"source": {"connection": "lake", "table": "d"}}}
        threads = [{"name": n, **thread_body(f"out.{n}", **USES_LAKE)} for n in ("a", "b")]
        weave = write_named(tmp_path, "w.weave", weave_body(threads, lookups=lookups))
        assert len(_found(weave, "R207")) == 1

    def test_two_declarations_alike_are_both_reported(self, tmp_path: Path) -> None:
        write_project(tmp_path)
        write_named(tmp_path, "a.thread", thread_body("out.a", **USES_LAKE))
        own = write_named(
            tmp_path, "b.thread", thread_body("out.b", **USES_LAKE, connections={"lake": MIXED})
        )
        weave = write_named(
            tmp_path,
            "w.weave",
            weave_body([{"ref": "a.thread"}, {"ref": "b.thread"}], connections={"lake": MIXED}),
        )
        found = {d.file: d for d in _found(weave, "R207")}
        assert set(found) == {str(own), str(weave)}
        for file in (own, weave):
            _assert_at(found[str(file)], file, "/connections/lake")

    def test_of_two_weaves_with_one_name_the_kept_one_is_named(self, tmp_path: Path) -> None:
        write_project(tmp_path)

        def weave(connection: dict[str, Any]) -> dict[str, Any]:
            body = thread_body(**USES_LAKE, connections={"lake": connection})
            return {"name": "w", **weave_body([{"name": "t", **body}])}

        loom = write_named(
            tmp_path, "l.loom", loom_body([weave(MIXED), weave(lake_connection("ws"))])
        )
        assert len(_found(loom, "C350")) == 1
        [found] = _found(loom, "R207")
        _assert_at(found, loom, "/weaves/0/threads/0/connections/lake")

    def test_a_project_lookup_uses_the_project_connection(self, tmp_path: Path) -> None:
        lookups = {"d": {"source": {"connection": "lake", "table": "d"}}}
        write_project(tmp_path, connections={"lake": MIXED}, lookups=lookups)
        valid = {"lake": lake_connection("ws")}
        thread = write_named(tmp_path, "t.thread", thread_body(**USES_LAKE, connections=valid))
        [found] = _found(thread, "R207")
        _assert_at(found, tmp_path / "weevr.yaml", "/connections/lake")
        assert found.node == "project"

    @pytest.mark.parametrize("shadowed", [False, True])
    def test_a_connection_from_defaults(self, tmp_path: Path, shadowed: bool) -> None:
        write_project(tmp_path)
        write_named(tmp_path, "t.thread", thread_body(**USES_LAKE))
        valid: dict[str, Any] = {"connections": {"lake": lake_connection("ws")}}
        weave = write_named(
            tmp_path,
            "w.weave",
            weave_body(
                [{"ref": "t.thread"}],
                defaults={"connections": {"lake": MIXED}},
                **(valid if shadowed else {}),
            ),
        )
        [found] = _found(weave, "R207")
        _assert_at(found, weave, "/defaults/connections/lake")

    def test_a_thread_with_its_own_block_ignores_defaults(self, tmp_path: Path) -> None:
        write_project(tmp_path)
        own = {"other": lake_connection("ws")}
        write_named(tmp_path, "t.thread", thread_body(**USES_LAKE, connections=own))
        weave = write_named(
            tmp_path,
            "w.weave",
            weave_body(
                [{"ref": "t.thread"}],
                connections={"lake": MIXED},
                defaults={"connections": {"lake": lake_connection("ws")}},
            ),
        )
        [found] = _found(weave, "R207")
        _assert_at(found, weave, "/connections/lake")
