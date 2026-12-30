"""An invalid value a thread inherits from a ``defaults:`` block is reported where it was declared.

The diagnostic names the file and pointer of the ``defaults:`` entry that supplied the value
(``weevr.yaml``, a loom or a weave), with its line, rather than the receiving thread's file at a
pointer that file doesn't hold.
"""

from __future__ import annotations

from pathlib import Path

from documents import loom_body, thread_body, weave_body, write_named, write_project
from resolving import load_failure, with_code
from weevr.config.attribution import attribute_to_defaults, defaults_snapshot
from weevr.config.inheritance import CascadeTier
from weevr.diagnostics import Diagnostic, diagnostic

LOADED_AT = {"target": {"audit_columns": {"loaded_at": 42}}}


def _line_of(path: Path, text: str) -> int:
    """The 1-based line of the first line in ``path`` containing ``text``."""
    for number, line in enumerate(path.read_text().splitlines(), start=1):
        if text in line:
            return number
    raise AssertionError(f"{text!r} not in {path}")


def test_a_project_default_is_reported_in_weevr_yaml(tmp_path: Path) -> None:
    write_project(tmp_path, defaults=LOADED_AT)
    thread = write_named(tmp_path, "a.thread", thread_body("out.a"))

    [found] = with_code(load_failure(thread).diagnostics, "C102")

    assert found.file == str(tmp_path / "weevr.yaml")
    assert found.pointer == "/defaults/target/audit_columns/loaded_at"
    assert found.line == _line_of(tmp_path / "weevr.yaml", "loaded_at:")
    assert found.location_fallback is False
    assert found.resolved_path == "/target/audit_columns/loaded_at"


def test_a_value_the_thread_writes_itself_stays_in_the_thread(tmp_path: Path) -> None:
    write_project(tmp_path, defaults={"target": {"audit_columns": {"loaded_at": "now()"}}})
    body = thread_body("out.a")
    body["target"]["audit_columns"] = {"loaded_at": 42}
    thread = write_named(tmp_path, "a.thread", body)

    [found] = with_code(load_failure(thread).diagnostics, "C102")

    assert found.file == str(thread)
    assert found.pointer == "/target/audit_columns/loaded_at"
    assert found.line == _line_of(thread, "loaded_at:")


def test_a_value_from_a_param_keeps_the_fallback(tmp_path: Path) -> None:
    write_project(tmp_path)
    body = thread_body("out.a", params={"n": {"name": "n", "type": "int", "default": 42}})
    body["target"]["audit_columns"] = {"loaded_at": "${param.n}"}
    thread = write_named(tmp_path, "a.thread", body)

    [found] = with_code(load_failure(thread).diagnostics, "C102")

    assert found.file == str(thread)
    assert found.pointer == "/target/audit_columns/loaded_at"
    assert found.location_fallback is True


def test_a_reference_inside_a_default_is_named_at_its_declaration_but_flagged(
    tmp_path: Path,
) -> None:
    write_project(
        tmp_path,
        params={"n": {"name": "n", "type": "int", "default": 42}},
        defaults={"target": {"audit_columns": {"loaded_at": "${param.n}"}}},
    )
    thread = write_named(tmp_path, "a.thread", thread_body("out.a"))

    [found] = with_code(load_failure(thread).diagnostics, "C102")

    assert found.file == str(tmp_path / "weevr.yaml")
    assert found.pointer == "/defaults/target/audit_columns/loaded_at"
    assert found.location_fallback is True


def test_a_loom_default_is_reported_in_the_loom(tmp_path: Path) -> None:
    write_project(tmp_path)
    write_named(tmp_path, "t.thread", thread_body("out.t"))
    write_named(tmp_path, "w.weave", weave_body([{"ref": "t.thread"}]))
    loom = write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}], defaults=LOADED_AT))

    [found] = with_code(load_failure(loom).diagnostics, "C102")

    assert found.file == str(loom)
    assert found.pointer == "/defaults/target/audit_columns/loaded_at"
    assert found.line == _line_of(loom, "loaded_at:")
    assert found.location_fallback is False


def test_a_weave_default_is_reported_in_the_weave_file(tmp_path: Path) -> None:
    write_project(tmp_path)
    write_named(tmp_path, "t.thread", thread_body("out.t"))
    weave = write_named(tmp_path, "w.weave", weave_body([{"ref": "t.thread"}], defaults=LOADED_AT))
    loom = write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}]))

    for root in (weave, loom):
        [found] = with_code(load_failure(root).diagnostics, "C102")
        assert found.file == str(weave)
        assert found.pointer == "/defaults/target/audit_columns/loaded_at"
        assert found.line == _line_of(weave, "loaded_at:")


def test_an_inline_weave_default_is_reported_at_its_place_in_the_loom(tmp_path: Path) -> None:
    write_project(tmp_path)
    inline_weave = {
        "name": "iw",
        "config_version": "2.0",
        "defaults": LOADED_AT,
        "threads": [{"name": "t", **thread_body("out.t")}],
    }
    loom = write_named(tmp_path, "l.loom", loom_body([inline_weave]))

    [found] = with_code(load_failure(loom).diagnostics, "C102")

    # The inline weave's authored position is ("weaves", 0).
    assert found.file == str(loom)
    assert found.pointer == "/weaves/0/defaults/target/audit_columns/loaded_at"
    assert found.line == _line_of(loom, "loaded_at:")


def test_an_inline_thread_inherits_its_weave_default_at_the_weave(tmp_path: Path) -> None:
    write_project(tmp_path)
    weave = write_named(
        tmp_path,
        "w.weave",
        weave_body([{"name": "t", **thread_body("out.t")}], defaults=LOADED_AT),
    )

    [found] = with_code(load_failure(weave).diagnostics, "C102")

    assert found.file == str(weave)
    assert found.pointer == "/defaults/target/audit_columns/loaded_at"


def test_the_nearest_tier_setting_the_value_is_named(tmp_path: Path) -> None:
    write_project(tmp_path, defaults={"target": {"audit_columns": {"loaded_at": 7}}})
    write_named(tmp_path, "t.thread", thread_body("out.t"))
    weave = write_named(tmp_path, "w.weave", weave_body([{"ref": "t.thread"}], defaults=LOADED_AT))

    [found] = with_code(load_failure(weave).diagnostics, "C102")

    assert found.file == str(weave)


def test_a_naming_default_is_reported_under_defaults_naming(tmp_path: Path) -> None:
    write_project(tmp_path, defaults={"naming": {"columns": 42}})
    thread = write_named(tmp_path, "a.thread", thread_body("out.a"))

    [found] = load_failure(thread).diagnostics

    # defaults.naming lands in the thread's target; it is reported where it was written.
    assert found.resolved_path == "/target/naming/columns"
    assert found.file == str(tmp_path / "weevr.yaml")
    assert found.pointer == "/defaults/naming/columns"
    assert found.line == _line_of(tmp_path / "weevr.yaml", "columns:")


def test_a_bad_leaf_in_a_merged_block_is_named_at_the_tier_that_set_it(tmp_path: Path) -> None:
    # Audit columns merge across tiers; the bad leaf came from the weave alone.
    write_project(tmp_path, defaults={"target": {"audit_columns": {"a": "now()"}}})
    write_named(tmp_path, "t.thread", thread_body("out.t"))
    weave = write_named(
        tmp_path,
        "w.weave",
        weave_body([{"ref": "t.thread"}], defaults={"target": {"audit_columns": {"b": 42}}}),
    )

    [found] = with_code(load_failure(weave).diagnostics, "C102")

    assert found.file == str(weave)
    assert found.pointer == "/defaults/target/audit_columns/b"


def _fallback(resolved_path: str) -> Diagnostic:
    return diagnostic(
        "C102",
        "bad value",
        file="t.thread",
        pointer=resolved_path,
        resolved_path=resolved_path,
        location_fallback=True,
    )


def test_a_problem_with_a_whole_merged_block_keeps_the_fallback(tmp_path: Path) -> None:
    # The thread's merged block equals no single tier's block, so no tier is named.
    project = CascadeTier(
        "project", defaults={"target": {"audit_columns": {"a": "x"}}}, file=str(tmp_path / "p")
    )
    weave = CascadeTier(
        "weave", defaults={"target": {"audit_columns": {"b": "y"}}}, file=str(tmp_path / "w")
    )
    received = {"target": {"audit_columns": {"a": "x", "b": "y"}}}
    original = _fallback("/target/audit_columns")

    [kept] = attribute_to_defaults([original], [project, weave], received)

    assert kept == original


def test_a_missing_value_keeps_the_fallback(tmp_path: Path) -> None:
    tier = CascadeTier("project", defaults={"target": {}}, file=str(tmp_path / "p"))
    original = _fallback("/target/mode")

    assert attribute_to_defaults([original], [tier], {"target": {}}) == [original]


def test_two_threads_inheriting_one_bad_default_report_it_once(tmp_path: Path) -> None:
    write_project(tmp_path)
    write_named(tmp_path, "a.thread", thread_body("out.a"))
    write_named(tmp_path, "b.thread", thread_body("out.b"))
    weave = write_named(
        tmp_path,
        "w.weave",
        weave_body([{"ref": "a.thread"}, {"ref": "b.thread"}], defaults=LOADED_AT),
    )
    loom = write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}]))

    for root in (weave, loom):
        found = with_code(load_failure(root).diagnostics, "C102")
        assert [(d.file, d.pointer) for d in found] == [
            (str(weave), "/defaults/target/audit_columns/loaded_at")
        ]


def test_the_snapshot_holds_only_what_a_tier_could_have_supplied() -> None:
    tiers = [
        CascadeTier("project", defaults={"naming": {"columns": "snake"}}),
        CascadeTier("weave", defaults={"write": {"mode": "merge"}}),
    ]
    data = {
        "sources": {"s": {"path": "raw"}},
        "target": {"alias": "out.t"},
        "write": {"mode": "merge"},
    }

    snapshot = defaults_snapshot(tiers, data)

    # naming lands in the target; sources were never a tier's.
    assert snapshot == {"target": {"alias": "out.t"}, "write": {"mode": "merge"}}
    assert snapshot["write"] is not data["write"]


def test_an_unquoted_numeric_key_is_placed_in_the_defaults_block(tmp_path: Path) -> None:
    lookups = {1: {"source": {"type": "delta", "alias": "raw.d"}}}
    write_project(tmp_path, defaults={"lookups": lookups})
    thread = write_named(tmp_path, "a.thread", thread_body("out.a"))

    [found] = with_code(load_failure(thread).diagnostics, "C102")

    assert (found.file, found.pointer) == (str(tmp_path / "weevr.yaml"), "/defaults/lookups/1")
    assert found.line == _line_of(tmp_path / "weevr.yaml", "1:")
