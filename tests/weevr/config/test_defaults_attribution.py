"""An invalid value a thread inherits from a ``defaults:`` block is reported where it was declared.

The diagnostic names the file and pointer of the ``defaults:`` entry that supplied the value
(``weevr.yaml``, a loom or a weave), with its line, rather than the receiving thread's file at a
pointer that file doesn't hold.
"""

from __future__ import annotations

from pathlib import Path

from documents import thread_body, write_named, write_project
from resolving import load_failure, with_code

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
