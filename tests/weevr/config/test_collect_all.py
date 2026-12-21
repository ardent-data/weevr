"""One load reports every broken file in a project."""

from __future__ import annotations

import logging
from dataclasses import replace
from pathlib import Path
from typing import Any, NoReturn

import pytest

from documents import write_document
from weevr.config import load_config, load_resolved
from weevr.config.collect import collecting, combine, raise_or_record, skip_on_error
from weevr.diagnostics import REGISTRY, Severity, diagnostic
from weevr.errors import (
    ConfigError,
    ConfigParseError,
    ModelValidationError,
    ReferenceResolutionError,
    VariableResolutionError,
)


def _thread(**extra: Any) -> dict[str, Any]:
    return {
        "config_version": "2.0",
        "sources": {"a": {"type": "delta", "alias": "x.y"}},
        "target": {"alias": "x.z"},
        **extra,
    }


def _write(path: Path, data: dict[str, Any] | str) -> Path:
    write_document(path, data)
    return path


def _fail(code: str, message: str, **fields: Any) -> NoReturn:
    """Raise a config error carrying one diagnostic."""
    raise ConfigError.from_diagnostic(diagnostic(code, message, **fields))


def _fail_with(error: Exception) -> NoReturn:
    """Raise ``error``."""
    raise error


@pytest.fixture
def broken_project(tmp_path: Path) -> Path:
    """A weave whose three threads each break in a different stage."""
    _write(tmp_path / "a_parse.thread", "config_version: '2.0'\nsources: [1, 2\n")
    _write(tmp_path / "b_schema.thread", _thread(write={"mode": "bogus"}))
    _write(
        tmp_path / "c_lookup.thread",
        _thread(steps=[{"resolve": {"name": "k", "lookup": "missing", "match": "m", "pk": "p"}}]),
    )
    _write(tmp_path / "d_ok.thread", _thread())
    return _write(
        tmp_path / "w.weave",
        {
            "config_version": "2.0",
            "threads": [
                {"ref": "a_parse.thread"},
                {"ref": "b_schema.thread"},
                {"ref": "c_lookup.thread"},
                {"ref": "d_ok.thread"},
            ],
        },
    )


@pytest.mark.parametrize("load", [load_config, load_resolved])
def test_every_broken_file_is_reported_once(broken_project: Path, load: Any) -> None:
    with pytest.raises(ConfigError) as exc_info:
        load(broken_project)
    exc = exc_info.value
    by_file = {Path(d.file or "").name: d.code for d in exc.diagnostics}
    assert by_file == {
        "a_parse.thread": "C005",
        "b_schema.thread": "C103",
        "c_lookup.thread": "R120",
    }
    assert all(d.code in REGISTRY for d in exc.diagnostics)


def test_class_is_the_first_diagnostics_stage(broken_project: Path) -> None:
    with pytest.raises(ConfigParseError) as exc_info:
        load_config(broken_project)
    files = [d.file or "" for d in exc_info.value.diagnostics]
    assert files == sorted(files)


def test_a_file_that_fails_to_parse_is_not_checked_further(tmp_path: Path) -> None:
    _write(tmp_path / "t.thread", "config_version: '2.0'\nwrite: {mode: bogus\n")
    weave = _write(
        tmp_path / "w.weave", {"config_version": "2.0", "threads": [{"ref": "t.thread"}]}
    )
    with pytest.raises(ConfigParseError) as exc_info:
        load_config(weave)
    assert [d.code for d in exc_info.value.diagnostics] == ["C005"]


def test_a_single_problem_raises_as_before(tmp_path: Path) -> None:
    weave = _write(
        tmp_path / "w.weave", {"config_version": "2.0", "threads": [{"ref": "nope.thread"}]}
    )
    with pytest.raises(ReferenceResolutionError) as exc_info:
        load_config(weave)
    assert "nope.thread" in exc_info.value.message
    assert [d.code for d in exc_info.value.diagnostics] == ["C301"]


def test_inline_threads_are_collected_too(tmp_path: Path) -> None:
    weave = _write(
        tmp_path / "w.weave",
        {
            "config_version": "2.0",
            "threads": [
                {"name": "one", **_thread(write={"mode": "bogus"})},
                {"name": "two", **_thread(cache="maybe")},
            ],
        },
    )
    with pytest.raises(ModelValidationError) as exc_info:
        load_config(weave)
    assert sorted(d.pointer or "" for d in exc_info.value.diagnostics) == [
        "/threads/0/write/mode",
        "/threads/1/cache",
    ]


class TestCollector:
    """The collector records child errors and combines them at the end."""

    def test_skip_on_error_outside_collecting_raises(self) -> None:
        with pytest.raises(ConfigError), skip_on_error():
            _fail_with(ConfigError("boom"))

    def test_collecting_raises_everything_recorded(self) -> None:
        with pytest.raises(ConfigError) as exc_info, collecting():
            for code in ("C001", "C004"):
                with skip_on_error():
                    _fail(code, "x", file=f"{code}.y")
        assert [d.code for d in exc_info.value.diagnostics] == ["C001", "C004"]

    def test_nested_collecting_joins_the_outer(self) -> None:
        with pytest.raises(ConfigError) as exc_info, collecting():
            with skip_on_error():
                _fail("C001", "x")
            with collecting(), skip_on_error():
                _fail("C004", "y")
        assert len(exc_info.value.diagnostics) == 2

    def test_stray_error_after_a_skip_reports_the_recorded_problems(self) -> None:
        with pytest.raises(ConfigError) as exc_info, collecting():
            with skip_on_error():
                _fail("C001", "x")
            _fail_with(KeyError("missing child"))
        assert isinstance(exc_info.value.__cause__, KeyError)

    def test_stray_error_with_nothing_recorded_propagates(self) -> None:
        with pytest.raises(KeyError), collecting():
            _fail_with(KeyError("bug"))

    def test_combine_orders_by_file_then_line(self) -> None:
        late = ConfigParseError.from_diagnostic(diagnostic("C005", "x", file="b", line=3))
        early = ModelValidationError(
            "y",
            diagnostics=[
                diagnostic("C103", "y", file="a", line=9),
                diagnostic("C102", "y", file="b", line=1),
            ],
        )
        combined = combine([late, early])
        assert isinstance(combined, ModelValidationError)
        assert [(d.file, d.line) for d in combined.diagnostics] == [("a", 9), ("b", 1), ("b", 3)]

    def test_combine_keeps_an_uncoded_error(self) -> None:
        plain = ConfigError("plain problem", file_path="a.thread")
        coded = ConfigError.from_diagnostic(diagnostic("C400", "coded problem", file="b.thread"))
        combined = combine([plain, coded])
        assert [(d.code, d.file) for d in combined.diagnostics] == [
            ("C400", "a.thread"),
            ("C400", "b.thread"),
        ]
        assert "plain problem" in str(combined)

    def test_combine_of_one_is_unchanged(self) -> None:
        error = ConfigError("boom")
        assert combine([error]) is error


class TestCollectInto:
    """``collecting(into=...)`` hands the errors back instead of raising."""

    def test_recorded_and_ending_errors_are_returned(self) -> None:
        found: list[ConfigError] = []
        with collecting(into=found):
            with skip_on_error():
                _fail("C001", "x")
            _fail("C004", "y")
        assert [e.diagnostics[0].code for e in found] == ["C001", "C004"]

    def test_stray_error_after_a_skip_is_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        found: list[ConfigError] = []
        with caplog.at_level(logging.WARNING, logger="weevr.config"), collecting(into=found):
            with skip_on_error():
                _fail("C001", "x")
            _fail_with(KeyError("missing child"))
        assert len(found) == 1
        (record,) = [r for r in caplog.records if r.name == "weevr.config.collect"]
        assert record.exc_info is not None
        assert record.exc_info[0] is KeyError

    def test_into_inside_an_outer_collecting_is_refused(self) -> None:
        with pytest.raises(RuntimeError), collecting(), collecting(into=[]):
            pass

    def test_stray_error_with_nothing_recorded_propagates(self) -> None:
        with pytest.raises(KeyError), collecting(into=[]):
            _fail_with(KeyError("bug"))


class TestRaiseOrRecord:
    """Escalated diagnostics fail the load; the rest are returned as warnings."""

    @staticmethod
    def _found(strict: bool) -> list[Any]:
        severity = Severity.ERROR if strict else None
        return [
            diagnostic("P120", "undeclared", severity=severity, file="t.thread"),
            diagnostic("P123", "unconsumed pin", file="t.thread"),
        ]

    def test_lenient_returns_every_warning(self) -> None:
        found = self._found(strict=False)
        assert raise_or_record(found, file="t.thread") == found

    def test_strict_raises_the_errors(self) -> None:
        with pytest.raises(VariableResolutionError) as info:
            raise_or_record(
                self._found(strict=True), file="t.thread", error_type=VariableResolutionError
            )
        assert [(d.code, d.is_error) for d in info.value.diagnostics] == [("P120", True)]
        assert info.value.file_path == "t.thread"

    def test_collect_records_the_errors_and_carries_on(self) -> None:
        errors: list[ConfigError] = []
        with collecting(into=errors):
            warnings = raise_or_record(self._found(strict=True))
        assert [d.code for d in warnings] == ["P123"]
        assert [d.code for error in errors for d in error.diagnostics] == ["P120"]


def _inherited(message: str = "bad value", node: str = "a") -> ConfigError:
    found = diagnostic(
        "C102",
        message,
        file="weevr.yaml",
        pointer="/defaults/target/mode",
        line=3,
        column=5,
        resolved_path="/target/mode",
    )
    return ConfigError(message, diagnostics=[replace(found, node=node)])


def test_combine_reports_one_declaration_once_however_many_threads_inherit_it() -> None:
    combined = combine([_inherited(node="a"), _inherited(node="b")])

    assert len(combined.diagnostics) == 1


def test_combine_keeps_distinct_problems_at_the_same_place() -> None:
    combined = combine([_inherited("one problem"), _inherited("another problem")])

    assert len(combined.diagnostics) == 2
