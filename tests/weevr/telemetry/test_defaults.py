"""The default sinks of an invocation, and how a config's sinks merge with them."""

from __future__ import annotations

import sys
import types
from typing import Any

import pytest

from weevr.model.telemetry import FileSinkDeclaration, StdoutSinkDeclaration
from weevr.telemetry import defaults
from weevr.telemetry.defaults import (
    HEADLESS_SINKS,
    NOTEBOOK_SINKS,
    default_sink_names,
    in_ipython_kernel,
    with_defaults,
)


def _ipython(monkeypatch: pytest.MonkeyPatch, shell: Any) -> None:
    """Make ``IPython.get_ipython()`` return ``shell``, as if IPython were loaded."""
    module = types.ModuleType("IPython")
    module.get_ipython = lambda: shell  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "IPython", module)


class _KernelShell:
    """A shell running in a kernel, like ipykernel's ``ZMQInteractiveShell``."""

    kernel = object()


class _TerminalShell:
    """A terminal IPython shell: no kernel."""


class TestNotebookDetection:
    def test_a_kernel_shell_is_a_notebook(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _ipython(monkeypatch, _KernelShell())
        assert in_ipython_kernel()

    def test_a_terminal_shell_is_not(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _ipython(monkeypatch, _TerminalShell())
        assert not in_ipython_kernel()

    def test_ipython_loaded_without_a_shell_is_not(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _ipython(monkeypatch, None)
        assert not in_ipython_kernel()

    def test_without_ipython_it_is_not(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delitem(sys.modules, "IPython", raising=False)
        assert not in_ipython_kernel()

    def test_a_failing_shell_lookup_is_not(self, monkeypatch: pytest.MonkeyPatch) -> None:
        module = types.ModuleType("IPython")

        def _broken() -> None:
            raise RuntimeError("no shell")

        module.get_ipython = _broken  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "IPython", module)
        assert not in_ipython_kernel()


class TestDefaultSinkNames:
    def test_a_notebook_gets_cell_log4j_and_run_store(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(defaults, "in_ipython_kernel", lambda: True)
        assert default_sink_names() == NOTEBOOK_SINKS == ("cell", "log4j", "run_store")

    def test_anything_else_gets_stdout_and_run_store(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(defaults, "in_ipython_kernel", lambda: False)
        assert default_sink_names() == HEADLESS_SINKS == ("stdout", "run_store")


class TestWithDefaults:
    def test_no_declarations_gives_the_defaults(self) -> None:
        merged, from_defaults = with_defaults(None, ("stdout", "run_store"))
        assert {name: d.type for name, d in merged.items()} == {
            "stdout": "stdout",
            "run_store": "run_store",
        }
        assert from_defaults == frozenset({"stdout", "run_store"})

    def test_declared_sinks_join_the_defaults(self) -> None:
        declared = {"files": FileSinkDeclaration(type="file", path="/x")}
        merged, from_defaults = with_defaults(declared, ("stdout", "run_store"))
        assert list(merged) == ["stdout", "run_store", "files"]
        assert from_defaults == frozenset({"stdout", "run_store"})

    def test_a_declared_sink_of_a_defaults_name_shadows_it(self) -> None:
        declared = {"run_store": FileSinkDeclaration(type="file", path="/x")}
        merged, from_defaults = with_defaults(declared, ("stdout", "run_store"))
        assert merged["run_store"] is declared["run_store"]
        assert from_defaults == frozenset({"stdout"})

    def test_a_name_in_use_elsewhere_shadows_a_default(self) -> None:
        merged, from_defaults = with_defaults(None, ("stdout", "run_store"), taken={"stdout"})
        assert list(merged) == ["run_store"]
        assert from_defaults == frozenset({"run_store"})

    def test_defaults_off_leaves_only_the_declared(self) -> None:
        declared = {"out": StdoutSinkDeclaration(type="stdout")}
        merged, from_defaults = with_defaults(declared, ("stdout", "run_store"), enabled=False)
        assert merged == declared
        assert from_defaults == frozenset()

    def test_unknown_default_names_are_refused(self) -> None:
        with pytest.raises(KeyError):
            with_defaults(None, ("nope",))
