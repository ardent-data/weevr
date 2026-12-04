"""The default sinks of a run, by how weevr was invoked.

With no telemetry configured, a run still reports somewhere useful:

- in a notebook (a run inside an IPython kernel): ``cell`` (concise
  progression in the cell), ``log4j`` (JSON lines in the Spark driver log)
  and ``run_store`` (run files and the ``execution_history`` row);
- anywhere else (a Spark job definition, ``python -m weevr run``, a plain
  Python process): ``stdout`` (JSON lines on standard output) and
  ``run_store``.

A notebook is recognised by its kernel only, never by how it was launched:
an interactive and a scheduled notebook get the same defaults.

The defaults are sink declarations, built like the ones a config declares.
They stay beside the config's ``telemetry.sinks`` unless a sink of the same
name replaces one, or ``telemetry.defaults: false`` turns them off
(:func:`with_defaults`).
"""

from __future__ import annotations

import sys
from collections.abc import Iterable, Mapping

from weevr.model.telemetry import (
    CellSinkDeclaration,
    Log4jSinkDeclaration,
    RunStoreSinkDeclaration,
    SinkDeclaration,
    StdoutSinkDeclaration,
)

NOTEBOOK_SINKS: tuple[str, ...] = ("cell", "log4j", "run_store")
"""The default sinks of a run in a notebook kernel."""

HEADLESS_SINKS: tuple[str, ...] = ("stdout", "run_store")
"""The default sinks of a run anywhere else."""

_DECLARATIONS: Mapping[str, SinkDeclaration] = {
    "cell": CellSinkDeclaration(type="cell"),
    "log4j": Log4jSinkDeclaration(type="log4j"),
    "stdout": StdoutSinkDeclaration(type="stdout"),
    "run_store": RunStoreSinkDeclaration(type="run_store"),
}
"""Each default sink's declaration, by its name."""


def in_ipython_kernel() -> bool:
    """Whether this process runs in an IPython kernel, as a notebook does.

    Only an already imported IPython is consulted: a process that never
    loaded it is no notebook. A terminal IPython shell has no kernel and is
    no notebook either. Never raises.
    """
    ipython = sys.modules.get("IPython")
    if ipython is None:
        return False
    try:
        shell = ipython.get_ipython()
    except Exception:
        return False
    return shell is not None and getattr(shell, "kernel", None) is not None


def default_sink_names() -> tuple[str, ...]:
    """The names of this invocation's default sinks (see the module docstring)."""
    return NOTEBOOK_SINKS if in_ipython_kernel() else HEADLESS_SINKS


def with_defaults(
    declared: Mapping[str, SinkDeclaration] | None,
    names: Iterable[str],
    *,
    enabled: bool = True,
    taken: Iterable[str] = (),
) -> tuple[dict[str, SinkDeclaration], frozenset[str]]:
    """A config's sink declarations with the default sinks added.

    A default is left out when a declared sink, or a name in ``taken``, has
    its name: that sink replaces it. Defaults come first, then the
    declared sinks in their order.

    Args:
        declared: The config's effective ``telemetry.sinks``; ``None`` when
            it declares none.
        names: The default sinks' names (:func:`default_sink_names`).
        enabled: The config's ``telemetry.defaults``; ``False`` adds none.
        taken: Names of sinks the run has already, such as the Context's.

    Returns:
        The declarations to build, and the names among them that are
        defaults.

    Raises:
        KeyError: A name in ``names`` is no default sink.
    """
    found = dict(declared or {})
    if not enabled:
        return found, frozenset()
    shadowed = set(found) | set(taken)
    defaults = {name: _DECLARATIONS[name] for name in names if name not in shadowed}
    return {**defaults, **found}, frozenset(defaults)
