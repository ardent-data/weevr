"""Built-in telemetry sinks, and the factory that builds the ones a config declares.

A config declares sinks by name under ``telemetry.sinks``
(:mod:`weevr.model.telemetry`); :func:`build_declared_sinks` turns those
declarations into sink objects. ``cell`` (:class:`CellSink`) and ``stdout``
(:class:`StdoutSink`) are built today; a declared type with no sink class yet
is skipped and its name returned, for the caller to warn about once.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass

from weevr.model.execution import LogLevel
from weevr.model.telemetry import SinkDeclaration
from weevr.telemetry.sink import TelemetrySink
from weevr.telemetry.sinks.cell import CellSink
from weevr.telemetry.sinks.stdout import StdoutSink

__all__ = ["CellSink", "StdoutSink", "build_declared_sinks"]


@dataclass(frozen=True)
class _ConsoleLevels:
    """The run's console levels, as a ``cell`` sink takes them."""

    run: LogLevel
    override: LogLevel | None
    weaves: Mapping[str, LogLevel]


type _Builder = Callable[[str, SinkDeclaration, _ConsoleLevels], TelemetrySink]


def _cell(name: str, declaration: SinkDeclaration, console: _ConsoleLevels) -> TelemetrySink:
    """A cell sink at the console level: the override, its own level, else the config's.

    Only a sink at the config's level takes the weaves' levels; an override or
    a level of its own pins it for the whole run.
    """
    pinned = console.override or declaration.level
    if pinned is not None:
        return CellSink(name=name, level=pinned)
    weaves = {weave: lv for weave, lv in console.weaves.items() if lv != console.run}
    return CellSink(name=name, level=console.run, weave_levels=weaves)


def _stdout(name: str, declaration: SinkDeclaration, console: _ConsoleLevels) -> TelemetrySink:
    """A stdout sink at its own level, else ``standard``."""
    return StdoutSink(name=name, level=declaration.level or LogLevel.STANDARD)


_BUILDERS: Mapping[str, _Builder] = {"cell": _cell, "stdout": _stdout}
"""The declared sink types that have a sink class, by type."""


def build_declared_sinks(
    declarations: Mapping[str, SinkDeclaration] | None,
    *,
    console_level: LogLevel,
    console_override: LogLevel | None = None,
    weave_levels: Mapping[str, LogLevel] | None = None,
) -> tuple[list[TelemetrySink], list[str]]:
    """Build the sinks a config declares, in declaration order.

    Each sink is named by its declaration's key. A ``cell`` sink's level is
    ``console_override`` when set, else its declared ``level``, else
    ``console_level`` — and in that last case each weave of ``weave_levels``
    shows its records at its own level. Any other sink's level is its
    declared ``level``, else ``standard``.

    Args:
        declarations: The effective ``telemetry.sinks`` of the config that
            runs; ``None`` when it declares none.
        console_level: The config's effective ``telemetry.level``.
        console_override: The level that overrides the config's
            (``Context(log_level=...)`` or ``WEEVR_LOG_LEVEL``); ``None``
            when neither is set.
        weave_levels: In a loom run, each weave's effective
            ``telemetry.level``, by weave name.

    Returns:
        The sinks built, and the names of the declarations skipped because
        their type has no sink class yet.
    """
    console = _ConsoleLevels(console_level, console_override, dict(weave_levels or {}))
    sinks: list[TelemetrySink] = []
    skipped: list[str] = []
    for name, declaration in (declarations or {}).items():
        builder = _BUILDERS.get(declaration.type)
        if builder is None:
            skipped.append(name)
            continue
        sinks.append(builder(name, declaration, console))
    return sinks, skipped
