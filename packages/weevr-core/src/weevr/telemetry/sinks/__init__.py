"""Built-in telemetry sinks, and the factory that builds the ones a config declares.

A config declares sinks by name under ``telemetry.sinks``
(:mod:`weevr.model.telemetry`); :func:`build_declared_sinks` turns those
declarations into sink objects. ``cell`` (:class:`CellSink`), ``stdout``
(:class:`StdoutSink`) and ``file`` with a ``path`` (:class:`FileSink`) are
built here; a declaration that can't be built here (a type with no sink class
here, or a ``file`` sink without a ``path``) is skipped and its name returned,
for the caller to warn about once. A builder that raises costs only its own
sink: the failure is logged and passed to the caller's ``on_error``. The
engine passes ``builders`` for the sinks it builds itself: ``run_store``,
``log4j``, ``delta``, ``otlp``, ``eventhouse``, and ``file`` sinks writing
to the Run Store or to OneLake.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass

from weevr.errors import failure_reason
from weevr.model.execution import LogLevel
from weevr.model.telemetry import DeltaSinkDeclaration, FileSinkDeclaration, SinkDeclaration
from weevr.telemetry.sink import TelemetrySink
from weevr.telemetry.sinks.cell import CellSink
from weevr.telemetry.sinks.file import FileSink
from weevr.telemetry.sinks.stdout import StdoutSink

logger = logging.getLogger(__name__)

__all__ = [
    "CellSink",
    "FileSink",
    "SinkBuilder",
    "StdoutSink",
    "build_declared_sinks",
    "declared_path",
    "declared_table",
]


def declared_path(declaration: SinkDeclaration) -> str | None:
    """The folder a declared ``file`` sink names; ``None`` for any other sink or without one."""
    return declaration.path if isinstance(declaration, FileSinkDeclaration) else None


def declared_table(declaration: SinkDeclaration) -> str:
    """The table a declared ``delta`` sink names.

    Raises:
        TypeError: ``declaration`` is not a ``delta`` sink's.
    """
    if not isinstance(declaration, DeltaSinkDeclaration):
        raise TypeError(f"A {declaration.type!r} sink declares no table")
    return declaration.table


@dataclass(frozen=True)
class _ConsoleLevels:
    """The run's console levels, as a ``cell`` sink takes them."""

    run: LogLevel
    override: LogLevel | None
    weaves: Mapping[str, LogLevel]


type _Builder = Callable[[str, SinkDeclaration, _ConsoleLevels], TelemetrySink | None]

SinkBuilder = Callable[[str, SinkDeclaration], TelemetrySink]
"""Builds the sink of one declaration, from its name and its declaration."""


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


def _file(name: str, declaration: SinkDeclaration, console: _ConsoleLevels) -> TelemetrySink | None:
    """A file sink writing under its local ``path``; ``None`` (skipped) without one."""
    path = declared_path(declaration)
    if path is None:
        return None
    return FileSink(path, name=name, level=declaration.level or LogLevel.STANDARD)


_BUILDERS: Mapping[str, _Builder] = {"cell": _cell, "stdout": _stdout, "file": _file}
"""The declared sink types that have a sink class, by type."""


def build_declared_sinks(
    declarations: Mapping[str, SinkDeclaration] | None,
    *,
    console_level: LogLevel,
    console_override: LogLevel | None = None,
    weave_levels: Mapping[str, LogLevel] | None = None,
    builders: Mapping[str, SinkBuilder] | None = None,
    on_error: Callable[[str, Exception], None] | None = None,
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
        builders: Builders by sink type that take the place of the ones
            here, or add types this package has no sink class for.
        on_error: Called with a sink's name and the exception when building
            it raised; the sink is left out and the others are built.

    Returns:
        The sinks built, and the names of the declarations skipped because
        they can't be built here. A sink whose builder raised is in neither.
    """
    console = _ConsoleLevels(console_level, console_override, dict(weave_levels or {}))
    sinks: list[TelemetrySink] = []
    skipped: list[str] = []
    extra = dict(builders or {})
    for name, declaration in (declarations or {}).items():
        sink: TelemetrySink | None = None
        try:
            if declaration.type in extra:
                sink = extra[declaration.type](name, declaration)
            elif declaration.type in _BUILDERS:
                sink = _BUILDERS[declaration.type](name, declaration, console)
        except Exception as exc:
            logger.error(
                "Telemetry sink %r could not be built; the run goes on without it: %s",
                name,
                failure_reason(exc),
                exc_info=exc,
            )
            if on_error is not None:
                try:
                    on_error(name, exc)
                except Exception:  # a failing report must not cost the other sinks
                    logger.exception("Reporting the failure of telemetry sink %r failed", name)
            continue
        if sink is None:
            skipped.append(name)
            continue
        sinks.append(sink)
    return sinks, skipped


# Federated namespace: weevr.telemetry.sinks splits across two wheels — the
# Spark-free sinks here in weevr-core (which ships this __init__.py) and the
# Spark-bound ones (run_store, remote_files) contributed by the weevr engine
# wheel. In editable workspace installs each wheel's src/ is a separate
# sys.path entry, so __path__ is extended to pull the engine's contributions
# into the import-time view. In a real install both wheels' files merge into
# one site-packages/weevr/telemetry/sinks/ directory and the loop is a no-op.
# Unlike the other federated packages it doesn't warn when no sibling is
# found: a core-only install has no engine sinks, and needs none.
def _extend_namespace_path() -> None:
    """Append sibling weevr.telemetry.sinks/ directories on sys.path to ``__path__``."""
    import os.path as osp
    import sys

    components = __name__.split(".")
    for entry in sys.path:
        own_root = (
            bool(entry) and osp.basename(entry) == "src" and osp.isdir(osp.join(entry, "weevr"))
        )
        if not own_root:
            continue
        candidate = osp.join(entry, *components)
        if osp.isdir(candidate) and candidate not in __path__:
            __path__.append(candidate)


_extend_namespace_path()
del _extend_namespace_path
