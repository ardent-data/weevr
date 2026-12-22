"""Telemetry sinks: the extension point that receives a run's records as it runs.

A sink is any object with a ``name``, a ``level`` and three methods (the
:class:`TelemetrySink` protocol). Pass sinks to ``Context(sinks=[...])``;
for every run the engine calls, in order and on the calling thread:

1. ``open(run)`` once, with the run's identity (:class:`RunContextInfo`);
2. ``emit(record)`` for each :class:`~weevr.telemetry.record.TelemetryRecord`
   the run produces at or above the sink's level, in execution order —
   ``run_started``, then each node's ``node_started``, its actions, steps
   and diagnostics and its ``node_completed``, then ``run_completed``.
   ``run_started`` is emitted once the run's config has loaded and its
   telemetry settings are known (it carries the run's environment), or
   when the run closes if it never loaded;
3. ``close(summary)`` once, with the run's
   :class:`~weevr.telemetry.summary.RunSummary` — also when the run raised.

Delivery is synchronous: a slow sink slows the run. Records of threads
running in parallel interleave, but each thread's records keep their order.
A sink that raises never fails the run: the error is logged once per sink,
counted in ``RunSummary.sink_errors`` and reported as ``E120`` on the run's
root; the sink keeps receiving records.

A sink that writes run artifacts (run files, Run Store rows) can also
implement :class:`RunArtifactSink`: before ``close`` the engine reads its
``artifacts()`` into ``RunSummary.artifacts`` and hands it the run's finished
telemetry tree, redacted, through ``receive_telemetry``. Sinks that implement
only :class:`TelemetrySink` are called exactly as before.

A sink that keeps check outcomes can implement :class:`CheckResultSink`: its
``receive_check`` gets every validation rule, assertion and quality gate the
run evaluates, as it is evaluated, whatever the sink's level and the run's
``telemetry.spans`` setting.

Levels use weevr's log-level vocabulary, each standing for an OTel severity
threshold (:data:`SINK_LEVEL_SEVERITY`). Lifecycle records and
``step_stats`` are INFO (``standard``), ``step_planned`` is DEBUG
(``verbose``), and a diagnostic carries its own severity.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from types import MappingProxyType
from typing import Protocol, runtime_checkable

from weevr.model.base import FrozenBase
from weevr.model.execution import LogLevel
from weevr.telemetry.checks import CheckResult
from weevr.telemetry.record import SeverityNumber, TelemetryRecord
from weevr.telemetry.summary import ConfigKind, RunArtifact, RunSummary, SummaryMode
from weevr.telemetry.tree import RunTelemetry

SINK_LEVEL_SEVERITY: Mapping[LogLevel, SeverityNumber] = MappingProxyType(
    {
        LogLevel.MINIMAL: SeverityNumber.WARN,
        LogLevel.STANDARD: SeverityNumber.INFO,
        LogLevel.VERBOSE: SeverityNumber.DEBUG,
        LogLevel.DEBUG: SeverityNumber.TRACE,
    }
)
"""The lowest severity a sink of each level receives (read-only)."""


def sink_threshold(level: LogLevel | str) -> SeverityNumber:
    """The lowest record severity a sink of ``level`` receives.

    Args:
        level: ``minimal``, ``standard``, ``verbose`` or ``debug``.

    Returns:
        The OTel severity number: WARN, INFO, DEBUG or TRACE.

    Raises:
        ValueError: If ``level`` is not one of the four levels.
    """
    try:
        return SINK_LEVEL_SEVERITY[LogLevel(level)]
    except ValueError:
        valid = ", ".join(f"'{v.value}'" for v in LogLevel)
        raise ValueError(f"Invalid sink level {level!r}. Must be one of: {valid}") from None


class RunContextInfo(FrozenBase):
    """Who is running what: the identity a sink receives when a run opens.

    Attributes:
        run_id: The run's id; today the run's trace id.
        trace_id: 32-character hex id of the run's trace; every record of
            the run carries it.
        correlation_id: The id the caller passed to ``Context.run``;
            ``None`` when none was given.
        source_kind: Where the project was loaded from (``local``,
            ``remote``, ``in_memory``).
        mode: The run mode: ``execute``, ``validate``, ``plan`` or
            ``preview``.
        config_kind: The kind of config that runs: ``thread``, ``weave`` or
            ``loom``.
        config_name: The name of the config that runs.
        project_id: The project's id; ``None`` without one.
        project_name: The project's name; ``None`` without one.
        engine_version: The engine version; ``None`` when unknown.
        config_version: The executed document's ``config_version``; known
            once the config loads, so ``None`` in what ``open`` receives.
        started_at: When the run opened (UTC).
    """

    run_id: str
    trace_id: str
    correlation_id: str | None = None
    source_kind: str | None = None
    mode: SummaryMode
    config_kind: ConfigKind
    config_name: str
    project_id: str | None = None
    project_name: str | None = None
    engine_version: str | None = None
    config_version: str | None = None
    started_at: datetime

    def identity_attributes(self) -> dict[str, str]:
        """The run's identity attributes (:func:`identity_attributes`)."""
        return identity_attributes(
            project_id=self.project_id,
            project_name=self.project_name,
            engine_version=self.engine_version,
            config_version=self.config_version,
        )


def identity_attributes(
    *,
    project_id: str | None = None,
    project_name: str | None = None,
    engine_version: str | None = None,
    config_version: str | None = None,
) -> dict[str, str]:
    """The identity attributes of a run, as ``run_started`` and the ``Resource`` carry them.

    Args:
        project_id: The project's id.
        project_name: The project's name.
        engine_version: The engine version.
        config_version: The executed document's ``config_version``.

    Returns:
        ``weevr.project.id``, ``weevr.project.name``, ``weevr.engine.version``
        and ``weevr.config.version``, each only when known.
    """
    found = {
        "weevr.project.id": project_id,
        "weevr.project.name": project_name,
        "weevr.engine.version": engine_version,
        "weevr.config.version": config_version,
    }
    return {name: value for name, value in found.items() if isinstance(value, str)}


@runtime_checkable
class TelemetrySink(Protocol):
    """Receives one run's telemetry records, in order, as the run produces them.

    Attributes:
        name: Names the sink in logs and in ``E120`` when it fails.
        level: The sink's level: ``minimal``, ``standard``, ``verbose`` or
            ``debug``; records below its threshold are not sent to it.
    """

    @property
    def name(self) -> str:
        """Names the sink in logs and in ``E120``."""
        raise NotImplementedError

    @property
    def level(self) -> str:
        """The sink's level: ``minimal``, ``standard``, ``verbose`` or ``debug``."""
        raise NotImplementedError

    def open(self, run: RunContextInfo) -> None:
        """Called once, before any record of the run."""

    def emit(self, record: TelemetryRecord) -> None:
        """Called for each record at or above the sink's level, in execution order."""

    def close(self, summary: RunSummary) -> None:
        """Called once, after the run's last record, whatever the run's outcome."""


@runtime_checkable
class RunArtifactSink(TelemetrySink, Protocol):
    """A sink that writes run artifacts, and needs the run's full telemetry tree to do so.

    The engine calls, for such a sink, after ``open`` and the run's records:
    ``artifacts()`` (listed on ``RunSummary.artifacts``, so the summary
    names what the sinks write), then ``receive_telemetry(telemetry)``, then
    ``close(summary)``. A failure in any of them is isolated as in every
    other phase (``E120``).
    """

    def artifacts(self) -> Sequence[RunArtifact]:
        """What the sink writes for the open run; empty when it writes nothing."""
        raise NotImplementedError

    def receive_telemetry(self, telemetry: RunTelemetry | None) -> None:
        """Called once before ``close`` with the run's redacted tree; ``None`` without one."""


@runtime_checkable
class CheckResultSink(TelemetrySink, Protocol):
    """A sink that also receives each check the run evaluates.

    The engine calls ``receive_check`` between ``open`` and ``close``, once
    per evaluated check, redacted and in each node's evaluation order; checks
    of threads running in parallel interleave. A check that stops its node is
    delivered before the node fails. A failure in the call is isolated as in
    every other phase (``E120``).
    """

    def receive_check(self, check: CheckResult) -> None:
        """Called for each validation rule, assertion and quality gate evaluated."""
