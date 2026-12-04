"""The telemetry run: opening a run on its sinks, and closing it whatever happened.

``Context.run`` opens a :class:`TelemetryRun` before it does anything else
(:func:`open_run`) and closes it in a ``finally`` (:meth:`TelemetryRun.close`).
``run_started`` waits for the run's config to load, so it carries the
environment read under the config's telemetry settings
(:meth:`SinkDispatcher.run_started`); a run that closes before then emits it
on closing. Closing streams the run's own diagnostics, lists the artifacts the sinks
write on the summary (``RunSummary.artifacts``, also on the result's), reports
every sink that raised as ``E120`` (on the result and the summary), emits
``run_completed`` and calls every sink's ``close`` with the run's summary —
an artifact sink receiving the run's redacted tree first.

Telemetry never changes a run's outcome: opening returns ``None`` instead of
raising, and closing logs its own failures and still closes every sink, so
the run's result or its exception is what the caller gets.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from weevr.config.parser import TYPED_EXTENSIONS, declared_kind
from weevr.diagnostics import Diagnostic
from weevr.errors import failure_diagnostics, failure_reason
from weevr.telemetry.attributes import apply_document_rules
from weevr.telemetry.dispatch import SinkDispatcher
from weevr.telemetry.sink import RunContextInfo, TelemetrySink
from weevr.telemetry.span import generate_trace_id
from weevr.telemetry.summary import RunSummary, SummaryMode

if TYPE_CHECKING:
    from weevr.config.sources import ConfigSource
    from weevr.model.project import Project
    from weevr.result import RunResult
    from weevr.telemetry.environment import RunEnvironment
    from weevr.telemetry.redaction import Redactor

logger = logging.getLogger(__name__)

RUNNABLE_KINDS = frozenset({"thread", "weave", "loom"})
"""Config kinds a run executes; the only ones a telemetry run opens for."""


def run_kind(location: ConfigSource) -> str | None:
    """The kind of config a file holds, read before it loads.

    Args:
        location: The config file.

    Returns:
        ``thread``, ``weave`` or ``loom`` from its typed extension, else from
        its declared ``kind:``; ``None`` for anything else.
    """
    kind = TYPED_EXTENSIONS.get(location.suffix.lower()) or declared_kind(location)
    return kind if kind in RUNNABLE_KINDS else None


@dataclass(frozen=True)
class TelemetryRun:
    """One run opened on its sinks.

    Attributes:
        dispatch: The run's sink dispatcher.
        info: The run's identity, as the sinks received it.
        project: The project the run loads under; ``None`` without one.
        engine_version: The engine version, recorded on the summaries.
    """

    dispatch: SinkDispatcher
    info: RunContextInfo
    project: Project | None = None
    engine_version: str | None = None

    @property
    def redactor(self) -> Redactor:
        """The run's redactor, applied to the summaries it builds: its dispatcher's."""
        return self.dispatch.redactor

    def close(
        self,
        result: RunResult | None,
        error: BaseException | None = None,
        environment: RunEnvironment | None = None,
    ) -> None:
        """Stream the run's outcome, then close every sink. Never raises.

        ``run_started`` is emitted first when it was not yet (a run that
        ended before its config loaded).

        Each sink that raised is reported once as ``E120``: streamed, put on
        the result and on the summary the sinks receive, however much of
        building that summary failed. A sink failing in ``close`` itself
        reaches the result afterwards. A run with no sink and no enabled
        mirror logger (:attr:`SinkDispatcher.active`) has nothing to close.

        Args:
            result: The run's result; ``None`` when the run raised.
            error: The exception the run raised, if it did.
            environment: The run's environment as it ended; recorded on a
                summary built here.
        """
        dispatch = self.dispatch
        if not dispatch.active:
            return
        dispatch.run_started(self.info, environment)
        streamed: RunSummary | None = None
        try:
            streamed = self._outcome(result, error, environment)
        except Exception as exc:
            _failed("streaming the run's outcome", exc)
        summary = streamed if streamed is not None else self._fallback_summary(result)
        summary = self._with_artifacts(result, summary)
        reported = self._report_sink_failures(result, summary.config_name)
        summary = _with_failures(summary, reported, dispatch.sink_errors)
        dispatch.run_completed(summary)
        dispatch.close(summary, result.telemetry if result is not None else None)
        self._report_sink_failures(result, summary.config_name, stream=False)

    def _with_artifacts(self, result: RunResult | None, summary: RunSummary) -> RunSummary:
        """``summary`` naming what the artifact sinks write; the result's summary too.

        Never raises: a failure is logged and leaves both summaries as they were.
        """
        try:
            artifacts = self.dispatch.artifacts()
            if not artifacts:
                return summary
            if result is not None and result.run_summary is not None:
                result.run_summary = result.run_summary.model_copy(update={"artifacts": artifacts})
            return summary.model_copy(update={"artifacts": artifacts})
        except Exception as exc:
            _failed("listing the run's artifacts", exc)
            return summary

    def _report_sink_failures(
        self, result: RunResult | None, node: str, *, stream: bool = True
    ) -> list[Diagnostic]:
        """Take the sink failures not reported yet, stream them and put them on the result.

        Returns:
            The failures taken; they belong on the summary too.
        """
        try:
            taken = self.dispatch.take_failures(node=node)
        except Exception as exc:
            _failed("reading sink failures", exc)
            return []
        if stream:
            self.dispatch.diagnostics(taken)
        if result is not None:
            try:
                add_sink_failures(result, taken, self.dispatch.sink_errors)
            except Exception as exc:
                _failed("recording sink failures", exc)
        return taken

    def _outcome(
        self,
        result: RunResult | None,
        error: BaseException | None,
        environment: RunEnvironment | None,
    ) -> RunSummary:
        """Stream the run's own diagnostics; return the summary for ``close``."""
        dispatch = self.dispatch
        if result is not None:
            summary = sink_summary(
                result,
                self.info,
                redactor=self.redactor,
                engine_version=self.engine_version,
                environment=environment,
            )
            tree_diagnostics = result.telemetry.diagnostics if result.telemetry else []
            dispatch.diagnostics([*result.diagnostics, *tree_diagnostics])
            return summary
        failed = failure_diagnostics(error) if error is not None else []
        summary = failed_run_summary(
            self.info,
            failed,
            project=self.project,
            redactor=self.redactor,
            engine_version=self.engine_version,
            environment=environment,
        )
        dispatch.diagnostics(failed)
        return summary

    def _fallback_summary(self, result: RunResult | None) -> RunSummary:
        """A bare summary for when building the real one failed: identity, status, count."""
        return RunSummary(
            config_name=self.info.config_name,
            config_kind=self.info.config_kind,
            mode=self.info.mode,
            status=result.status if result is not None else "failure",
            sink_errors=self.dispatch.sink_errors,
        )


def _with_failures(
    summary: RunSummary, failures: Sequence[Diagnostic], sink_errors: int
) -> RunSummary:
    """``summary`` with sink failures added; at least the count when adding them fails."""
    try:
        return summary.with_sink_failures(failures, sink_errors)
    except Exception as exc:
        _failed("adding sink failures to the summary", exc)
        return summary.model_copy(update={"sink_errors": sink_errors})


def _failed(what: str, exc: Exception) -> None:
    """Log a telemetry failure while closing a run; the run's outcome stands."""
    logger.error(
        "Telemetry failed %s; the run's outcome stands: %s",
        what,
        failure_reason(exc),
        exc_info=exc,
    )


def open_run(
    sinks: Sequence[TelemetrySink],
    location: ConfigSource,
    *,
    name: str,
    mode: SummaryMode,
    correlation_id: str | None,
    source_kind: str | None,
    project: Project | None,
    redactor: Redactor,
    engine_version: str | None = None,
) -> TelemetryRun | None:
    """Open a run on ``sinks``; ``run_started`` follows once the config loads.

    The run is named ``name`` (the file's stem) and its kind is read from
    the file (:func:`run_kind`). The run opens even without sinks: the
    sinks its config declares join once it loads
    (:meth:`SinkDispatcher.add_sinks`), and the records are mirrored to
    logging.

    Args:
        sinks: The Context's sinks; delivered to before the declared ones.
        location: The config file the run loads.
        name: The run's config name.
        mode: The run mode.
        correlation_id: The caller's correlation id.
        source_kind: Where the project was loaded from.
        project: The project; ``None`` without one.
        redactor: The run's redactor.
        engine_version: The engine version.

    Returns:
        The open run; ``None`` when the file holds no thread, weave or
        loom, or when opening failed (logged).
    """
    try:
        kind = run_kind(location)
        if kind is None:
            logger.debug("No telemetry run opened for %s: not a thread, weave or loom", name)
            return None
        trace_id = generate_trace_id()
        info = RunContextInfo(
            run_id=trace_id,
            trace_id=trace_id,
            correlation_id=correlation_id,
            source_kind=source_kind,
            mode=mode,
            config_kind=kind,  # type: ignore[arg-type]
            config_name=name,
            project_id=str(project.id) if project is not None else None,
            project_name=project.name if project is not None else None,
            engine_version=engine_version,
            started_at=datetime.now(UTC),
        )
        dispatch = SinkDispatcher(sinks, redactor=redactor, trace_id=trace_id, late_sinks=True)
    except Exception as exc:
        logger.error(
            "Telemetry run could not open; the run goes on without sinks: %s",
            failure_reason(exc),
            exc_info=exc,
        )
        return None
    dispatch.open(info)
    return TelemetryRun(dispatch, info, project, engine_version)


def add_sink_failures(result: RunResult, failures: Sequence[Diagnostic], sink_errors: int) -> None:
    """Record sink failures on a result: on its tree's root, else as run-level diagnostics.

    Args:
        result: The run's result.
        failures: ``E120`` diagnostics not yet on it.
        sink_errors: How many sinks failed in all; set on its run summary.
    """
    if not failures:
        return
    if result.telemetry is not None:
        root = result.telemetry.root
        root = root.model_copy(update={"diagnostics": [*root.diagnostics, *failures]})
        result.telemetry = result.telemetry.model_copy(update={"root": root})
    else:
        result.add_run_diagnostics(*failures)
    if result.run_summary is not None:
        result.run_summary = _with_failures(result.run_summary, failures, sink_errors)


def sink_summary(
    result: RunResult,
    info: RunContextInfo,
    *,
    redactor: Redactor,
    engine_version: str | None = None,
    environment: RunEnvironment | None = None,
) -> RunSummary:
    """The summary the sinks receive: an execute run's own, else one built for the mode.

    Args:
        result: The run's result.
        info: The run's identity; its kind stands in for a result kind no
            summary takes.
        redactor: The run's redactor.
        engine_version: The engine version.
        environment: The run's environment.

    Returns:
        ``result.run_summary`` when set; else the summary of ``result``,
        redacted and capped.
    """
    if result.run_summary is not None:
        return result.run_summary
    project = result.project
    kind = result.config_type if result.config_type in RUNNABLE_KINDS else info.config_kind
    summary = RunSummary.from_telemetry(
        result.telemetry,
        config_name=result.config_name,
        config_kind=kind,  # type: ignore[arg-type]
        status=result.status,
        project_id=str(project.id) if project is not None else None,
        project_name=project.name if project is not None else None,
        engine_version=engine_version,
        source_kind=result.source_kind,
        correlation_id=result.correlation_id,
        duration_ms=result.duration_ms,
        diagnostics=result.diagnostics,
        mode=result.mode.value,  # type: ignore[arg-type]
        environment=environment,
    )
    return apply_document_rules(summary, redactor=redactor)


def failed_run_summary(
    info: RunContextInfo,
    failed: Sequence[Diagnostic],
    *,
    project: Project | None,
    redactor: Redactor,
    engine_version: str | None = None,
    environment: RunEnvironment | None = None,
) -> RunSummary:
    """The summary of a run that raised, from its identity and its error.

    Args:
        info: The run's identity.
        failed: The error's diagnostics.
        project: The project; ``None`` without one.
        redactor: The run's redactor.
        engine_version: The engine version.
        environment: The run's environment.

    Returns:
        A failure summary, redacted and capped.
    """
    summary = RunSummary.from_telemetry(
        None,
        config_name=info.config_name,
        config_kind=info.config_kind,
        status="failure",
        project_id=str(project.id) if project is not None else None,
        project_name=project.name if project is not None else None,
        engine_version=engine_version,
        source_kind=info.source_kind,
        correlation_id=info.correlation_id,
        duration_ms=(datetime.now(UTC) - info.started_at).total_seconds() * 1000,
        diagnostics=failed,
        mode=info.mode,
        environment=environment,
    )
    return apply_document_rules(summary, redactor=redactor)
