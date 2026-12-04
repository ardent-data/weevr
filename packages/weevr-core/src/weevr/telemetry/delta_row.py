"""The ``delta`` sink's row: one per telemetry record, and one summary row per run.

A :class:`DeltaSinkRow` is the flat form of a
:class:`~weevr.telemetry.record.TelemetryRecord` (``kind`` = ``record``) or of
a run's :class:`~weevr.telemetry.summary.RunSummary` (``kind`` = ``summary``)
that a ``delta`` telemetry sink appends to its table. Both shapes share one
schema so the table is queryable as a whole: columns a row's kind does not
use are null. Every column is nullable and columns are only ever added, so a
table written by an older engine stays appendable. ``body`` and ``attributes``
are JSON text, so new attributes never change the schema. Its JSON Schema is
published as an output artifact (``docs/schema/output/delta-sink.json``).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Literal

from pydantic import ConfigDict

from weevr.model.base import FrozenBase
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.summary import RunSummary

RowKind = Literal["record", "summary"]


class DeltaSinkRow(FrozenBase):
    """One record or one run summary, as a row of a ``delta`` sink's table.

    Attributes:
        kind: ``record`` for a telemetry record, ``summary`` for the run's
            summary row (written once, when the run closes).
        run_id: The run's id.
        project_id: The project's id.
        correlation_id: The id the caller passed to ``Context.run``.
        timestamp: A record's event time (UTC); a summary's end time.
        observed_timestamp: When weevr recorded the event (records only).
        severity_number: A record's OTel severity number.
        severity_text: A record's severity name.
        body: A record's body, as JSON text; null when it has none.
        attributes: A record's attributes, as a JSON object.
        trace_id: A record's trace id.
        span_id: A record's span id.
        trace_flags: A record's OTel trace flags.
        event_name: A record's event.
        dropped_attributes_count: Attributes the emitter dropped from a record.
        config_kind: A summary's config kind (``thread``, ``weave`` or ``loom``).
        config_name: A summary's config name.
        mode: A summary's run mode.
        status: A summary's status: ``success``, ``failure`` or ``partial``.
        duration_ms: A summary's duration in milliseconds.
        error_code: The code of the error that failed the run (summary).
        sink_errors: Telemetry sinks that raised during the run (summary).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: str | None = None
    run_id: str | None = None
    project_id: str | None = None
    correlation_id: str | None = None
    timestamp: datetime | None = None
    observed_timestamp: datetime | None = None
    severity_number: int | None = None
    severity_text: str | None = None
    body: str | None = None
    attributes: str | None = None
    trace_id: str | None = None
    span_id: str | None = None
    trace_flags: int | None = None
    event_name: str | None = None
    dropped_attributes_count: int | None = None
    config_kind: str | None = None
    config_name: str | None = None
    mode: str | None = None
    status: str | None = None
    duration_ms: float | None = None
    error_code: str | None = None
    sink_errors: int | None = None

    @classmethod
    def from_record(
        cls,
        record: TelemetryRecord,
        *,
        run_id: str | None = None,
        project_id: str | None = None,
        correlation_id: str | None = None,
    ) -> DeltaSinkRow:
        """The row of a telemetry record.

        Args:
            record: The record, already redacted and capped.
            run_id: The run's id.
            project_id: The project's id.
            correlation_id: The run's correlation id.

        Returns:
            The row, ``kind`` ``record``.
        """
        return cls(
            kind="record",
            run_id=run_id,
            project_id=project_id,
            correlation_id=correlation_id,
            timestamp=record.timestamp,
            observed_timestamp=record.observed_timestamp,
            severity_number=int(record.severity_number),
            severity_text=record.severity_text,
            body=None if record.body is None else _json(record.body),
            attributes=_json(record.attributes),
            trace_id=record.trace_id,
            span_id=record.span_id,
            trace_flags=record.trace_flags,
            event_name=record.event_name.value,
            dropped_attributes_count=record.dropped_attributes_count,
        )

    @classmethod
    def from_summary(
        cls,
        summary: RunSummary,
        *,
        run_id: str | None = None,
        project_id: str | None = None,
        correlation_id: str | None = None,
    ) -> DeltaSinkRow:
        """The row of a run's summary.

        Args:
            summary: The run's summary, redacted.
            run_id: The run's id, used when the summary has none.
            project_id: The project's id, used when the summary has none.
            correlation_id: The run's correlation id, used when the summary
                has none.

        Returns:
            The row, ``kind`` ``summary``.
        """
        return cls(
            kind="summary",
            run_id=summary.run_id or run_id,
            project_id=summary.project_id or project_id,
            correlation_id=summary.correlation_id or correlation_id,
            timestamp=summary.ended_at or datetime.now(UTC),
            config_kind=summary.config_kind,
            config_name=summary.config_name,
            mode=summary.mode,
            status=summary.status,
            duration_ms=summary.duration_ms,
            error_code=summary.error.code if summary.error is not None else None,
            sink_errors=summary.sink_errors,
        )


def _json(value: object) -> str:
    """``value`` as JSON text; a value JSON can't hold is written as its text."""
    return json.dumps(value, default=str, sort_keys=True)
