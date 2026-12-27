"""The ``quarantine`` row: one set of rejected rows, in the project's Run Store.

A thread that rejects rows writes them to a Parquet folder of their own under
the Run Store's ``Files/`` area
(:attr:`~weevr.config.run_store.RunStoreLocation.quarantine_files`) and appends
one :class:`QuarantineRow` to the store's ``quarantine`` Delta table: what was
rejected, how many, why and where. A thread that rejects rows both by rule and
for their type writes two folders and two rows.

Every column is nullable and new columns are only ever added, so a table
written by an older engine stays appendable. Its JSON Schema is published as an
output artifact (``docs/schema/output/quarantine.json``).
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import datetime
from typing import Literal

from pydantic import ConfigDict

from weevr.model.base import FrozenBase
from weevr.telemetry.context import Attribution
from weevr.telemetry.results import Severity

type QuarantineKind = Literal["rule", "type"]


class QuarantineReason(FrozenBase):
    """Why rows of one set were rejected.

    Attributes:
        name: The validation rule's name, or the column whose value doesn't
            fit the target's type.
        rows: Rows rejected for this reason; a row with two reasons counts
            in both.
        severity: The rule's severity; ``None`` for a type mismatch.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    rows: int
    severity: Severity | None = None


class QuarantineRow(FrozenBase):
    """One set of rejected rows, as a row of the Run Store's ``quarantine`` table.

    Attributes:
        run_id: The run's id, as in its ``execution_history`` row, from the
            thread's attribution. A thread run outside a run has none, and
            its ``audit_run_id`` stands in.
        audit_run_id: The run id the thread's audit columns carry, made for
            each thread.
        correlation_id: The id the caller passed to ``Context.run``, from the
            run's telemetry; null for a thread run without a ``Context``.
        project_id: The project's id; set on every row.
        project_name: The project's name.
        node_path: The thread's tree path, from its attribution.
        thread: The thread's name.
        target: The target the rows were meant for.
        kind: ``rule`` (rejected by a validation rule) or ``type`` (a value
            doesn't fit the target column's type).
        rows: Source rows rejected, each counted once.
        reasons: Each reason's name, row count and, for a rule, severity, as
            JSON text.
        row_schema: The stored columns and types, as Spark's JSON text.
        path: The Parquet folder that holds the rows.
        quarantined_at: When the rows were rejected (UTC).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str | None = None
    audit_run_id: str | None = None
    correlation_id: str | None = None
    project_id: str | None = None
    project_name: str | None = None
    node_path: str | None = None
    thread: str | None = None
    target: str | None = None
    kind: str | None = None
    rows: int | None = None
    reasons: str | None = None
    row_schema: str | None = None
    path: str | None = None
    quarantined_at: datetime | None = None

    @classmethod
    def from_rejects(
        cls,
        attribution: Attribution | None,
        *,
        audit_run_id: str,
        correlation_id: str | None,
        project_id: str,
        project_name: str,
        thread: str,
        target: str,
        kind: QuarantineKind,
        rows: int,
        reasons: Sequence[QuarantineReason],
        row_schema: str,
        path: str,
        quarantined_at: datetime,
    ) -> QuarantineRow:
        """The row of one set of rejected rows.

        Args:
            attribution: The running thread's attribution; ``None`` outside a run.
            audit_run_id: The run id of the thread's audit columns.
            correlation_id: The run's correlation id, when it has one.
            project_id: The project's id.
            project_name: The project's name.
            thread: The thread's name.
            target: The target the rows were meant for.
            kind: ``rule`` or ``type``.
            rows: Source rows rejected, each counted once.
            reasons: Why, with a count per reason.
            row_schema: The stored columns and types, as JSON text.
            path: The folder that holds the rows.
            quarantined_at: When the rows were rejected.

        Returns:
            The row.
        """
        found = attribution or Attribution()
        listed = [reason.model_dump(exclude_none=True) for reason in reasons]
        return cls(
            run_id=found.run_id or audit_run_id,
            audit_run_id=audit_run_id,
            correlation_id=correlation_id,
            project_id=project_id,
            project_name=project_name,
            node_path=found.node_path or thread,
            thread=thread,
            target=target,
            kind=kind,
            rows=rows,
            reasons=json.dumps(listed, ensure_ascii=False),
            row_schema=row_schema,
            path=path,
            quarantined_at=quarantined_at,
        )
