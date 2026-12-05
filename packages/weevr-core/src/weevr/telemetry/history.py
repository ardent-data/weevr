"""The ``execution_history`` row: one per execute run, in the project's Run Store.

An :class:`ExecutionHistoryRow` is the flat form of a run's
:class:`~weevr.telemetry.summary.RunSummary` that the engine appends to the
Run Store's ``execution_history`` Delta table. Every column is nullable and
new columns are only ever added, so a table written by an older engine stays
appendable. Every row carries the project's id. Its JSON Schema is published
as an output artifact (``docs/schema/output/execution-history.json``).
"""

from __future__ import annotations

from datetime import datetime

from pydantic import ConfigDict

from weevr.model.base import FrozenBase
from weevr.telemetry.summary import RunSummary


class ExecutionHistoryRow(FrozenBase):
    """One execute run, as a row of the Run Store's ``execution_history`` table.

    Attributes:
        run_id: The run's id.
        correlation_id: The id the caller passed to ``Context.run``.
        project_id: The project's id; set on every row.
        project_name: The project's name.
        config_kind: ``thread``, ``weave`` or ``loom``.
        config_name: The config that ran.
        mode: The run mode, ``execute``.
        status: ``success``, ``failure`` or ``partial``.
        started_at: When the run started (UTC).
        ended_at: When the run ended (UTC).
        duration_ms: The run's duration in milliseconds.
        source_kind: Where the project was loaded from.
        engine_version: The engine version that ran.
        config_version: The executed document's ``config_version``.
        error_code: The code of the error that failed the run.
        error_message: That error's text.
        error_path: The node path that raised it.
        weaves: Weaves that ran or were skipped.
        threads: Threads that ran or were skipped.
        threads_succeeded: Threads that succeeded.
        threads_failed: Threads that failed.
        threads_skipped: Threads that did not run.
        rows_read: Rows read, summed.
        rows_written: Known written rows, summed.
        rows_written_unknown: Threads whose written count is unknown.
        rows_quarantined: Rows quarantined, summed.
        validations_failed: Validation rules with failed rows, summed.
        assertions_failed: Assertions that did not hold, summed.
        assertions_errored: Assertions that could not be evaluated, summed.
        diagnostics_error: Error diagnostics of the run.
        diagnostics_warning: Warning diagnostics of the run.
        diagnostics_info: Info diagnostics of the run.
        sink_errors: Telemetry sinks that raised before the row was written.
        run_files: The run's folder of run files.
        spark_app_id: The Spark application id.
        spark_version: The Spark version.
        delta_version: The Delta Lake version.
        python_version: The driver's Python version.
        runtime_image: The Fabric runtime image.
        native_enabled: Whether the native execution engine was on.
        fabric_workspace_id: The Fabric workspace the run ran in.
        fabric_workspace_name: That workspace's name.
        fabric_item_id: The notebook or Spark Job Definition that ran.
        fabric_item_name: That item's name.
        fabric_run_id: The Fabric item run's id.
        fabric_root_run_id: The outermost Fabric run of the chain.
        fabric_is_for_pipeline: Whether a pipeline started the run.
        user_id: The running user's object id, when recorded.
        user_name: The running user's name, when recorded.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str | None = None
    correlation_id: str | None = None
    project_id: str | None = None
    project_name: str | None = None
    config_kind: str | None = None
    config_name: str | None = None
    mode: str | None = None
    status: str | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    duration_ms: float | None = None
    source_kind: str | None = None
    engine_version: str | None = None
    config_version: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    error_path: str | None = None
    weaves: int | None = None
    threads: int | None = None
    threads_succeeded: int | None = None
    threads_failed: int | None = None
    threads_skipped: int | None = None
    rows_read: int | None = None
    rows_written: int | None = None
    rows_written_unknown: int | None = None
    rows_quarantined: int | None = None
    validations_failed: int | None = None
    assertions_failed: int | None = None
    assertions_errored: int | None = None
    diagnostics_error: int | None = None
    diagnostics_warning: int | None = None
    diagnostics_info: int | None = None
    sink_errors: int | None = None
    run_files: str | None = None
    spark_app_id: str | None = None
    spark_version: str | None = None
    delta_version: str | None = None
    python_version: str | None = None
    runtime_image: str | None = None
    native_enabled: bool | None = None
    fabric_workspace_id: str | None = None
    fabric_workspace_name: str | None = None
    fabric_item_id: str | None = None
    fabric_item_name: str | None = None
    fabric_run_id: str | None = None
    fabric_root_run_id: str | None = None
    fabric_is_for_pipeline: bool | None = None
    user_id: str | None = None
    user_name: str | None = None

    @classmethod
    def from_summary(
        cls,
        summary: RunSummary,
        *,
        project_id: str,
        run_id: str | None = None,
        run_files: str | None = None,
    ) -> ExecutionHistoryRow:
        """The row of a run, from its summary.

        Args:
            summary: The run's summary, redacted.
            project_id: The project's id; the row carries it even when the
                summary does not.
            run_id: The run's id, used when the summary has none (a run that
                recorded no tree).
            run_files: The run's folder of run files.

        Returns:
            The row.
        """
        totals, counts, error = summary.totals, summary.diagnostic_counts, summary.error
        environment = summary.environment
        spark = environment.spark if environment is not None else None
        fabric = environment.fabric if environment is not None else None
        user = environment.user if environment is not None else None
        return cls(
            run_id=summary.run_id or run_id,
            correlation_id=summary.correlation_id,
            project_id=project_id,
            project_name=summary.project_name,
            config_kind=summary.config_kind,
            config_name=summary.config_name,
            mode=summary.mode,
            status=summary.status,
            started_at=summary.started_at,
            ended_at=summary.ended_at,
            duration_ms=summary.duration_ms,
            source_kind=summary.source_kind,
            engine_version=summary.engine_version,
            config_version=summary.config_version,
            error_code=error.code if error is not None else None,
            error_message=error.message if error is not None else None,
            error_path=error.path if error is not None else None,
            weaves=totals.weaves,
            threads=totals.threads,
            threads_succeeded=totals.threads_succeeded,
            threads_failed=totals.threads_failed,
            threads_skipped=totals.threads_skipped,
            rows_read=totals.rows_read,
            rows_written=totals.rows_written,
            rows_written_unknown=totals.rows_written_unknown,
            rows_quarantined=totals.rows_quarantined,
            validations_failed=totals.validations_failed,
            assertions_failed=totals.assertions_failed,
            assertions_errored=totals.assertions_errored,
            diagnostics_error=counts.error,
            diagnostics_warning=counts.warning,
            diagnostics_info=counts.info,
            sink_errors=summary.sink_errors,
            run_files=run_files,
            spark_app_id=spark.application_id if spark is not None else None,
            spark_version=spark.spark_version if spark is not None else None,
            delta_version=spark.delta_version if spark is not None else None,
            python_version=spark.python_version if spark is not None else None,
            runtime_image=spark.image if spark is not None else None,
            native_enabled=spark.native_enabled if spark is not None else None,
            fabric_workspace_id=fabric.workspace_id if fabric is not None else None,
            fabric_workspace_name=fabric.workspace_name if fabric is not None else None,
            fabric_item_id=fabric.item_id if fabric is not None else None,
            fabric_item_name=fabric.item_name if fabric is not None else None,
            fabric_run_id=fabric.current_run_id if fabric is not None else None,
            fabric_root_run_id=fabric.root_run_id if fabric is not None else None,
            fabric_is_for_pipeline=fabric.is_for_pipeline if fabric is not None else None,
            user_id=user.id if user is not None else None,
            user_name=user.name if user is not None else None,
        )
