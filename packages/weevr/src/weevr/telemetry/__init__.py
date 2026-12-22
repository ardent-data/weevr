"""weevr telemetry — structured observability for execution pipelines."""


# Federated namespace: weevr.telemetry splits across two wheels —
# contract types (results, span, tree, record) live in weevr-core
# while runtime helpers (collector, dispatch) and this package's
# __init__.py stay engine-side. The eager imports below pull in
# weevr-core's contributions, so __path__ must include the core's
# telemetry/ directory before they execute. See weevr/__init__.py for
# the broader rationale; the same helper is mirrored in every
# federated sub-package's __init__.py.
def _extend_namespace_path() -> None:
    """Append sibling weevr.telemetry/ directories on sys.path to ``__path__``."""
    import os.path as osp
    import sys

    components = __name__.split(".")
    src_entries_seen = 0
    candidates_added = 0
    for entry in sys.path:
        # Only weevr's own src-layout roots count: an unrelated src directory
        # on the path (another editable package, PYTHONPATH=src) says nothing
        # about whether this workspace is partially installed.
        own_root = (
            bool(entry) and osp.basename(entry) == "src" and osp.isdir(osp.join(entry, "weevr"))
        )
        if not own_root:
            continue
        src_entries_seen += 1
        candidate = osp.join(entry, *components)
        if osp.isdir(candidate) and candidate not in __path__:
            __path__.append(candidate)
            candidates_added += 1
    if src_entries_seen > 0 and candidates_added == 0:
        import warnings

        warnings.warn(
            f"weevr federated namespace {__name__!r}: no sibling "
            "contributor found on sys.path. If this is an editable "
            "workspace install, run `uv sync --dev` from the repo root "
            "to install both wheels.",
            stacklevel=2,
        )


_extend_namespace_path()
del _extend_namespace_path

from weevr.model.execution import LogLevel  # noqa: E402
from weevr.telemetry.checks import CheckResult  # noqa: E402
from weevr.telemetry.collector import SpanBuilder, SpanCollector  # noqa: E402
from weevr.telemetry.environment import (  # noqa: E402
    ExecutorSizing,
    FabricRunContext,
    RunEnvironment,
    RunUser,
    SparkRuntime,
)
from weevr.telemetry.measurement import InstrumentKind, Measurement  # noqa: E402
from weevr.telemetry.payloads import (  # noqa: E402
    GateResult,
    HookResult,
    HookStatus,
    LookupResult,
)
from weevr.telemetry.record import (  # noqa: E402
    EVENTS,
    EventName,
    EventSpec,
    RecordProblem,
    SeverityNumber,
    Stability,
    TelemetryRecord,
    validate_record,
)
from weevr.telemetry.results import (  # noqa: E402
    AssertionResult,
    AssertionStatus,
    ColumnSetResult,
    ExportResult,
    ValidationResult,
)
from weevr.telemetry.serialize import from_json_line, to_json_line  # noqa: E402
from weevr.telemetry.sink import (  # noqa: E402
    CheckResultSink,
    RunArtifactSink,
    RunContextInfo,
    TelemetrySink,
)
from weevr.telemetry.sinks import CellSink, FileSink, StdoutSink  # noqa: E402
from weevr.telemetry.span import (  # noqa: E402
    ExecutionSpan,
    InstrumentationScope,
    Resource,
    SpanEvent,
    SpanKind,
    SpanLink,
    SpanStatus,
    generate_span_id,
    generate_trace_id,
)
from weevr.telemetry.summary import (  # noqa: E402
    DiagnosticCounts,
    ModeReason,
    RunSummary,
    RunTotals,
    SummaryDiagnostic,
    SummaryError,
    ThreadRollup,
    WeaveRollup,
)
from weevr.telemetry.tree import (  # noqa: E402
    LoomNode,
    ParamOrigin,
    RunTelemetry,
    StepRecord,
    TelemetryNode,
    ThreadNode,
    WeaveNode,
    node_measurements,
)

__all__ = [
    # Span model
    "ExecutionSpan",
    "SpanEvent",
    "SpanKind",
    "SpanLink",
    "Resource",
    "InstrumentationScope",
    "SpanStatus",
    "generate_trace_id",
    "generate_span_id",
    # Collector
    "SpanCollector",
    "SpanBuilder",
    # Records and logging
    "TelemetryRecord",
    "EventName",
    "EventSpec",
    "EVENTS",
    "SeverityNumber",
    "Stability",
    "RecordProblem",
    "validate_record",
    "to_json_line",
    "from_json_line",
    "LogLevel",
    # Hook, lookup and gate payloads
    "GateResult",
    "HookResult",
    "HookStatus",
    "LookupResult",
    # Telemetry results
    "CheckResult",
    "ValidationResult",
    "AssertionResult",
    "AssertionStatus",
    "ColumnSetResult",
    "ExportResult",
    # Telemetry tree
    "RunTelemetry",
    "TelemetryNode",
    "LoomNode",
    "WeaveNode",
    "ThreadNode",
    "StepRecord",
    "ParamOrigin",
    # Measurements
    "Measurement",
    "InstrumentKind",
    "node_measurements",
    # Sinks
    "TelemetrySink",
    "RunArtifactSink",
    "CheckResultSink",
    "RunContextInfo",
    "CellSink",
    "FileSink",
    "StdoutSink",
    # Run summary
    "RunSummary",
    "ThreadRollup",
    "WeaveRollup",
    "RunTotals",
    "SummaryError",
    "SummaryDiagnostic",
    "DiagnosticCounts",
    "ModeReason",
    # Run environment
    "RunEnvironment",
    "SparkRuntime",
    "FabricRunContext",
    "ExecutorSizing",
    "RunUser",
]
