"""Domain object model for weevr configuration."""

from weevr.model.audit import AuditTemplate
from weevr.model.column_set import (
    ColumnSet,
    ColumnSetSource,
    ReservedWordConfig,
    ReservedWordPreset,
)
from weevr.model.connection import OneLakeConnection
from weevr.model.execution import ExecutionConfig, LogLevel
from weevr.model.export import Export
from weevr.model.hooks import (
    ExpressionGate,
    HookStep,
    LogMessageStep,
    QualityGateBase,
    QualityGateStep,
    RowCountDeltaGate,
    RowCountGate,
    SourceFreshnessGate,
    SqlStatementStep,
    TableExistsGate,
)
from weevr.model.keys import ChangeDetectionConfig, GeneratedKey, KeyConfig
from weevr.model.load import LoadConfig
from weevr.model.lookup import Lookup
from weevr.model.loom import Loom, WeaveEntry
from weevr.model.naming import NamingConfig, NamingPattern
from weevr.model.params import ParamsConfig, ParamSpec
from weevr.model.pipeline import (
    AggregateStep,
    CaseWhenStep,
    CastStep,
    CoalesceStep,
    ConcatParams,
    ConcatStep,
    CurrentConfig,
    DateOpsStep,
    DedupStep,
    DeriveStep,
    DropStep,
    EffectiveConfig,
    ExplodeStep,
    FillNullStep,
    FilterStep,
    FlattenStep,
    FormatParams,
    FormatSpec,
    FormatStep,
    JoinStep,
    MapParams,
    MapStep,
    PivotStep,
    RenameStep,
    ResolveBatchItem,
    ResolveParams,
    ResolveStep,
    SelectStep,
    SortStep,
    Step,
    StringOpsStep,
    UnionStep,
    UnpivotStep,
    VariantExtractStep,
    WindowStep,
)
from weevr.model.project import Project, RunStore
from weevr.model.source import DedupConfig, Source
from weevr.model.sub_pipeline import SubPipeline
from weevr.model.target import ColumnMapping, Target
from weevr.model.telemetry import TelemetryConfig
from weevr.model.thread import Thread
from weevr.model.types import SparkExpr
from weevr.model.validation import Assertion, ValidationRule
from weevr.model.variable import VariableSpec
from weevr.model.weave import ConditionSpec, ThreadEntry, Weave
from weevr.model.write import WriteConfig

__all__ = [
    # Connection
    "OneLakeConnection",
    # Top-level domain models
    "Thread",
    "Weave",
    "Loom",
    "Project",
    "RunStore",
    # Weave thread entry
    "ThreadEntry",
    "ConditionSpec",
    # Loom weave entry
    "WeaveEntry",
    # Source
    "Source",
    "DedupConfig",
    # Target
    "Target",
    "ColumnMapping",
    # Audit
    "AuditTemplate",
    # Pipeline steps
    "Step",
    "FilterStep",
    "DeriveStep",
    "JoinStep",
    "SelectStep",
    "DropStep",
    "ExplodeStep",
    "FlattenStep",
    "RenameStep",
    "CastStep",
    "DedupStep",
    "SortStep",
    "UnionStep",
    "AggregateStep",
    "WindowStep",
    "PivotStep",
    "UnpivotStep",
    "VariantExtractStep",
    "CaseWhenStep",
    "FillNullStep",
    "CoalesceStep",
    "StringOpsStep",
    "DateOpsStep",
    "ConcatStep",
    "ConcatParams",
    "MapStep",
    "MapParams",
    "FormatStep",
    "FormatSpec",
    "FormatParams",
    "ResolveStep",
    "ResolveParams",
    "ResolveBatchItem",
    "EffectiveConfig",
    "CurrentConfig",
    # Keys
    "KeyConfig",
    "GeneratedKey",
    "ChangeDetectionConfig",
    # Write
    "WriteConfig",
    # Validation
    "ValidationRule",
    "Assertion",
    # Load
    "LoadConfig",
    # Params
    "ParamSpec",
    "ParamsConfig",
    # Export
    "Export",
    # Execution config
    "ExecutionConfig",
    "LogLevel",
    # Telemetry config
    "TelemetryConfig",
    # Types
    "SparkExpr",
    # Hooks
    "HookStep",
    "QualityGateStep",
    "QualityGateBase",
    "SourceFreshnessGate",
    "TableExistsGate",
    "RowCountDeltaGate",
    "RowCountGate",
    "ExpressionGate",
    "SqlStatementStep",
    "LogMessageStep",
    # Lookup
    "Lookup",
    # Column set
    "ColumnSet",
    "ColumnSetSource",
    "ReservedWordConfig",
    "ReservedWordPreset",
    # Naming
    "NamingConfig",
    "NamingPattern",
    # Variable
    "VariableSpec",
    # Dimension
    # Sub-pipeline
    "SubPipeline",
]
