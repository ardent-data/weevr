"""Target mapping models."""

from typing import Any, Literal

from pydantic import Field, model_validator

from weevr.diagnostics.rules import rule_error
from weevr.model.audit import AuditColumn, AuditEntry
from weevr.model.base import FrozenBase
from weevr.model.connection import table_means_default_connection
from weevr.model.dimension import DimensionConfig
from weevr.model.drift import DriftConfig
from weevr.model.fact import FactConfig
from weevr.model.naming import NamingConfig
from weevr.model.seed import SeedConfig
from weevr.model.storage import StorageConfig
from weevr.model.types import SparkExpr


class ColumnMapping(FrozenBase):
    """Mapping specification for a single target column.

    Cross-field validation:
    - ``expr`` and ``discard=True`` are mutually exclusive.
    - ``on_error`` needs a ``type``.
    """

    expr: SparkExpr | None = Field(
        default=None,
        description="Spark SQL expression to compute this column's value.",
    )
    type: str | None = Field(
        default=None,
        description="Target data type to cast to (e.g. 'string', 'decimal(18,2)').",
    )
    on_error: Literal["abort", "set_null"] = Field(
        default="abort",
        description=(
            "What happens to a value that can't be cast to 'type': 'abort' fails the thread "
            "before any of its rows are written, 'set_null' makes the value null, which "
            "'default' then replaces."
        ),
    )
    default: Any = Field(
        default=None,
        description="Default value when the source column is null.",
    )
    discard: bool = Field(
        default=False,
        description="When True, leave this column out of what is loaded into the target.",
    )

    @model_validator(mode="after")
    def _validate_expr_discard_exclusive(self) -> "ColumnMapping":
        if self.expr is not None and self.discard:
            raise rule_error("C402", "'expr' and 'discard=True' are mutually exclusive")
        return self

    @model_validator(mode="after")
    def _validate_on_error_has_a_type(self) -> "ColumnMapping":
        if "on_error" in self.model_fields_set and self.type is None:
            raise rule_error(
                "C404",
                "'on_error' only applies to a cast, and the column has no 'type'",
                hint="Set 'type', or remove 'on_error'.",
            )
        return self


class Target(FrozenBase):
    """Write destination with column mapping and partitioning configuration."""

    model_config = {"frozen": True, "populate_by_name": True, "extra": "forbid"}

    alias: str | None = Field(
        default=None,
        description="Registered table alias for the target. Required for delta targets.",
    )
    path: str | None = Field(
        default=None,
        description="OneLake path for the target. Alternative to alias.",
    )
    connection: str | None = Field(
        default=None,
        description="Named connection defined at thread, weave, loom, or project level.",
    )
    schema_override: str | None = Field(
        default=None,
        alias="schema",
        description="Schema override within the connection's lakehouse.",
    )
    table: str | None = Field(
        default=None,
        description=(
            "Table name within the connection's lakehouse. Without 'connection', the "
            "'default' connection's (the attached lakehouse unless declared)."
        ),
    )
    mapping_mode: Literal["auto", "explicit"] = Field(
        default="auto",
        description=(
            "Column mapping mode. 'auto' passes all source columns through to a new "
            "table and keeps an existing table's columns (drift.columns: add adds "
            "new ones); 'explicit' requires all output columns to be declared in columns."
        ),
    )
    columns: dict[str, ColumnMapping] | None = Field(
        default=None,
        description="Per-column mapping specifications for the target.",
    )
    partition_by: list[str] | None = Field(
        default=None,
        description="Columns to partition the target table by.",
    )
    audit_columns: dict[str, AuditEntry] | None = Field(
        default=None,
        description=(
            "Inline audit columns, appended after user columns: each name with its Spark SQL "
            "expression, or with a block of 'expr' and 'on_update'."
        ),
    )
    audit_template: list[str] | None = Field(
        default=None,
        description="Named audit templates to apply. Accepts a single string or list.",
    )
    audit_template_inherit: bool = Field(
        default=True,
        description=(
            "Whether to inherit audit templates from parent weave/loom. "
            "Set to False to opt out of cascade."
        ),
    )
    audit_columns_exclude: list[str] | None = Field(
        default=None,
        description="Glob patterns for audit columns to exclude from output.",
    )
    naming: NamingConfig | None = Field(
        default=None,
        description="Naming normalization rules for target columns and table.",
    )
    dimension: DimensionConfig | None = Field(
        default=None,
        description=(
            "Dimension configuration for SCD Type 2 behavior. Mutually exclusive with fact."
        ),
    )
    fact: FactConfig | None = Field(
        default=None,
        description=(
            "Fact table configuration for FK validation. Mutually exclusive with dimension."
        ),
    )
    seed: SeedConfig | None = Field(
        default=None,
        description="Seed rows to insert on first write or when the table is empty.",
    )
    warp: str | Literal[False] | None = Field(
        default=None,
        description=(
            "Warp schema contract reference. A string names an explicit .warp file; "
            "False opts out of auto-discovery; None enables auto-discovery."
        ),
    )
    warp_mode: Literal["auto"] | None = Field(
        default=None,
        description=(
            "Warp generation mode. 'auto' writes/updates the .warp file after each successful run."
        ),
    )
    warp_init: bool = Field(
        default=False,
        description=(
            "When True and a warp exists, create the Delta table from the "
            "effective warp before the first pipeline run."
        ),
    )
    on_warp_violation: Literal["abort", "warn", "ignore"] = Field(
        default="warn",
        description=(
            "What happens when the output breaks its warp contract. 'abort' stops the "
            "thread; 'warn' reports the findings; 'ignore' skips the check."
        ),
    )
    drift: DriftConfig = Field(
        default=DriftConfig(),
        description=(
            "What happens when the output no longer matches the target table, set for each "
            "kind of drift."
        ),
    )
    storage: StorageConfig | None = Field(
        default=None,
        description="Settings of the target's Delta table, such as clustering and properties.",
    )

    allow_variant: bool = Field(
        default=False,
        description=(
            "Whether the target may have variant columns. In Fabric, Direct Lake can't load a "
            "table with one, and the SQL analytics endpoint leaves the column out. "
            "When false, writing one is reported as a warning, and a thread that would add the "
            "first one to an existing table stops."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _table_means_default_connection(cls, data: Any) -> Any:
        """``table:`` without ``connection:`` names the ``default`` connection."""
        return table_means_default_connection(data)

    @model_validator(mode="before")
    @classmethod
    def _normalize_audit_template(cls, data: Any) -> Any:
        if isinstance(data, dict) and isinstance(data.get("audit_template"), str):
            data = {**data, "audit_template": [data["audit_template"]]}
        return data

    def kept_audit_columns(self) -> list[str]:
        """The audit columns that keep their first value when their row is updated."""
        return [
            name
            for name, entry in (self.audit_columns or {}).items()
            if isinstance(entry, AuditColumn) and entry.on_update == "keep"
        ]

    @model_validator(mode="after")
    def _validate_exclude_patterns(self) -> "Target":
        """Validate audit_columns_exclude patterns are non-empty strings."""
        if self.audit_columns_exclude:
            for pattern in self.audit_columns_exclude:
                if not pattern:
                    raise rule_error(
                        "C401", "audit_columns_exclude patterns must be non-empty strings"
                    )
        return self

    @model_validator(mode="after")
    def _validate_alias_or_path(self) -> "Target":
        """Validate that the target has a write destination.

        Accepted combinations: alias, path, or connection + table.
        """
        has_alias_or_path = self.alias is not None or self.path is not None
        has_connection_target = self.connection is not None and self.table is not None
        if not has_alias_or_path and not has_connection_target:
            raise rule_error(
                "C403", "target requires at least one of 'alias', 'path', or 'connection' + 'table'"
            )
        return self

    @model_validator(mode="after")
    def _validate_connection_fields(self) -> "Target":
        """Validate cross-field rules for connection-based targets."""
        if self.connection is not None and self.alias is not None:
            raise rule_error("C402", "'connection' and 'alias' are mutually exclusive")
        if self.connection is not None and self.table is None:
            raise rule_error("C403", "'connection' requires 'table'")
        if self.table is not None and self.connection is None:
            raise rule_error("C403", "'table' requires 'connection'")
        return self

    @model_validator(mode="after")
    def _validate_dimension_fact_exclusive(self) -> "Target":
        """Validate that dimension and fact are mutually exclusive."""
        if self.dimension is not None and self.fact is not None:
            raise rule_error(
                "C402", "'dimension' and 'fact' are mutually exclusive on a single target"
            )
        return self
