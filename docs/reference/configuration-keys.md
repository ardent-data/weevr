# Configuration Keys

This page provides a consolidated reference of every configuration field
across all weevr models. Fields are grouped by the model they belong to.

For YAML syntax and complete examples, see the schema reference pages:
[Thread](yaml-schema/thread.md) | [Weave](yaml-schema/weave.md) | [Loom](yaml-schema/loom.md) | [Project](yaml-schema/project.md)

For how a project is laid out on disk and in Fabric, see
[Project layout](project-layout.md).

```d2
direction: down

data_flow: Data Flow {
  Thread: Thread {
    shape: class
    config_version: str
    sources: "dict[str, Source]"
    "steps": "list[Step]"
    target: Target
  }
  Source: Source {
    shape: class
    type: str
    alias: str
    path: str
    lookup: str
  }
  Target: Target {
    shape: class
    alias: str
    path: str
    mapping_mode: str
  }

  Thread -> Source: "1..*" {style.stroke: "#1976D2"}
  Thread -> Target: "1..1" {style.stroke: "#1976D2"}
}

orchestration: Orchestration {
  Weave: Weave {
    shape: class
    threads: "list[ThreadEntry]"
    lookups: "dict[str, Lookup]"
    pre_steps: "list[HookStep]"
    post_steps: "list[HookStep]"
    variables: "dict[str, VariableSpec]"
    column_sets: "dict[str, ColumnSet]"
  }
  Loom: Loom {
    shape: class
    weaves: "list[WeaveEntry]"
    defaults: dict
    column_sets: "dict[str, ColumnSet]"
  }
  Loom -> Weave: "1..*" {style.stroke: "#7B1FA2"}
  Weave -> data_flow.Thread: "1..*" {style.stroke: "#7B1FA2"}
}

behavior: Behavior {
  WriteConfig: WriteConfig {
    shape: class
    mode: str
    match_keys: "list[str]"
  }
  LoadConfig: LoadConfig {
    shape: class
    mode: str
    watermark_column: str
  }
  KeyConfig: KeyConfig {
    shape: class
    business_key: "list[str]"
    surrogate_key: config
    change_detection: config
  }
  ValidationRule: ValidationRule {
    shape: class
    name: str
    expr: SparkExpr
    on_failure: str
    severity: str
  }
  Export: Export {
    shape: class
    name: str
    type: str
    path: str
    on_failure: str
  }
}

data_flow.Thread -> behavior.WriteConfig: "0..1" {style.stroke: "#388E3C"}
data_flow.Thread -> behavior.LoadConfig: "0..1" {style.stroke: "#388E3C"}
data_flow.Thread -> behavior.KeyConfig: "0..1" {style.stroke: "#388E3C"}
data_flow.Thread -> behavior.ValidationRule: "0..*" {style.stroke: "#388E3C"}
data_flow.Thread -> behavior.Export: "0..*" {style.stroke: "#388E3C"}
```

---

## Option words

Options that say what weevr does use one set of words, and each word means the
same thing everywhere:

| Word | Meaning |
|------|---------|
| `abort` | Stop now. The thread, weave or loom that declares the setting is reported as failed |
| `warn` | Report it and carry on |
| `ignore` | Carry on without reporting it |
| `keep` | Leave the value or column as it is |
| `set_null` | Replace the value with null |
| `quarantine` | Keep the row in the Run Store and load the rest |
| `discard` | Leave a column out of what is loaded into the target |
| `discard_row` | Leave a row out of what is loaded into the target |
| `add` | Add a column to the target table |
| `create` | Create the target table |
| `hard_delete` | Remove a row that is already in the target |
| `soft_delete` | Keep a row that is already in the target and flag it as deleted |
| `abort_weave`, `skip_downstream` | What a failed thread does to the rest of its weave |

- **`on_<event>: <action>`** reads "when this happens, do that":
  `on_duplicate: warn`.
- **An option names what it acts on only when the setting doesn't.**
  `set_null` says what is set; `on_no_match_source: hard_delete` is already about
  rows.
- **`severity`** (`info`, `warn` or `error`) says how bad something is in reports.
  It never decides what happens.
- `drop` removes a column inside `steps:`. It never touches a target table.
- `expr` is always a Spark SQL expression, and `sql` a full statement.

Some settings also have words of their own, such as `version` and `overwrite` for a
dimension's `on_change`.

Names from 1.x are in the
[migration rules](migration-rules.md#14-rename-options-and-keys).

## Project

The project document, `weevr.yaml` (`kind: project`). See
[Project layout](project-layout.md) and the [Project schema](yaml-schema/project.md).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `kind` | `str` | `project` | Document kind |
| `config_version` | `str` | *required* | Schema version identifier |
| `id` | `UUID` | *required* | Project identity, generated once |
| `name` | `str` | *required* | Project name; schema-safe identifier, also the default run-store schema suffix |
| `description` | `str` | `None` | What the project is for |
| `requires_weevr` | `str` | `None` | PEP 440 specifier the installed weevr must satisfy |
| `run_store` | `RunStore` | `None` | Run-store settings; omitted means the container default |
| `params` | `dict[str, ParamSpec]` | `None` | Typed params every loom, weave and thread sees |
| `strict_params` | `bool` | `None` | Enforce the params contract project-wide (`P120`, `P121`) |
| `connections` | `dict[str, OneLakeConnection]` | `None` | Named connections every config sees |
| `audit_templates` | `dict[str, AuditTemplate]` | `None` | Named audit column templates every config sees |
| `defaults` | `dict[str, any]` | `None` | Defaults cascaded into every loom, weave and thread |
| `lookups` | `dict[str, Lookup]` | `None` | Named lookups every config sees |
| `column_sets` | `dict[str, ColumnSet]` | `None` | Named column sets every config sees |
| `telemetry` | `TelemetryConfig` | `None` | Telemetry settings every config sees; the outermost tier |

`variables:` is reserved at the project tier and rejected at load (`C210`).
Each block cascades as in the
[cascade table](../guides/config-resolution.md#cascade-by-key).

### RunStore

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `connection` | `str` | `None` | Connection whose lakehouse holds the run store; looked up in the loaded config, then in `weevr.yaml` |
| `layout` | `str` | `per_project` | `per_project` or `shared` |
| `schema` | `str` | `None` | Shared schema (default `weevr`), or per-project name override |

---

## Thread

The top-level configuration unit for a single data pipeline.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `config_version` | `str` | *required* | Schema version identifier |
| `name` | `str` | `""` | Thread name |
| `qualified_key` | `str` | set by loader | Read-only: the thread file's path relative to the project root |
| `template_ref` | `str` | set by loader | Read-only: the `ref` of the weave entry that loaded this thread |
| `sources` | `dict[str, Source]` | *required* | Named data sources |
| `steps` | `list[Step]` | `[]` | Ordered transformation pipeline |
| `target` | `Target` | *required* | Output destination |
| `write` | `WriteConfig` | `None` | Write mode and merge settings |
| `keys` | `KeyConfig` | `None` | Key management configuration |
| `validations` | `list[ValidationRule]` | `None` | Pre-write data quality rules |
| `assertions` | `list[Assertion]` | `None` | Post-execution assertions |
| `load` | `LoadConfig` | `None` | Incremental load settings |
| `tags` | `list[str]` | `None` | Free-form tags |
| `params` | `dict[str, ParamSpec]` | `None` | Parameter declarations |
| `strict_params` | `bool` | `None` | Make `P120` and `P113` errors for references in this config and below (nearest setting wins, unset inherits). `P121` follows only the loaded config's setting. See [Params](../guides/params.md#strict-params). |
| `defaults` | `dict[str, Any]` | `None` | Inherited defaults |
| `on_failure` | `"abort_weave" \| "skip_downstream"` | `"abort_weave"` | What this thread's failure does to the rest of its weave |
| `execution` | `ExecutionConfig` | `None` | Declared but not applied at thread scope (warned) |
| `telemetry` | `TelemetryConfig` | `None` | Telemetry settings, applied when the thread is the config you run. Inside a weave, its sinks are not added and they and its other keys warn `C494` |
| `cache` | `bool` | `None` | Cache DataFrame before writing |
| `exports` | `list[Export]` | `None` | Secondary output destinations |
| `lookups` | `dict[str, Lookup]` | `None` | Thread-level lookup definitions |
| `column_sets` | `dict[str, ColumnSet]` | `None` | Thread-level column set definitions |
| `variables` | `dict[str, VariableSpec]` | `None` | Thread-level variable declarations |
| `pre_steps` | `list[HookStep]` | `None` | Hook steps run before thread execution |
| `post_steps` | `list[HookStep]` | `None` | Hook steps run after thread execution |
| `audit_templates` | `dict[str, AuditTemplate]` | `None` | Named audit column templates available to all targets |
| `connections` | `dict[str, OneLakeConnection]` | `None` | Named connection definitions |
| `with` | `dict[str, SubPipeline]` | `None` | Named sub-pipelines (CTEs) resolved before main steps |

---

## Export

A named secondary output destination for thread data. Exports write the
same post-mapping, audit-injected DataFrame as the primary target.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | *required* | Unique identifier (valid Python identifier) |
| `description` | `str` | `None` | Human-readable label shown in `explain()` |
| `type` | `str` | *required* | Output format: `delta`, `parquet`, `csv`, `json`, `orc` |
| `path` | `str` | `None` | OneLake path. Supports context variables. |
| `alias` | `str` | `None` | Metastore alias. Delta type only. |
| `connection` | `str` | `None` | Name of a connection declared in `connections:`. Delta type only; requires `table`. |
| `schema` | `str` | `None` | Schema override within the connection's lakehouse |
| `table` | `str` | `None` | Table name within the connection's lakehouse; without `connection`, the `default` connection's |
| `mode` | `str` | `"overwrite"` | Write mode (only `overwrite` in v1) |
| `partition_by` | `list[str]` | `None` | Partition columns (independent of primary target) |
| `on_failure` | `str` | `"warn"` | `abort` fails the thread; `warn` logs and continues |
| `enabled` | `bool` | `True` | Set to `false` to skip the export, whether declared here or inherited |
| `options` | `dict[str, str]` | `None` | Format-specific Spark DataFrameWriter options |

When an export is enabled, exactly one destination must be set: `path`,
`alias`, or `connection` with `table`.

**Related:** [Exports guide](../guides/exports.md)

---

## AuditTemplate

A named set of audit columns defined under `audit_templates` at loom, weave,
or thread level. Each template maps column names to entries,
written either flat or nested under `columns`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `columns` | `dict[str, str \| AuditColumn]` | required (nested form) | Column name to its entry |

```yaml
audit_templates:
  # Flat form
  lineage:
    _source_system: "${param.source_system}"
    _load_ts: "current_timestamp()"
    _run_id: "${param.run_id}"
  # Nested form, equivalent
  load_info:
    columns:
      _load_ts: "current_timestamp()"
```

A template with a `columns` key is read as the nested form, so a flat template
cannot define an audit column named `columns`; use the nested form for that.

An entry is an expression, or an `AuditColumn` block:

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `expr` | `str` | required | Spark SQL expression |
| `on_update` | `"update" \| "keep"` | `"update"` | When the row is updated: evaluate again, or keep the stored value |

Templates are referenced by name in `target.audit_template`. The built-in
presets `fabric` and `minimal` do not require a declaration.

**Related:** [Audit Templates guide](../guides/audit-templates.md)

---

## Source

A data source declaration referenced by alias within a thread.
A source is a direct data reference (with `type`), a lookup
reference (with `lookup`), a connection-based reference (with
`connection` + `table`), or a generated sequence (with `type`
set to `date_sequence` or `int_sequence`).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `str` | conditional | Source type: `delta`, `csv`, `json`, `parquet`, `date_sequence`, `int_sequence`. Required when neither `lookup` nor `connection` is set. Any other value fails config load. |
| `lookup` | `str` | `None` | Lookup name (thread-, weave-, or loom-level). Mutually exclusive with `type`. |
| `alias` | `str` | `None` | Table alias (required for `delta` without `connection`). Mutually exclusive with `connection`. |
| `path` | `str` | `None` | File path (required for file-based types) |
| `options` | `dict[str, Any]` | `{}` | Spark reader options |
| `dedup` | `DedupConfig` | `None` | Post-read deduplication |
| `connection` | `str` | `None` | Named connection reference. Requires `table`. Delta only: omit `type` or set it to `delta`. |
| `schema` | `str` | `None` | Schema override within the connection's lakehouse |
| `table` | `str` | `None` | Table name (required when `connection` is set); alone, a table in the `default` connection |
| `start` | `str \| int` | `None` | Range start, inclusive (required for generated types) |
| `end` | `str \| int` | `None` | Range end, inclusive (required for generated types) |
| `column` | `str` | `None` | Output column name (required for generated types) |
| `step` | `str \| int` | `None` | Step interval: `day`/`week`/`month`/`year` for dates, positive int for `int_sequence` |

### DedupConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `keys` | `list[str]` | *required* | Deduplication grouping columns |
| `order_by` | `str` | `None` | Sort expression for row selection. On the primary (first) source of an `incremental_watermark` thread it must be `"<watermark_column> DESC"`; leaving it unset fails the config load. A primary source of a `cdc` thread can't set `dedup`. |

---

## Target

Write destination with column mapping and partitioning.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `alias` | `str` | `None` | Lakehouse table alias |
| `path` | `str` | `None` | File path for file-based targets |
| `connection` | `str` | `None` | Named connection reference. Requires `table`. Mutually exclusive with `alias`. |
| `schema` | `str` | `None` | Schema override within the connection's lakehouse |
| `table` | `str` | `None` | Table name within the connection's lakehouse. Without `connection`, the `default` connection's. |
| `mapping_mode` | `"auto" \| "explicit"` | `"auto"` | Column mapping strategy. `auto` passes every column to a new table and keeps an existing table's columns (`drift.columns: add` adds new ones) |
| `columns` | `dict[str, ColumnMapping]` | `None` | Per-column mapping |
| `partition_by` | `list[str]` | `None` | Partition columns |
| `audit_columns` | `dict[str, str \| AuditColumn]` | `None` | Audit columns: each name with its expression, or with a block of `expr` and `on_update` |
| `audit_template` | `str \| list[str]` | `None` | Template name(s) to apply. Accepts built-in presets (`fabric`, `minimal`) or user-defined names. |
| `audit_template_inherit` | `bool` | `True` | When `False`, suppresses inherited `audit_template` from parent levels |
| `audit_columns_exclude` | `list[str]` | `None` | Column names or glob patterns excluded from the resolved template set |
| `naming` | `NamingConfig` | `None` | Naming normalization |
| `warp` | `str \| false \| null` | `null` | Warp reference, opt-out, or auto-discover |
| `warp_mode` | `"auto" \| null` | `null` | Auto-generate warp after write |
| `warp_init` | `bool` | `false` | Pre-initialize table from warp |
| `on_warp_violation` | `"abort" \| "warn" \| "ignore"` | `"warn"` | What happens when the output breaks its warp |
| `allow_variant` | `bool` | `false` | Whether the target may have `variant` columns. In Fabric, Direct Lake can't load a table with one. See [Variant columns](../guides/semi-structured-data.md#variant-columns-in-a-table) |
| `drift.tables` | `"create" \| "abort"` | `"create"` | What happens when the target table doesn't exist. See [Schema Drift](../guides/schema-drift.md) |
| `drift.columns` | `"discard" \| "add" \| "abort"` | `"discard"` | What happens to a new output column |
| `drift.data_type` | `"abort" \| "widen" \| "set_null" \| "quarantine" \| "discard_row"` | `"abort"` | What happens to a type the target column can't hold without loss |
| `storage.cluster_by` | `list[str]` | `None` | Columns for liquid clustering. Excludes `partition_by`. See [Table Storage](../guides/table-storage.md) |
| `storage.deletion_vectors` | `bool` | `None` | Mark deleted rows instead of rewriting their files |
| `storage.optimize_write` | `bool` | `None` | Write fewer, larger files |
| `storage.auto_compact` | `bool` | `None` | Compact small files after a write |
| `storage.v_order` | `bool` | `None` | Write files in V-Order |
| `storage.properties` | `dict[str, str]` | `None` | Other Delta table properties |
| `storage.reconcile` | `bool` | `false` | Alter an existing table to match |
| `dimension` | `DimensionConfig` | `None` | SCD Type 2 behavior. Mutually exclusive with `fact`. See [thread schema: target.dimension](yaml-schema/thread.md#targetdimension-dimensionconfig). |
| `fact` | `FactConfig` | `None` | Fact table FK validation. Mutually exclusive with `dimension`. See [thread schema: target.fact](yaml-schema/thread.md#targetfact-factconfig). |
| `seed` | `SeedConfig` | `None` | Static seed rows inserted on initial load. See [thread schema: target.seed](yaml-schema/thread.md#targetseed-seedconfig). |

### ColumnMapping

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `expr` | `SparkExpr` | `None` | Expression for column value (mutually exclusive with `discard`) |
| `type` | `str` | `None` | Target data type for casting |
| `on_error` | `"abort" \| "set_null"` | `"abort"` | What happens to a value that can't be cast to `type`: stop the thread, or make it null, which `default` then replaces. Only valid with `type` |
| `default` | `Any` | `None` | Default when source is null |
| `discard` | `bool` | `False` | Leave this column out of the load (mutually exclusive with `expr`) |

---

## WriteConfig

Write mode and merge behavior for the target.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `mode` | `"overwrite" \| "append" \| "merge"` | `"overwrite"` | Write strategy |
| `match_keys` | `list[str]` | `None` | Merge match keys (required for `merge` mode); a batch that repeats a key fails before the write |
| `on_match` | `"update" \| "ignore"` | `"update"` | Action when source row matches target |
| `on_no_match_target` | `"insert" \| "ignore"` | `"insert"` | Action for new source rows |
| `on_no_match_source` | `"hard_delete" \| "soft_delete" \| "ignore"` | `"ignore"` | Action for missing source rows. `hard_delete` and `soft_delete` need `load.mode: full`, or `incremental_parameter` with a `scope`, and [no rule that quarantines](../how-to/add-validation-rules.md#not-with-deletes) |
| `update_when` | `"columns_differ" \| "hash_differs" \| "always"` | `"columns_differ"` | When a matched row is updated: a column other than an audit column would change, the `keys.change_detection` hash differs, or always. See [When a matched row is updated](../concepts/execution-modes.md#when-a-matched-row-is-updated) |
| `update_rules` | `UpdateRules` | `None` | How single columns of an updated row change |
| `soft_delete_column` | `str` | `None` | Column for soft delete flag (required for `soft_delete`) |
| `soft_delete_value` | `bool` | `True` | Value written to the soft delete column when a row is soft-deleted |
| `soft_delete_active_value` | `bool` | `None` | Value written to the soft delete column for active (non-deleted) rows |
| `scope` | `WriteScope` | `None` | The part of the target the run owns. Set on a thread, not in `defaults` |

### WriteScope

What an overwrite replaces, or `on_no_match_source` acts on. Exactly one field is set. See
[Limit a write to a part of the table](../concepts/execution-modes.md#limit-a-write-to-a-part-of-the-table).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `columns` | `list[str]` | `None` | The rows that hold one of the batch's combinations of these columns' values |
| `where` | `str` | `None` | The rows that meet this Spark SQL condition; every batch row has to meet it |

### UpdateRules

Each field lists columns; one of them can be `"*"`, for every column no other rule
names. See [Rules for single columns](../concepts/execution-modes.md#rules-for-single-columns).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `never` | `list[str] \| "*"` | `None` | Keep the stored value |
| `set_once` | `list[str] \| "*"` | `None` | Take the new value only while the stored one is null |
| `max` | `list[str] \| "*"` | `None` | Keep the greater value; a null never wins |
| `min` | `list[str] \| "*"` | `None` | Keep the smaller value; a null never wins |
| `ignore_nulls` | `list[str] \| "*"` | `None` | Keep the stored value when the new one is null |

---

## LoadConfig

Incremental load mode and watermark tracking.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `mode` | `"full" \| "incremental_watermark" \| "incremental_parameter" \| "cdc"` | `"full"` | Load strategy |
| `watermark_column` | `str` | `None` | Column for watermark comparison. Required for `incremental_watermark`; required for generic `cdc` mappings that declare `update_value` or `delete_value` (orders same-key changes; insert-only mappings exempt; checked at the end of the load); rejected when `cdc.preset` is `"delta_cdf"`. |
| `watermark_type` | `"timestamp" \| "date" \| "int" \| "long"` | `None` | Watermark column data type. Required for `incremental_watermark`, and in `cdc` mode whenever `watermark_column` is set. |
| `watermark_inclusive` | `bool` | `False` | Include rows equal to last watermark |
| `watermark_store` | `WatermarkStoreConfig` | `None` | Watermark persistence backend |
| `cdc` | `CdcConfig` | `None` | CDC configuration |
| `watermark_format` | `str` | `None` | Spark `DateTimeFormatter` pattern used to parse a string-typed `watermark_column`. Only valid with `watermark_type` of `"timestamp"` or `"date"`. |

Cross-field rules enforced at parse time:

- `mode == "incremental_watermark"` requires `watermark_column` and
  `watermark_type`
- `mode == "cdc"` requires `cdc` config
- `mode == "cdc"` with `cdc.preset == "delta_cdf"` rejects `watermark_column`
  (CDF uses commit-version tracking automatically)
- `mode == "cdc"` with `cdc.operation_column` (generic CDC) may compose
  with `watermark_column` to narrow the read window for append-only CDC
  history tables; `watermark_type` is required whenever `watermark_column`
  is set in cdc mode
- `watermark_format` requires `watermark_column` and requires
  `watermark_type` to be `"timestamp"` or `"date"`
- a `cdc` block is only valid when `mode == "cdc"`
- `mode == "incremental_watermark"` with a `dedup` on the primary (first)
  source requires `dedup.order_by` to be `"<watermark_column> DESC"`
- `mode == "cdc"` rejects a `dedup` on the primary (first) source (the merge
  keeps the latest change per key) and rejects `target.dimension`

Cross-field rules checked at the end of the load, on every thread after
loom and weave defaults apply (a `ConfigError` naming the thread, from
`load_config`, `load_resolved`, and every `Context` mode):

- `mode == "cdc"` requires `write.mode: merge`
- `mode == "cdc"` with a generic mapping that sets `update_value` or
  `delete_value` requires `watermark_column`
- `mode == "incremental_watermark"` requires `write.mode` of `append` or
  `merge`; the default `overwrite` is rejected

### WatermarkStoreConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `"table_properties" \| "metadata_table"` | `"table_properties"` | Storage backend |
| `table_path` | `str` | `None` | Path for metadata table (required for `metadata_table`) |

### CdcConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `preset` | `"delta_cdf"` | `None` | CDC preset (mutually exclusive with `operation_column`) |
| `operation_column` | `str` | `None` | Operation type column (mutually exclusive with `preset`) |
| `insert_value` | `str` | `None` | Value indicating insert |
| `update_value` | `str` | `None` | Value indicating update |
| `delete_value` | `str` | `None` | Value indicating delete |
| `on_delete` | `"hard_delete" \| "soft_delete"` | `"hard_delete"` | Delete handling strategy; with `soft_delete`, a key that comes back (insert or update) restores its row |

---

## KeyConfig

Business key, generated keys, change detection, and hash encoding settings.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `business_key` | `list[str]` | `None` | Natural business key columns |
| `surrogate_key` | `GeneratedKey` | `None` | The thread's surrogate key. `columns` defaults to `business_key`. |
| `additional_keys` | `dict[str, GeneratedKey]` | `None` | Other generated key columns by name; an entry without `name` outputs to its map key |
| `change_detection` | `ChangeDetectionConfig` | `None` | Change detection hash |
| `hash_encoding` | `"canonical" \| "legacy"` | `"canonical"` | How hash inputs are encoded. `legacy` keeps 1.x key values. See [Hash encoding](yaml-schema/thread.md#hash-encoding). |

### GeneratedKey

One model for every generated key column: `keys.surrogate_key`,
`keys.additional_keys`, `dimension.surrogate_key`, `dimension.additional_keys`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | `None` | Output column name. Required for a surrogate key; an `additional_keys` entry defaults to its map key. |
| `algorithm` | `"sha256" \| "sha1" \| "sha384" \| "sha512" \| "md5" \| "xxhash64" \| "crc32" \| "murmur3" \| "concat" \| "copy" \| "none"` | `"sha256"` | Derivation strategy. `none` only on `dimension.surrogate_key`. See [keys.surrogate_key](yaml-schema/thread.md#keyssurrogate_key). |
| `columns` | `list[str]` | `None` | Input columns; defaults to the block's `business_key`. Not allowed with `none`. |
| `separator` | `str` | `None` | Text between `concat` values. Required for `concat`, not allowed otherwise. |
| `output` | `"native" \| "string"` | `"native"` | Output type for integer-returning algorithms (xxhash64, crc32, murmur3) and `copy`. `native` keeps the algorithm's type, or for `copy` the type the target stores the column as; `string` casts to StringType. |

### ChangeDetectionConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | *required* | Output column name |
| `columns` | `list[str]` | *required* | Columns included in the hash |
| `algorithm` | `"xxhash64" \| "sha1" \| "sha256" \| "sha384" \| "sha512" \| "md5" \| "crc32" \| "murmur3"` | `"md5"` | Hash algorithm |
| `output` | `"native" \| "string"` | `"native"` | Output type for integer-returning algorithms. `native` preserves the return type; `string` casts to StringType. |

---

## ValidationRule

Pre-write data quality rules.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | *required* | Rule name |
| `expr` | `SparkExpr` | *required* | Spark SQL boolean expression |
| `on_failure` | `"warn" \| "quarantine" \| "abort"` | `"quarantine"` | What happens when rows fail. `quarantine` [can't be combined with unmatched-row deletes](../how-to/add-validation-rules.md#not-with-deletes) |
| `severity` | `"info" \| "warn" \| "error"` | follows `on_failure` | How a failure is reported: `warn` for warn, else `error` when unset |

---

## Assertion

Post-execution assertions on the target dataset.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `"row_count" \| "column_not_null" \| "unique" \| "expression" \| "fk_sentinel_rate"` | *required* | Assertion type |
| `severity` | `"info" \| "warn" \| "error"` | `"warn"` | How a failure is reported; an assertion never stops its thread |
| `columns` | `list[str]` | `None` | Columns for `column_not_null`, `unique`, and `fk_sentinel_rate` |
| `column` | `str` | `None` | Single FK column for `fk_sentinel_rate` (mutually exclusive with `columns`) |
| `min` | `int` | `None` | Minimum for `row_count` |
| `max` | `int` | `None` | Maximum for `row_count` |
| `expr` | `SparkExpr` | `None` | Expression for `expression` type |
| `sentinel` | `int \| str` | `None` | Single sentinel value for `fk_sentinel_rate` (mutually exclusive with `sentinels`) |
| `sentinels` | `dict[str, SentinelGroup]` | `None` | Named sentinel groups for `fk_sentinel_rate` (mutually exclusive with `sentinel`) |
| `max_rate` | `float` | `None` | Maximum acceptable sentinel rate (0.0-1.0) for `fk_sentinel_rate` |
| `message` | `str` | `None` | Custom failure message for `fk_sentinel_rate` |

---

## ExecutionConfig

Runtime settings, declared on the top-level `execution:` block of a loom
or weave. Loom and weave blocks merge field-level (explicitly set weave
fields win). Thread-scoped declarations are not applied. See the
[Execution Settings guide](../guides/execution-settings.md).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_parallel_threads` | `int >= 1` | `None` | Cap on concurrently executing threads per weave group. Unset means unbounded. |
| `capture_samples` | `bool` | `false` | Capture 10-row output/quarantine samples at write time. Preview always samples. |

`execution.log_level` and `execution.trace` were renamed to
`telemetry.level` and `telemetry.spans`; the old keys fail with `C112`.

---

## TelemetryConfig

The `telemetry:` block of a project, loom, weave or thread. `sinks`
merge by name across tiers (a nearer tier's sink of the same name
replaces the outer one) and apply from the config you run only; every
other key takes the nearest tier that sets it. See [The telemetry block](../guides/observability.md#the-telemetry-block).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `sinks` | `dict[str, SinkDeclaration]` | `None` | Named telemetry sinks |
| `level` | `"minimal" \| "standard" \| "verbose" \| "debug"` | `"standard"` | Console (notebook cell) log level. `WEEVR_LOG_LEVEL` and the deprecated `Context(log_level=...)` override it |
| `spans` | `bool` | `True` | Keep execution spans in the run's result. Off, records still stream to the sinks |
| `spark_conf` | `list[str]` | `None` | Spark settings recorded with each run, beyond the curated set |
| `spark_conf_dump` | `bool` | `False` | Record every Spark setting with each run, redacted. The `debug` level records them too |
| `user_identity` | `bool` | `True` | Record the running user with each run |
| `redact` | `bool` | `True` | Mask secrets in telemetry output. `false` warns `E123` once per run |
| `defaults` | `bool` | `True` | Keep the invocation's default sinks beside the declared ones |
| `step_rows` | `bool` | `False` | Count each pipeline step's rows in and out. Unset, the `verbose` and `debug` levels count them; an explicit value wins over the level. Unreliable with the Native Execution Engine on Delta writes |

A run applies `level` and `spans` per weave, and `redact`,
`user_identity`, `spark_conf`, `spark_conf_dump`, `defaults` and
`step_rows` from the config it runs only; a setting declared where it can't apply warns
`C494`.

### SinkDeclaration

One `telemetry.sinks` entry, chosen by `type`. Unknown keys are
rejected; a missing `type` fails with `C101`, an unknown one with
`C103`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `"cell" \| "stdout" \| "log4j" \| "file" \| "run_store" \| "delta" \| "eventhouse" \| "otlp"` | *required* | Sink type |
| `level` | `"minimal" \| "standard" \| "verbose" \| "debug"` | `None` | Lowest level of record the sink receives; unset means the sink's own default (`telemetry.level` for `cell`, `standard` otherwise) |
| `path` | `str` | `None` | `file` only: folder the run files are written under; unset means the Run Store's |
| `table` | `str` | *required* for `delta` | `delta` only: a metastore table name (`schema.table`) or a Delta path. Created if absent; never a Target of the run |
| `uri` | `str` | *required* for `eventhouse` | `eventhouse` only: the KQL database's Query URI (`https://...`) |
| `database` | `str` | *required* for `eventhouse` | `eventhouse` only: the KQL database's name |
| `records_table` | `str` | `weevr_records` | `eventhouse` only: table the records are written to; created if absent |
| `spans_table` | `str` | `weevr_spans` | `eventhouse` only: table the spans are written to; created if absent |
| `endpoint` | `str` | `None` | `otlp` only: base URL of the OTLP/HTTP receiver (`/v1/traces` and `/v1/logs` are appended); unset means the `OTEL_EXPORTER_OTLP_*` environment variables |
| `traces_endpoint` | `str` | `None` | `otlp` only: full URL spans are sent to, in place of `endpoint`'s `/v1/traces` |
| `logs_endpoint` | `str` | `None` | `otlp` only: full URL records are sent to, in place of `endpoint`'s `/v1/logs` |

---

## ParamSpec

Typed parameter declaration. How values bind and how each `type` coerces
them is in the [Params guide](../guides/params.md#type-coercion).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | *required* | Parameter name |
| `type` | `str` | *required* | Data type: `string`, `int`, `float`, `bool`, `date`, `timestamp`, `list[string]` |
| `required` | `bool` | `True` | Whether the parameter must have a value; with no `default` and nothing supplied, the load fails with `P101` |
| `default` | `Any` | `None` | Default value, coerced to `type`; the nearest declaration's default wins |
| `description` | `str` | `""` | Human-readable description |

---

## NamingConfig

Column and table naming normalization. Cascades through
loom/weave/thread/target.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `columns` | `NamingPattern` | `None` | Column naming pattern |
| `tables` | `NamingPattern` | `None` | Table naming pattern |
| `exclude` | `list[str]` | `[]` | Names or patterns excluded from normalization |
| `on_collision` | `Literal["suffix", "abort"]` | `"abort"` | Duplicate name handling for the final column names, after normalization and reserved word protection. `"suffix"` keeps the first column in source order and gives later ones the lowest free `_2`, `_3`, ... |
| `reserved_words` | `ReservedWordConfig` | `None` | Reserved word protection config |

Supported `NamingPattern` values: `snake_case`, `camelCase`,
`PascalCase`, `UPPER_SNAKE_CASE`, `Title_Snake_Case`, `Title Case`,
`lowercase`, `UPPERCASE`, `kebab-case`, `none`.

### ReservedWordConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `strategy` | `Literal[7 values]` | `"quote"` | How to handle reserved words |
| `prefix` | `str` | `"_"` | Prefix when strategy is `prefix` |
| `suffix` | `str` | `"_col"` | Suffix when strategy is `suffix` |
| `rename_map` | `dict[str, str]` | `None` | Explicit collision map for `rename` |
| `fallback` | `Literal[6 values]` | `"quote"` | Fallback for unmapped `rename` collisions |
| `preset` | `str \| list` | `None` | Built-in word list presets |
| `extend` | `list[str]` | `[]` | Extra words to treat as reserved |
| `exclude` | `list[str]` | `[]` | Words to remove from check |

#### Strategies

| Strategy | Behavior |
|----------|----------|
| `quote` | Keep name as-is; Spark backtick-quotes in SQL |
| `prefix` | Prepend `prefix` to colliding names |
| `suffix` | Append `suffix` to colliding names |
| `abort` | Stop the thread with a `ConfigError` listing all collisions |
| `rename` | Apply `rename_map`; unmapped use `fallback` |
| `revert` | Discard the rename, keep pre-normalization name |
| `discard` | Leave out colliding columns (not valid for tables) |

The `discard` strategy is not valid for table names — neither as a
direct `strategy` nor as a `fallback`. Both raise `ConfigError`
at runtime in `normalize_table_name`.

#### Presets

The `preset` field selects one or more built-in reserved word
lists. When omitted, the ANSI SQL list is used as the default.
Specifying any preset replaces that default — to include ANSI
words alongside other presets, list `ansi` explicitly.

A single string is accepted as shorthand for a one-element list.

| Preset | Description |
|--------|-------------|
| `ansi` | ANSI SQL reserved keywords (~80 words) |
| `dax` | DAX reserved words for Power BI semantic models |
| `m` | M language (Power Query) reserved words |
| `powerbi` | Convenience alias — expands to `dax` + `m` |
| `tsql` | T-SQL reserved keywords for SQL endpoints |

Each preset is self-contained: `preset: [tsql]` alone gives
full T-SQL protection without needing to add `ansi`.

```yaml
# Default (no preset = ANSI):
reserved_words:
  strategy: prefix

# Suffix — append string to collisions:
reserved_words:
  strategy: suffix
  suffix: "_col"       # order -> order_col

# Explicit rename map with fallback:
reserved_words:
  strategy: rename
  rename_map:
    order: order_name
    select: select_col
  fallback: abort      # unmapped collisions stop the thread

# Revert — keep original name on collision:
reserved_words:
  strategy: revert

# Discard — leave out colliding columns:
reserved_words:
  strategy: discard

# Power BI convenience alias (= dax + m):
reserved_words:
  preset: powerbi
  strategy: prefix

# Multi-engine (ANSI + DAX + T-SQL):
reserved_words:
  preset: [ansi, dax, tsql]
  strategy: prefix
  extend: [fiscal_year]
  exclude: [by]
```

`extend` and `exclude` compose on top of the resolved preset
union, adding or removing individual words.

---

## Weave

A collection of threads with shared lookups, hooks, and defaults.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `config_version` | `str` | *required* | Schema version identifier |
| `name` | `str` | `""` | Weave name |
| `qualified_key` | `str` | set by loader | Read-only: the weave file's path relative to the project root, or the name of an inline weave |
| `threads` | `list[ThreadEntry]` | *required* | Thread references |
| `lookups` | `dict[str, Lookup]` | `None` | Named lookup sources shared across threads |
| `variables` | `dict[str, VariableSpec]` | `None` | Weave-scoped typed variables |
| `pre_steps` | `list[HookStep]` | `None` | Hook steps run before threads |
| `post_steps` | `list[HookStep]` | `None` | Hook steps run after threads |
| `defaults` | `dict[str, Any]` | `None` | Default values cascaded to threads |
| `params` | `dict[str, ParamSpec]` | `None` | Parameter declarations |
| `strict_params` | `bool` | `None` | Make `P120` and `P113` errors for references in this config and below (nearest setting wins, unset inherits). `P121` follows only the loaded config's setting. See [Params](../guides/params.md#strict-params). |
| `execution` | `ExecutionConfig` | `None` | Runtime settings; field-level merge with the loom block |
| `telemetry` | `TelemetryConfig` | `None` | Telemetry settings. Under a loom, `level` and `spans` apply to the weave; its sinks are not added, and they and the run-wide keys warn `C494` |
| `naming` | `NamingConfig` | `None` | Naming normalization cascaded to threads |
| `column_sets` | `dict[str, ColumnSet]` | `None` | Named column sets for bulk rename |
| `audit_templates` | `dict[str, AuditTemplate]` | `None` | Named audit column templates cascaded to threads |
| `connections` | `dict[str, OneLakeConnection]` | `None` | Named connection definitions cascaded to threads |

### ThreadEntry

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | `""` | Thread name (required for inline definitions) |
| `ref` | `str` | `None` | Path to an external `.thread` file |
| `as` | `str` | `None` | Alias overriding the thread's effective name. Required when the same `ref` appears more than once. |
| `params` | `dict[str, Any]` | `None` | On a `ref:` entry, values pinned for the thread under `${param.x}`; resolved in the weave's scope, they beat runtime params. On an inline thread, its own `ParamSpec` declarations. See [Params](../guides/params.md#pins). |
| `dependencies` | `list[str]` | `None` | Explicit upstream thread names |
| `condition` | `ConditionSpec` | `None` | Conditional execution gate |

### ConditionSpec

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `when` | `str` | *required* | Condition expression. Supports `${param.x}` references, `table_exists()`, `table_empty()`, `row_count()`, and boolean operators. See [Condition expressions](yaml-schema/weave.md#condition-expressions). |

---

## Loom

Deployment unit grouping one or more weaves.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `config_version` | `str` | *required* | Schema version identifier |
| `name` | `str` | `""` | Loom name |
| `qualified_key` | `str` | set by loader | Read-only: the loom file's path relative to the project root |
| `weaves` | `list[WeaveEntry]` | *required* | Weave references |
| `defaults` | `dict[str, Any]` | `None` | Default values cascaded to weaves and threads |
| `params` | `dict[str, ParamSpec]` | `None` | Parameter declarations |
| `strict_params` | `bool` | `None` | Make `P120` and `P113` errors for references in this config and below (nearest setting wins, unset inherits). `P121` follows only the loaded config's setting. See [Params](../guides/params.md#strict-params). |
| `execution` | `ExecutionConfig` | `None` | Runtime settings; weave blocks override field-level |
| `telemetry` | `TelemetryConfig` | `None` | Telemetry settings for the run |
| `naming` | `NamingConfig` | `None` | Naming normalization cascaded down |
| `column_sets` | `dict[str, ColumnSet]` | `None` | Named column sets cascaded to weaves |
| `lookups` | `dict[str, Lookup]` | `None` | Loom-level lookup definitions cascaded to weaves |
| `variables` | `dict[str, VariableSpec]` | `None` | Loom-level variable declarations |
| `pre_steps` | `list[HookStep]` | `None` | Hook steps run before any weave executes |
| `post_steps` | `list[HookStep]` | `None` | Hook steps run after all weaves complete |
| `audit_templates` | `dict[str, AuditTemplate]` | `None` | Named audit column templates cascaded to weaves and threads |
| `connections` | `dict[str, OneLakeConnection]` | `None` | Named connection definitions cascaded to weaves and threads |

### WeaveEntry

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | `""` | Weave name (required for inline definitions) |
| `ref` | `str` | `None` | Path to an external `.weave` file |
| `params` | `dict[str, Any]` | `None` | On a `ref:` entry, values pinned for the weave and every thread under it; resolved in the loom's scope, they beat runtime params. On an inline weave, its own `ParamSpec` declarations. See [Params](../guides/params.md#pins). |
| `condition` | `ConditionSpec` | `None` | Conditional execution gate |

---

## OneLakeConnection

Named connection declaration for Fabric OneLake sources and targets.
Declared in the `connections:` block at project, loom, weave, or thread level
and cascaded through the standard merge rules.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `Literal["onelake"]` | *required* | Connection type identifier. Only `onelake` is supported. |
| `workspace` | `str` | *required* | Workspace name or GUID; the same form as `lakehouse` |
| `lakehouse` | `str` | *required* | Lakehouse name or GUID; a name resolves to `<name>.Lakehouse` |
| `default_schema` | `str` | `None` | Default schema applied to tables in this connection when none is set |

`workspace` and `lakehouse` both accept `${param.*}` references to declared
params, and the `${fabric.*}` runtime context (`${fabric.workspace_id}`,
`${fabric.lakehouse_id}`) when running in Fabric, so one declaration can serve
multiple environments. `default` is a reserved name: every run has a connection
called `default` (the attached lakehouse) unless a tier declares one. See the
[Connections guide](../guides/connections.md).

---

## ColumnSet

Named column mapping sourced from Delta, YAML, or runtime parameters.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `source` | `ColumnSetSource` | `None` | External source definition |
| `param` | `str` | `None` | Runtime parameter name (mutually exclusive with `source`) |
| `on_unmapped` | `Literal["keep", "abort"]` | `"keep"` | Behavior for unmapped DataFrame columns |
| `on_extra` | `Literal["ignore", "warn", "abort"]` | `"ignore"` | Behavior for extra mapping keys |
| `on_failure` | `Literal["abort", "warn", "ignore"]` | `"abort"` | Behavior on source read failure |

### ColumnSetSource

A `delta` source can be addressed two ways: by registered table alias
(default Spark catalog) or by named connection plus table (resolves
through the lakehouse referenced by a `connections:` entry on the
project, loom or weave). The two modes are mutually exclusive.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `Literal["delta", "yaml"]` | *required* | Source type |
| `alias` | `str` | `None` | Registered table alias. One of `alias`, `connection` or `table` alone is required when `type="delta"`. Mutually exclusive with `connection`. |
| `path` | `str` | `None` | File path to the YAML mapping file. Required when `type="yaml"`. |
| `connection` | `str` | `None` | Reference to a named connection defined at the project, loom, or weave level. Only valid for `type="delta"`. Mutually exclusive with `alias`. |
| `schema` | `str` | `None` | Schema name within the connection's lakehouse. Only valid alongside `connection`. |
| `table` | `str` | `None` | Table name within the connection's lakehouse. Required when `connection` is set; alone, the `default` connection's. |
| `from_column` | `str` | `"source_name"` | Column containing raw names |
| `to_column` | `str` | `"target_name"` | Column containing target names |
| `filter` | `str` | `None` | SQL WHERE expression applied before collecting mappings |

---

## Lookup

A named data definition declared at project, loom, weave, or thread level and referenced
by threads via `source.lookup`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `source` | `Source` | *required* | Source definition for the lookup data |
| `materialize` | `bool` | `False` | Pre-read and cache/broadcast before thread execution |
| `strategy` | `"broadcast" \| "cache"` | `"cache"` | Materialization strategy |
| `key` | `list[str]` | `None` | Join key columns for narrow projection |
| `values` | `list[str]` | `None` | Payload columns to retain (requires `key`) |
| `filter` | `str` | `None` | SQL WHERE expression applied before projection |
| `unique_key` | `bool` | `False` | Validate key uniqueness after filtering |
| `on_failure` | `"abort" \| "warn"` | `"abort"` | Behavior on duplicate keys (only valid when `unique_key` is true) |

---

## HookStep

Discriminated union of hook step types, dispatched on the `type` field.
Used in `pre_steps` and `post_steps` at loom, weave, or thread level.

### QualityGateStep

One model per `check`. All of them take:

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `"quality_gate"` | *required* | Step type discriminator |
| `check` | see below | *required* | Which check to run; selects the model |
| `name` | `str` | `None` | Step name for telemetry |
| `on_failure` | `"abort" \| "warn"` | phase default | Whether a failure stops the run |
| `severity` | `"info" \| "warn" \| "error"` | follows `on_failure` | How a failure is reported: `error` for abort, `warn` for warn when unset |

Each check adds its own fields, and rejects those of the others:

| `check` | Model | Field | Type | Default |
|---------|-------|-------|------|---------|
| `source_freshness` | `SourceFreshnessGate` | `source` | `str` | *required* |
| | | `max_age` | `str` (duration) | *required* |
| `table_exists` | `TableExistsGate` | `source` | `str` | *required* |
| `row_count_delta` | `RowCountDeltaGate` | `target` | `str` | *required* |
| | | `max_decrease_pct` | `float` | `None` |
| | | `max_increase_pct` | `float` | `None` |
| | | `min_delta` | `int` | `None` |
| | | `max_delta` | `int` | `None` |
| `row_count` | `RowCountGate` | `target` | `str` | *required* |
| | | `min_count` | `int` | `None` |
| | | `max_count` | `int` | `None` |
| `expression` | `ExpressionGate` | `expr` | `SparkExpr` | *required* |
| | | `message` | `str` | `None` |

`row_count_delta` and `row_count` need at least one of their optional bounds.
For an example that pairs `on_failure: warn` with `severity: error`, see
[Severity and on_failure](yaml-schema/weave.md#severity-and-on_failure).

`row_count_delta` is post-step only: loading a config with it in `pre_steps` fails. Its
baseline is the target's row count taken after the scope's pre-steps and before its work
runs (a loom's weaves, a weave's threads, or a thread's own pipeline), so the gate judges the
change that work made. Parallel threads in a weave share one baseline. A target that doesn't
exist yet has a baseline of 0; with no baseline, `max_decrease_pct` and `max_increase_pct`
are skipped (the gate message says so), while `min_delta` and `max_delta` still apply.
Table names may be schema-qualified (`silver.orders`).

### SqlStatementStep

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `"sql_statement"` | *required* | Step type discriminator |
| `name` | `str` | `None` | Step name for telemetry |
| `on_failure` | `"abort" \| "warn"` | phase default | Failure behavior |
| `sql` | `str` | *required* | Spark SQL statement to execute |
| `set_var` | `str` | `None` | Variable name to capture scalar result into |

### LogMessageStep

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `"log_message"` | *required* | Step type discriminator |
| `name` | `str` | `None` | Step name for telemetry |
| `on_failure` | `"abort" \| "warn"` | phase default | Failure behavior |
| `message` | `str` | *required* | Message template (supports `${var.name}`) |
| `level` | `"info" \| "warn" \| "error"` | `"info"` | Log level |

---

## VariableSpec

Variable declaration at loom, weave, or thread level. Set by hook steps via `set_var`,
referenced as `${var.name}` in config expressions.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `type` | `str` | *required* | Scalar type: `string`, `int`, `long`, `float`, `double`, `boolean`, `timestamp`, `date` |
| `default` | `str \| int \| float \| bool` | `None` | Default value when no hook sets the variable |
