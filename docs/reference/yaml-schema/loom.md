# Loom YAML Schema

A loom is a deployment unit that groups weaves into an ordered execution
sequence. It defines which weaves run, optional shared defaults, and
runtime settings that cascade down through weaves to threads.

---

## Top-level keys

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `kind` | `string` | yes | -- | Document kind: `loom` |
| `config_version` | `string` | yes | -- | Schema version identifier (e.g. `"2.0"`) |
| `name` | `string` | no | `""` | Human-readable loom name |
| `qualified_key` | `string` | -- | set by loader | Read-only. The loom file's path relative to the project root (for example `looms/nightly.loom`). Populated at load; not set in YAML. |
| `weaves` | `list[WeaveEntry or string]` | yes | -- | Weave entries: `ref` for an external file, or `name` plus a weave body for an inline weave. A bare `name` with no body fails with `C313`. |
| `defaults` | `dict[string, any]` | no | `null` | Default values cascaded into every weave and thread. `audit_columns` and `exports` use additive merge (see [Exports guide](../../guides/exports.md)). `target.drift` and `target.storage` cascade setting by setting (see [Table Storage](../../guides/table-storage.md#setting-it-for-a-whole-project)). |
| `params` | `dict[string, ParamSpec]` | no | `null` | Typed parameter declarations for this loom and every weave and thread in it. See the [Params guide](../../guides/params.md). |
| `strict_params` | `bool` | no | `null` | `true` makes `P120` and `P113` errors for references in this loom and everything below it; each reference follows the nearest setting, and unset inherits. `P121` is judged once per load: this setting makes it an error only when this loom is the config you load. See [Params guide: Strict params](../../guides/params.md#strict-params). |
| `execution` | `ExecutionConfig` | no | `null` | Runtime settings: `max_parallel_threads`, `capture_samples`. Merges field-level with weave blocks (weave-set fields win). See the [Execution Settings guide](../../guides/execution-settings.md). |
| `telemetry` | `TelemetryConfig` | no | `null` | Telemetry settings for the run: sinks, level, spans, redaction, the recorded environment. Same keys as the [weave's](weave.md#telemetry-telemetryconfig); see [The telemetry block](../../guides/observability.md#the-telemetry-block). |
| `naming` | `NamingConfig` | no | `null` | Naming normalization cascaded to weaves and threads |
| `column_sets` | `dict[string, ColumnSet]` | no | `null` | Named column sets cascaded to weaves. Weave-level definitions with the same name override loom-level definitions. Column sets can read their mapping table via a loom-level `connections:` entry — see [Connections guide: Column sets via connections](../../guides/connections.md#column-sets-via-connections). See [Weave schema: column_sets](weave.md#column_sets) for field details. |
| `lookups` | `dict[string, Lookup]` | no | `null` | Loom-level lookup definitions, available to every thread in the loom's weaves as a lookup source or by name in `resolve`. Merged with weave-level lookups (weave wins on name collision); a materialized loom lookup is read once per loom run. See [Weave schema: lookups](weave.md#lookups) for field details. |
| `variables` | `dict[string, VariableSpec]` | no | `null` | Loom-level variable declarations. Resolved before `pre_steps` execution. |
| `pre_steps` | `list[HookStep]` | no | `null` | Hook steps to run before any weave executes. See [Weave schema: pre_steps / post_steps](weave.md#pre_steps-post_steps-hookstep) for field details. |
| `post_steps` | `list[HookStep]` | no | `null` | Hook steps to run after all weaves complete. |
| `audit_templates` | `dict[string, AuditTemplate]` | no | `null` | Named audit column templates cascaded to all weaves and threads. Weave and thread definitions override loom-level definitions with the same name. The flat shorthand, without `columns`, is also accepted. An entry is an expression or a block with `expr` and `on_update` ([Keeping the first value](../../guides/audit-templates.md#keeping-the-first-value)). See [Audit Templates guide](../../guides/audit-templates.md). |
| `connections` | `dict[string, OneLakeConnection]` | no | `null` | Named connection definitions cascaded to weaves and threads. Lower levels override by name. See [Connections guide](../../guides/connections.md). |

---

## weaves (WeaveEntry)

Each entry in the `weaves` list is a `WeaveEntry` object in one of two forms:

- **`ref`** — an external `.weave` file, relative to the project root.
- **`name` plus a weave body** — an inline weave defined in the loom. The body
  takes the same keys as a `.weave` file, including `config_version` and
  `threads`; threads can be inline or use `ref`. Errors in an inline weave
  name the loom file.

A `name` with no body, or a plain string entry, fails the load with
[`C313`](../diagnostics.md#c313): write `ref: <name>.weave` instead. weevr
never loads a weave file by naming convention.

Each weave's name must be unique within the loom; a second entry with the same
name fails the load with an error naming both entries. A `ref` entry takes its
name from the file stem, so two files with the same stem in different folders
need an explicit `name` on one of them:

```yaml
weaves:
  - ref: staging/main.weave
    name: staging_main
  - ref: curated/main.weave
```

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `ref` | `string` | no | `null` | Path to an external `.weave` file, relative to the project root. Mutually exclusive with an inline weave body. |
| `name` | `string` | no | `""` | Weave name, unique within the loom. Without `ref`, names the inline weave. With `ref`, overrides the name taken from the filename stem. |
| `params` | `dict[string, any]` | no | `null` | With `ref`, values pinned for the weave and every thread under it: resolved in the loom's scope, they beat runtime params. On an inline weave, the weave's own `ParamSpec` declarations. See [Params guide: Pins](../../guides/params.md#pins). |
| `condition` | `ConditionSpec` | no | `null` | Conditional execution gate. Its `${param.x}` references resolve in the loom's scope. |

### weaves.condition (ConditionSpec)

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `when` | `string` | yes | -- | Condition expression. Supports `${param.x}` references, `table_exists()`, `table_empty()`, `row_count()`, and boolean operators. See [Condition expressions](weave.md#condition-expressions). |

---

## lookups

Loom-level lookup definitions shared across all weaves. The structure is
identical to [weave-level lookups](weave.md#lookups). A relative file `path`
on a lookup's source resolves against the project root; see
[How relative locations resolve](thread.md#how-relative-locations-resolve).
When a weave defines a lookup with the same name, the weave-level definition
wins.

```yaml
lookups:
  dim_calendar:
    source:
      type: delta
      alias: ref.dim_calendar
    key: [date_key]
    values: [fiscal_year, fiscal_quarter]
    materialize: true
    strategy: broadcast
```

---

## variables

Loom-level typed variable declarations. Variables can be set by
`sql_statement` hook steps via `set_var` and referenced in downstream config
as `${var.name}`. The structure is identical to
[weave-level variables](weave.md#variables-variablespec).

```yaml
variables:
  pipeline_start:
    type: timestamp
    default: null
```

---

## pre_steps / post_steps

Hook steps that run before any weave executes (`pre_steps`) or after
all weaves complete (`post_steps`). The structure is identical to
[weave-level hooks](weave.md#pre_steps-post_steps-hookstep), including the
fields of each [quality gate](weave.md#quality_gate).

`post_steps` run after all weaves complete, including when a weave
fails and stops the loom. They do not run if an earlier lifecycle
phase (such as `pre_steps` or lookup materialization) raises an
unhandled exception.

These lists are not cascaded to child weaves. Each level runs its
own list.

```yaml
pre_steps:
  - type: quality_gate
    name: check_upstream_freshness
    check: source_freshness
    source: raw.events
    max_age: "1h"

post_steps:
  - type: log_message
    message: "Loom complete."
    level: info
```

---

## Configuration cascade

Defaults flow downward through the hierarchy:

```text
Loom defaults
  --> Weave defaults (override loom)
    --> Thread config (override weave)
```

The most specific level always wins.

The top-level `execution:` block is the exception: it is not part of
`defaults`, loom and weave blocks merge field-level (an explicitly set
weave field wins), and it never applies at thread scope. See the
[Execution Settings guide](../../guides/execution-settings.md).

The `telemetry:` block cascades from the project through the loom to
each weave: `sinks` merge by name, and every other key takes the
nearest tier that sets it. A weave's own `level` and `spans` apply to
that weave. The run-wide keys (`redact`, `user_identity`, `spark_conf`,
`spark_conf_dump`, `defaults`, `step_rows`) and the sinks apply from the loom only;
set on a weave, they warn [`C494`](../diagnostics.md#c494).

---

## Complete example

```yaml
kind: loom
config_version: "2.0"
name: daily_etl

weaves:
  - ref: ingest_raw.weave
  - ref: build_curated.weave
    condition:
      when: "${param.run_curated} == 'true'"
  - ref: publish_marts.weave

defaults:
  write:
    mode: overwrite

params:
  run_curated:
    name: run_curated
    type: bool
    required: false
    default: true
    description: "Whether to run the curated layer"

telemetry:
  level: standard
  sinks:
    history:
      type: delta
      table: ops.weevr_telemetry

naming:
  columns: snake_case
  tables: snake_case
```

### Referenced weaves

A weave entry is a `ref:` or an inline body. A bare `name:` with no body
fails at load (`C313`); write `ref: <name>.weave` instead. No file is loaded
by naming convention.

To reference external files, use `ref`:

```yaml
weaves:
  - ref: ingest_raw.weave
  - ref: build_curated.weave
  - ref: publish_marts.weave
```

### Inline weave

An inline weave keeps a small weave in the loom file itself:

```yaml
weaves:
  - ref: ingest_raw.weave
  - name: ops_audit
    config_version: "2.0"
    condition:
      when: "table_exists('ops.audit_events')"
    threads:
      - ref: threads/audit_events.thread
      - name: audit_summary
        config_version: "2.0"
        sources:
          events:
            type: delta
            alias: ops.audit_events
        target:
          alias: ops.audit_summary
        dependencies:
          - audit_events
```
