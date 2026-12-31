# Weave YAML Schema

A weave groups a collection of threads into a dependency graph. It defines
which threads run, their execution order, optional shared defaults, and
runtime settings.

---

## Top-level keys

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `kind` | `string` | yes | -- | Document kind: `weave` |
| `config_version` | `string` | yes | -- | Schema version identifier (e.g. `"2.0"`) |
| `name` | `string` | no | `""` | Human-readable weave name |
| `qualified_key` | `string` | -- | set by loader | Read-only. The weave file's path relative to the project root (for example `weaves/daily.weave`); an inline weave uses its name. Populated at load; not set in YAML. |
| `threads` | `list[ThreadEntry or string]` | yes | -- | Thread entries: `ref` to a `.thread` file, or an inline thread. A plain string is shorthand for `{ name: "<value>" }`, a name with no body, which fails with `C313`; it never loads a file by name, so use `ref` for files. |
| `lookups` | `dict[string, Lookup]` | no | `null` | Named lookup sources shared across threads in this weave |
| `column_sets` | `dict[string, ColumnSet]` | no | `null` | Named column sets for bulk rename from external dictionaries. Shared across threads in this weave. |
| `variables` | `dict[string, VariableSpec]` | no | `null` | Weave-scoped typed variables, settable by hook steps |
| `pre_steps` | `list[HookStep]` | no | `null` | Hook steps executed before any thread runs |
| `post_steps` | `list[HookStep]` | no | `null` | Hook steps executed after all threads complete |
| `defaults` | `dict[string, any]` | no | `null` | Default values cascaded into every thread in this weave. `audit_columns` and `exports` use additive merge (see [Exports guide](../../guides/exports.md)). `target.drift` and `target.storage` cascade setting by setting (see [Table Storage](../../guides/table-storage.md#setting-it-for-a-whole-project)). |
| `params` | `dict[string, ParamSpec]` | no | `null` | Typed parameter declarations for this weave and every thread in it. A declaration here shadows the loom's declaration of the same name. See the [Params guide](../../guides/params.md). |
| `strict_params` | `bool` | no | `null` | `true` makes `P120` and `P113` errors for references in this weave and everything below it; each reference follows the nearest setting, and unset inherits. `P121` is judged once per load: this setting makes it an error only when this weave is the config you load. See [Params guide: Strict params](../../guides/params.md#strict-params). |
| `execution` | `ExecutionConfig` | no | `null` | Runtime settings: `max_parallel_threads`, `capture_samples`. Explicitly set fields override the loom's. See the [Execution Settings guide](../../guides/execution-settings.md). |
| `telemetry` | `TelemetryConfig` | no | `null` | Telemetry settings: sinks, level, spans, redaction. See [telemetry](#telemetry-telemetryconfig). |
| `naming` | `NamingConfig` | no | `null` | Naming normalization cascaded to threads |
| `audit_templates` | `dict[string, AuditTemplate]` | no | `null` | Named audit column templates cascaded to all threads in this weave. Thread-level definitions override weave-level definitions with the same name. The flat shorthand, without `columns`, is also accepted. An entry is an expression or a block with `expr` and `on_update` ([Keeping the first value](../../guides/audit-templates.md#keeping-the-first-value)). See [Audit Templates guide](../../guides/audit-templates.md). |
| `connections` | `dict[string, OneLakeConnection]` | no | `null` | Named connection definitions cascaded to threads. Thread-level connections with the same name override weave-level. See [Connections guide](../../guides/connections.md). |

---

## threads (ThreadEntry)

Each entry in the `threads` list is a `ThreadEntry` object (or a plain string,
shorthand for `{ name: "<value>" }`). Use `ref` to reference an external
`.thread` file, relative to the project root, or `name` plus a thread body for
an inline thread. A name alone never loads a `.thread` file: an entry with
no `ref` and no thread body (only `name`, `as`, `params`, `dependencies`, or
`condition`) fails with [`C313`](../diagnostics.md#c313); write
`ref: <name>.thread` instead.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `ref` | `string` | no | `null` | Path to an external `.thread` file, relative to the project root. Mutually exclusive with inline `name`. |
| `name` | `string` | no | `""` | Thread name. Required for inline definitions; derived from filename stem when using `ref`. |
| `as` | `string` | no | `null` | Alias overriding the thread's effective name. Required when the same `ref` appears multiple times. See [Thread Templates guide](../../guides/thread-templates.md). |
| `params` | `dict[string, any]` | no | `null` | With `ref`, values pinned for the thread under `${param.x}`: resolved in the weave's scope, they beat runtime params. On an inline thread, the thread's own `ParamSpec` declarations. See [Thread Templates guide](../../guides/thread-templates.md) and [Params guide: Pins](../../guides/params.md#pins). |
| `dependencies` | `list[string]` | no | `null` | Explicit upstream thread names. Merged with auto-inferred dependencies from source/target path matching. |
| `condition` | `ConditionSpec` | no | `null` | Conditional execution gate. Its `${param.x}` references resolve in the weave's scope. |

### threads.condition (ConditionSpec)

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `when` | `string` | yes | -- | Condition expression. Supports `${param.x}` references, `table_exists()`, `table_empty()`, `row_count()`, and boolean operators. See [Condition expressions](#condition-expressions). |

#### Condition expressions

A condition is a small boolean expression. It has these parts:

| Part | Forms |
|------|-------|
| Strings | `'text'` or `"text"`. Write a quote inside a string twice: `'it''s'`. |
| Numbers | `100`, `-3`, `1.5` |
| Booleans | `true`, `false` (any case) |
| Comparisons | `==`, `!=`, `<`, `>`, `<=`, `>=` |
| Logic | `not`, `and`, `or` (any case). `not` binds tightest, then `and`, then `or`. There are no parentheses. |
| Built-in checks | `table_exists('schema.table')`, `table_empty('schema.table')`, `row_count('schema.table')` |

Text inside quotes is always text, even when it looks like an operator:
`'a or b' == 'a or b'` is true.

Values compare by kind. Numbers compare with numbers and strings with
strings. A boolean equals a string that spells it in any case, so
`true == 'TRUE'` is true. Values of two other kinds are never equal, and
ordering them (`true > 5`) is an error.

A `${param.x}` reference is always one value and never part of the
expression's syntax, whatever the param holds
([guarantee](../guarantees.md#condition-params-are-values)):

- Inside quotes, the param's text becomes part of that string:
  `'${param.env}_sales' == 'prod_sales'`.
- Outside quotes, the param is one value. A boolean stays a boolean and a
  number stays a number. Text that spells a number (`150`) or a boolean
  (`true`, any case) reads as that number or boolean, and any other text
  becomes a string. So `${param.run_curated} == 'true'` and
  `${param.threshold} > 100` both work. To compare such text as a string,
  quote the reference: `'${param.code}' == '007'`.

A condition that is only a reference, `when: "${param.rule}"`, is
different: the param's value is the whole expression.

```yaml
threads:
  - ref: silver/orders.thread
    condition:
      when: "${param.env} == 'prod' and row_count('bronze.orders') > 0"
```

---

## lookups

Named lookup data sources shared across threads. Each key is a lookup name
that threads can reference via `source.lookup` instead of declaring a direct
source type.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `source` | `Source` | yes | -- | Source definition for the lookup data. A relative file `path` resolves against the project root, as on a thread source; see [How relative locations resolve](thread.md#how-relative-locations-resolve). |
| `materialize` | `bool` | no | `false` | Pre-read and cache/broadcast the data before thread execution |
| `strategy` | `string` | no | `"cache"` | Materialization strategy: `"broadcast"` (Spark broadcast join hints) or `"cache"` (DataFrame caching). Only meaningful when `materialize` is true. |
| `key` | `list[string]` | no | `null` | Column(s) used for matching (join key). When set with `values`, only these columns plus `values` columns are retained. |
| `values` | `list[string]` | no | `null` | Payload column(s) to retrieve. Requires `key` to be set. Must not overlap with `key`. |
| `filter` | `string` | no | `null` | SQL WHERE expression applied to the source before projection |
| `unique_key` | `bool` | no | `false` | Validate that `key` columns form a unique key after filtering and projection |
| `on_failure` | `string` | no | `"abort"` | Behavior when `unique_key` check finds duplicates: `"abort"` or `"warn"`. Only valid when `unique_key` is true. |

```yaml
lookups:
  dim_product:
    source:
      type: delta
      alias: silver.dim_product
    materialize: true
    strategy: cache
    key: [product_id]
    values: [product_name, category]
    unique_key: true

  exchange_rates:
    source:
      type: delta
      alias: ref.exchange_rates
    filter: "effective_date = current_date()"
    materialize: true
    strategy: broadcast
```

Threads reference lookups via the `lookup` field on a source, or by name
in a `resolve` step:

```yaml
# In a thread's sources block
sources:
  products:
    lookup: dim_product   # resolved from the weave's lookups map
```

A thread sees its own lookups, its weave's, and its loom's; the narrowest
definition of a name wins (thread, then weave, then loom). See
[Resolve](../../guides/resolve.md#where-the-lookup-comes-from).

---

## column_sets

Named column sets define externally-sourced column mappings for bulk
rename operations. Each key is a column set name that rename steps can
reference via `column_set: <name>`.

Column sets can be sourced from a Delta table, a YAML file, or a
runtime parameter. A column set must have exactly one of `source` or
`param` — not both.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `source` | `ColumnSetSource` | no | `null` | External source for the column mapping (Delta or YAML) |
| `param` | `string` | no | `null` | Runtime parameter name containing a `dict[str, str]` mapping. Mutually exclusive with `source`. |
| `on_unmapped` | `string` | no | `"keep"` | Behavior when a DataFrame column has no rename entry: `"keep"` or `"abort"` |
| `on_extra` | `string` | no | `"ignore"` | Behavior when a mapping key references a column not in the DataFrame: `"ignore"`, `"warn"`, or `"abort"` |
| `on_failure` | `string` | no | `"abort"` | Behavior when the source cannot be read or returns no rows: `"abort"`, `"warn"`, or `"ignore"` |

### column_sets.source (ColumnSetSource)

A `delta` source can be addressed by **registered table alias** (default
Spark catalog), by **named connection plus table** (resolves through a
`connections:` entry on the project, loom or weave), or by **`table` alone**
(the [`default` connection](../../guides/connections.md#the-default-connection)).
The alias and connection forms are mutually exclusive.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | yes | -- | Source type: `"delta"` or `"yaml"` |
| `alias` | `string` | cond. | `null` | Lakehouse table alias. One of `alias`, `connection` or `table` alone is required when `type="delta"`. Mutually exclusive with `connection`. |
| `path` | `string` | cond. | `null` | File path. Required when `type="yaml"`. |
| `connection` | `string` | cond. | `null` | Reference to a named connection defined at the project, loom, or weave level. Only valid for `type="delta"`. Mutually exclusive with `alias`. |
| `schema` | `string` | no | `null` | Schema name within the connection's lakehouse. Only valid alongside `connection`. |
| `table` | `string` | cond. | `null` | Table name within the connection's lakehouse. Required when `connection` is set; alone, the `default` connection's. |
| `from_column` | `string` | no | `"source_name"` | Column containing the original (raw) column names |
| `to_column` | `string` | no | `"target_name"` | Column containing the target (friendly) column names |
| `filter` | `string` | no | `null` | SQL WHERE expression applied before collecting mappings |

```yaml
# Connection-backed Delta source — reads from a non-default lakehouse
# referenced by a loom-level connections: entry.
connections:
  ref:
    type: onelake
    workspace: ${param.workspace_id}
    lakehouse: ${param.ref_lakehouse_id}

column_sets:
  sap_dictionary:
    source:
      type: delta
      connection: ref
      schema: dictionary
      table: sap_column_renames
      from_column: raw_name
      to_column: friendly_name
      filter: "system = 'SAP'"
    on_unmapped: keep
    on_extra: ignore
    on_failure: abort

  # Alias-backed Delta source — resolves against the active Spark catalog
  # (the attached notebook lakehouse on Fabric).
  legacy_dictionary:
    source:
      type: delta
      alias: ref.column_dictionary

  hr_mappings:
    source:
      type: yaml
      path: mappings/hr_columns.yaml

  runtime_overrides:
    param: column_overrides
```

Rename steps reference column sets by name:

```yaml
steps:
  - rename:
      column_set: sap_dictionary
      columns:
        MANUAL_COL: manual_override  # static wins
```

### YAML column set files

A `yaml` column set reads its mapping from a file that ships with the
project. A relative `path` resolves against the project root, like a
source file's `path`; absolute paths and URIs are used as given. The file
is a list of rows. Each row is a mapping whose keys are columns, and
`from_column` and `to_column` (default `source_name` and `target_name`)
pick the pair:

```yaml
# mappings/hr_columns.yaml
- source_name: EMP_ID
  target_name: employee_id
  domain: hr
- source_name: EMP_NM
  target_name: employee_name
  domain: hr
- source_name: CC
  target_name: cost_center
  domain: finance
```

```yaml
column_sets:
  hr_mappings:
    source:
      type: yaml
      path: mappings/hr_columns.yaml
      filter: "domain = 'hr'"
```

Every value is read as a string, so a `filter` compares strings
(`level = '2'`, not `level = 2`). A key that a row leaves out is null for
that row. An empty file or an empty list returns no rows. The following
make the file an unreadable source:

- The file isn't a list of mappings.
- A row lacks the from or to column, or has a null value in either.
- Two of a row's keys are the same once read as strings, such as `1`
  and `'1'`.
- The `path` matches more than one file.

Both cases follow `on_failure`. YAML reads unquoted keys such as `on`,
`yes`, and `no` as true or false, so put a column with one of those names
in quotes (`'on': ...`).

---

## pre_steps / post_steps (HookStep)

Hook steps that run before or after thread execution within a weave.
`pre_steps` run before any thread starts; `post_steps` run after all
threads complete.

Each hook step is a discriminated union with three types, identified by
the `type` field.

### Common fields

All hook step types share these fields:

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | yes | -- | Step type: `"quality_gate"`, `"sql_statement"`, or `"log_message"` |
| `name` | `string` | no | `null` | Optional name for telemetry and diagnostics |
| `on_failure` | `string` | no | phase default | Failure behavior: `"abort"` or `"warn"`. Defaults to `"abort"` for pre_steps and `"warn"` for post_steps. |

### quality_gate

Runs one predefined check against a table, or a Spark SQL expression. Every
gate takes these fields besides the common ones:

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `check` | `string` | yes | -- | Which check to run: `"source_freshness"`, `"table_exists"`, `"row_count_delta"`, `"row_count"` or `"expression"` |
| `severity` | `string` | no | follows `on_failure` | How bad a failure is, for reporting only: `"info"`, `"warn"` or `"error"`. Unset, it is `"error"` when a failure aborts and `"warn"` when it doesn't. |

Each check has its own fields:

| Check | Key | Type | Required | Description |
|-------|-----|------|----------|-------------|
| `source_freshness` | `source` | `string` | yes | Table to check |
| | `max_age` | `string` | yes | Longest allowed time since the table's last commit: days, hours and minutes in that order (`"24h"`, `"30m"`, `"1d12h"`) |
| `table_exists` | `source` | `string` | yes | Table to look for |
| `row_count_delta` | `target` | `string` | yes | Table to count |
| | `max_decrease_pct` | `float` | one of the four | Maximum allowed decrease, as a percentage |
| | `max_increase_pct` | `float` | one of the four | Maximum allowed increase, as a percentage |
| | `min_delta` | `int` | one of the four | Minimum change in rows; negative allows deletes |
| | `max_delta` | `int` | one of the four | Maximum change in rows |
| `row_count` | `target` | `string` | yes | Table to count |
| | `min_count` | `int` | one of the two | Minimum row count |
| | `max_count` | `int` | one of the two | Maximum row count |
| `expression` | `expr` | `SparkExpr` | yes | Spark SQL boolean expression |
| | `message` | `string` | no | Failure message for diagnostics |

A gate that can't work as written fails at load:

- a field its check doesn't use, such as `max_delta` on `table_exists`:
  [`C404`](../diagnostics.md#c404), listing the fields the check takes;
- a key no gate has: [`C110`](../diagnostics.md#c110);
- a `row_count` or `row_count_delta` with none of its bounds:
  [`C403`](../diagnostics.md#c403);
- a `max_age` that isn't a duration: [`C103`](../diagnostics.md#c103).

#### Severity and on_failure

`on_failure` decides what a failed gate does; `severity` says how it is
reported. They are independent, so a gate can let the run finish and still
report an error:

```yaml
post_steps:
  - type: quality_gate
    name: orders_loaded
    check: row_count
    target: silver.fact_orders
    min_count: 1
    on_failure: warn    # the weave carries on
    severity: error     # reported as an error, not a warning
```

A failed gate is reported as [`Q101`](../diagnostics.md#q101), and one whose
check couldn't be evaluated (a missing table, invalid SQL) as
[`Q102`](../diagnostics.md#q102), on the loom, weave or thread that ran it. A
gate that stops the run is always reported as an error, whatever its
`severity`. No severity stops a run: use `on_failure: abort`.

#### row_count_delta

`row_count_delta` is post-step only: loading a config with it in `pre_steps` fails. Its
baseline is the target's row count taken after the scope's pre-steps and before its work
runs (a loom's weaves, a weave's threads, or a thread's own pipeline), so the gate judges the
change that work made. Parallel threads in a weave share one baseline. A target that doesn't
exist yet has a baseline of 0; with no baseline, `max_decrease_pct` and `max_increase_pct`
are skipped (the gate message says so), while `min_delta` and `max_delta` still apply.
Table names may be schema-qualified (`silver.orders`).

### sql_statement

Executes an arbitrary Spark SQL statement. Optionally captures the scalar
result into a weave-scoped variable.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `sql` | `string` | yes | -- | Spark SQL statement to execute |
| `set_var` | `string` | no | `null` | Variable name to capture the scalar result into. The variable must be declared in `variables`. |

### log_message

Emits a log message. Supports `${var.name}` placeholders resolved from
weave variables.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `message` | `string` | yes | -- | Message template. Supports `${var.name}` placeholders. |
| `level` | `string` | no | `"info"` | Log level: `"info"`, `"warn"`, `"error"` |

```yaml
pre_steps:
  - type: quality_gate
    name: check_source_freshness
    check: source_freshness
    source: raw.orders
    max_age: "24h"

  - type: sql_statement
    name: capture_baseline
    sql: "SELECT count(*) FROM silver.fact_orders"
    set_var: baseline_count

post_steps:
  - type: quality_gate
    name: check_row_count
    check: row_count
    target: silver.fact_orders
    min_count: 1

  - type: log_message
    message: "Pipeline complete. Baseline was ${var.baseline_count} rows."
    level: info
```

---

## variables (VariableSpec)

Typed scalar variables scoped to the weave. Variables can be set by
`sql_statement` hook steps via `set_var` and referenced in downstream
config as `${var.name}`.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | yes | -- | Scalar type: `"string"`, `"int"`, `"long"`, `"float"`, `"double"`, `"boolean"`, `"timestamp"`, `"date"` |
| `default` | `string\|int\|float\|bool` | no | `null` | Default value used when no hook step sets the variable |

```yaml
variables:
  baseline_count:
    type: int
    default: 0
  run_label:
    type: string
    default: "scheduled"
```

---

## execution (ExecutionConfig)

Merges field-level with the loom's block — an explicitly set weave field
wins, otherwise the loom's value applies. Thread-level `execution:`
blocks are declared but not applied. See the
[Execution Settings guide](../../guides/execution-settings.md).

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `max_parallel_threads` | `int` | no | unset | Cap on concurrently executing threads per group (`>= 1`); unset means unbounded |
| `capture_samples` | `bool` | no | `false` | Capture 10-row output/quarantine samples at write time. Preview always samples. |

`log_level` and `trace` moved to the `telemetry:` block as `level` and
`spans`; under `execution:` they fail with
[`C112`](../diagnostics.md#c112).

---

## telemetry (TelemetryConfig)

Where the run's records go, and how much of them. `sinks` merge by name
with the loom's and the project's; every other key overrides theirs. See
[The telemetry block](../../guides/observability.md#the-telemetry-block).

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `sinks` | `dict[string, SinkDeclaration]` | no | `null` | Named sinks, each with a `type` (`cell`, `stdout`, `log4j`, `file`, `run_store`, `delta`, `eventhouse`, `otlp`) and an optional `level`; `file` takes a `path`, `delta` a `table`, `eventhouse` a `uri` and `database`, `otlp` an `endpoint` or `traces_endpoint` and `logs_endpoint` |
| `level` | `string` | no | `"standard"` | Console (notebook cell) log level: `"minimal"`, `"standard"`, `"verbose"`, `"debug"` |
| `spans` | `bool` | no | `true` | Keep execution spans in the run's result. Under a loom, `false` drops this weave's nodes; `true` can't turn spans on under a loom whose spans are off ([`C492`](../diagnostics.md#c492)) |
| `spark_conf` | `list[string]` | no | `null` | Spark settings recorded with the run, beyond the curated set |
| `spark_conf_dump` | `bool` | no | `false` | Record every Spark setting with the run, redacted |
| `user_identity` | `bool` | no | `true` | Record the running user |
| `redact` | `bool` | no | `true` | Mask secrets in telemetry output; `false` warns [`E123`](../diagnostics.md#e123) |
| `defaults` | `bool` | no | `true` | Keep the invocation's default sinks beside the declared ones |
| `step_rows` | `bool` | no | `false` | Count each pipeline step's rows in and out. Unset, the `verbose` and `debug` levels count them; an explicit value wins. See [Per-step row counts](../../guides/observability.md#per-step-row-counts) |

When a loom runs the weave, `level` and `spans` apply to the weave; the
weave's sinks are not added, and they and `spark_conf`,
`spark_conf_dump`, `user_identity`, `redact`, `defaults` and
`step_rows` have no effect ([`C494`](../diagnostics.md#c494)): the loom's apply.

---

## naming (NamingConfig)

Cascades to all threads within the weave. Thread-level and target-level naming
settings override these.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `NamingPattern` | no | `null` | Column naming pattern |
| `tables` | `NamingPattern` | no | `null` | Table naming pattern |
| `exclude` | `list[string]` | no | `[]` | Names or glob patterns excluded from normalization |
| `on_collision` | `string` | no | `"abort"` | Behavior when the final column names (after normalization and reserved word protection) contain duplicates: `"abort"` or `"suffix"` (the first column in source order keeps the name; later ones get the lowest free `_2`, `_3`, etc.) |
| `reserved_words` | `ReservedWordConfig` | no | `null` | Reserved word protection for column and table names |

Supported patterns: `snake_case`, `camelCase`, `PascalCase`,
`UPPER_SNAKE_CASE`, `Title_Snake_Case`, `Title Case`, `lowercase`,
`UPPERCASE`, `kebab-case`, `none`.

!!! warning "kebab-case requires backtick-quoting"
    Column names with hyphens must be backtick-quoted in Spark SQL
    expressions (e.g., `` `my-column` ``). A warning is logged at
    runtime, when the naming step applies `kebab-case`.

### naming.reserved_words (ReservedWordConfig)

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `strategy` | `string` | no | `"quote"` | Collision strategy (see below) |
| `prefix` | `string` | no | `"_"` | Prefix for `prefix` strategy |
| `suffix` | `string` | no | `"_col"` | Suffix for `suffix` strategy |
| `rename_map` | `dict` | cond. | `null` | Map for `rename` strategy |
| `fallback` | `string` | no | `"quote"` | Fallback for unmapped `rename` |
| `preset` | `string \| list` | no | `null` | Word list presets |
| `extend` | `list[string]` | no | `[]` | Extra reserved words |
| `exclude` | `list[string]` | no | `[]` | Words to remove from check |

Strategies: `quote`, `prefix`, `suffix`, `abort`, `rename`,
`revert`, `discard`. The `rename` strategy requires `rename_map`
(non-empty dict). The `discard` strategy is not valid for table
names — neither as a direct `strategy` nor as a `fallback`.
See [Configuration Keys](../configuration-keys.md) for full
strategy descriptions and YAML examples.

---

## Complete example

```yaml
kind: weave
config_version: "2.0"
name: sales_pipeline

lookups:
  dim_product:
    source:
      type: delta
      alias: silver.dim_product
    materialize: true
    strategy: cache
    key: [product_id]
    values: [product_name, category]
    unique_key: true

column_sets:
  sap_dictionary:
    source:
      type: delta
      alias: ref.column_dictionary
      from_column: raw_name
      to_column: friendly_name

variables:
  baseline_count:
    type: int
    default: 0

pre_steps:
  - type: quality_gate
    name: check_orders_freshness
    check: source_freshness
    source: raw.orders
    max_age: "24h"
  - type: sql_statement
    name: capture_baseline
    sql: "SELECT count(*) FROM curated.order_summary"
    set_var: baseline_count

threads:
  - ref: staging/load_orders.thread
  - ref: staging/load_customers.thread
  - ref: curated/build_order_summary.thread
    dependencies: [load_orders, load_customers]
  - ref: curated/refresh_snapshot.thread
    dependencies: [build_order_summary]
    condition:
      when: "table_exists('curated.order_summary')"

post_steps:
  - type: quality_gate
    name: verify_row_count
    check: row_count
    target: curated.order_summary
    min_count: 1
  - type: log_message
    message: "Pipeline complete. Baseline was ${var.baseline_count} rows."
    level: info

defaults:
  write:
    mode: merge
  exports:
    - name: audit_archive
      type: parquet
      path: /archive/${thread.name}/${run.timestamp}/

params:
  run_date:
    name: run_date
    type: date
    required: true
    description: "Pipeline execution date"

telemetry:
  level: verbose
  spans: true

naming:
  columns: snake_case
  on_collision: suffix
  reserved_words:
    preset: [ansi, dax]
    strategy: prefix
    prefix: "_"
```

### Name-only thread entries

A plain string entry is shorthand for `{ name: "<value>" }`. A name with no
`ref` and no thread body does not load a file by name; it fails at load with
[`C313`](../diagnostics.md#c313):

```yaml
threads:
  - build_snapshot          # fails: C313
  - name: refresh_index     # fails: C313
```

Reference the files explicitly instead:

```yaml
threads:
  - ref: staging/load_orders.thread
  - ref: staging/load_customers.thread
```
