# Thread YAML Schema

A thread is the smallest unit of work in weevr. It defines one or more data
sources, an ordered sequence of transformation steps, and a single output
target. This page documents every key accepted inside a thread YAML file.

Threads can be used as **parameterized templates** via `as` and `params` on
[ThreadEntry](weave.md#threads-threadentry) in a weave. See the
[Thread Templates guide](../../guides/thread-templates.md) for usage.

---

## Top-level keys

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `kind` | `string` | yes | -- | Document kind: `thread` |
| `config_version` | `string` | yes | -- | Schema version identifier (e.g. `"2.0"`) |
| `name` | `string` | no | `""` | Human-readable thread name. Typically set by the weave that references this thread. |
| `qualified_key` | `string` | -- | set by loader | Read-only. The thread file's path relative to the project root (for example `threads/orders.thread`). Populated at load; not set in YAML. |
| `template_ref` | `string` | -- | set by loader | Read-only. The `ref` of the weave entry that loaded this thread, for telemetry and display. Populated at load; not set in YAML. |
| `sources` | `dict[string, Source]` | yes | -- | Named data sources keyed by alias. Must contain at least one entry. |
| `with` | `dict[string, SubPipeline]` | no | `null` | Named sub-pipelines (CTEs) resolved before the main steps pipeline. |
| `steps` | `list[Step]` | no | `[]` | Ordered transformation pipeline |
| `target` | `Target` | yes | -- | Output destination |
| `write` | `WriteConfig` | no | `null` | Write mode and merge settings |
| `keys` | `KeyConfig` | no | `null` | Business key, generated keys, change detection, and hash encoding |
| `validations` | `list[ValidationRule]` | no | `null` | Pre-write data quality rules |
| `assertions` | `list[Assertion]` | no | `null` | Post-execution assertions on the target |
| `load` | `LoadConfig` | no | `null` | Incremental load and watermark settings |
| `tags` | `list[string]` | no | `null` | Free-form tags for filtering and organization |
| `params` | `dict[string, ParamSpec]` | no | `null` | Typed parameter declarations. See [params](#params). |
| `strict_params` | `bool` | no | `null` | `true` makes `P120` and `P113` errors for references in this thread; each reference follows the nearest setting, and unset inherits. `P121` is judged once per load: this setting makes it an error only when this thread is the config you load. See [Params guide: Strict params](../../guides/params.md#strict-params). |
| `defaults` | `dict[string, any]` | no | `null` | Default values inherited by nested structures |
| `on_failure` | `string` | no | `"abort_weave"` | What this thread's failure does to the rest of its weave (see [on_failure](#on_failure)) |
| `execution` | `ExecutionConfig` | no | `null` | Declared but **not applied** at thread scope (a run-start warning names the unapplied fields). Declare execution settings on the loom or weave top level instead. |
| `telemetry` | `TelemetryConfig` | no | `null` | Telemetry settings: sinks, level, spans, redaction. Applied when the thread is the config you run; inside a weave its sinks are not added, and they and its other keys warn [`C494`](../diagnostics.md#c494). See [The telemetry block](../../guides/observability.md#the-telemetry-block). |
| `cache` | `bool` | no | `null` | Whether to cache the final DataFrame before writing |
| `exports` | `list[Export]` | no | `null` | Secondary output destinations. See [Exports guide](../../guides/exports.md). |
| `lookups` | `dict[string, Lookup]` | no | `null` | Thread-level lookup definitions. Merged with weave-level lookups (thread wins on name collision). |
| `column_sets` | `dict[string, ColumnSet]` | no | `null` | Thread-level column set definitions for rename steps. Merged with weave-level column sets (thread wins). |
| `variables` | `dict[string, VariableSpec]` | no | `null` | Thread-level variable declarations. Resolved before `pre_steps` execution. |
| `audit_templates` | `dict[string, AuditTemplate]` | no | `null` | Named audit column templates available to targets in this thread. Merged with parent-level definitions (thread wins on name collision). The flat shorthand, without `columns`, is also accepted. An entry is an expression or a block with `expr` and `on_update` ([Keeping the first value](../../guides/audit-templates.md#keeping-the-first-value)). |
| `pre_steps` | `list[HookStep]` | no | `null` | Hook steps to run before thread core execution. Not cascaded from weave — each level runs its own list. |
| `post_steps` | `list[HookStep]` | no | `null` | Hook steps to run after thread core execution. Not cascaded from weave. |
| `connections` | `dict[string, OneLakeConnection]` | no | `null` | Named OneLake connection declarations. Merged with weave/loom-level connections (thread wins on name collision). See [Connections guide](../../guides/connections.md). |

---

## sources

Each key in `sources` is a logical alias used to reference the source in
subsequent steps (e.g. in join, union). The value is a `Source` object.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | conditional | -- | Source type: `"delta"`, `"csv"`, `"json"`, `"parquet"`, `"date_sequence"`, `"int_sequence"`. Required when neither `lookup` nor `connection` is set. Any other `type` fails config load. |
| `lookup` | `string` | conditional | `null` | Lookup name. Mutually exclusive with `type`. Resolved from the nearest `lookups` map (thread, weave, loom, or project level) at execution time. An undefined name fails the config load; see [Loading without running](../../guides/config-resolution.md#loading-without-running) for a thread loaded on its own. |
| `alias` | `string` | conditional | `null` | Delta table to read: a table name such as `schema.table` (read from the metastore) or a table path. A path is used as given, never joined to the project root; see [How relative locations resolve](#how-relative-locations-resolve). Required when `type` is `"delta"` without a `connection`. Mutually exclusive with `connection`. |
| `path` | `string` | conditional | `null` | File path. A relative path is joined to the project root. Required for file-based types (`csv`, `json`, `parquet`). |
| `options` | `dict[string, any]` | no | `{}` | Reader options passed to Spark (e.g. `header`, `delimiter`) |
| `dedup` | `DedupConfig` | no | `null` | Deduplication applied immediately after reading |
| `connection` | `string` | conditional | `null` | Name of a connection declared in `connections:`. Requires `table`. Mutually exclusive with `alias`. Connection sources read Delta tables only: omit `type` or set it to `"delta"`. |
| `schema` | `string` | no | `null` | Schema override within the connection's lakehouse. Overrides `connection.default_schema`. |
| `table` | `string` | conditional | `null` | Table name within the connection's lakehouse. Required when `connection` is set; without `connection` (and without `alias` or `path`), a table in the [`default` connection](../../guides/connections.md#the-default-connection). |
| `start` | `string` \| `int` | conditional | -- | Range start (inclusive). Required for generated types (`date_sequence`, `int_sequence`). |
| `end` | `string` \| `int` | conditional | -- | Range end (inclusive). Required for generated types (`date_sequence`, `int_sequence`). |
| `column` | `string` | conditional | -- | Output column name. Required for generated types (`date_sequence`, `int_sequence`). |
| `step` | `string` \| `int` | no | `"day"` / `1` | Step interval. For `date_sequence`: `"day"`, `"week"`, `"month"`, or `"year"`. For `int_sequence`: a positive integer. |

### sources.dedup

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `keys` | `list[string]` | yes | -- | Columns used for deduplication grouping |
| `order_by` | `string` | no | `null` | Sort expression to determine which row to keep. On the primary (first) source of an `incremental_watermark` thread it must be `"<watermark_column> DESC"`; leaving it unset fails the config load. A primary source of a `cdc` thread can't set `dedup`. |

```yaml
sources:
  orders:
    type: delta
    alias: raw_orders
    dedup:
      keys: [order_id]
      order_by: "updated_at DESC"
  regions:
    type: csv
    path: /mnt/data/regions.csv
    options:
      header: "true"
      delimiter: ","
  products:
    lookup: dim_product   # resolved from the weave's lookups map
```

### Generated Sources

Generated sources produce synthetic data at runtime — no lakehouse read or file
path is needed. They are useful for building calendar spines, surrogate key
ranges, or any sequence-based reference table.

Two generated types are available: `date_sequence` and `int_sequence`. Both
produce a single-column DataFrame covering a closed range `[start, end]`.

**Mutual exclusivity:** generated types (`date_sequence`, `int_sequence`) are
incompatible with `alias`, `path`, `options`, `dedup`, `connection`, and
`lookup`. Setting any of those keys alongside a generated type raises a
validation error.

#### `date_sequence`

Produces a single `DateType` column containing one row per calendar interval
from `start` to `end` (both inclusive).

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | yes | -- | Must be `"date_sequence"` |
| `start` | `string` | yes | -- | Start date, inclusive. ISO-8601 format (`"YYYY-MM-DD"`). |
| `end` | `string` | yes | -- | End date, inclusive. ISO-8601 format (`"YYYY-MM-DD"`). |
| `column` | `string` | yes | -- | Name of the output column. |
| `step` | `string` | no | `"day"` | Step interval: `"day"`, `"week"`, `"month"`, or `"year"`. |

```yaml
sources:
  calendar:
    type: date_sequence
    start: "2024-01-01"
    end: "2024-12-31"
    column: date
    step: day
```

#### `int_sequence`

Produces a single `LongType` column containing one row per integer from `start`
to `end` (both inclusive).

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | yes | -- | Must be `"int_sequence"` |
| `start` | `int` | yes | -- | Start value, inclusive. |
| `end` | `int` | yes | -- | End value, inclusive. |
| `column` | `string` | yes | -- | Name of the output column. |
| `step` | `int` | no | `1` | Increment between values. Must be a positive integer. |

```yaml
sources:
  sequence:
    type: int_sequence
    start: 1
    end: 1000
    column: id
    step: 1
```

---

## with

Named sub-pipelines that produce intermediate DataFrames before the main
`steps` pipeline runs. Each entry defines a CTE-like named DataFrame that
downstream steps (and other CTEs) can reference as a source.

Each key in `with` is a logical CTE name. The value is a `SubPipeline`
object:

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `from` | `string` | yes | -- | Source alias or earlier CTE name to start the sub-pipeline from |
| `steps` | `list[Step]` | yes | -- | Ordered pipeline steps applied to the source DataFrame |

**Semantics:**

- Declaration order matters. A CTE may only reference sources or CTEs
  declared before it — forward references are not allowed.
- CTE names share the source namespace. A CTE name must not collide with
  any key in `sources`.
- CTEs can chain: a later CTE's `from:` may name an earlier CTE.
- Unused CTEs (not referenced by any join, union, or the main `steps`
  pipeline) produce a validation warning at parse time.
- [`foreach`](#foreach) blocks are expanded only in the thread's
  top-level `steps`. A `foreach` inside a `with:` sub-pipeline is not
  expanded and fails the config load; write the steps out explicitly
  there.

```yaml
sources:
  invoices:
    type: delta
    alias: raw.invoices
  invoice_lines:
    type: delta
    alias: raw.invoice_lines
  plants:
    type: delta
    alias: raw.plants

with:
  # Pre-aggregate invoice lines before joining to invoice header
  agg_lines:
    from: invoice_lines
    steps:
      - filter:
          expr: "line_status = 'POSTED'"
      - aggregate:
          group_by: [invoice_id]
          measures:
            net_amount: "sum(net_value)"
            line_count: "count(*)"

  # Enrich plants with region mapping
  plants_enriched:
    from: plants
    steps:
      - filter:
          expr: "plant_active = true"
      - derive:
          columns:
            region_code: "substring(plant_id, 1, 2)"

steps:
  - join:
      source: agg_lines        # reference the CTE above
      type: left
      on: [invoice_id]
  - join:
      source: plants_enriched  # reference the second CTE
      type: left
      on: [plant_id]
```

---

## steps

An ordered list of transformation steps. Each step is a single-key object
where the key identifies the step type. weevr supports 26 step types.
In addition, [`foreach`](#foreach) macro blocks are accepted in the
top-level `steps` list and expanded before model hydration (not inside
`with:` sub-pipelines).

### filter

Filter rows using a Spark SQL expression.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `expr` | `SparkExpr` | yes | -- | Boolean Spark SQL expression |

```yaml
- filter:
    expr: "amount > 0 AND status != 'cancelled'"
```

### derive

Create one or more new columns from Spark SQL expressions.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `dict[string, SparkExpr]` | yes | -- | Map of output column name to expression |

```yaml
- derive:
    columns:
      total_amount: "quantity * unit_price"
      order_year: "year(order_date)"
```

### join

Join the current DataFrame with another named source.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `source` | `string` | yes | -- | Name of the source to join with |
| `type` | `string` | no | `"inner"` | Join type: `inner`, `left`, `right`, `full`, `cross`, `semi`, `anti` |
| `on` | `list[string or JoinKeyPair]` | yes | -- | Join keys. Strings are treated as same-name keys on both sides. |
| `null_safe` | `bool` | no | `true` | Use null-safe equality for join conditions |
| `alias` | `string` | no | `null` | DataFrame alias applied to the right-side source before joining. Resolves column name ambiguity via Spark `.alias()`. |
| `filter` | `string` | no | `null` | Spark SQL predicate applied to the right-side DataFrame before the join. Reduces shuffle size for selective joins. |
| `include` | `list[string]` | no | `null` | Glob patterns controlling which right-side columns survive into the result. Applied after duplicate key column removal. |
| `exclude` | `list[string]` | no | `null` | Glob patterns for right-side columns to drop from the result. Applied after `include`. |
| `rename` | `dict[string, string]` | no | `null` | Rename right-side columns after join. Map of old name to new name. Applied after `prefix`. |
| `prefix` | `string` | no | `null` | String prepended to every surviving right-side column name. Applied before `rename`. |

A `JoinKeyPair` has `left` and `right` fields for asymmetric key names.

**Column processing order** (right-side columns only):

1. Duplicate join key columns are dropped automatically
2. `include` glob patterns are applied — only matching columns are kept
3. `exclude` glob patterns are applied — matching columns are removed
4. `prefix` is prepended to all surviving column names
5. `rename` mappings are applied last

```yaml
- join:
    source: regions
    type: left
    on:
      - region_id
      - { left: src_code, right: region_code }

# With column control
- join:
    source: sap_plants
    type: left
    on: [plant_id]
    filter: "plant_status = 'ACTIVE'"
    include: ["plant_*", "region_code"]
    exclude: ["plant_internal_*"]
    prefix: "src_"
    rename:
      src_plant_name: plant_name
```

### select

Keep only the listed columns.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `list[string]` | yes | -- | Column names to retain |

```yaml
- select:
    columns: [order_id, customer_id, total_amount, region_name]
```

### drop

Remove columns from the DataFrame.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `list[string]` | yes | -- | Column names to drop |

```yaml
- drop:
    columns: [temp_flag, _raw_payload]
```

### rename

Rename columns. Supports both static mappings and named column set
references. When both `column_set` and `columns` are specified,
static entries in `columns` override matching column set entries.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `dict[string, string]` | no | `{}` | Map of old name to new name |
| `column_set` | `string` | no | `null` | Name of a column set defined at thread, weave, loom, or project level |

`column_set` must name a set the thread can see: its own `column_sets`, or its
weave's or loom's. A name no level defines fails when a weave or loom loads,
naming the thread, the step, and the sets that are defined. Loading a thread from
its own file only warns, since the set may come from the weave or loom that runs
it; running that thread on its own fails before anything is read, because it then
sees only its own `column_sets`. A set that is defined but resolves to no mapping
at run time, such as an optional param-sourced set, leaves the step to its static
`columns`.

```yaml
# Static rename only
- rename:
    columns:
      cust_id: customer_id
      amt: amount

# Column set with static overrides
- rename:
    column_set: sap_dictionary
    columns:
      MANUAL_COL: manual_override  # static wins
```

### cast

Change column data types.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `dict[string, string]` | yes | -- | Map of column name to Spark data type |
| `on_error` | `string` | no | `"abort"` | What happens to a value that can't be cast: `"abort"` stops the thread ([`E137`](../diagnostics.md#e137)), `"set_null"` loads it as null |

```yaml
- cast:
    columns:
      amount: decimal(18,2)
      order_date: date

- cast:
    on_error: set_null
    columns:
      legacy_code: int
```

A value can't be cast when it isn't a value of the type (`n/a` or `1.5` for an `int`,
`2026-13-45` for a `date`) or is out of its range. The same goes for a value inside an
array, struct or map. A number with a fraction casts to an integer type and loses the
fraction; text with a fraction doesn't cast. The result is the same whatever the
session's [ANSI mode](../../guides/fabric-runtime.md#ansi-mode-and-the-native-execution-engine).

With `abort`:

- None of the batch's rows are written. The error names the step, the column, the type
  and how many values couldn't be cast, but not the values, which can be business data.
- Only values the thread uses are checked. A bad value in a column or row that a later
  step drops may never be cast, and then doesn't stop the thread.
- Seed rows, a widened column and changed table settings come before the batch, so they
  stay when the cast fails.

With `set_null`, the step's `failed` statistic counts the values of each column that
became null (see [Observability](../../guides/observability.md#thread-telemetry-fields)).

### dedup

Deduplicate rows by key columns.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `keys` | `list[string]` | yes | -- | Columns to group by for deduplication |
| `order_by` | `string` | no | `null` | Sort expression to determine row ordering |
| `keep` | `string` | no | `"last"` | Which row to keep: `"first"` or `"last"` |

```yaml
- dedup:
    keys: [order_id]
    order_by: "updated_at"
    keep: last
```

### sort

Sort rows.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `list[string]` | yes | -- | Columns to sort by |
| `ascending` | `bool` | no | `true` | Sort direction |

```yaml
- sort:
    columns: [region_name, order_date]
    ascending: false
```

### union

Union the current DataFrame with one or more other sources.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `sources` | `list[string]` | yes | -- | Source aliases to union with |
| `mode` | `string` | no | `"by_name"` | Union mode: `"by_name"` or `"by_position"` |
| `allow_missing` | `bool` | no | `false` | Allow missing columns (filled with nulls) in `by_name` mode |

```yaml
- union:
    sources: [archived_orders, pending_orders]
    mode: by_name
    allow_missing: true
```

If a column is text in one source and not in another, it is text in the result.

### aggregate

Group and aggregate rows.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `group_by` | `list[string]` | no | `null` | Grouping columns. Omit for whole-DataFrame aggregation. |
| `measures` | `dict[string, SparkExpr]` | yes | -- | Map of output alias to aggregate expression. Must not be empty. |

```yaml
- aggregate:
    group_by: [region, product_category]
    measures:
      total_revenue: "sum(amount)"
      order_count: "count(*)"
      avg_price: "avg(unit_price)"
```

### window

Apply window functions over a partition specification.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `functions` | `dict[string, SparkExpr]` | yes | -- | Map of output column to window expression. Must not be empty. |
| `partition_by` | `list[string]` | yes | -- | Partition columns. Must not be empty. |
| `order_by` | `list[string]` | no | `null` | Ordering within each partition |
| `frame` | `WindowFrame` | no | `null` | Frame specification |

A `WindowFrame` object has:

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | yes | -- | `"rows"` or `"range"` |
| `start` | `int` | yes | -- | Frame start offset (use negative for preceding) |
| `end` | `int` | yes | -- | Frame end offset. Must be >= `start`. |

```yaml
- window:
    functions:
      row_num: "row_number()"
      running_total: "sum(amount)"
    partition_by: [customer_id]
    order_by: [order_date]
    frame:
      type: rows
      start: -2
      end: 0
```

### pivot

Pivot rows into columns.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `group_by` | `list[string]` | yes | -- | Grouping columns |
| `pivot_column` | `string` | yes | -- | Column whose distinct values become output columns |
| `values` | `list[string\|int\|float\|bool]` | yes | -- | Explicit pivot values. Must not be empty. |
| `aggregate` | `SparkExpr` | yes | -- | Aggregate expression applied per cell |

```yaml
- pivot:
    group_by: [customer_id]
    pivot_column: quarter
    values: ["Q1", "Q2", "Q3", "Q4"]
    aggregate: "sum(revenue)"
```

A value that can't be cast to the pivot column's type stops the thread
([`E138`](../diagnostics.md#e138)).

### unpivot

Unpivot columns into rows.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `list[string]` | yes | -- | Columns to unpivot. Must not be empty. |
| `name_column` | `string` | yes | -- | Name for the output column containing original column names |
| `value_column` | `string` | yes | -- | Name for the output column containing values. Must differ from `name_column`. |

```yaml
- unpivot:
    columns: [jan_sales, feb_sales, mar_sales]
    name_column: month
    value_column: sales_amount
```

### case_when

Create a column with conditional logic (SQL CASE WHEN equivalent).

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `column` | `string` | yes | -- | Output column name |
| `cases` | `list[CaseWhenBranch]` | yes | -- | Ordered list of when/then pairs. Must not be empty. |
| `otherwise` | `SparkExpr` | no | `null` | Default value when no condition matches |

Each `CaseWhenBranch` has:

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `when` | `SparkExpr` | yes | -- | Boolean condition |
| `then` | `SparkExpr` | yes | -- | Value when condition is true |

```yaml
- case_when:
    column: customer_tier
    cases:
      - when: "lifetime_value > 10000"
        then: "'platinum'"
      - when: "lifetime_value > 5000"
        then: "'gold'"
      - when: "lifetime_value > 1000"
        then: "'silver'"
    otherwise: "'bronze'"
```

### fill_null

Replace null values in specified columns. Supports explicit
column-to-value mapping and schema-driven type defaults.
Both modes may appear in the same step — type defaults apply
first, then explicit columns override.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `dict[string, any]` | cond. | -- | Map of column name to fill value |
| `mode` | `string` | cond. | -- | Set to `"type_defaults"` for schema-driven fills |
| `code` | `string` | cond. | -- | Semantic code: `"unknown"`, `"not_applicable"`, or `"invalid"`. Required when `mode` is set. |
| `include` | `list[string]` | no | all | Glob patterns restricting which columns are filled. Only valid when `mode` is set. |
| `exclude` | `list[string]` | no | none | Glob patterns excluding columns from fill. Only valid when `mode` is set. |
| `overrides` | `dict[string, any]` | no | -- | Per-column overrides for type-based defaults. Only valid when `mode` is set. |
| `where` | `string` | no | -- | Spark SQL predicate for conditional fill. Only restricts which rows are filled: column types, fill values, and type errors match the same step without `where`. Only valid when `mode` is set. |

At least one of `columns` or `mode` must be set. The `code`, `include`,
`exclude`, `overrides`, and `where` keys all require `mode` to be set;
supplying any of them in the explicit-columns-only form raises a
`ConfigSchemaError`.

A value in `columns` or `overrides` that can't be cast to its column's type, such as
`"n/a"` for an `int`, stops the thread ([`E138`](../diagnostics.md#e138)).

**Explicit columns:**

```yaml
- fill_null:
    columns:
      discount: 0
      notes: "N/A"
      is_active: true
```

**Type-aware mode:**

```yaml
- fill_null:
    mode: type_defaults
    code: unknown
    exclude: [id, "*_id"]
    overrides:
      region: "Unspecified"
```

**Type-default mappings:**

| Spark type | unknown | not_applicable | invalid |
|-----------|---------|----------------|---------|
| String | `"Unknown"` | `"Not Applicable"` | `"Invalid"` |
| Boolean | `false` | `false` | `false` |
| Integer/Long | `0` | `0` | `0` |
| Float/Double | `0.0` | `0.0` | `0.0` |
| Decimal | `0` | `0` | `0` |
| Date | `1970-01-01` | `1970-01-01` | `1970-01-01` |
| Timestamp | epoch | epoch | epoch |

**Composable (both modes):**

```yaml
- fill_null:
    mode: type_defaults
    code: unknown
    exclude: [id]
    columns:
      special_flag: -1
```

**Conditional fill:**

```yaml
- fill_null:
    mode: type_defaults
    code: unknown
    where: "status = 'UNKNOWN'"
```

### coalesce

Return the first non-null value from an ordered list of source columns.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `dict[string, list[string]]` | yes | -- | Map of output column to ordered list of source columns. Both the map and each source list must not be empty. |

```yaml
- coalesce:
    columns:
      email: [work_email, personal_email, backup_email]
      phone: [mobile, home_phone]
```

If one source column is text and another isn't, the output column is text.

### string_ops

Apply a Spark SQL expression template across selected string columns.
The `{col}` placeholder is replaced with each column name.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `list[string]` | yes | -- | Columns to transform |
| `expr` | `string` | yes | -- | Expression template containing `{col}` placeholder |
| `on_empty` | `string` | no | `"warn"` | Behavior when column list is empty: `"warn"` or `"abort"` |

```yaml
- string_ops:
    columns: [first_name, last_name, city]
    expr: "trim(upper({col}))"
```

### date_ops

Apply a Spark SQL expression template across selected date or timestamp
columns. The `{col}` placeholder is replaced with each column name.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `list[string]` | yes | -- | Columns to transform |
| `expr` | `string` | yes | -- | Expression template containing `{col}` placeholder |
| `on_empty` | `string` | no | `"warn"` | Behavior when column list is empty: `"warn"` or `"abort"` |

```yaml
- date_ops:
    columns: [created_at, updated_at]
    expr: "to_date({col})"
```

### concat

Concatenate multiple columns into a single string column.
Null handling, separator, and trimming are configurable.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `output_column` | `string` | yes | -- | Output column name |
| `columns` | `list[string]` | yes | -- | Ordered source columns. Must not be empty. |
| `separator` | `string` | no | `""` | String inserted between column values |
| `null_mode` | `string` | no | `"skip"` | How nulls are handled: `"skip"`, `"empty"`, or `"literal"` |
| `null_literal` | `string` | no | `"<NULL>"` | Replacement text when `null_mode` is `"literal"` |
| `trim` | `boolean` | no | `false` | Trim whitespace from inputs and result |
| `collapse_separators` | `boolean` | no | `true` | Collapse adjacent separators. Only applies when `null_mode` is `"skip"`. |

Non-string columns are auto-cast to string before concatenation; a decimal is
written in plain digits (`0.0000000001`).
When all input columns are null or blank, the result is `NULL`.

```yaml
- concat:
    output_column: full_address
    columns: [street, city, state, zip]
    separator: ", "
    null_mode: skip
    trim: true
```

### map

Map discrete values in a column using a lookup dictionary.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `column` | `string` | yes | -- | Source column to map |
| `output_column` | `string` | no | source column | Output column name |
| `values` | `dict[string, any]` | yes | -- | Value mapping dictionary. Must not be empty. |
| `default` | `any` | no | `null` | Value for unmapped inputs. Mutually exclusive with `on_unmapped: set_null` and `warn`. |
| `null_value` | `any` | no | `null` | Value when source is null. Falls back to `default` if not set. |
| `on_unmapped` | `string` | no | `"keep"` | What happens to a value the mapping doesn't list: `"keep"` leaves it as is, `"set_null"` replaces it with null, `"warn"` leaves it and reports how many there were ([`E126`](../diagnostics.md#e126)) |
| `case_sensitive` | `boolean` | no | `true` | Whether value matching is case-sensitive |

Null handling cascade: `null_value` (if set) then `default`
(if set) then null passthrough.

```yaml
- map:
    column: status_code
    output_column: status_label
    values:
      A: Active
      I: Inactive
      C: Closed
    default: Unknown
```

### format

Format columns using pattern, number, or date rules.
Multiple columns can be formatted in a single step.
Each key is a target column name with a format specification.

**Format spec keys:**

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `source` | `string` | no | target name | Source column (in-place when omitted) |
| `pattern` | `string` | cond. | -- | String pattern with `{pos:len}` placeholders (1-indexed) |
| `number` | `string` | cond. | -- | Java DecimalFormat pattern |
| `date` | `string` | cond. | -- | Java SimpleDateFormat pattern |
| `on_short` | `string` | no | `"set_null"` | Behavior when source is shorter than pattern: `"set_null"` or `"partial"` |
| `strict_types` | `boolean` | no | `false` | Reject type mismatches instead of auto-casting. For `number`, every numeric type is accepted (including `decimal`, `short`, `byte`) and formatted from its own value |

Exactly one of `pattern`, `number`, or `date` must be set
per column.

```yaml
- format:
    phone:
      pattern: "({1:3}){4:3}-{7:4}"
      source: raw_phone
    amount_display:
      number: "#,##0.00"
      source: amount
    event_date:
      date: "yyyy-MM-dd"
```

### resolve

Resolve foreign keys by joining to a named lookup dimension.
Assigns sentinel values for invalid (null/blank) and unknown
(no match) business keys. Supports single FK, compound BK,
SCD2 narrowing, batch mode, and include columns.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `name` | `string` | yes* | -- | Output FK column name |
| `lookup` | `string` | yes* | -- | Named lookup reference |
| `match` | `string`, `list`, or `dict` | yes* | -- | BK column mapping (sugar: string/list/dict) |
| `pk` | `string` | yes* | -- | Surrogate key column in lookup |
| `invalid_value` | `int` | no | `-4` | Sentinel for incomplete BK |
| `unknown_value` | `int` | no | `-1` | Sentinel for no match |
| `on_duplicate` | `string` | no | `"warn"` | `"abort"`, `"warn"`, `"first"` |
| `on_failure` | `string` | no | `"abort"` | `"abort"`, `"warn"` |
| `normalize` | `string` | no | `null` | `"trim_lower"`, `"trim_upper"`, `"trim"`, `"none"` |
| `drop_source_columns` | `bool` | no | `false` | Drop source columns after resolve |
| `include` | `list` or `dict` | no | `null` | Extra columns from lookup. See syntax below. |
| `include_prefix` | `string` | no | `null` | Prefix for included columns |
| `effective` | `EffectiveConfig` | no | `null` | SCD2 narrowing (date range or current flag) |
| `where` | `string` | no | `null` | SQL predicate filter on lookup |
| `batch` | `list[ResolveBatchItem]` | no | `null` | Batch FK specs (mutually exclusive with name/lookup/match) |

*Required in single mode. In batch mode, `name`, `lookup`, and `match` are
rejected at the top level; set them on each batch item. `pk` is optional at
the top level. These top-level fields serve as shared defaults merged into
each batch item: `pk`, `invalid_value`, `unknown_value`, `on_duplicate`,
`on_failure`, `normalize`, `drop_source_columns`, `include`,
`include_prefix`, `effective`, and `where`.

**`include` syntax:**

`include` accepts three forms:

- **String list** — column names to carry over from the lookup as-is:

  ```yaml
  include: [region_name, country_code]
  ```

- **Dict** — map of lookup column to output alias (rename on include):

  ```yaml
  include:
    region_name: region
    country_code: iso_country
  ```

- **Object list** — each entry is a `{column, as}` pair for explicit
  per-column renaming in a list form:

  ```yaml
  include:
    - { column: region_name, as: region }
    - { column: country_code, as: iso_country }
  ```

`include_prefix` applies after all three forms and prepends a string
to every included column's final name — the renamed name when a dict or
object rename is used (`region_name: region` with `include_prefix: dim_`
produces `dim_region`). `include_prefix` requires `include` to be set.

`invalid_value` and `unknown_value` must be different values; equal sentinels
are rejected because they would make the resolution stats ambiguous.

**`effective` (EffectiveConfig):** narrows the lookup to the matching SCD2
row. Use exactly one of the two modes:

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `date_column` | `string` | cond. | `null` | Fact date column checked against the lookup's validity range |
| `from` | `string` | cond. | `null` | Lookup column holding the range start (inclusive) |
| `to` | `string` | cond. | `null` | Lookup column holding the range end (exclusive) |
| `current` | `string` or `{column, value}` | cond. | `null` | Current-row flag: a column name (matches `true`), or `{column, value}` for a custom value |

Date-range mode sets `date_column`, `from`, and `to` together (all or
none) and checks the half-open interval `[from, to)`; a null `to` marks
the open-ended current row. Current-flag mode
sets only `current`. Setting both modes, or neither, fails the config
load.

See the [Resolve Step guide](../../guides/resolve.md) for
detailed examples of all modes and features.

```yaml
- resolve:
    name: plant_id
    lookup: dim_plant
    match: plant_code
    pk: id
    invalid_value: -4
    unknown_value: -1

# With include columns
- resolve:
    name: customer_id
    lookup: dim_customer
    match: customer_code
    pk: sk_customer
    include:
      - { column: customer_name, as: cust_name }
      - { column: customer_tier, as: tier }
```

### explode

Turn each item of an array column into a row. See the
[Semi-Structured Data guide](../../guides/semi-structured-data.md) for this and the next
two steps.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `column` | `string` | yes | -- | Array column |
| `as` | `string` | no | `column` | Name of the item's column, which takes the array's place |
| `outer` | `boolean` | no | `true` | Keep a row whose array is null or empty, with a null item. `false` drops it. |
| `position` | `string` | no | `null` | Name of a column for the item's place in the array, counted from 0. Must differ from the item's name. |

```yaml
- explode:
    column: lines
    as: line
    position: line_no
```

A column that isn't an array stops the thread ([`E140`](../diagnostics.md#e140)), and so
does a new name that another column has ([`E141`](../diagnostics.md#e141)). Both are found
before any data is read, in a run or a preview.

### flatten

Replace struct columns with one column per field, where the struct was.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `list[string]` | yes | -- | Struct columns. Must not be empty or repeat a name. |
| `separator` | `string` | no | `"_"` | Text between the parts of a new name |
| `prefix` | `boolean` | no | `true` | Start a new name with the struct column's name |
| `recursive` | `boolean` | no | `false` | Flatten structs inside the struct too. Arrays and maps are left whole. |

```yaml
- flatten:
    columns: [customer, shipping]
    recursive: true
```

A null struct gives null fields. A column that isn't a struct stops the thread
([`E140`](../diagnostics.md#e140)), and so do two columns with the same name
([`E141`](../diagnostics.md#e141)).

### variant_extract

Add typed columns read from JSON text or a `variant` column.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `column` | `string` | yes | -- | Column to read. It stays; a `drop` step removes it. |
| `fields` | `dict[string, VariantField]` | yes | -- | The new columns by name. Must not be empty. |
| `on_error` | `string` | no | `"abort"` | What happens to unreadable JSON and to a value that doesn't fit: `"abort"` stops the thread ([`E139`](../diagnostics.md#e139)), `"set_null"` loads null |
| `keep` | `string` | no | `null` | Name of a `variant` column for the whole document |

Each `VariantField` has:

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `path` | `string` | yes | -- | Place in the document, such as `$.order.id` or `$.lines[0]`. See [Paths](../../guides/semi-structured-data.md#paths). |
| `type` | `string` | yes | -- | Spark data type |
| `on_error` | `string` | no | the step's | `"abort"` or `"set_null"`, for this field's value |

```yaml
- variant_extract:
    column: payload
    fields:
      order_id: {path: "$.order.id", type: bigint}
      amount: {path: "$.total", type: "decimal(18,2)", on_error: set_null}
```

A path the document doesn't have, and a JSON `null`, load null under either option. A
`column` that holds neither text nor variants stops the thread
([`E140`](../diagnostics.md#e140)). A new
name that another column has stops the thread ([`E141`](../diagnostics.md#e141)). The result
is the same whatever the session's
[ANSI mode](../../guides/fabric-runtime.md#ansi-mode-and-the-native-execution-engine).

### foreach

A macro block that expands into repeated step sequences before model
hydration. Not a step type itself — expanded by the config preprocessor.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `values` | `list` | yes | -- | Items to iterate over |
| `as` | `string` | yes | -- | Variable name bound to each item during expansion |
| `steps` | `list[Step]` | yes | -- | Step template repeated for each value |

The `foreach` preprocessor substitutes the bound variable into nested
step bodies as bare `{name}` placeholders (no `$`). At expansion time
each occurrence of `{<as>}` in a string is replaced with the current
iteration value; the substituted strings are then passed to the normal
step model.

```yaml
steps:
  - foreach:
      values: [revenue, cost, margin]
      as: col
      steps:
        - derive:
            columns:
              "{col}_rounded": "round({col}, 2)"
```

---

## target

Defines where the thread writes its output.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `alias` | `string` | cond. | `null` | Delta table to write: a table name such as `schema.table` (managed by the metastore) or a table path. Used when both `alias` and `path` are set. Mutually exclusive with `connection`. |
| `path` | `string` | cond. | `null` | Path of the Delta table to write. Used as given, never joined to the project root; see [How relative locations resolve](#how-relative-locations-resolve). |
| `connection` | `string` | cond. | `null` | Name of a connection declared in `connections:`. Requires `table`. Mutually exclusive with `alias`. |
| `schema` | `string` | no | `null` | Schema override within the connection's lakehouse. Overrides `connection.default_schema`. |
| `table` | `string` | cond. | `null` | Table name within the connection's lakehouse. Required when `connection` is set; alone, a table in the [`default` connection](../../guides/connections.md#the-default-connection). |
| `mapping_mode` | `string` | no | `"auto"` | Column mapping: `"auto"` or `"explicit"`. `"auto"` passes every column to a new table and keeps an existing table's columns; `drift.columns: add` adds new ones. |
| `columns` | `dict[string, ColumnMapping]` | no | `null` | Per-column mapping specifications |
| `partition_by` | `list[string]` | no | `null` | Partition columns for the output table |
| `audit_columns` | `dict[string, string or AuditColumn]` | no | `null` | Audit columns: each name with its expression, or with a block of `expr` and `on_update` (`"update"` or `"keep"`). See [Keeping the first value](../../guides/audit-templates.md#keeping-the-first-value). |
| `audit_template` | `string or list[string]` | no | `null` | Named template(s) to apply. Resolved from `audit_templates` at any level or from built-in presets (`fabric`, `minimal`). See [Audit Templates guide](../../guides/audit-templates.md). |
| `audit_template_inherit` | `bool` | no | `true` | When `false`, suppresses any `audit_template` inherited from parent levels. Direct `audit_template` on this target still applies. |
| `audit_columns_exclude` | `list[string]` | no | `null` | Column names or glob patterns to exclude from the resolved template set. |
| `naming` | `NamingConfig` | no | `null` | Column and table naming normalization |
| `dimension` | `DimensionConfig` | no | `null` | Dimension target mode with composable SCD flags. Mutually exclusive with `fact`. See [Dimension Modeling guide](../../guides/dimension-modeling.md). |
| `fact` | `FactConfig` | no | `null` | Fact target mode with FK validation. Mutually exclusive with `dimension`. See [Fact Tables guide](../../guides/fact-tables.md). |
| `seed` | `SeedConfig` | no | `null` | Seed rows inserted on first write or when table is empty. |
| `warp` | `string \| false \| null` | no | `null` | Warp schema contract reference. A string names an explicit `.warp` file, searched beside the thread file, then at the project root; a missing file fails the load. `false` opts out of auto-discovery; `null` discovers a `.warp` named after the target. See [Warps](../../guides/warps.md#discovery). |
| `warp_mode` | `"auto" \| null` | no | `null` | Warp generation mode. `"auto"` updates the warp the thread loaded, or writes `<target name>.warp` beside the thread file, after each successful run. Only local project folders are written to: in a project loaded from a remote source (such as OneLake) or from memory, it fails the load with `C493`. See [Warps](../../guides/warps.md#auto-generation). |
| `warp_init` | `bool` | no | `false` | When `true` and a warp exists, create the Delta table from the effective warp before the first pipeline run. |
| `on_warp_violation` | `"abort" \| "warn" \| "ignore"` | no | `"warn"` | What happens when the output breaks its warp. `"abort"` stops the thread; `"warn"` reports the findings; `"ignore"` skips the check. |
| `allow_variant` | `boolean` | no | `false` | Whether the target may have `variant` columns. In Fabric, Direct Lake can't load a table with one, and the SQL analytics endpoint leaves the column out. `false` warns when the thread writes one ([`E142`](../diagnostics.md#e142)) and stops it before `drift.columns: add` puts the first one in an existing table ([`E143`](../diagnostics.md#e143)). See [Variant columns](../../guides/semi-structured-data.md#variant-columns-in-a-table). |
| `drift.tables` | `"create" \| "abort"` | no | `"create"` | What happens when the target table doesn't exist: create it, or stop the thread with `E127`. |
| `drift.columns` | `"discard" \| "add" \| "abort"` | no | `"discard"` | What happens to an output column the table doesn't have: leave it out with a warning, add it to the table, or stop. A table column the output lacks is written as null, or stops the thread under `"abort"`. |
| `drift.data_type` | `"abort" \| "widen" \| "set_null" \| "quarantine" \| "discard_row"` | no | `"abort"` | What happens when the table column can't hold an output type without loss: stop, [widen the column](../../guides/schema-drift.md#widening), write the values that don't fit as null, keep their rows in the Run Store, or leave their rows out. The last two can't be combined with `on_no_match_source: "hard_delete"` or `"soft_delete"`. See [Schema Drift](../../guides/schema-drift.md). |
| `storage.cluster_by` | `list[string]` | no | `null` | Columns to cluster the table by, in order. Not with `partition_by` (`C402`), and not in `defaults` (`C404`). See [Table Storage](../../guides/table-storage.md). |
| `storage.deletion_vectors` | `bool` | no | `null` | Whether the table marks deleted rows instead of rewriting their files. |
| `storage.optimize_write` | `bool` | no | `null` | Whether writes produce fewer, larger files. |
| `storage.auto_compact` | `bool` | no | `null` | Whether small files are compacted after a write. |
| `storage.v_order` | `bool` | no | `null` | Whether files are written in V-Order. |
| `storage.properties` | `dict[string, string]` | no | `null` | Other Delta table properties, by name. One that has its own setting is rejected (`C404`). |
| `storage.reconcile` | `bool` | no | `false` | Alter an existing table that doesn't match these settings, instead of reporting it (`S202`). |

At least one of `alias`, `path`, `connection` + `table`, or `table` alone is required.

!!! note "Mount paths (`/lakehouse/...`)"
    A source, lookup, column set, target or export location that starts with
    `/lakehouse/<mount>/` resolves to the session's mounted lakehouse as an
    `abfss://` URI, so the same path means the same table for a reader and a
    writer. A target or export given a mount path warns at load
    ([`R206`](../diagnostics.md#r206)): weevr 1.x could not write such paths.
    Prefer `table:` (the attached lakehouse) or `connection:` + `table:`.

### How relative locations resolve

Sources and targets treat a relative location differently. Source files are part
of the project; tables live in the lakehouse.

| Where | Relative value resolves against |
|-------|---------------------------------|
| Source `path` (csv, json, parquet), on a thread source or a lookup's source at any level | The project root, the folder that holds the project's configs. In Fabric, a project under the default lakehouse resolves to a `Files/...` path in that lakehouse. |
| YAML column set `path`, at any level | The project root, the same as a source `path`. |
| Delta source `alias`, target `alias` or `path` | Spark's default filesystem, unchanged (a `/lakehouse/<mount>/` path excepted, see above). In a Fabric notebook that is the attached default lakehouse, so `Tables/stg_customers` is that lakehouse's table. Run locally, it is the process's working directory. |

A value with no `/` and no `://`, such as `staging.stg_customers`, is a table name
that Spark resolves through the metastore. Absolute paths and URIs such as
`abfss://...` are used as given, except that a `/lakehouse/<mount>/...` path, for
a source, lookup, column set, target or export, resolves to the session's mounted
lakehouse as an `abfss://` URI. To address a
table in another lakehouse, use a [connection](../../guides/connections.md)
instead of a path.

### target.columns (ColumnMapping)

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `expr` | `SparkExpr` | no | `null` | Spark SQL expression for the column value. Mutually exclusive with `discard`. |
| `type` | `string` | no | `null` | Target data type (cast applied on write). A generated key made from the column of this name uses this type too; on a column that renames another (`expr`), it doesn't affect keys. |
| `on_error` | `string` | no | `"abort"` | What happens to a value that can't be cast to `type`, as for a [`cast` step](#cast): `"abort"` stops the thread, `"set_null"` makes it null, which `default` then replaces. Only valid with `type`. |
| `default` | `any` | no | `null` | Default value when the source column is null |
| `discard` | `bool` | no | `false` | Leave this column out of what is loaded into the target. Mutually exclusive with `expr`. |

### target.naming (NamingConfig)

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `columns` | `NamingPattern` | no | `null` | Pattern for column names |
| `tables` | `NamingPattern` | no | `null` | Pattern for table names |
| `exclude` | `list[string]` | no | `[]` | Column names or glob patterns to exclude from normalization |
| `on_collision` | `string` | no | `"abort"` | Behavior when the final column names (after normalization and reserved word protection) contain duplicates: `"abort"` or `"suffix"` |
| `reserved_words` | `ReservedWordConfig` | no | `null` | Reserved word protection. See [Weave schema: naming](../yaml-schema/weave.md#naming-namingconfig) for details. |

Supported patterns: `snake_case`, `camelCase`, `PascalCase`,
`UPPER_SNAKE_CASE`, `Title_Snake_Case`, `Title Case`, `lowercase`,
`UPPERCASE`, `kebab-case`, `none`.

```yaml
target:
  alias: curated_orders
  partition_by: [order_year]
  mapping_mode: auto
  columns:
    total_amount:
      type: "decimal(18,2)"
    _internal_flag:
      discard: true
  naming:
    columns: snake_case
```

### target.dimension (DimensionConfig)

Composable dimension target with behavioral flags replacing
traditional SCD type labels. See the
[Dimension Modeling guide](../../guides/dimension-modeling.md)
for detailed examples.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `business_key` | `list[string]` | yes | -- | Natural key columns |
| `surrogate_key` | `GeneratedKey` | yes | -- | The dimension's surrogate key (see below) |
| `track_history` | `bool` | no | `false` | Enable SCD versioning (close-and-insert) |
| `change_detection` | `dict[string, GroupConfig]` | no | auto | Named change detection groups. Defaults to a single auto group (`on_change: version` if `track_history`, else `overwrite`). |
| `previous_columns` | `dict[string, string]` | no | `null` | Map of output → source for prior-value tracking |
| `additional_keys` | `dict[string, GeneratedKey]` | no | `null` | Other generated key columns, by name (see below) |
| `hash_encoding` | `string` | no | `"canonical"` | How the dimension's hash inputs are encoded (see [Hash encoding](#hash-encoding)) |
| `columns` | `ScdColumnConfig` | no | defaults | SCD column names: `valid_from` (`_valid_from`), `valid_to` (`_valid_to`), `is_current` (`_is_current`) |
| `dates` | `ScdDateConfig` | no | defaults | SCD boundary dates: `min` (`1970-01-01`), the start date of system members, and `max` (`9999-12-31`), the end date of current rows |
| `seed_system_members` | `bool` | no | `false` | Insert Kimball sentinel rows on first write |
| `system_members` | `list[SystemMemberConfig]` | no | defaults | Custom sentinel rows (`sk`, `code`, `label`). `sk` must be a negative integer. Defaults: -1/unknown, -2/not_applicable |
| `label_column` | `string` | no | `null` | Column for system member labels |

**dimension.surrogate_key:** a `GeneratedKey` (see
[keys.surrogate_key](#keyssurrogate_key)). `name` is required; `columns`
defaults to `business_key`. It is the one place `algorithm: none` is allowed:
the column `name` names already holds the key and is used as-is. `none` can't
be combined with `seed_system_members` ([`C402`](../diagnostics.md#c402)),
since the engine would write sentinel keys into a column it doesn't own.

**dimension.change_detection group:**

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `name` | `string` | no | dict key | Output hash column name |
| `algorithm` | `string` | no | `null` | Hash algorithm; when omitted the engine uses `sha256` |
| `columns` | `list[string]` or `"auto"` | yes | -- | Columns to hash. `"auto"` selects remaining data columns. |
| `on_change` | `string` | yes | -- | `"version"`, `"overwrite"`, or `"static"` |
| `output` | `string` | no | `"native"` | Output type |

**dimension.additional_keys entry:** a `GeneratedKey` (see
[keys.surrogate_key](#keyssurrogate_key)). Its map key is the output column
unless it sets `name`; `columns` defaults to `business_key`.

**dimension.system_members entry:**

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `sk` | `int` | yes | -- | Surrogate key value; must be negative |
| `code` | `string` | yes | -- | Short business code (for example `UNKNOWN`) |
| `label` | `string` | yes | -- | Human-readable label |

!!! note "write/keys interaction"
    When `dimension:` is present, `write.match_keys`,
    `write.on_match`, `write.update_when`, `write.update_rules`,
    `write.mode`, `keys.business_key`,
    `keys.surrogate_key`, `keys.change_detection`,
    `keys.additional_keys`, and `keys.hash_encoding` are
    forbidden — the engine derives these from the dimension
    block, and setting one on the thread fails the config load.
    `write.on_no_match_source` and `write.on_no_match_target`
    remain available as overrides (`hard_delete` and `soft_delete`
    need `load.mode: full`). A dimension target can't be
    combined with `load.mode: cdc`.

```yaml
target:
  path: Tables/dim_customer
  dimension:
    business_key: [customer_id]
    surrogate_key:
      name: _sk_customer
      columns: [customer_id]
    track_history: true
    seed_system_members: true
```

### target.fact (FactConfig)

Fact target mode providing FK column validation and sentinel
value documentation. See the
[Fact Tables guide](../../guides/fact-tables.md).

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `foreign_keys` | `list[string]` | yes | -- | FK column names to validate exist in output |
| `sentinel_values` | `SentinelValueConfig` | no | defaults | Sentinel value conventions |

**fact.sentinel_values:**

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `invalid` | `int` | no | `-4` | Sentinel for incomplete business keys |
| `missing` | `int` | no | `-1` | Sentinel for unmatched lookups |

```yaml
target:
  path: Tables/fact_orders
  fact:
    foreign_keys: [sk_customer, sk_product, sk_date]
    sentinel_values:
      invalid: -4
      missing: -1
```

### target.seed (SeedConfig)

Seed rows inserted into the target on first write or when the
table is empty.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `on` | `string` | no | `"first_write"` | Trigger: `"first_write"` (table absent) or `"empty"` (table absent or zero rows) |
| `rows` | `list[dict]` | yes | -- | Row data as column-value dicts |

```yaml
target:
  seed:
    on: first_write
    rows:
      - id: 1
        name: Default Category
```

---

## write

Controls how data is written to the target.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `mode` | `string` | no | `"overwrite"` | Write mode: `"overwrite"`, `"append"`, `"merge"` |
| `match_keys` | `list[string]` | no | `null` | Match keys for merge mode. Required when `mode` is `"merge"`. Each batch must hold each key once, with no null in it, or the run fails before the write. |
| `on_match` | `string` | no | `"update"` | Merge behavior when a match is found: `"update"` or `"ignore"` |
| `on_no_match_target` | `string` | no | `"insert"` | Merge behavior for new source rows: `"insert"` or `"ignore"` |
| `on_no_match_source` | `string` | no | `"ignore"` | Merge behavior for missing source rows: `"hard_delete"`, `"soft_delete"`, `"ignore"`. `"hard_delete"` and `"soft_delete"` require `load.mode: full` (or no `load` block), or `incremental_parameter` with a `scope`; other load modes fail at config load. Neither can be combined with [validation rules that quarantine](../../how-to/add-validation-rules.md#not-with-deletes). |
| `update_when` | `string` | no | `"columns_differ"` | When a matched row is updated: `"columns_differ"`, `"hash_differs"` (needs `keys.change_detection`) or `"always"`. See [When a matched row is updated](../../concepts/execution-modes.md#when-a-matched-row-is-updated). |
| `update_rules` | `UpdateRules` | no | `null` | Columns of an updated row that don't take the new value, by rule: `never`, `set_once`, `max`, `min`, `ignore_nulls`. Each is a list of columns; one can be `"*"`. See [Rules for single columns](../../concepts/execution-modes.md#rules-for-single-columns). |
| `soft_delete_column` | `string` | no | `null` | Column to flag soft deletes. Required when `on_no_match_source` is `"soft_delete"`. |
| `soft_delete_value` | `bool` | no | `true` | Value written to the soft delete column when a row is soft-deleted. |
| `soft_delete_active_value` | `bool` | no | `null` | Value written to the soft delete column for active rows (matched updates and new inserts). When omitted, those rows receive `null`. |
| `scope` | `WriteScope` | no | `null` | The part of the target the run owns: `columns` (a list) or `where` (a Spark SQL condition), not both. An overwrite replaces only those rows, and `on_no_match_source` acts only on them. Can't be set in `defaults`. See [Limit a write to a part of the table](../../concepts/execution-modes.md#limit-a-write-to-a-part-of-the-table). |

Every key but `mode` and `scope` applies to `mode: merge` only. Setting one without it fails
the load with [C404](../diagnostics.md#c404). A dimension target always merges: it
takes `on_no_match_target`, `on_no_match_source`, `scope` and the `soft_delete_*` keys
without a `mode`, and rejects `mode`, `match_keys`, `on_match`, `update_when` and
`update_rules`. The last two also need `on_match: update`. `scope` needs an overwrite, or
a merge or dimension whose `on_no_match_source` deletes. An unknown key under `write` fails
the load with [C110](../diagnostics.md#c110).

```yaml
write:
  mode: merge
  match_keys: [order_id]
  on_match: update
  on_no_match_target: insert
  on_no_match_source: soft_delete
  soft_delete_column: is_deleted
  soft_delete_value: true
  soft_delete_active_value: false
```

---

## keys

Key management for business keys, generated keys, and change detection hashes.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `business_key` | `list[string]` | no | `null` | Columns forming the natural business key |
| `surrogate_key` | `GeneratedKey` | no | `null` | The thread's surrogate key |
| `additional_keys` | `dict[string, GeneratedKey]` | no | `null` | Any other generated key columns, such as fact foreign-key hashes, by name |
| `change_detection` | `ChangeDetectionConfig` | no | `null` | Change detection hash settings |
| `hash_encoding` | `string` | no | `"canonical"` | How hash inputs are encoded: `"canonical"` or `"legacy"` (see [Hash encoding](#hash-encoding)) |

### keys.surrogate_key

A `GeneratedKey`: one model for every generated key column, used by
`keys.surrogate_key`, `keys.additional_keys`, `dimension.surrogate_key` and
`dimension.additional_keys`.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `name` | `string` | surrogate keys | map key | Output column name. An `additional_keys` entry without one outputs to its map key. |
| `algorithm` | `string` | no | `"sha256"` | Derivation strategy (see the table below) |
| `columns` | `list[string]` | no | `business_key` | Input columns |
| `separator` | `string` | `concat` only | `null` | Text `concat` puts between values. Not allowed with any other strategy. |
| `output` | `string` | no | `"native"` | For integer-returning algorithms (xxhash64, crc32, murmur3) and `copy`: `"native"` keeps the algorithm's type, or for `copy` the type the target stores the column as; `"string"` casts to StringType. No effect on sha*/md5. |

`algorithm` says how the key's value is derived from its columns:

| Strategy | Value | Columns |
|----------|-------|---------|
| `sha256` (default), `sha1`, `sha384`, `sha512`, `md5`, `xxhash64`, `crc32`, `murmur3` | A hash of the columns' values | at least one |
| `concat` | The values joined with `separator`, as a string. Any NULL value makes the key NULL. | at least two |
| `copy` | The one column's value, in the type the target stores that column as. The source column stays. | exactly one |
| `none` | Nothing: the column `name` names already holds the key. Only on `dimension.surrogate_key`. | none allowed |

Each rule fails the config load with its own code:

- a wrong column count for the strategy: [`C446`](../diagnostics.md#c446);
- an empty `columns` list: [`C401`](../diagnostics.md#c401);
- `none` anywhere but `dimension.surrogate_key`: [`C447`](../diagnostics.md#c447);
- `columns` on a `none` key, or `separator` on anything but `concat`:
  [`C404`](../diagnostics.md#c404);
- `concat` without `separator`, or a key that derives a value but has no
  `columns` and no `business_key` to default to: [`C403`](../diagnostics.md#c403);
- two generated columns with the same name: [`C442`](../diagnostics.md#c442).

A column a key reads, or the existing column of a `none` key, that is missing
at run time fails the thread with [`E125`](../diagnostics.md#e125).

`copy` is not a rename: the source column is kept. To use a pre-existing key
column under a better name, rename it in a pipeline step and declare it with
`none`.

!!! note "Algorithm choice"
    `crc32` has a small 32-bit output space with higher collision risk.
    `murmur3` (Spark's `hash()`) may produce different results across
    Spark major versions. Neither is recommended for high-cardinality
    surrogate key use cases.

### Hash encoding

Every hash a key block computes (surrogate key, additional keys, change
detection) is taken over an encoding of its input values:

- `canonical` (default): each value is written as `<length>:<text>`, or `~`
  for NULL, with nothing between values. Two different sets of values never
  give the same hash input, and NULL never hashes like any text. Values are
  rendered independently of session settings: timestamps as microseconds
  since the epoch, decimals without trailing zeros (so a change of declared
  scale keeps the key), binary as hex.
- `legacy`: the 1.x encoding, kept byte for byte. Values are cast to text and
  joined with `|`, and NULL becomes the text `__NULL__`. Value sets that join
  to the same text hash identically: `('a|b', 'c')` and `('a', 'b|c')` get
  the same key. Timestamps follow the session time zone.

The two encodings never give the same value, so a table keeps the encoding
it was written with. Migrating a 1.x project sets `hash_encoding: legacy` on
every block that hashes ([migration rule 13](../migration-rules.md#13-pin-the-legacy-hash-encoding)).
`concat`, `copy` and `none` compute no hash and are not affected. See the
guarantee [`keys.encoding-injective`](../guarantees.md#keys-encoding-injective).

Each input that a target column stores is read in that column's type, whatever type it arrives
in; any other input keeps its own type (see
[The type a key is made from](../../guides/dimension-modeling.md#the-type-a-key-is-made-from)).
This applies to every algorithm except `none`.

### keys.additional_keys

Generated key columns beside the surrogate key, by name. Each entry is a
`GeneratedKey`; its map key is the output column unless it sets `name`. A
fact thread declares one entry per dimension it references:

```yaml
keys:
  business_key: [order_id]
  surrogate_key:
    name: order_sk
  additional_keys:
    customer_fk:
      columns: [customer_nbr, org]   # the customer dimension's business key
    product_fk:
      columns: [sku]
    order_code:
      columns: [org, order_id]
      algorithm: concat
      separator: "-"
```

Additional keys are stored columns only; they don't change how rows merge.
Under a dimension target, declare them in `dimension.additional_keys`
instead ([`C487`](../diagnostics.md#c487)).

### keys.change_detection

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `name` | `string` | yes | -- | Output column name for the change hash |
| `columns` | `list[string]` | yes | -- | Columns included in the hash |
| `algorithm` | `string` | no | `"md5"` | Hash algorithm: `"xxhash64"`, `"sha1"`, `"sha256"`, `"sha384"`, `"sha512"`, `"md5"`, `"crc32"`, `"murmur3"` |
| `output` | `string` | no | `"native"` | Output type for integer-returning algorithms. `"native"` preserves the algorithm's return type; `"string"` casts to StringType. |

```yaml
keys:
  business_key: [order_id]
  surrogate_key:
    name: sk_order
    algorithm: sha256
  change_detection:
    name: change_hash
    columns: [status, amount, updated_at]
    algorithm: md5
```

---

## load

Incremental load configuration with watermark tracking.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `mode` | `string` | no | `"full"` | Load mode: `"full"`, `"incremental_watermark"`, `"incremental_parameter"`, `"cdc"` |
| `watermark_column` | `string` | no | `null` | Column for watermark comparison. Required for `incremental_watermark`. May be combined with `cdc` mode when `cdc.operation_column` is set, to narrow the read window for append-only CDC history tables; rejected when `cdc.preset` is `"delta_cdf"`. |
| `watermark_type` | `string` | no | `null` | Data type of the watermark column: `"timestamp"`, `"date"`, `"int"`, `"long"`. Required for `incremental_watermark`, and in `cdc` mode whenever `watermark_column` is set. |
| `watermark_inclusive` | `bool` | no | `false` | Include rows equal to the last watermark value (use with merge/overwrite for idempotency) |
| `watermark_store` | `WatermarkStoreConfig` | no | `null` | Watermark persistence backend |
| `cdc` | `CdcConfig` | no | `null` | CDC configuration. Required when `mode` is `"cdc"`. |
| `watermark_format` | `string` | no | `null` | Spark `DateTimeFormatter` pattern used to parse a string-typed `watermark_column` at read time. Only valid with `watermark_type` of `"timestamp"` or `"date"`. |

### load.watermark_store

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | no | `"table_properties"` | Store type: `"table_properties"` (zero-config) or `"metadata_table"` |
| `table_path` | `string` | no | `null` | Path to metadata table. Required for `"metadata_table"` type. |

### load.cdc

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `preset` | `string` | no | `null` | Preset name: `"delta_cdf"`. Mutually exclusive with `operation_column`. |
| `operation_column` | `string` | no | `null` | Column containing operation type. Mutually exclusive with `preset`. |
| `insert_value` | `string` | no | `null` | Value indicating an insert operation |
| `update_value` | `string` | no | `null` | Value indicating an update operation |
| `delete_value` | `string` | no | `null` | Value indicating a delete operation |
| `on_delete` | `string` | no | `"hard_delete"` | Delete behavior: `"hard_delete"` or `"soft_delete"`. With `"soft_delete"`, an insert or update for a deleted key restores the row and clears its flag. |

Either `preset` or `operation_column` must be set (but not both). When using
explicit mapping, at least `insert_value` or `update_value` is required.

When `cdc.operation_column` is set (the explicit mapping path), `load.mode: cdc`
may be combined with `watermark_column` and `watermark_type` to narrow the
read window. This is the recommended pattern for append-only CDC history
tables — for example, SAP data landed by Fabric Open Database Mirror, where
every change row carries a change timestamp like `AEDATTM`. Without the
watermark, weevr re-reads the full history on every run; with it, the second
and subsequent runs only read rows past the persisted high-water mark. The
HWM is captured from the source DataFrame *before* operation routing, so
delete rows participate in advancing the window.

The `cdc.preset: delta_cdf` path is unchanged — it relies on Delta Change
Data Feed's commit-version tracking and rejects `watermark_column` because
the two mechanisms are redundant.

### When load rules are checked

Load-mode rules are all enforced at config load (`load_config`,
`load_resolved`, `Context.load`, and every `Context.run` mode), so a config
that breaks one never starts running.

- **When the thread is validated**, each thread on its own:
    - `incremental_watermark` requires `watermark_column` and `watermark_type`.
    - `cdc` requires a `cdc` block, and a `cdc` block is only valid when
      `mode` is `cdc`.
    - In `cdc` mode, `watermark_column` requires `watermark_type` and is
      rejected with `preset: delta_cdf`.
    - `watermark_format` requires `watermark_column`, and `watermark_type`
      of `timestamp` or `date`.
    - In `incremental_watermark` mode, a `dedup` on the primary (first) source
      requires `order_by: "<watermark_column> DESC"`.
    - In `cdc` mode, the primary (first) source can't set `dedup` (the merge
      keeps the latest change per key), and `target.dimension` is rejected.
- **At the end of the load**, on every thread after loom and weave defaults
  are applied, so an inherited `write.mode` counts. A failure raises a
  `ConfigError` that names the thread and its file:
    - `cdc` requires `write.mode: merge`.
    - `cdc` with an explicit mapping that sets `update_value` or
      `delete_value` requires `watermark_column`, so same-key changes have a
      defined order (insert-only mappings and `delta_cdf` are exempt).
    - `incremental_watermark` requires `write.mode` of `append` or `merge`;
      the default `overwrite` is rejected because each run would replace the
      target with only the new slice.
    - `watermark_inclusive: true` with `write.mode: append` adds a load
      warning (re-read rows can duplicate).
    - `incremental_parameter` with no `${param.*}` reference in the thread's
      steps or sources, as written, adds a load warning.

A `Thread` built in code and passed straight to `execute_thread` skips the
load, so the engine still rejects the error cases above with an
`ExecutionError` before reading anything.

```yaml
# Incremental watermark load
load:
  mode: incremental_watermark
  watermark_column: updated_at
  watermark_type: timestamp
  watermark_store:
    type: table_properties
```

```yaml
# CDC via Delta Change Data Feed (preset)
load:
  mode: cdc
  cdc:
    preset: delta_cdf
```

```yaml
# CDC with watermark column — generic CDC composed with a watermark.
# Recommended for SAP Open Database Mirror history tables and similar
# append-only CDC sources.
load:
  mode: cdc
  cdc:
    operation_column: OPFLAG
    insert_value: "I"
    update_value: "U"
    delete_value: "D"
    on_delete: soft_delete
  watermark_column: AEDATTM
  watermark_type: timestamp
  # watermark_store omitted: defaults to table_properties on the target Delta table
```

```yaml
# CDC with a string-typed watermark column — declares the parse pattern.
# Use this for SAP/mainframe sources where AEDATTM lands as text rather
# than a Delta TIMESTAMP column.
load:
  mode: cdc
  cdc:
    operation_column: OPFLAG
    insert_value: "I"
    update_value: "U"
    delete_value: "D"
  watermark_column: AEDATTM
  watermark_type: timestamp
  watermark_format: "yyyy-MM-dd HH:mm:ss.SSSSSX"
```

---

## validations

Pre-write data quality rules. Each rule is evaluated as a Spark SQL boolean
expression against the DataFrame before it is written.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `name` | `string` | yes | -- | Human-readable rule name |
| `expr` | `SparkExpr` | yes | -- | Spark SQL boolean expression |
| `on_failure` | `string` | no | `"quarantine"` | What happens when rows fail: `"warn"` reports and loads every row, `"quarantine"` keeps the failing rows in the Run Store and loads the rest, `"abort"` stops the thread before it writes. `"quarantine"` [can't be combined with unmatched-row deletes](../../how-to/add-validation-rules.md#not-with-deletes) |
| `severity` | `string` | no | follows `on_failure` | How a failure is reported: `"info"`, `"warn"` or `"error"`. Unset, it is `"warn"` for `on_failure: warn`, else `"error"` |

```yaml
validations:
  - name: positive_amount
    expr: "amount > 0"
    on_failure: quarantine
  - name: valid_status
    expr: "status IN ('active', 'inactive', 'pending')"
    on_failure: warn
```

---

## assertions

Post-execution assertions evaluated against the target dataset after writing.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | yes | -- | Assertion type: `"row_count"`, `"column_not_null"`, `"unique"`, `"expression"`, `"fk_sentinel_rate"` |
| `severity` | `string` | no | `"warn"` | How a failure is reported: `"info"`, `"warn"` or `"error"`. An assertion never stops its thread |
| `columns` | `list[string]` | no | `null` | Columns for `column_not_null`, `unique`, and `fk_sentinel_rate` assertions |
| `min` | `int` | no | `null` | Minimum value for `row_count` assertions |
| `max` | `int` | no | `null` | Maximum value for `row_count` assertions |
| `expr` | `SparkExpr` | no | `null` | Spark SQL expression for `expression` assertions |
| `column` | `string` | cond. | `null` | Single column for `fk_sentinel_rate` (mutually exclusive with `columns`) |
| `sentinel` | `int` or `string` | cond. | `null` | Single sentinel value for `fk_sentinel_rate` (mutually exclusive with `sentinels`) |
| `sentinels` | `dict[string, SentinelGroup]` | cond. | `null` | Named sentinel groups for `fk_sentinel_rate`. Each value is either a raw integer sentinel, a system-member code string (e.g. `"invalid"`), or a `{value, max_rate}` dict. |
| `max_rate` | `float` | no | `null` | Maximum sentinel rate threshold for `fk_sentinel_rate` |
| `message` | `string` | no | `null` | Custom failure message for `fk_sentinel_rate` |

For `fk_sentinel_rate`: at least one of `column` or `columns` is
required, and at least one of `sentinel` or `sentinels` is required.

```yaml
assertions:
  - type: row_count
    min: 1
    severity: error
  - type: column_not_null
    columns: [order_id, customer_id]
    severity: error
  - type: unique
    columns: [order_id]
  - type: expression
    expr: "count(CASE WHEN amount < 0 THEN 1 END) = 0"
    severity: warn
  - type: fk_sentinel_rate
    column: plant_id
    sentinel: -4
    max_rate: 0.05
    message: "plant FK invalid rate exceeded"
```

---

## on_failure

What happens to the remaining threads in the weave when this thread fails. Set it
on the thread, or for every thread below a scope in that scope's `defaults:`.

- `abort_weave` (default) -- Skip every thread that hasn't run.
- `skip_downstream` -- Skip only the threads that depend on the failed thread;
  independent threads run.

```yaml
on_failure: skip_downstream
```

---

## execution

Declared but **not applied** at thread scope in v1.x — a run-start
warning names the unapplied fields. Declare execution settings on the
loom or weave top level instead. See the
[Execution Settings guide](../../guides/execution-settings.md).

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `max_parallel_threads` | `int` | no | unset | Cap on concurrently executing threads per group (`>= 1`) |
| `capture_samples` | `bool` | no | `false` | Capture 10-row output/quarantine samples at write time. Preview always samples. |

```yaml
execution:
  capture_samples: true
```

The log level and span collection are telemetry settings (`telemetry.level`,
`telemetry.spans`); `log_level` and `trace` under `execution:` fail with
[`C112`](../diagnostics.md#c112).

---

## params

Typed parameter declarations. Parameters can be referenced in expressions using
`${param.name}` syntax. Declaring is optional: an undeclared reference still
binds from a runtime param or an entry pin, but warns `P120`. A declaration
type-checks and coerces the value, supplies a default, and fails the load with
`P101` when a required param has no value. A thread's declaration shadows the
same name declared on its weave or loom. How values bind, and the coercion
table, are in the [Params guide](../../guides/params.md).

Each entry maps a parameter name to a `ParamSpec`:

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `name` | `string` | yes | -- | Parameter name |
| `type` | `string` | yes | -- | Data type: `"string"`, `"int"`, `"float"`, `"bool"`, `"date"`, `"timestamp"`, `"list[string]"` |
| `required` | `bool` | no | `true` | Whether the parameter must have a value. A required param with no `default` must be supplied, by runtime params or an entry pin |
| `default` | `any` | no | `null` | Default value when nothing supplies one, coerced to `type` |
| `description` | `string` | no | `""` | Human-readable description |

```yaml
params:
  start_date:
    name: start_date
    type: date
    required: true
    description: "Start of the reporting window"
  region_filter:
    name: region_filter
    type: string
    required: false
    default: "ALL"
```

---

## lookups

Thread-level lookup definitions. The structure is identical to
[weave-level lookups](weave.md#lookups). When a thread and its parent weave
define a lookup with the same name, the thread-level definition wins.

```yaml
lookups:
  dim_region:
    source:
      type: delta
      alias: ref.dim_region
    key: [region_id]
    values: [region_name, country_code]
    materialize: true
    strategy: broadcast
```

---

## column_sets

Thread-level column set definitions for rename steps. The structure is
identical to [weave-level column_sets](weave.md#column_sets). When the same
name is defined at both thread and weave level, the thread-level definition
wins.

```yaml
column_sets:
  local_overrides:
    source:
      type: yaml
      path: mappings/thread_overrides.yaml
    on_unmapped: keep
```

---

## variables

Thread-level typed variable declarations. Variables can be set by
`sql_statement` hook steps via `set_var` and referenced in downstream config
as `${var.name}`. The structure is identical to
[weave-level variables](weave.md#variables-variablespec).

```yaml
variables:
  row_count:
    type: int
    default: 0
```

---

## pre_steps / post_steps

Hook steps that run before or after the thread's core execution. The
structure is identical to
[weave-level pre_steps / post_steps](weave.md#pre_steps-post_steps-hookstep).

Each `quality_gate` takes only its own check's fields; see
[quality_gate](weave.md#quality_gate) for them and for `severity`.

Thread-level hook lists are **not** cascaded from the parent weave. Each
level runs its own list independently. `pre_steps` run before any source is
read; `post_steps` run after write, assertions, and exports.

```yaml
pre_steps:
  - type: quality_gate
    name: check_source_freshness
    check: source_freshness
    source: raw.orders
    max_age: "4h"

post_steps:
  - type: log_message
    message: "Thread complete. Rows written: ${var.row_count}."
    level: info
```

---

## connections

Named OneLake connection declarations. Connections identify a Fabric workspace
and lakehouse by name or by GUID (both the same form, `R207` otherwise), as
literals, `${param.*}` or `${fabric.*}` references. Sources, targets, exports,
lookups and column sets can then refer to a connection by name instead of
embedding GUIDs or `abfss://` paths inline.

Connections cascade from project to loom to weave to thread. When the same name is defined
at multiple levels, the most-specific level wins.

| Key | Type | Required | Default | Description |
|-----|------|----------|---------|-------------|
| `type` | `string` | yes | -- | Connection type. Currently only `"onelake"` is supported. |
| `workspace` | `string` | yes | -- | Workspace name or GUID (the same form as `lakehouse`), a `${param.*}` reference to a declared param, or `${fabric.workspace_id}`. |
| `lakehouse` | `string` | yes | -- | Lakehouse name or GUID (a name resolves to `<name>.Lakehouse`), a `${param.*}` reference to a declared param, or `${fabric.lakehouse_id}`. |
| `default_schema` | `string` | no | `null` | Default schema for tables in this connection. Can be overridden per-source or per-target with `schema:`. |

`${fabric.workspace_id}`, `${fabric.lakehouse_id}`, and
`${fabric.workspace_name}` are read at load from the
active Fabric session. Using these variables makes a connection
portable across environments without changing GUIDs. Runtime params
never supply them; see [Params guide: Fabric values](../../guides/params.md#fabric-values).

A connection resolves its `${param.x}` references in the scope of the
config that declares it. A pin on a weave's thread entry does not change a
connection the weave declares; declare the connection again in the thread
to use the pinned value.

See the [Connections guide](../../guides/connections.md) for cross-lakehouse
examples, schema overrides, and migration patterns.

```yaml
connections:
  raw:
    type: onelake
    workspace: "${fabric.workspace_id}"
    lakehouse: "${fabric.lakehouse_id}"
    default_schema: raw

  archive:
    type: onelake
    workspace: "a1b2c3d4-0000-0000-0000-111111111111"
    lakehouse: "e5f6a7b8-0000-0000-0000-222222222222"

sources:
  orders:
    connection: raw
    table: orders

  archived_orders:
    connection: archive
    schema: history
    table: orders

target:
  connection: raw
  table: fact_orders
```

---

## Complete example

```yaml
kind: thread
config_version: "2.0"

sources:
  orders:
    type: delta
    alias: raw_orders
    dedup:
      keys: [order_id]
      order_by: "updated_at DESC"
  customers:
    type: delta
    alias: dim_customers

steps:
  - filter:
      expr: "status != 'cancelled'"
  - join:
      source: customers
      type: left
      on: [customer_id]
  - derive:
      columns:
        total_amount: "quantity * unit_price"
        order_year: "year(order_date)"
  - select:
      columns:
        - order_id
        - customer_id
        - customer_name
        - total_amount
        - order_year
        - updated_at

target:
  alias: curated_orders
  partition_by: [order_year]
  naming:
    columns: snake_case

write:
  mode: merge
  match_keys: [order_id]
  on_match: update
  on_no_match_target: insert

keys:
  business_key: [order_id]
  surrogate_key:
    name: sk_order
  change_detection:
    name: change_hash
    columns: [total_amount, customer_name]

load:
  mode: incremental_watermark
  watermark_column: updated_at
  watermark_type: timestamp

validations:
  - name: positive_total
    expr: "total_amount >= 0"
    on_failure: quarantine

assertions:
  - type: row_count
    min: 1
    severity: error
  - type: unique
    columns: [order_id]

on_failure: skip_downstream

tags: [orders, curated]
```
