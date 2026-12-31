# Audit Column Templates

Audit templates let you define a named set of audit columns once and apply them
across many threads. They are an alternative to repeating the same
`target.audit_columns` block in every thread file.

## Overview

Inline `target.audit_columns` works well for a single thread. As the number of
threads grows, maintaining consistent audit metadata across every file becomes
error-prone. Audit templates address this by separating the column definitions
from their application points.

Templates are declared under an `audit_templates` key at project
(`weevr.yaml`), loom, weave, or thread level. A thread then references one or
more templates by name using `target.audit_template`. The engine resolves the
column set at execution time and appends the columns after all transformation
steps, alongside any inline `target.audit_columns` entries.

## Built-in presets

weevr ships two presets that can be referenced without any declaration.

### `fabric`

Nine columns for Fabric pipeline runs. All values are sourced from pipeline
and notebook parameters or Spark context.

| Column | Expression |
|--------|-----------|
| `_batch_id` | `${param.batch_id}` |
| `_batch_version` | `${param.batch_version}` |
| `_batch_source` | `${param.batch_source}` |
| `_batch_process_ts` | `current_timestamp()` |
| `_pipeline_id` | `${param.pipeline_id}` |
| `_pipeline_name` | `${param.pipeline_name}` |
| `_workspace_id` | `${param.workspace_id}` |
| `_spark_app_id` | `spark_context().applicationId` |
| `_task_ts` | `current_timestamp()` |

The `param.*` references must be satisfied at runtime. Declare the
corresponding parameters in your loom or weave `params` block, or pass them
from a Fabric pipeline activity.

### `minimal`

Three columns for basic load tracking. Useful for lakehouses where Fabric
pipeline parameters are not available.

| Column | Expression |
|--------|-----------|
| `_weevr_loaded_at` | `current_timestamp()` |
| `_weevr_run_id` | `${param.run_id}` |
| `_weevr_thread` | `${thread.name}` |

## Context variables

Audit column expressions — in custom templates and inline `audit_columns` alike — can
use the same execution context variables as the presets. They are resolved when the
thread runs, not when the config loads:

| Variable | Value |
|----------|-------|
| `${thread.name}` | Thread name |
| `${thread.qualified_key}` | Thread file path relative to the project root (e.g. `threads/orders.thread`) |
| `${thread.source}` | Alias of the thread's first source |
| `${thread.sources}` | JSON array of the thread's sources |
| `${weave.name}` | Weave name (empty when the thread runs outside a weave) |
| `${loom.name}` | Loom name (empty when the thread runs outside a loom) |
| `${run.timestamp}` | ISO 8601 UTC timestamp of execution start |
| `${run.id}` | UUID4 unique per execution |

The value is substituted as text into the Spark SQL expression, so quote it to get a
string literal:

```yaml
target:
  alias: curated.orders
  audit_columns:
    _source_thread: "'${thread.name}'"
```

## Configuration

### Declaring a custom template

Define templates in `weevr.yaml` to share them across every loom, or at loom
level to share them across all weaves and threads.
Define at weave level to scope them to that weave. Define at thread level for
thread-local templates.

```yaml
# In a loom file
audit_templates:
  lineage:
    _source_system: "${param.source_system}"
    _load_ts: "current_timestamp()"
    _run_id: "${param.run_id}"
```

The flat form above is shorthand. The same template can be nested under
`columns`, which loads identically:

```yaml
audit_templates:
  lineage:
    columns:
      _source_system: "${param.source_system}"
      _load_ts: "current_timestamp()"
      _run_id: "${param.run_id}"
```

Because a template with a `columns` key is read as the nested form, a flat
template cannot define an audit column named `columns`. Use the nested form
for that column.

### Keeping the first value

An audit column is evaluated again whenever its row is updated. To keep the value the row
was first written with, write the entry as a block with `on_update: keep`:

```yaml
audit_templates:
  standard:
    created_at: {expr: "current_timestamp()", on_update: keep}
    updated_at: "current_timestamp()"
```

| `on_update` | When a row is updated |
|---|---|
| `update` (default) | The expression is evaluated again |
| `keep` | The stored value stays |

- The block works in templates and in inline `audit_columns`, for merges, change feeds and
  dimensions. A new version of a dimension member is a new row with its own values.
- An audit column never causes an update. `updated_at` moves only when something else in the row
  does (see [When a matched row is updated](../concepts/execution-modes.md#when-a-matched-row-is-updated)).
- A row that a change feed deletes and inserts again is a new row, so `created_at` starts again.
  One exception: when both changes come in one window and the values are the ones already stored, as
  after an upstream overwrite, the row isn't touched, unless `update_when` is `always`.
- An `overwrite` target starts every row again, since it replaces the table.
- A `keep` column added to an existing table is null for the rows that exist, since weevr doesn't
  know when they were written.
- An entry from a nearer tier replaces the whole entry, `on_update` included.

### Applying a template to a thread

Reference a template by name in `target.audit_template`:

```yaml
# In a thread file
target:
  alias: curated.orders
  audit_template: lineage
```

### Using a built-in preset

Built-in presets are referenced the same way — no declaration needed:

```yaml
target:
  alias: curated.orders
  audit_template: fabric
```

## Composition: template + inline columns

When a thread specifies both `audit_template` and inline `audit_columns`, the
two sets are merged additively. Inline entries take precedence over same-named
template entries:

```yaml
target:
  alias: curated.orders
  audit_template: minimal
  audit_columns:
    _weevr_run_id: "${param.custom_run_id}"   # overrides minimal preset
    _domain: "'orders'"                        # additional column
```

The resolved set here would be `_weevr_loaded_at` and `_weevr_thread` from the
preset, plus `_weevr_run_id` and `_domain` from the inline block (the inline
`_weevr_run_id` replaces the preset value).

## Multi-template: list syntax

`audit_template` accepts either a single string or a list. When a list is
given, templates are merged left to right — later entries override earlier ones
on name collision. Inline `audit_columns` always win over any template.

```yaml
target:
  alias: curated.orders
  audit_template:
    - lineage
    - compliance
  audit_columns:
    _override: "'manual'"
```

## Inheritance: cascade behavior

Template *definitions* (`audit_templates` blocks) from all levels are
always collected into a single namespace. A thread can reference any
template defined at project, loom, weave, or its own level regardless of
inheritance settings.

Template *references* (`audit_template` on the target) and inline
`audit_columns` cascade additively from project → loom → weave → thread. To
suppress inherited references and inline columns from parent levels,
set `audit_template_inherit: false` on the target:

```yaml
target:
  alias: curated.reference_data
  audit_template_inherit: false
  audit_template: custom_local
  audit_columns:
    _loaded_at: "current_timestamp()"
```

This suppresses inherited template references and inline columns
from the project, loom, and weave. The thread's own `audit_template` and
`audit_columns` still apply. Template definitions from parent
levels remain available for resolution.

## Exclusion: `audit_columns_exclude`

To suppress specific columns from a resolved template without replacing the
whole template, use `target.audit_columns_exclude`. This accepts a list of
exact column names or glob patterns:

```yaml
target:
  alias: curated.orders
  audit_template: fabric
  audit_columns_exclude:
    - _batch_version
    - _pipeline_*
```

The `_pipeline_*` pattern matches `_pipeline_id`, `_pipeline_name`,
and any other columns matching the glob. Exclusions are applied after
the full merge of templates and inline `audit_columns` — all columns
are subject to exclusion regardless of origin.

## Shadow warnings

weevr logs a warning at configuration load time when a user-defined
template name matches a built-in preset name. This catches accidental
shadowing of shipped defaults:

```text
WARN User-defined template 'fabric' shadows built-in preset
     with the same name
```

The user-defined template always takes precedence. The warning is
informational — it confirms that the built-in preset is not in use.

## Migration: `defaults.audit_columns`

Older configurations may cascade audit columns from the loom or weave level
with `defaults.audit_columns`. That key was removed in weevr 2.0: a document
that uses it fails to load (`C112`). Move the block under
`defaults.target.audit_columns`:

```yaml
# Removed (fails to load)
defaults:
  audit_columns:
    _loaded_at: "current_timestamp()"
    _run_id: "${param.run_id}"
```

```yaml
# Current
defaults:
  target:
    audit_columns:
      _loaded_at: "current_timestamp()"
      _run_id: "${param.run_id}"
```

`defaults.target.audit_columns` is fully supported. However, `audit_templates` offers a cleaner
separation: the column definitions live in a named block rather than being
embedded inside a `defaults.target` path. Consider migrating long-running
configurations to templates when you need to reference the same set from
multiple looms.

Both mechanisms can coexist, at every tier from the project down. Each
tier's `defaults.target.audit_template` references and
`defaults.target.audit_columns` entries are applied as if they were on each
thread's target. Tiers merge outermost first (project, loom, weave, thread).
Within a tier, template columns come first, then that tier's
`defaults.target.audit_columns`. A nearer tier wins a column-name clash, and
the thread's own inline `audit_columns` win over everything.

A thread's own `target.audit_template` is applied at load whether the thread
runs in a weave or standalone.

## Chained threads: `R150`

A thread that reads another thread's target finds that target's audit columns
already there. When the downstream thread's effective audit columns (after the
cascade and its exclusions) include a column the upstream target already
carries, adding it again fails at run time. weevr reports this at load as the
warning `R150`, on the downstream thread, listing the overlapping columns. It
is a warning, not an error: a source that projects the columns away still
triggers it.

Edges across weaves in a loom count: a thread in a later weave that reads an
earlier weave's target is checked as well.

Fix it with `target.audit_columns_exclude` on the downstream thread:

```yaml
target:
  alias: gold.orders_enriched
  audit_columns_exclude:
    - _loaded_at
    - _run_id
```

Audit columns defined in `defaults:` at any tier, including the project,
reach every thread, so a chain of threads in one project triggers `R150` often
until the downstream threads exclude them.
