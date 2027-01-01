# Exports (Secondary Outputs)

Exports let a thread write its output data to additional locations beyond
the primary Delta target. This avoids duplicating thread pipelines for
common patterns like Parquet archiving, CSV extracts for non-Spark
systems, or compliance copies.

## Overview

Exports write the **same DataFrame** that goes to the primary target —
post-mapping and with audit columns applied. They are declared in the
`exports:` key at the thread level, or in `defaults:` at the project, loom, or
weave level, and execute sequentially after the primary write, watermark persistence, and
post-write assertions.

!!! warning "An export replaces its whole destination"
    A thread with a
    [`write.scope`](../concepts/execution-modes.md#limit-a-write-to-a-part-of-the-table)
    changes only a part of its target, but its exports still replace everything at their
    destination with the run's batch. After a run for January, the export holds January only.
    Put a run's part in the export's path, or export from the target in a thread of its own.

!!! warning "Aborted exports are not retried"
    Because the watermark is saved before exports run, an export with
    `on_failure: abort` that fails leaves the watermark advanced: the next
    run reads only newer rows, and the failed batch is never exported.
    On an append target the same happens when saving the watermark fails
    after the write: the run stops before its exports, and the next run
    continues from the watermark recorded in the target's commit
    ([Recovery after a failed state save](../concepts/idempotency.md#recovery-after-a-failed-state-save)),
    so that run's rows are never exported either.
    In both cases the rows are already in the target. To recover, re-run the
    export against the target. On a merge target you can instead reset the
    watermark to its previous value
    ([Seed or reset a watermark](../concepts/idempotency.md#seed-or-reset-a-watermark))
    and re-run the thread; on an append target that would write the rows a
    second time.

## Configuration

```yaml
exports:
  - name: parquet_archive
    description: "Daily archive for external consumers"
    type: parquet
    path: Files/archive/${thread.name}/${run.timestamp}/
    partition_by: [region, date]
    on_failure: warn
    options:
      compression: snappy

  - name: compliance_copy
    type: delta
    alias: compliance.orders_archive
    on_failure: abort
```

### Fields

| Field | Required | Default | Description |
|-------|----------|---------|-------------|
| `name` | Yes | — | Unique identifier (valid Python identifier). |
| `type` | Yes | — | Output format: `delta`, `parquet`, `csv`, `json`, `orc`. |
| `path` | Conditional | — | OneLake path. Supports variables. |
| `alias` | Conditional | — | Metastore alias. Delta type only. |
| `connection` | Conditional | — | Name of a connection declared in `connections:`. Delta type only; requires `table`. |
| `schema` | No | — | Schema override within the connection's lakehouse. |
| `table` | Conditional | — | Table name within the connection's lakehouse; without `connection`, the `default` connection's. |
| `description` | No | — | Human-readable label shown in `explain()` output. |
| `mode` | No | `overwrite` | Write mode. Only `overwrite` in v1. |
| `partition_by` | No | — | Partition columns, independent of primary target. |
| `on_failure` | No | `warn` | `abort` fails the thread; `warn` logs and continues. |
| `enabled` | No | `true` | Set to `false` to skip the export, whether declared here or inherited. |
| `options` | No | — | Format-specific Spark DataFrameWriter options. |

## Format Notes

- **Delta**: use `alias` for a metastore-registered table, `path` for a
  direct OneLake path, or `connection` with `table` for a table in another
  lakehouse. Exactly one destination must be set (this applies to every
  enabled export; non-Delta formats use `path`). Auto-creates tables on
  first write.
- **Parquet**: use `options.compression` for compression codec (snappy, gzip, etc.).
- **CSV**: common options include `header`, `delimiter`, `quote`, `escape`.
- **JSON**: writes one JSON object per line by default.
- **ORC**: Hive-compatible columnar format.

Complex types (arrays, maps, structs) may not be supported by flat-file
formats (CSV, JSON). If a format cannot serialize the schema, the export
fails and follows the `on_failure` behavior.

## Dynamic Path Naming

Export paths support context variables for archive-style outputs with unique-per-run directories:

- `${run.timestamp}` — ISO 8601 UTC timestamp of execution start
- `${run.id}` — UUID4 unique per execution
- `${thread.name}`, `${weave.name}`, `${loom.name}` — config hierarchy names

```yaml
path: /archive/${loom.name}/${thread.name}/${run.timestamp}/
```

These variables are resolved at execution time, not at config load time.
`${weave.name}` and `${loom.name}` are empty when the thread runs outside a weave
or loom, which leaves an empty segment in the path (for example
`/archive//orders/`).

## Cascade Inheritance

Exports cascade additively through project → loom → weave → thread (through `defaults.exports`
on the first three):

- Each level can define exports; all are collected by name.
- Same-named exports at a lower level override the higher-level definition.
- `enabled: false` at any level skips the export, including one inherited from a
  higher level.

```yaml
# loom defaults — applies to all threads
defaults:
  exports:
    - name: audit_archive
      type: parquet
      path: /archive/${thread.name}/${run.timestamp}/

# thread level — suppress the inherited archive
exports:
  - name: audit_archive
    enabled: false
```

## Error Handling

| `on_failure` | Behavior |
|-------------|----------|
| `warn` (default) | Log warning, record error in telemetry, continue. Thread succeeds. |
| `abort` | Record error, raise `ExportError`. Thread status: failure. Remaining exports skipped. |

Exports only run after a successful primary write. If the primary write fails, no exports execute.

## Observability

- **explain()**: lists exports with name, type, and target path before execution.
- **summary()**: shows per-export results with row count and status.
- **Flow SVG**: export nodes appear as destinations fanning out from the preparation stage.
- **Sankey waterfall**: export bands shown alongside the target band.
- **Telemetry**: each export produces an `ExportResult` on the thread's `ThreadNode`.
