# Observability

weevr provides structured telemetry at every level of execution. This guide
covers logging, execution spans, the telemetry tree, coded diagnostics, the
run summary, and how to route telemetry data to external systems.

## Where output goes

weevr is a library: it configures no logging. Importing it attaches a
`NullHandler` to the `weevr` logger and nothing else; it never adds
handlers or sets levels on its own loggers or the root logger. A run's
output reaches you through its telemetry sinks instead:

- The `cell` sink writes concise progress lines to the notebook cell —
  the run, each loom, weave and thread with its outcome, and each
  diagnostic. A thread's lines carry its place in the run (`[3/22]`).
  It shows at most 500 lines per run, then a final line counting the
  rest; the run's final status line always shows.
- The `stdout` sink writes each record as one line of JSON.
- The `run_store` sink writes each execute run to the project's
  [Run Store](../reference/project-layout.md): its `run-summary.json`
  and `telemetry.json` in the run's own folder,
  `<run files>/<utc-ts>_<run_id>/` (for example
  `20261204T153012Z_<run_id>`), and one row in the `execution_history`
  table. A failed run is written too.
- The `file` sink writes the same two files under its `path`, or under
  the Run Store's run files when it names none. A `path` may be local,
  an `abfss://` URI or relative to the default lakehouse (`Files/...`);
  a `/lakehouse/default/...` path is written by its `abfss://` form, so
  it works in a Spark Job Definition too.

Both write execute runs only, and each file whole or not at all. Without
a Run Store (a project held in memory), a `run_store` sink or a `file`
sink without a `path` is skipped with one `E122` warning. A sink that
can't write is reported as `E120` and the run's status stands.
Retention of run files and history rows is left to you. The history
row's columns are published as
[`execution-history.json`](../reference/json-schema.md); every row
carries the project's `id`, and columns are only ever added. Validate
warns with `S201` when a per-project Run Store schema already holds
another project's history.

Declare sinks by name under `telemetry.sinks` in `weevr.yaml`, a loom,
weave or thread, or pass sink objects to `Context(sinks=[...])`:

```yaml
telemetry:
  sinks:
    notebook:
      type: cell
    json:
      type: stdout
      level: verbose
```

A run delivers to the sinks passed to `Context` first, then to the ones
its config declares (the config's own over its parents' and the
project's). Sinks a weave or thread inside a loom declares for itself
are not added to the loom's run. Without any sink, a run prints
nothing.

## Log levels

Each sink has one of four levels, the lowest record severity it
receives:

| weevr level  | Lowest severity | What the `cell` sink shows |
|--------------|-----------------|----------------------------|
| `minimal`    | `WARN`          | Warnings and errors only |
| `standard`   | `INFO`          | The run, each node with its outcome, row counts and timing |
| `verbose`    | `DEBUG`         | Also each node's actions and steps |
| `debug`      | `TRACE`         | Everything |

The default is `standard`, which provides enough information to confirm
execution success and diagnose common issues without flooding the output.

### Configuring log level

`telemetry.level` sets the console level: the level of the `cell` sink.
Set it in `weevr.yaml` or in the config you run:

```yaml
# nightly.loom
telemetry:
  level: verbose
```

The `WEEVR_LOG_LEVEL` environment variable overrides every config's
level. The level a run's `cell` sink uses is the first of
`WEEVR_LOG_LEVEL`, the sink's own `level`, the run's effective
`telemetry.level`, and `standard`. `Context(log_level=...)` still works,
ahead of `WEEVR_LOG_LEVEL`, but is deprecated. Other sinks use their own
`level`, else `standard`.

In a loom run, a weave's own `telemetry.level` applies to that weave:
the `cell` sink shows the weave's node, its threads and their
diagnostics at the weave's level, and the rest of the run at the run's
level. `WEEVR_LOG_LEVEL`, `Context(log_level=...)` and a `level` on the
`cell` sink itself set one level for the whole run instead.

## Execution spans

weevr uses an OTel-compatible span model to capture timing, status, and
metrics for every unit of work. Spans form a hierarchy that mirrors the
config structure.

### Span model

Each span is an `ExecutionSpan` with the following fields:

| Field            | Description |
|------------------|-------------|
| `trace_id`       | 32-character hex string identifying the execution trace |
| `span_id`        | 16-character hex string identifying this span |
| `parent_span_id` | Parent span's ID, or `None` for the root span |
| `name`           | Human-readable label (e.g., `"thread:stg_customers"`) |
| `status`         | `OK`, `ERROR`, or `UNSET` |
| `start_time`     | UTC timestamp when the span started |
| `end_time`       | UTC timestamp when the span ended; `None` while the span is open |
| `duration_ms`    | Milliseconds from `start_time` to `end_time`; `None` while the span is open. Computed, and included in the span's JSON |
| `attributes`     | Key-value attributes (for example a lookup's row count) |
| `events`         | Timestamped events within the span |
| `kind`           | OTel span kind; always `INTERNAL` |
| `status_message` | The error message when `status` is `ERROR` |
| `trace_flags`    | OTel trace flags byte; `1` (sampled) |
| `links`          | Links to other spans. A thread span links to the threads it depends on (`weevr.link.kind` = `upstream`) and to the lookups it read (`lookup`) |

`trace_state` and the `dropped_*_count` fields exist as in OTel but are
reserved: weevr does not populate them yet. `RunTelemetry` likewise carries
a `resource` (reserved, empty) and a `scope` naming `weevr` and the engine
version.

Trace IDs and span IDs follow OTel conventions (hex-encoded random bytes),
making them compatible with tracing backends that accept OTel data.

### Span events

Events mark significant moments within a span. Each `SpanEvent` has a
`name`, `timestamp`, and optional `attributes` dict. weevr emits events on
these spans:

- **Hook step spans** -- `log` (a `log_message` step, with `message` and
  `level`), `warning`, and `error` (a failed hook step, with `message`)
- **Lookup materialization and column set spans** -- `error`, with
  `message`, when the lookup or column set fails
- **Action spans** (read, CTE, validation, write, export) -- `error`, with
  `message`, when the action fails; an export that fails with
  `on_failure: warn` gets a `warning` event instead

Thread, weave, and loom spans carry no events. A thread's metrics (rows
read and written, durations, validation results) are on its
`ThreadNode`, not on the span.

### Span hierarchy

A loom execution produces a three-level span tree:

```d2
direction: down

loom: loom:nightly {
  style.font-size: 18

  weave_dim: weave:dimensions {
    t1: thread:dim_customer
    t2: thread:dim_product
    t3: thread:dim_store
  }

  weave_facts: weave:facts {
    t4: thread:fact_orders
    t5: thread:fact_returns
  }

  weave_dim -> weave_facts: sequential
}

legend: {
  style.fill: transparent
  style.stroke: transparent

  note: |md
    Each span carries **trace_id**, **span_id**, **status**,
    **start_time**, **end_time**, and **attributes**.
  |
}
```

Under each thread span sit **action spans**: one for each place Spark
runs work. Hooks, lookups and column sets get spans at the scope that ran
them (loom, weave or thread); each tree node keeps its spans in its
`child_spans`.

| Span | Where | Attributes |
|------|-------|------------|
| `read:<alias>` | A source read, a secondary source, an on-demand lookup read, a CDC change window | `weevr.source.alias`, `weevr.source.type`, `weevr.load.mode` (`weevr.lookup.name` for a lookup-bound source) |
| `lookup:materialize:<name>` | A materialized lookup is read and cached | `weevr.lookup.name`, `weevr.lookup.strategy`, `weevr.lookup.row_count`, ... |
| `column_set:resolve:<name>` | A column set is resolved | `weevr.column_set.name`, `weevr.column_set.source_type`, ... |
| `cte:<name>` | A `with:` sub-pipeline is counted | `weevr.cte.from`, `weevr.cte.step_count`, `weevr.cte.row_count` |
| `hook:<phase>:<type>[:<name>]` | A pre or post hook step | `weevr.hook.phase`, `weevr.hook.step_type`, `weevr.hook.step_index`, `weevr.hook.step_name` |
| `validation` | Validation rules are evaluated and quarantine rows written | `weevr.validation.rule_count`, `weevr.rows.quarantined` |
| `write` | The target write or merge (standard, dimension or CDC) | `weevr.write.mode`, `weevr.write.route`, `weevr.rows.written` |
| `export:<name>` | An export is written | `weevr.export.name`, `weevr.export.type`, `weevr.export.status` |

Attributes are names, enums and counts — never paths, expressions,
parameter values or error text (a failure's text is the span's
`status_message`). A failed action finishes its span as `ERROR`.

Pipeline steps get no span. Spark evaluates them lazily, so a span
around a step would time building the plan, not running it; their row
counts live in the `ThreadNode`'s `steps` list. For the same reason a
`read:` span covers what the read itself runs — resolving the table,
its metadata and schema, and for a CDC window or an incremental read
the window's caching and high-water mark — while the scan of the rows
runs inside the action that consumes them, usually `write`.

Spark jobs a thread starts carry the thread in their job description
(`spark.job.description`, shown in the Spark UI): `weevr
<loom>/<weave>/<thread>`, with an empty segment outside a loom or weave
(`weevr //dim_customer` for a standalone thread). The description is
set for the thread's Python thread only and restored when the thread
finishes.

The `parent_span_id` on each span links it to its parent, forming a
navigable tree. The `trace_id` is shared across all spans in a single
execution.

### Building spans

weevr uses `SpanCollector` and `SpanBuilder` to construct spans during
execution:

1. A `SpanCollector` is created for the execution scope and holds the
   shared `trace_id`.
2. `collector.start_span("thread:dim_customer", parent_span_id=...)`
   returns a mutable `SpanBuilder`.
3. The builder accumulates attributes and events as the work progresses.
4. `builder.finish(SpanStatus.OK)` produces an immutable `ExecutionSpan`
   that is added to the collector.
5. Thread-level collectors merge into the weave-level collector after
   thread completion.

This design avoids contention during concurrent thread execution -- each
thread operates on its own builder, and merging happens only after the
thread finishes.

## Trace hierarchy and serialization

Telemetry forms a tree that mirrors the execution hierarchy.
`RunResult.telemetry` is a `RunTelemetry`: the run's `trace_id`,
`source_kind` and `correlation_id`, and a `root` node for the config
that ran:

- `LoomNode` -- Holds per-weave `WeaveNode` entries in `weaves`, keyed
  by weave name
- `WeaveNode` -- Holds per-thread `ThreadNode` entries in `threads`,
  keyed by thread name
- `ThreadNode` -- Leaf carrying the thread's span plus its full
  metrics (row counts, validation results, watermark state)

Every node also has `child_spans` (the hook, lookup, column set and
action spans recorded under it), `diagnostics` (the coded problems
raised while it ran; see [Diagnostics](#diagnostics)), and an outcome
`status`.

A thread run roots at a `ThreadNode` and a weave run at a `WeaveNode`;
each node's `kind` (`"loom"`, `"weave"` or `"thread"`) says which.
Every node carries its own `ExecutionSpan` and `duration_ms`. Walking
the tree gives hierarchical access; `to_spans()` yields a flat list
in tree order (each node's span, its `child_spans`, then its children),
suitable for export to any OTel-compatible backend:

```python
result = ctx.run("nightly.loom")
loom = result.telemetry.root

# Navigate the tree
for weave_name, weave in loom.weaves.items():
    for thread_name, thread in weave.threads.items():
        print(f"{thread_name}: {thread.span.status} in {thread.duration_ms:.0f} ms")

# Flatten the spans for export
spans = result.telemetry.to_spans()
```

The tree serializes to JSON with `model_dump_json()` and reads back
with `RunTelemetry.model_validate_json()` — weevr-core alone is enough
to read it.

See the [custom telemetry sink how-to](../how-to/implement-custom-telemetry-sink.md)
for a complete export example.

## Telemetry results

```d2
direction: down

run: ctx.run("nightly.loom") {style.fill: "#E3F2FD"}

result: RunResult {
  style.fill: "#E8F5E9"

  telemetry: RunTelemetry — LoomNode root {
    style.fill: "#C8E6C9"

    loom_span: loom span\ntrace_id, start/end time, status

    weave_dim: WeaveNode — dimensions {
      style.fill: "#FFF3E0"
      weave_span: weave span

      t1: ThreadNode\ndim_customer {
        style.fill: "#FFE0B2"
        rows: "rows_read: 5000\nrows_written: 4800\nrows_quarantined: 12"
      }
      t2: ThreadNode\ndim_product {style.fill: "#FFE0B2"}
    }

    weave_facts: WeaveNode — facts {
      style.fill: "#F3E5F5"
      t3: ThreadNode\nfact_orders {style.fill: "#E1BEE7"}
      t4: ThreadNode\nfact_returns {style.fill: "#E1BEE7"}
    }
  }
}

run -> result
```

Every `ctx.run()` call in execute mode returns a `RunResult` with a
`telemetry` attribute holding a `RunTelemetry`. The type of its `root`
node depends on what was executed:

| Config type | Root node    | Contents |
|-------------|--------------|----------|
| Thread      | `ThreadNode` | Span, validation/assertion results, row counts, watermark state |
| Weave       | `WeaveNode`  | Span, per-thread nodes, column set results, lookup results |
| Loom        | `LoomNode`   | Span, per-weave nodes keyed by weave name |

Moving from the v1 telemetry classes? The
[telemetry migration table](../reference/telemetry-migration.md) maps
every v1 field to its new home.

### Thread telemetry fields

`ThreadNode` is the most detailed telemetry object. It includes:

- **span** -- The thread's execution span
- **rows_read**, **rows_written**, **rows_quarantined** -- Row counts.
  `rows_quarantined` counts source rows sent to quarantine, once each,
  though the quarantine table holds one row per failed rule.
  On single-pass write paths, `rows_read` and `rows_written` are
  computed as byproducts of the write itself (query observations and
  Delta commit metrics) rather than by separate Spark jobs; a
  quarantine count runs only when validation actually quarantined
  rows, against the cached quarantine frame. Single-pass commits carry
  a [lineage stamp](#commit-lineage-stamps), so the engine finds its
  own commit exactly even when concurrent writers interleave. In the
  rare case where attribution is truly impossible (the history read
  itself fails), `rows_written` is `None` — unknown, never a false
  zero — and an `E119` warning naming the thread and target is
  recorded on the thread's node (`diagnostics`) and listed in
  `RunResult.warnings`. Merge-based paths (dimensions, CDC, merge
  write mode) retain direct counts.
- **validation_results** -- Per-rule pass/fail counts and severity
- **assertion_results** -- Post-write assertion outcomes; each `status`
  is `passed`, `failed`, or `errored` (the assertion could not be
  evaluated, recorded as `E111` on the thread's node). Assertions report
  only: neither `failed` nor `errored` changes the thread's status
- **load_mode** -- The load mode used (full, incremental, CDC)
- **watermark_column**, **watermark_previous_value**,
  **watermark_new_value** -- Watermark state for incremental loads
- **cdc_inserts**, **cdc_updates**, **cdc_deletes** -- Target rows the
  CDC merge inserted, updated, and deleted (soft deletes count as
  deletes)
- **rows_after_transforms** -- Row count after pipeline transforms,
  before validation
- **audit_columns_applied** -- Names of audit columns injected
  into the output
- **export_results** -- Per-export write results (`ExportResult`
  list with name, type, target, rows_written, duration_ms,
  status, error)
- **watermark_persisted** -- Whether the watermark was
  successfully persisted after write
- **watermark_first_run** -- Whether this is the first run with
  no prior watermark state
- **steps** -- The thread's pipeline steps in plan order (`with:`
  CTE steps first, then the main pipeline), one `StepRecord` each:
  `index` (zero-based within its pipeline), `type`, `label`,
  `scope` (`main` or the CTE name), `settings` (the step's resolved
  settings), `rows_in` and `rows_out`. The row counts are filled
  only when per-step counting is enabled, which a telemetry setting
  will control; otherwise they are null. When enabled they come
  from Spark observed metrics fulfilled by the write, so they cost
  no extra Spark jobs, but each count adds a node to the Spark plan
  that splits code generation and stops filters being pushed below
  it. Steps get no spans and carry no timings, because a step is a
  lazy transformation. `extras` holds step-specific
  statistics (resolve match rates, validate-mode map counts) keyed
  by stat name; it is experimental and its keys and value shapes
  may change in a minor release. Collection is best-effort: an
  observation read that fails leaves its count `None`, and a read
  that times out adds an `E113` diagnostic to the thread node's
  `diagnostics`, never failing the thread. In preview mode the
  counts are sample-scoped (they reflect the sampled rows, not the
  full source) and present only when sample capture succeeded; a
  failed capture is reported as `E112` in `RunResult.diagnostics`.
- **status**, **error** -- The thread's outcome (`success` or
  `failure`) and, for a failed thread, the error text; the coded
  error is in `diagnostics`
- **write_mode**, **target_path** -- The write mode and the physical
  path of the table written; `None` when the thread did not write
- **output_schema** -- Column names and Spark type strings of the
  output, captured before the write
- **diagnostics** -- Coded errors and warnings raised on this thread
  (see [Diagnostics](#diagnostics))
- **resolved_params** -- Runtime parameter values that drove this
  execution (populated on the outermost node)
- **param_provenance** -- By parameter name, where the run root's
  value came from (tier, declaring file, pin); never the values
- **warp_name**, **warp_source**, **warp_enforcement** -- Which warp
  applied (description), how it was resolved (`explicit`/`auto`),
  and the enforcement mode in force
- **drift_detected**, **drift_columns**, **drift_missing_columns**,
  **drift_mode**, **drift_action_taken** -- Schema drift outcome for
  this run (extra and missing columns); see the
  [Schema Drift guide](schema-drift.md)

### Dimension merge metrics

Internally, dimension writes derive merge outcomes from the Delta
commit's split update keys — never the conflated
`numTargetRowsUpdated` aggregate, which folds soft-delete stamps into
the same number as version closes:

- `rows_versioned` — current rows closed (a new version was inserted)
- `rows_overwritten` — rows updated in place: overwrite columns on a
  versioned dimension (current or closed rows), or changed rows on a
  dimension without history
- `rows_inserted` — genuinely new entities (new-version inserts are
  excluded arithmetically)
- `rows_deleted` — hard deletes plus soft-delete stamps from
  `on_no_match_source`

On a versioned dimension with overwrite columns, closes and in-place
updates land in the same Delta update count, so the engine also counts
the new versions it inserts (one extra Spark action on an already
persisted frame) to split them exactly. Dimensions without overwrite
columns skip that count.

`rows_unchanged` is intentionally absent: no Delta metric expresses it
(`numTargetRowsCopied` is a file-rewrite artifact, not a logical
count), and deriving it arithmetically risks a wrong number under
quarantine and seeding edge cases. When merge metrics cannot be read —
or a concurrent writer's commit makes attribution unsafe — the fields
stay zero and a warning is logged. The first write of a dimension is a
plain save, not a merge: its commit carries the
[lineage stamp](#commit-lineage-stamps), and an unattributable
first-write count reports `rows_inserted` as `None` (unknown), never
zero.

Of these, only the first-write insert count currently reaches the
telemetry surface (as the thread's `rows_written`); the per-outcome
split is not yet exposed on `ThreadNode`.

### Weave telemetry fields

`WeaveNode` includes:

- **span** -- The weave's execution span
- **threads** -- Per-thread nodes keyed by thread name
- **hook_results** -- Pre/post hook step outcomes
- **lookup_results** -- Lookup materialization outcomes
- **column_set_results** -- Column set resolution outcomes
  (`ColumnSetResult` list with name, source_type,
  mappings_loaded, skipped)
- **variables** -- Final variable values
- **resolved_params** -- Runtime parameter values
- **status** -- `success`, `failure` or `partial`
- **threads_skipped**, **skip_reasons** -- Threads that did not run
  (skipped by a condition, or after an upstream failure) and, for a
  condition skip, the expression. A skipped thread has no node

`LoomNode` carries the same outcome fields for weaves: `status`,
`weaves_skipped` and `skip_reasons`. Both node types hold their own
`diagnostics`, and `RunTelemetry.diagnostics` holds run-level ones that
belong to no node.

### Accessing telemetry

```python
result = ctx.run("nightly.loom")
loom = result.telemetry.root

for weave_name, weave in loom.weaves.items():
    print(f"Weave: {weave_name}")
    print(f"  Duration: {weave.duration_ms} ms")

    for thread_name, t in weave.threads.items():
        print(f"  Thread: {thread_name}")
        print(f"    Read:        {t.rows_read}")
        print(f"    Written:     {t.rows_written}")
        print(f"    Quarantined: {t.rows_quarantined}")
```

`rows_written` is `int | None`: `None` means the write succeeded but
its count could not be attributed (unknown). Sinks and dashboards that
aggregate counts should sum the known values and treat `None` as a
data-quality signal, not as zero.

## Diagnostics

Every error and warning a run raises carries a stable code, the same
scheme config problems use (see [Diagnostic Codes](../reference/diagnostics.md)).
Match on the code, not the message. A diagnostic lives on the node where
it happened: a failed thread's error (`E103`) is on its `ThreadNode`, a
timed-out observation read (`E113`) on the thread that ran it, a
thread filter that matched nothing in a weave (`E115`) on the run.

`RunResult` gives three read-only views over them, each computed on
access:

| Attribute | Contents |
|-----------|----------|
| `diagnostics` | The load's diagnostics, the run-level ones, then every error in the tree, each listed once |
| `warnings` | The messages of the warning-severity run-time diagnostics (run-level, then the tree's). Errors are never listed |
| `run_level_diagnostics` | The diagnostics that belong to no tree node |

For the code of a warning, read the node:

```python
result = ctx.run("nightly.loom")

for diagnostic in result.diagnostics:
    print(diagnostic.code, diagnostic.node, diagnostic.message)

# Every diagnostic in the tree, warnings included
for diagnostic in result.telemetry.all_diagnostics():
    print(diagnostic.code, diagnostic.severity, diagnostic.message)
```

`ThreadResult.warnings` no longer exists; read
`ThreadResult.telemetry.diagnostics` instead.

## Run summary

`RunResult.run_summary` is a compact, versioned `RunSummary` derived
from the telemetry tree, meant for dashboards, alerts and anything that
should not walk the whole tree. It is set for every execute run started
through `Context.run`, including a run that failed before its tree
existed, and is `None` in the other modes. (`RunResult.summary()` is a
different thing: it returns text for reading.)

A summary holds:

- **Identity** -- `run_id` (the trace id), `correlation_id`,
  `project_id`, `project_name`, `config_name`, `config_kind`,
  `source_kind`, `engine_version`, `config_version`
- **Outcome and timing** -- `status` (`success`, `failure` or
  `partial`), `started_at`, `ended_at`, `duration_ms`, and `error`,
  the first error raised and the node that raised it
- **Per-weave and per-thread entries** -- `weaves` and `threads` lists in run order. Each entry
  has its slash-separated node `path`, status, duration, and for a
  thread its row counts, load and write mode, target, and the number
  of failed validations and failed or errored assertions
- **Totals** -- `totals` sums the threads, with
  `rows_written_unknown` counting threads whose write count could not
  be attributed (kept apart so they never read as zero)
- **Diagnostics** -- every diagnostic of the run with its node path,
  plus `diagnostic_counts` by severity

```python
summary = result.run_summary
print(summary.status, summary.totals.rows_written)

for thread in summary.threads:
    if thread.status == "failure":
        print(thread.path, thread.error.code, thread.error.message)
```

`sink_errors` counts the telemetry sinks passed to `Context(sinks=[...])`
that raised during the run; each is also reported as `E120` on the run's
root, and the run's status is unchanged. `artifacts` lists what the
`file` and `run_store` sinks write for the run: each entry's `kind`
(`file` or `table`), `name` and `uri`.

The summary carries `version: "1"`. Its JSON Schema is published as
[`run-summary.json`](../reference/json-schema.md), and the full tree has one
too. Serialize it with `summary.model_dump_json()`.

## Commit lineage stamps

Every single-pass engine write — overwrite, append, an incremental
first write, and a dimension's first write — stamps its Delta commit
with a small JSON document in the commit's `userMetadata`, visible in
`DESCRIBE HISTORY`:

```json
{
  "engine": "weevr",
  "version": 1,
  "run_id": "5f0c9c8e-...-b2a1",
  "thread": "dim_customer",
  "loom": "nightly",
  "weave": "dimensions",
  "mode": "append"
}
```

The stamp serves two purposes:

- **Exact attribution.** After a write, the engine finds its own
  commit by its stamp rather than assuming the newest commit is its
  own — so `rows_written` stays exact no matter how many concurrent
  writers (ad-hoc appends, `OPTIMIZE`, other pipelines) interleave.
- **Lineage.** The `run_id` in the stamp is the same run identity
  carried by audit columns (`${run.id}`) and telemetry, so a table's
  Delta history joins back to the run that produced each commit.

The **stable core** of the stamp is the engine marker (`engine`),
`run_id`, and `thread` — attribution matches on exactly these, and
they are safe to build tooling against. The remaining fields (`loom`,
`weave`, `mode`, `version`) are best-effort context and may evolve;
`loom` and `weave` appear only when the thread ran under a loom or weave;
`mode` records the thread's configured write mode, not the physical
branch taken (a first write executes as an overwrite regardless).

Two boundaries to be aware of:

- **Merge commits are not stamped.** Delta only honors per-write
  `userMetadata` on DataFrameWriter paths; merge commits (dimension
  merges, CDC routing, merge write mode) would require session-level
  configuration, which races across parallel threads. Their counts
  come from eager inputs and guarded merge metrics instead.
- **The stamp takes precedence.** If you set a session-level
  `spark.databricks.delta.commitInfo.userMetadata`, engine-stamped
  commits override it with the stamp; commits the engine does not
  stamp (merges, seeds, warp pre-init) still carry your session value.

## Progress reporting

During execution, weevr emits structured log events at key milestones.
The events you can expect in a typical loom execution include:

| Phase              | Events emitted |
|--------------------|----------------|
| Config loading     | Config parsed, variables resolved, references loaded |
| DAG planning       | Dependency graph built, execution order determined |
| Weave start        | Weave execution started, thread count logged |
| Thread start       | Sources reading, pipeline steps executing |
| Validation         | Per-rule pass/fail counts, quarantine row counts |
| Write              | Write mode, target path, rows written |
| Watermark          | Previous value, new value, persistence status |
| Cache              | Persist/unpersist events for cached DataFrames |
| Thread complete    | Final row counts, duration, status |
| Weave complete     | Aggregate status, thread success/failure counts |
| Loom complete      | Overall status, total duration, summary |

At `standard` log level, you see the start/complete events with row counts
and timing. At `verbose`, you see every step-level event. At `minimal`, you
see only warnings and errors.

## Custom logging handlers

Every record a run delivers is also logged to the standard Python logger
`weevr.telemetry.records`, at the level matching its severity (`DEBUG`,
`INFO`, `WARNING`, `ERROR`, `CRITICAL`). weevr's other loggers are named
after their modules, all under `weevr`. Because weevr attaches only a
`NullHandler`, nothing is printed until your application attaches a
handler:

```python
import logging

weevr_logger = logging.getLogger("weevr")
weevr_logger.setLevel(logging.INFO)
weevr_logger.addHandler(logging.FileHandler("/tmp/weevr-execution.log"))
```

Each record logged to `weevr.telemetry.records` carries the record's
attribution as attributes of the `LogRecord`: `event_name`, `trace_id`,
`span_id`, `run_id`, `node_path`, `attributes` (the record's `weevr.*`
attributes) and `telemetry_record` (the `TelemetryRecord` itself).

Every record of a `weevr` logger also says where in the run it was logged,
with these `LogRecord` attributes (`None` when not known, for example
outside a run): `run_id`, `trace_id`, `span_id` (the active node or action
span), `node_path` (such as `daily/sales/orders`), `loom_name`,
`weave_name`, `thread_name`, and inside a pipeline step `step_index` and
`step_type`. They hold for threads running in parallel, so a formatter can
show them directly:

```python
handler.setFormatter(logging.Formatter("%(node_path)s [step %(step_index)s] %(message)s"))
```

Steps are planned lazily, so a step's attribution covers what weevr logs
while it plans the step; work Spark carries out later is attributed to the
action that runs it (usually the write). Records from Spark's own JVM
logs and from executors carry none of these attributes.

## Custom telemetry sinks

For more advanced telemetry export -- writing execution metrics to a Delta
table, pushing spans to a tracing backend, or feeding a monitoring
dashboard -- see the
[Implement a Custom Telemetry Sink](../how-to/implement-custom-telemetry-sink.md)
how-to guide. That guide walks through extracting telemetry from a
`RunResult`, flattening the hierarchy into rows, and writing to Delta.

## Debugging a failing pipeline

When a thread fails, use this progression:

1. **Check `result.status` and `result.summary()`** -- Quick overview of
   what failed.
2. **Set `WEEVR_LOG_LEVEL=verbose`** -- Rerun with a verbose `cell` sink
   to see each node's actions and steps.
3. **Read the thread's error** -- Each failed thread's `ThreadResult` in
   `result.detail` carries the failure message in `error`, and its
   node in `result.telemetry` holds the coded error in `diagnostics`.
   `result.run_summary.error` names the first error of the run and the
   node that raised it. A skipped thread has no node; look for it in
   the weave's `threads_skipped`.
4. **Check validation results** -- If rows were quarantined, review the
   `validation_results` on the thread's telemetry to see which rules
   failed and how many rows were affected. In a notebook, the result
   display and `result.summary()` also list each thread's pipeline
   steps, with row counts in and out when per-step counting is on.
5. **Use preview mode** -- Run with `mode="preview"` to execute transforms
   against sampled data without writing, isolating whether the issue is
   in the transform logic or the write step.

```python
ctx = Context(spark, "my-project.weevr")
result = ctx.run("nightly.loom")

if result.status != "success":
    print(result.summary())
    # result.detail is a LoomResult for a loom run
    for weave_result in result.detail.weave_results:
        for thread_result in weave_result.thread_results:
            if thread_result.status == "failure":
                print(f"Failed: {thread_result.thread_name}")
                print(f"  Error: {thread_result.error}")
```

## Next steps

- [Implement Custom Telemetry Sink](../how-to/implement-custom-telemetry-sink.md)
  -- Export telemetry to Delta or external systems
- [Execution Modes](../concepts/execution-modes.md) -- Validate and preview
  without executing
- [Fabric Runtime](fabric-runtime.md) -- Environment setup and
  configuration
