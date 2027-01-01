# Observability

weevr provides structured telemetry at every level of execution. This guide
covers where a run's output goes (telemetry sinks), the `telemetry:` block,
log levels, redaction, execution spans, the telemetry tree, coded
diagnostics, the run summary, and how to read weevr's output on Fabric.

## Where output goes

weevr is a library: it configures no logging. Importing it attaches a
`NullHandler` to the `weevr` logger and nothing else; it never adds
handlers or sets levels on its own loggers, the root logger or Spark's
log4j loggers. A run's output reaches you through its **telemetry
sinks** instead. A sink receives every record of the run, in order, as
the run produces it: `run_started`, then each node's `node_started`, its
actions, steps and diagnostics and its `node_completed`, then
`run_completed`. Each record is a `TelemetryRecord`, a mirror of the
OpenTelemetry `LogRecord`; its event names, attributes and stability
markers are published in
[`record.json` and `attributes.json`](../reference/json-schema.md).

### Built-in sinks

| Type | Writes | Where |
|------|--------|-------|
| `cell` | Short human lines: the run, each loom, weave and thread with its outcome, and each diagnostic | The notebook cell running the run (standard output) |
| `stdout` | A short opening line, then one JSON line per record | Standard output |
| `log4j` | One JSON line per record, on the log4j logger `weevr` | The Spark driver log (`sparkdriver.log`, driver stderr, and any Diagnostic Emitter destination) |
| `file` | `run-summary.json` and `telemetry.json` for each execute run | Under its `path`, else the Run Store's run files |
| `run_store` | The same two run files, one row in `execution_history`, and one row per check in `validation_results` | The project's [Run Store](../reference/project-layout.md) |
| `delta` | One row per record, and one summary row per run | A Delta table you name |
| `eventhouse` | One row per record and one per span, in two tables | An Eventhouse KQL database you name |
| `otlp` | Each run's spans, and its records as log records linked to them | An OpenTelemetry receiver over OTLP/HTTP |

The `cell` sink never writes JSON. A thread's lines carry its place in
the run (`[3/22]`, from the `weevr.progress.ordinal` and
`weevr.progress.total` attributes of its node records). It shows at
most 500 lines per run, then a final line counting the rest; the run's
final status line always shows. The durable sinks keep every record.

The `stdout` sink starts with one short plain-text line,
`weevr: run <run_id> started`, then writes one JSON line per record. On
a Spark Job Definition, Fabric's driver-log redirection inserts a line
of its own about 1 KB into the job's first stdout output, which split
the first record (`run_started`, always longer than that) in two; the
short opening line takes that position instead. It is not JSON, so a
reader that parses JSON lines can skip any line that doesn't start with
`{`.

The `stdout` and `log4j` sinks write the same line for a record
(`weevr.telemetry.serialize.to_json_line`): compact JSON with a fixed
key order, so one record always serializes to the same text. The
`log4j` sink writes each line at the log4j level of its severity
(`TRACE` to `FATAL`). In a session with no driver JVM, such as Spark
Connect, it writes the same lines to standard output instead and the
run warns once with `E121`.

The `run_store` sink writes each execute run to the project's Run
Store: its `run-summary.json` and `telemetry.json` in the run's own
folder, `<run files>/<utc-ts>_<run_id>/` (for example
`20261204T153012Z_<run_id>`), one row in the `execution_history`
table, and one row per evaluated check in the `validation_results`
table (see [Check history](#check-history)). A failed run is written
too. In a lakehouse with schemas the
tables take the schema form (`Tables/weevr_<name>/execution_history`);
in a lakehouse without schemas they take the prefix form
(`Tables/weevr_<name>_execution_history`), so each is a registered
table rather than a folder. weevr tells them apart by the lakehouse's
`Tables/dbo` folder, which every lakehouse with schemas has; when it
can't tell, or the Run Store is local, it uses the schema form.

The `file` sink writes the same two files under its `path`, or under
the Run Store's run files when it names none. A `path` may be local,
an `abfss://` URI or relative to the default lakehouse (`Files/...`);
a `/lakehouse/<name>/...` path is written by its `abfss://` form, so it
works in a Spark Job Definition too, which has no `/lakehouse/` mount.
A local `/lakehouse/` path whose lakehouse is not mounted is refused
rather than written to the driver's local disk. A local file is
replaced atomically; on OneLake an existing file is deleted just before
the new one is renamed into place.

Both write execute runs only, and each file whole or not at all. Without
a Run Store (a project held in memory), a declared `run_store` sink or a
`file` sink without a `path` is skipped with one `E122` warning. A sink
that can't write is reported as `E120` and the run's status stands.
Retention of run files, history rows, check results and
[quarantined rows](../how-to/add-validation-rules.md#clean-up) is left to you.
The columns of the two tables are published as
[`execution-history.json` and `validation-results.json`](../reference/json-schema.md);
every row carries the project's `id`, and columns are only ever added. Validate
warns with `S201` when a per-project Run Store schema already holds
another project's history.

The `delta` sink appends to its `table`: a metastore table name
(`schema.table`) or a Delta path (`abfss://...`, `/lakehouse/...` or
local). The table is created if absent; every column is nullable, and
`body` and `attributes` are JSON text, so new attributes never change
its schema ([`delta-sink.json`](../reference/json-schema.md)). The sink
only appends: it never reads, updates or prunes the table. Records are
buffered and appended 1000 at a time and again when the run closes,
with the summary row; a flush is a Spark write made while other
threads' records wait. A batch that fails to write is dropped, not
retried, and reported as `E120`. The sink refuses a table that is a
Target or export of the run.

The `eventhouse` sink writes each run to two tables of an Eventhouse
KQL database when the run closes: one row per record to its
`records_table` (`weevr_records` by default), one row per span to its
`spans_table` (`weevr_spans`). Every row carries the run's `run_id`
and `correlation_id`, so the tables join on `trace_id` and to the
pipeline run that started weevr through the correlation id. The sink
creates its tables on first use, and only ever adds columns to them.
Rows go through the Eventhouse's streaming ingestion, which is on by
default, and are typically queryable within seconds. In Fabric it writes
as the user running the notebook or job and needs nothing installed.
[Send Telemetry to an Eventhouse](../how-to/send-telemetry-to-eventhouse.md)
walks through it and lists both tables' columns.

```yaml
telemetry:
  sinks:
    eventhouse:
      type: eventhouse
      uri: https://<your-eventhouse>.kusto.fabric.microsoft.com
      database: ops_telemetry
```

The `otlp` sink exports each run to an OpenTelemetry receiver over
OTLP/HTTP when the run closes: an OpenTelemetry Collector, or any
backend that accepts OTLP. Each span becomes an OTel span and each
record an OTel log record linked to its span, under one resource (the
run's identity and environment) and the `weevr` instrumentation scope.
The mapping is lossless: every field of weevr's spans, links, events
and records reaches the receiver. The sink adds two attributes of its
own: `service.name` on the resource (`OTEL_SERVICE_NAME` when set, else
`weevr`), and `event.name` on each record, a copy of the record's
event name for stores that have no column for OTLP's event name field
(Azure Monitor's `OTelLogs` is one). It needs the OpenTelemetry SDK,
from the `otlp` extra.

Fabric Runtime 2.0 bundles an older OpenTelemetry (1.16) and loads it
when the session starts, so install the extra before weevr runs: in
the session's Environment (recommended for scheduled runs), or with
`%pip` in the notebook's first cell, which restarts Python:

```python
%pip install 'weevr[otlp]'
```

A notebook run by a pipeline or a schedule installs with `%pip` only
when the run passes `_inlineInstallationEnabled` set to `true` (a
parameter of the pipeline's notebook activity); without it the run
fails as the cell starts. A `pip install` from Python code inside a
running session leaves the old OpenTelemetry loaded and the sink fails
to import. The extra keeps the runtime's bundled protobuf. Without the
extra, the sink fails as the run opens with `E120` naming it, and the
run goes on.

Give the receiver's base URL as `endpoint` (`/v1/traces` and
`/v1/logs` are appended), or each signal's full URL as
`traces_endpoint` and `logs_endpoint`, or leave them unset to use the
standard `OTEL_EXPORTER_OTLP_*` environment variables. Headers,
credentials included, come from those variables, or from a
`headers_provider` passed in code (below), never from config:

```yaml
telemetry:
  sinks:
    traces:
      type: otlp
      endpoint: http://otel-collector:4318
```

Records and spans are sent in batches of 512 as the run closes. For
a receiver that takes a short-lived token, such as Azure Monitor (see
[Send Telemetry to Azure Monitor](../how-to/send-telemetry-to-azure-monitor.md)),
pass the sink to `Context` with a `headers_provider`: the sink calls it
each time it exports a run, so the token is always fresh. To send
through another OpenTelemetry exporter instead, pass your SDK
exporters; the sink leaves them open between runs:

```python
from weevr import Context
from weevr.telemetry.sinks.otlp import OtlpSink

sink = OtlpSink(span_exporter=my_span_exporter, log_exporter=my_log_exporter)
ctx = Context(spark, project="my-project", sinks=[sink])
```

A receiver that reads OTLP back sees each span with trace flags `1`
(the OTLP span carries no flags of its own; an exported span is a
sampled one, and weevr samples every span).

### Default sinks

With no telemetry configured, a run still reports somewhere useful. The
defaults depend on how weevr was invoked:

| Invocation | Default sinks |
|------------|---------------|
| A notebook (the run is inside an IPython kernel), interactive or scheduled | `cell`, `log4j`, `run_store` |
| Anything else: a Spark Job Definition, `python -m weevr run`, a plain Python process | `stdout`, `run_store` |

A declared sink, or one passed to `Context(sinks=[...])`, with a
default's name replaces that default. `telemetry.defaults: false`
turns the defaults off and leaves only the declared sinks. A `run_store`
sink declared under any other name runs beside the default one, and each run
is then written to the Run Store twice; name it `run_store`. A default
`run_store` sink with no Run Store to write to is left out silently;
`E122` is only for run files a config asked for.

A run whose config fails to load still reaches the defaults, under the
project's own `telemetry:` block (`weevr.yaml`): its failure streams to
them, and a Run Store that resolves from the project gets the failed
run's files and history row.

### Declaring sinks

Declare sinks by name under `telemetry.sinks` in `weevr.yaml`, a loom,
weave or thread, or pass sink objects to `Context(sinks=[...])`:

```yaml
telemetry:
  sinks:
    json:
      type: stdout
      level: verbose
    history:
      type: delta
      table: ops.weevr_telemetry
    archive:
      type: file
      path: abfss://ops@onelake.dfs.fabric.microsoft.com/logs.Lakehouse/Files/weevr
```

Sinks merge by name across tiers: every tier's sinks are seen below it,
and a sink declared again under the same name at a nearer tier
replaces the outer one whole. A `type` that names no built-in sink
fails the load with `C103`; pass a sink of your own to
`Context(sinks=[...])` instead (see the
[custom sink how-to](../how-to/implement-custom-telemetry-sink.md)).

A run delivers each record to the sinks passed to `Context` first, then
to the defaults and the ones its config declares (the config's own over
the project's). Sinks apply from the run's root config only: the run
delivers to one sink set, that of the config you run. Sinks a weave
declares inside a loom, or a thread inside a weave or loom, are not
used, and the load warns with `C494` naming them.

Delivery is synchronous and ordered: a slow sink slows the run. Records
of threads running in parallel interleave, but each thread's records
keep their order. A sink that raises never fails the run: the error is
logged once per sink, counted in `RunSummary.sink_errors` and reported
as `E120` on the run's root, and the sink keeps receiving records.

## The telemetry block

The `telemetry:` block is declarable on a project (`weevr.yaml`), loom,
weave or thread:

| Key | Default | Description |
|-----|---------|-------------|
| `sinks` | none | Named sink declarations (see [Declaring sinks](#declaring-sinks)). Each has a `type`, an optional `level`, and for `file` a `path`, for `delta` a `table`, for `eventhouse` a `uri` and `database` (and optional `records_table` and `spans_table`), for `otlp` an optional `endpoint`, `traces_endpoint` and `logs_endpoint` |
| `level` | `standard` | The console (notebook cell) log level: the level of the `cell` sink |
| `spans` | `true` | Whether execution spans are kept in the run's result. Off, records still stream to the sinks; only the span tree is dropped, so the `eventhouse` and `otlp` sinks send records but no spans |
| `spark_conf` | none | Spark settings recorded with each run, beyond the curated set |
| `spark_conf_dump` | `false` | Record every Spark setting with each run, redacted |
| `user_identity` | `true` | Record the running user with each run |
| `redact` | `true` | Mask secrets in telemetry output. `false` warns with `E123` once per run |
| `defaults` | `true` | Keep the invocation's [default sinks](#default-sinks) beside the declared ones |
| `step_rows` | `false` | Count each pipeline step's rows in and out (see [Per-step row counts](#per-step-row-counts)). Unset, the `verbose` and `debug` levels turn it on |

Except `sinks`, every key is a value: the nearest tier that sets it
wins. Not every key applies at every scope. `sinks` applies from the
config you run (over the project's) only; sinks on a weave or thread
below it warn with `C494`. A run applies `level` and
`spans` per weave (the loom's, or a weave's own over it), and
`redact`, `user_identity`, `spark_conf`, `spark_conf_dump`,
`defaults` and `step_rows` once, from the config you run. A thread
inside a weave that sets any of them, or a weave inside a loom that
sets one of the run-wide six, has no effect, and the load warns with `C494`. A weave
can turn spans off under a loom, never on: an explicit `spans: true`
under a loom whose spans are off warns with `C492`.

### Per-step row counts

`telemetry.step_rows` fills `rows_in` and `rows_out` on each of a
thread's [pipeline steps](#thread-telemetry-fields) and adds them to
its `step_stats` records. It is off by default. Unset, the run's
console level decides: `verbose` or `debug` turns it on. An explicit
`step_rows` wins over the level, so `step_rows: false` keeps the counts
off at `debug`. The console level is the first of the deprecated
`Context(log_level=...)`, `WEEVR_LOG_LEVEL`, and the `telemetry.level`
of the config you run; in a loom, a weave's own `level` does not turn
counting on.

```yaml
telemetry:
  level: debug
  step_rows: false   # debug output without the per-step counting cost
```

The counts come from Spark observed metrics fulfilled by the thread's
write, so they cost no extra Spark job, but each counted step adds a
`CollectMetrics` stage to the plan. That stage runs outside the Native
Execution Engine, splits code generation and stops filters being pushed
below it, so leave counting off for routine production runs.

!!! warning "Native Execution Engine"
    With the Native Execution Engine enabled, metrics observed on a
    Delta write read as zero on Runtime 2.0's default release channel (a
    platform issue reported to Microsoft; the early access channel had it
    fixed in December 2026). Treat per-step counts as unreliable on runs
    that use the Native Execution Engine and write to Delta. The `failed`
    count of a `cast` or `variant_extract` step is unknown (`None`) there, never zero.

!!! note "Tables addressed by name"
    Spark 4.1 loses what it observed when a write creates or overwrites a
    table by its name (`alias`). The step statistics of such a run are
    absent. A target with a `path` keeps them.

`spans: false` on the config you run leaves `RunResult.telemetry`
`None`; on a weave inside a loom it drops that weave's nodes from the
tree. The run's records still reach every sink.

v1's `execution.log_level` and `execution.trace` are now
`telemetry.level` and `telemetry.spans`. The old keys fail the load
with `C112`; `weevr migrate` moves them (see
[migration rule 12](../reference/migration-rules.md#12-move-executionlog_level-and-executiontrace-under-telemetry)).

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
At `debug`, `run_started` also records every Spark setting (redacted).
Raising the level never turns redaction off.

### Configuring log level

`telemetry.level` sets the console level: the level of the `cell` sink.
Set it in `weevr.yaml` or in the config you run:

```yaml
# nightly.loom
telemetry:
  level: verbose
```

The level a run's `cell` sink uses is the first of:

1. `Context(log_level=...)` — deprecated; it warns with a
   `DeprecationWarning` and will be removed in weevr 3.0;
2. the `WEEVR_LOG_LEVEL` environment variable;
3. the sink's own `level`;
4. the run's effective `telemetry.level`;
5. `standard`.

Every other sink uses its own `level`, else `standard`; neither
`telemetry.level` nor `WEEVR_LOG_LEVEL` changes it.

In a loom run, a weave's own `telemetry.level` applies to that weave:
the `cell` sink shows the weave's node, its threads and their
diagnostics at the weave's level, and the rest of the run at the run's
level. `WEEVR_LOG_LEVEL`, `Context(log_level=...)` and a `level` on the
`cell` sink itself set one level for the whole run instead.

## Redaction and attribute limits

Redaction is on by default, at every level including `debug`. Every
record, `telemetry.json` and the run summary are masked with
`[REDACTED]`:

- **By name** — a value whose key looks like a credential (`secret`,
  `key`, `password`, `token`, `sas`, `credential`, and compounds such
  as `apikey` or `clientsecret`) is masked whole. weevr's own structural
  names (`business_key`, `match_keys`, ...) are never masked.
- **By value** — a value weevr knows to be secret is masked wherever it
  appears in a string, inside an expression or an error message too.
- **Inside values** — credentials written inside any string are masked
  by their shape: a `-D<name>=` or `--conf <name>=` option with a
  sensitive name, a URL's password (`scheme://user:password@host`), a
  connection string's `SharedAccessKey`, `SharedAccessSignature` and
  `AccountKey` segments, a `password=`, `pwd=`, `passwd=`, `secret=`,
  `token=`, `api_key=` or `apikey=` pair, and a shared access
  signature's `sig` parameter.

`telemetry.redact: false` turns masking off for the run and warns with
`E123` once. Two values are kept on purpose: a thread's watermark
values are run state, kept in `telemetry.json`; and error text is kept
verbatim apart from masking, so an error raised by Spark may quote a
data value from the row it failed on.

Attributes come in two tiers. Tier 1 holds bounded values
(config-defined names, enums, ids, counts) and may go anywhere,
including span attributes and metric labels. Tier 2 holds unbounded
config-derived values (resolved settings, expressions, error text) and
appears on records, span events and `telemetry.json` only. Strings are
cut at 4 KiB and lists and mappings at 100 entries, the cut part
replaced by `…[truncated N]`. See [JSON Schema](../reference/json-schema.md)
for the published attribute list.

## Run environment and identity

`run_started`, the run summary (`RunSummary.environment`) and the
telemetry tree carry the run's environment: the Spark, Delta and Python
versions, the Fabric runtime image and run context (workspace, item and
run ids), executor sizing, a curated map of Spark settings (extended by
`telemetry.spark_conf`) and the running user. Set
`telemetry.user_identity: false` to leave the user out. Every Spark
setting is added, redacted, at `debug` or with
`telemetry.spark_conf_dump: true`. The environment's bounded facts are
also the tree's OTel `Resource` and attributes of the run's root span.
Outside Fabric the Fabric fields and the user are empty.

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
reserved: weevr does not populate them yet. `RunTelemetry` also carries
a `resource`, the OTel resource holding the run's identity and the
bounded facts of its [environment](#run-environment-and-identity), and a
`scope` naming `weevr` and the engine version.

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
| `validation` | Validation rules are evaluated, and the rows they reject are kept in the Run Store | `weevr.validation.rule_count`, `weevr.rows.quarantined` |
| `write` | The target write or merge (standard, dimension or CDC) | `weevr.write.mode`, `weevr.write.route`, `weevr.rows.written`; with a `write.scope` also `weevr.write.scope.form`, `.columns`, `.values` and `.rows_removed` (rows replaced, deleted or flagged; absent when Delta doesn't say; a dimension counts members that were flagged before again on each run) |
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
| Thread      | `ThreadNode` | Span, validation/assertion/hook results, row counts, watermark state |
| Weave       | `WeaveNode`  | Span, per-thread nodes, hook results, column set results, lookup results |
| Loom        | `LoomNode`   | Span, hook results, per-weave nodes keyed by weave name |

Moving from the v1 telemetry classes? The
[telemetry migration table](../reference/telemetry-migration.md) maps
every v1 field to its new home.

### Thread telemetry fields

`ThreadNode` is the most detailed telemetry object. It includes:

- **span** -- The thread's execution span
- **rows_read**, **rows_written**, **rows_quarantined** -- Row counts.
  `rows_quarantined` counts source rows sent to quarantine, once each.
  It equals the sum of `rows` over the lines the thread added in this run to the Run Store's
  [`quarantine` table](../how-to/add-validation-rules.md#step-2-understand-quarantine-behavior).
  A thread that fails reports 0, though lines it added before that stay.
  On single-pass write paths, `rows_read` and `rows_written` are
  computed as byproducts of the write itself (query observations and
  Delta commit metrics) rather than by separate Spark jobs;
  quarantined rows are counted with the rules' own results.
  Single-pass commits carry
  a [lineage stamp](#commit-lineage-stamps), so the engine finds its
  own commit exactly even when concurrent writers interleave. In the
  rare case where attribution is truly impossible (the history read
  itself fails), `rows_written` is `None` — unknown, never a false
  zero — and an `E119` warning naming the thread and target is
  recorded on the thread's node (`diagnostics`) and listed in
  `RunResult.warnings`.
  For a merge or a CDC load, `rows_written` is the number of rows inserted,
  updated and deleted, from the merge's own commit: 0 when nothing changed. A row
  that only gets its change hash brought up to date counts too. A merge commit has
  no stamp, so a plain merge reports `None` when another writer commits right after
  it. If a merge makes no commit and another writer's merge lands before weevr looks,
  that merge's counts are reported. A dimension reports its input rows. An export
  counts the rows it writes itself.
- **rows_unchanged** -- Matched rows a merge left as they were. `None` when it
  isn't known: for other writes, CDC loads and dimensions, for a merge that
  ignores matched or new rows, and for one that made no commit.
- **validation_results** -- Per-rule pass/fail counts and severity.
  A failed thread's node has none; the Run Store's
  [check history](#check-history) does
- **assertion_results** -- Post-write assertion outcomes; each `status`
  is `passed`, `failed`, or `errored` (the assertion could not be
  evaluated, recorded as `E111` on the thread's node). Assertions report
  only: neither `failed` nor `errored` changes the thread's status
- **hook_results** -- Outcomes of the thread's own pre- and post-steps,
  as on a [weave](#weave-telemetry-fields). A failed thread keeps them,
  including the step that stopped it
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
  only when per-step counting is on (`telemetry.step_rows`, or a
  `verbose` or `debug` level; see
  [Per-step row counts](#per-step-row-counts)); otherwise they are
  null. Steps get no spans and carry no timings, because a step is a
  lazy transformation. `extras` holds step-specific
  statistics (resolve match rates, map counts under `on_unmapped: warn`, and
  under `failed` how many values of each column a `cast` or a
  `variant_extract` with `on_error: set_null` made null; `None` where the count was lost) keyed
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
  and the `on_warp_violation` action in force
- **drift_detected**, **drift_columns**, **drift_missing_columns** --
  Whether the output differed from the target table, and its new and
  missing columns
- **variant_columns**, **variant_allowed** -- The output columns that
  are `variant` or hold one, and the target's `allow_variant` (`None`
  without such columns)
- **drift** -- One entry per kind of drift met (`columns`,
  `data_type`): the setting in force, what was done, the columns, and
  the rows with values that didn't fit; see the
  [Schema Drift guide](schema-drift.md)
- **key_strategies** -- Each generated key column (surrogate and
  additional keys) mapped to how it was derived: a hash algorithm,
  `concat`, `copy` or `none`; `None` when the thread generates no key
  column. See [Pre-computed keys](dimension-modeling.md#pre-computed-keys)
- **hash_encoding** -- The encoding its key and change-detection hashes
  used (`canonical` or `legacy`); `None` when the thread computes no
  hash. See [Key hash encoding](dimension-modeling.md#key-hash-encoding)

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

### Quality gate diagnostics

A quality gate that fails without stopping its loom, weave or thread adds a
diagnostic to that node: `Q101` when the check did not hold, `Q102` when it
could not be evaluated. The gate's `severity` sets the diagnostic's, so an
`info` gate shows on the node only, a `warn` gate shows in `result.warnings`, and an
`error` gate shows in `result.diagnostics` while the run still succeeds:

```python
for diag in result.telemetry.all_diagnostics():
    if diag.code in ("Q101", "Q102"):
        print(diag.severity, diag.node, diag.message)
```

A gate with `on_failure: abort` ends its scope, and its diagnostic is always an
error. In a thread, the thread fails, its node holds the diagnostic, and the
thread's `on_failure` decides what else runs. In a loom or weave, the run
ends: the result has `status: failure` and no telemetry tree, and the
diagnostic is in `result.diagnostics`.

A loom or weave with `telemetry.spans` off has no node, so its non-blocking
gate failures are not in the result. The Run Store's
[check history](#check-history) keeps every gate either way.

### Weave telemetry fields

`WeaveNode` includes:

- **span** -- The weave's execution span
- **threads** -- Per-thread nodes keyed by thread name
- **hook_results** -- Pre/post hook step outcomes, in execution order. For
  a quality gate, `check` is its check type and `severity` is how bad its
  failure is, declared or taken from `on_failure`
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
`weaves_skipped` and `skip_reasons`, and the loom's own steps in
`hook_results`. Both node types hold their own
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
  the first error raised and the node that raised it. A failed quality gate
  that let the run go on is listed under diagnostics, never here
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

`sink_errors` counts the telemetry sinks that raised during the run,
each once however often it raised; each is also reported as `E120` on
the run's root, and the run's status is unchanged. `artifacts` lists
what the `file` and `run_store` sinks write for the run: each entry's
`kind` (`file` or `table`), `name` and `uri`. `environment` holds the
run's [environment](#run-environment-and-identity) (experimental).

The summary carries `version: "1"`. Its JSON Schema is published as
[`run-summary.json`](../reference/json-schema.md), and the full tree has one
too. Serialize it with `summary.model_dump_json()`.

## Check history

The `run_store` sink adds one row to the Run Store's `validation_results`
table for every check an execute run evaluates: each validation rule,
assertion and quality gate, at every level. It writes them in one append
when the run closes, and a run that a check stopped is written too, with
that check. A run without checks writes nothing there. `telemetry.spans` and
the sink's `level` don't change what is kept.

| Column | Holds |
|--------|-------|
| `run_id`, `correlation_id` | The run; `run_id` matches its `execution_history` row |
| `project_id`, `project_name`, `config_kind`, `config_name` | The project, and the config that ran |
| `node_kind`, `node_path` | The loom, weave or thread that ran the check (`nightly/sales/orders`) |
| `check_kind` | `validation`, `assertion` or `gate` |
| `check_type` | The gate's `check`, the assertion's `type`, or `expression` for a validation rule |
| `check_name` | The rule's or gate's `name`; null for an assertion and an unnamed gate |
| `phase` | `pre` or `post` for a gate |
| `severity` | The check's severity |
| `status` | `passed`, `failed` or `errored` |
| `blocking` | Whether failing the check stops its loom, weave or thread |
| `rows_passed`, `rows_failed` | Row counts of a validation rule |
| `expression` | The SQL expression, when the check has one |
| `measured_value`, `threshold` | What a gate measured and compared against, as JSON text |
| `check_columns` | The columns an assertion checked, as a JSON list |
| `message` | The outcome in words; for a validation rule, only why it could not be evaluated |
| `evaluated_at` | When the check was evaluated (UTC) |

**status.** `failed` means the check was evaluated and did not hold.
`errored` means it could not be evaluated: Spark rejected a rule's
expression, an assertion's target could not be read or evaluating it
raised, or a gate's check raised. When a rule that quarantines or aborts can't
be evaluated, the thread stops before any rule runs, so that rule has a row and the thread's other rules
have none. When Spark accepts the rules but fails while counting their rows (a
value a `cast` step can't cast, for example), the thread stops with no validation rows;
the run's `execution_history` row carries the error.

**blocking.** True for a gate or rule that aborts, and for a quarantine
rule that could not be evaluated. It describes the check, not the outcome: an
aborting rule that passed is blocking too. To find what stopped a run, look
for `blocking` rows that did not pass.

This query lists the checks that did not pass in the last ten runs. It uses
the schema form, for a project named `sales`:

```sql
WITH recent AS (
    SELECT run_id, started_at
    FROM weevr_sales.execution_history
    ORDER BY started_at DESC
    LIMIT 10
)
SELECT
    recent.started_at,
    v.node_path,
    v.check_kind,
    coalesce(v.check_name, v.check_type) AS check_label,
    v.status,
    v.severity,
    v.blocking,
    v.rows_failed,
    v.message
FROM weevr_sales.validation_results AS v
JOIN recent ON recent.run_id = v.run_id
WHERE v.status <> 'passed'
ORDER BY recent.started_at DESC, v.evaluated_at
```

Strings are redacted and capped like the rest of the run's telemetry
([Redaction and attribute limits](#redaction-and-attribute-limits)).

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

## Custom logging handlers

Every record a run delivers is also logged to the standard Python logger
`weevr.telemetry.records`, at the level matching its severity (`DEBUG`,
`INFO`, `WARNING`, `ERROR`, `CRITICAL`). weevr's other loggers are named
after their modules, all under `weevr`; their lines (a materialized
lookup, a cached thread output) go to Python logging only, not to the
sinks. Because weevr attaches only a `NullHandler`, nothing is printed
until your application attaches a handler:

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

To send records somewhere the built-in sinks don't reach — a tracing
backend, a monitoring service, a table of your own design — write a
class with a `name`, a `level` and `open`, `emit` and `close` methods,
and pass it to `Context(sinks=[...])`. See the
[Implement a Custom Telemetry Sink](../how-to/implement-custom-telemetry-sink.md)
how-to.

## Telemetry on Fabric

Where each output lands depends on where the run executes. Measured on
Fabric Runtime 2.0:

| Output | Notebook | Spark Job Definition |
|--------|----------|----------------------|
| Python standard output (`cell`, `stdout` sinks) | The cell output only | The driver's stdout log |
| Python `logging` (a handler on `weevr`) | The cell output only | Wherever the handler writes |
| log4j (`log4j` sink) | `sparkdriver.log`, driver stderr, and the Environment's Diagnostic Emitter destinations | The same |
| `/lakehouse/default` | Mounted | Not mounted: use `abfss://` or lakehouse-relative paths |

In a notebook, Python output never reaches the driver logs, so the
`log4j` sink is what carries a notebook run's records to Log Analytics,
Event Hubs or Azure Storage through a Diagnostic Emitter. A Spark Job
Definition's default `stdout` sink lands in the driver's stdout log,
after its short opening line (see [Built-in sinks](#built-in-sinks)).

### The driver log4j level

weevr never sets a log4j level. The driver's log4j root logger is at
`INFO` on Fabric, so a `log4j` sink's `INFO`, `WARN`, `ERROR` and
`FATAL` lines are written. A `log4j` sink at `verbose` or `debug` also
needs the driver's log4j level for the `weevr` logger lowered to
`DEBUG` or `TRACE`; until it is, those lines are dropped by log4j, with
no warning. Set the level in the Environment's Spark properties.

### Quieting Spark's INFO output

Spark's own `INFO` lines share the driver log with weevr's. Raising
Spark's log level is an Environment setting, not something weevr does:
set the driver's log4j level in the Environment's Spark properties.
Raise it for Spark's loggers rather than the root logger, or keep the
`weevr` logger at `INFO`; a root level of `WARN` alone also drops the
`log4j` sink's `INFO` lines, `run_started` and `run_completed`
included.

### Querying Log Analytics

With an Environment whose Diagnostic Emitter sends driver logs to a
Log Analytics workspace, the `log4j` sink's lines land in the Spark
logging table, one row per record, the record's JSON in the message
column. A run's id is its trace id, which every record carries as
`trace_id`. Only notebook runs reach Log Analytics this way, through
the `log4j` sink: a Spark Job Definition's `stdout` lines go to the
driver's stdout log and are not log4j events.

<!-- Log Analytics query: requires a Diagnostic Emitter -->

!!! example "Requires a Diagnostic Emitter"

    ```kusto
    let runId = "<run_id>";   // the run's run_id (its trace_id)
    SparkLoggingEvent_CL
    | where TimeGenerated > ago(7d)
    | where logger_name_s == "weevr"
    | extend rec = parse_json(Message)
    | where tostring(rec.trace_id) == runId
    | project TimeGenerated, Level,
              event = tostring(rec.event_name),
              node = tostring(rec.attributes["weevr.node.path"]),
              status = tostring(rec.attributes["weevr.status"]),
              severity = tostring(rec.severity_text),
              body = rec.body, rec
    | order by TimeGenerated asc
    ```

    Drop the `trace_id` filter and keep `event == "run_completed"` to list
    recent runs with their outcome. Column names follow the emitter's
    Log Analytics schema; if a column is missing, run
    `SparkLoggingEvent_CL | getschema` to see your workspace's names.

### Sinks that send over the network

The `eventhouse` and `otlp` sinks send from the Spark driver as the
run closes. In a workspace with outbound access protection, a
destination outside the workspace needs a managed private endpoint;
without one the request fails. Like any sink failure, it costs the run
nothing: the run reports `E120`, counts the sink in
`RunSummary.sink_errors`, and its status stands. A run's other sinks
still write, so a blocked network sink shows in the run summary rather
than as a failed run.

### Silent failure modes

These cost no warning, so check them when output is missing:

- **Python output in a notebook.** A `stdout` sink or a Python logging
  handler in a notebook writes to the cell only; nothing reaches the
  driver logs or a Diagnostic Emitter. Use the `log4j` sink.
- **Verbose log4j lines.** A `log4j` sink at `verbose` or `debug`
  writes `DEBUG` and `TRACE` lines the driver's `INFO` root level drops
  (see [The driver log4j level](#the-driver-log4j-level)).
- **No Diagnostic Emitter.** Without one, `log4j` lines stay in
  `sparkdriver.log`; nothing reaches Log Analytics.
- **No Run Store.** A default `run_store` sink with no Run Store to
  write to (a project held in memory) is left out without `E122`.

## Debugging a failing pipeline

When a thread fails, use this progression:

1. **Check `result.status` and `result.summary()`** -- Quick overview of
   what failed.
2. **Raise the level** -- Set `telemetry.level: verbose` in the config, or
   `WEEVR_LOG_LEVEL=verbose` in the environment, and rerun to see each
   node's actions and steps in the `cell` sink.
3. **Read the thread's error** -- Each failed thread's `ThreadResult` in
   `result.detail` carries the failure message in `error`, and its
   node in `result.telemetry` holds the coded error in `diagnostics`.
   `result.run_summary.error` names the first error of the run and the
   node that raised it. A skipped thread has no node; look for it in
   the weave's `threads_skipped`.
4. **Check validation results** -- If rows were quarantined, review the
   `validation_results` on the thread's telemetry to see which rules
   failed and how many rows were affected, and find the rows themselves
   through the Run Store's `quarantine` table. When a rule or a gate
   stopped the thread, look in the Run Store's
   [check history](#check-history). In a notebook, the result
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
  -- Send records to a system the built-in sinks don't reach
- [Execution Modes](../concepts/execution-modes.md) -- Validate and preview
  without executing
- [Fabric Runtime](fabric-runtime.md) -- Environment setup and
  configuration
