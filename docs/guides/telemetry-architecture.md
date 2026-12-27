# Telemetry Architecture

This guide explains the internals of weevr's telemetry system: how spans are
created and collected, how the trace tree is composed, and how telemetry
integrates with execution results.

## Introduction

weevr provides OTel-compatible telemetry without depending on the OpenTelemetry
SDK. Spans, trace IDs, and status codes follow OTel conventions, making the
data portable to any tracing backend. The system is designed for concurrent
execution — each thread operates on its own collector, and merging happens
only after thread completion.

## Key concepts

- **ExecutionSpan** — An immutable record of a unit of work. Carries a trace
  ID, span ID, parent span ID, status, timestamps, a computed `duration_ms`,
  attributes, events, and links to other spans (a thread links to the threads
  it depends on and the lookups it read).
- **SpanBuilder** — A mutable accumulator for constructing a span during
  execution. Attributes and events are added incrementally. Calling `finish()`
  produces an immutable `ExecutionSpan`.
- **SpanCollector** — A mutable container that holds finished spans for a
  given scope (thread, weave, or loom). Collectors merge upward after
  execution completes.
- **Telemetry tree** — The `RunTelemetry` returned on
  `RunResult.telemetry`, rooted at a `LoomNode`, `WeaveNode` or
  `ThreadNode`. Each node carries its own span, giving navigable
  parent-child access to the run.
- **Run summary** — The `RunSummary` on `RunResult.run_summary`: a compact,
  versioned artifact derived from the tree by a pure function. It needs no
  Spark and reads nothing the tree does not hold.
- **Diagnostics** — Coded errors and warnings. Each lives on the tree node
  where it happened; `RunResult.diagnostics` and `RunResult.warnings` are
  read-only views computed from the tree, not separate lists.

## How it works

### Span lifecycle

```d2
direction: right

create: collector.start_span() {
  style.fill: "#E3F2FD"
}
accumulate: builder.set_attribute()\nbuilder.add_event() {
  style.fill: "#E8F5E9"
}
finish: builder.finish(status) {
  style.fill: "#FFF3E0"
}
collect: collector.add_span() {
  style.fill: "#F3E5F5"
}
immutable: Immutable ExecutionSpan {
  style.fill: "#E0F2F1"
}

create -> accumulate: SpanBuilder
accumulate -> finish: mutable
finish -> immutable
immutable -> collect: stored in collector
```

1. A `SpanCollector` is created for each execution scope with a shared
   `trace_id`.
2. `collector.start_span("thread:dim_customer", parent_span_id=...)` returns
   a mutable `SpanBuilder` with an auto-generated `span_id`.
3. During execution, the builder accumulates attributes (for example a
   lookup's row count) and events (for example a hook step's `log` or a
   failed step's `error`).
4. `builder.finish(SpanStatus.OK)` stamps the end time and produces an
   immutable `ExecutionSpan`. The builder cannot be used after this call.
5. The finished span is added to the collector.

Action spans use `action_span(collector, name, parent_span_id,
attributes)`, a context manager that finishes the span `OK` when its
body returns, or `ERROR` with the error as `status_message` (and an
`error` event) when it raises.

### Collector isolation during parallel execution

```d2
direction: down

weave_collector: Weave SpanCollector {
  style.fill: "#E3F2FD"
  trace: "trace_id: a1b2c3..."
}

parallel: Parallel Execution Group {
  style.fill: "#FFF3E0"

  t1: Thread: dim_customer {
    style.fill: "#FFE0B2"
    c1: SpanCollector (isolated) {style.fill: "#FFCC80"}
    b1: SpanBuilder → finish() {style.fill: "#FFCC80"}
    c1 -> b1
  }

  t2: Thread: dim_product {
    style.fill: "#FFE0B2"
    c2: SpanCollector (isolated) {style.fill: "#FFCC80"}
    b2: SpanBuilder → finish() {style.fill: "#FFCC80"}
    c2 -> b2
  }

  t3: Thread: dim_store {
    style.fill: "#FFE0B2"
    c3: SpanCollector (isolated) {style.fill: "#FFCC80"}
    b3: SpanBuilder → finish() {style.fill: "#FFCC80"}
    c3 -> b3
  }
}

merge: Merge after completion {
  style.fill: "#E8F5E9"
  op: "weave_collector.merge(\n  thread_collector\n)"
}

parallel.t1 -> merge: complete {style.stroke: "#2E7D32"}
parallel.t2 -> merge: complete {style.stroke: "#2E7D32"}
parallel.t3 -> merge: complete {style.stroke: "#2E7D32"}
merge -> weave_collector: all spans unified {style.stroke: "#1565C0"}
```

When threads run concurrently within a weave, each thread gets its own
`SpanCollector`. This avoids lock contention — no shared mutable state
between threads.

After a thread completes, its collector is merged into the weave-level
collector via `weave_collector.merge(thread_collector)`. This operation
appends all spans from the thread collector into the weave collector's list.

The same pattern repeats at the weave → loom boundary.

### Telemetry tree composition

The `telemetry.tree` module provides the tree that execution attaches
to the result objects returned by `ctx.run()`:

| Model | Contains | Used for |
|-------|----------|----------|
| `RunTelemetry` | `trace_id`, `source_kind`, `correlation_id`, `resource`, `scope`, run-level `diagnostics` + `root` node | The run |
| `LoomNode` | Loom span + `weaves: dict[str, WeaveNode]` + hook results | Loom level |
| `WeaveNode` | Weave span + `threads: dict[str, ThreadNode]` + hook/lookup/column-set results | Weave level |
| `ThreadNode` | Thread span + full metrics, `steps`, hook results, outcome (`status`, `error`, `write_mode`, `target_path`) | Leaf nodes |

`RunTelemetry.scope` names the instrumentation (`weevr` and the engine
version), and `resource` is the OTel resource: the run's identity and
the bounded facts of its environment. `root` is whichever node matches the config that ran; each node's
`kind` tells them apart when the tree is read back from JSON. Every
node also keeps `child_spans`: the spans recorded under it — hooks,
lookups and column sets at every scope, and on a thread the action spans
(`read:`, `cte:`, `validation`, `write`, `export:`) listed in the
[observability guide](observability.md#span-hierarchy). `ThreadNode` carries the leaf detail: row
counts (read/written/quarantined), validation and assertion results,
watermark state, and CDC operation counts. `to_spans()` flattens the
tree into a list of `ExecutionSpan` objects suitable for export to
OTel-compatible backends (see the custom telemetry sink how-to).

### Sinks and logging

weevr configures no logging: the `weevr` logger has a `NullHandler` and
nothing else. Records reach users through sinks. The sink dispatcher
(`telemetry/dispatch.py`) delivers each record to every sink whose level
admits it and mirrors it to the standard library logger `weevr.telemetry.records`
at the Python level of its severity, with the record's attribution on
the `LogRecord`:

| Severity | Python level |
|----------|--------------|
| `TRACE`, `DEBUG` | `DEBUG` |
| `INFO` | `INFO` |
| `WARN` | `WARNING` |
| `ERROR` | `ERROR` |
| `FATAL` | `CRITICAL` |

A run opens on the sinks passed to `Context(sinks=...)`. The
invocation's default sinks (`telemetry/defaults.py`: `cell`, `log4j`
and `run_store` in a notebook kernel, `stdout` and `run_store`
elsewhere) and the sinks its config declares in `telemetry.sinks` join
once the config loads, and the records produced before that are
replayed to them. A run whose config fails to load gets the defaults
and the project's own sinks as it closes. The sinks are built fresh
for each run: `cell` and `stdout` in weevr-core, and `file`, `log4j`,
`run_store`, `delta`, `eventhouse` and `otlp` by the engine, which owns
the Spark session.

Every record passes the attribute rule (`telemetry/attributes.py`:
published names only, tiers, size caps) and redaction
(`telemetry/redaction.py`) before any sink sees it, and is checked
against its event's shape. Delivery is synchronous and serialized by
one lock. A sink that raises is isolated (`E120`), and a failure
building or checking a record is logged and dropped: telemetry never
changes a run's outcome. Records no sink's level admits, and no
enabled mirror logger wants, are not built at all.

A `RunArtifactSink` (`run_store`, `file`, `eventhouse`, `otlp`) also
lists its `artifacts()` for the run summary and receives the run's
finished, redacted tree before `close`.

A `CheckResultSink` (`run_store`) also receives a `CheckResult` for each
validation rule, assertion and quality gate, through the thread's, weave's or
loom's collector as soon as the check is evaluated. A check is not a record:
it has no level, is not mirrored to logging, and does not depend on
`telemetry.spans`. Because it is handed over before the check can stop
anything, a run that a check ends still delivers that check, although a loom
or weave that raises leaves no node in the tree.

`run_started` is emitted once the config loads, so it carries the run's
environment, read by `weevr.engine.environment` under the config's
telemetry settings: the Spark and runtime versions, the Fabric run
context, executor sizing, a curated set of Spark settings (extended by
`telemetry.spark_conf`) and the running user (unless
`telemetry.user_identity` is `false`). Every Spark setting is added at
`debug` or with `telemetry.spark_conf_dump: true`, redacted by setting
name and for credentials written inside a value (a password JVM
option, a connection string's key, a URL's password).
A run that ends before its config loads emits `run_started` as it closes,
without the user. The same environment is on the run summary and the
telemetry tree (`RunEnvironment`); its bounded facts are also the tree's
OTel `Resource` and attributes of the run's root span.

## Module map

The `weevr.telemetry` namespace is federated across the two packages:
the Spark-free contract types ship in **weevr-core**, while the
Spark-bound runtime helpers ship in the **weevr** engine package.

| Module | Package | Responsibility |
|--------|---------|----------------|
| `telemetry/span.py` | weevr-core | `ExecutionSpan`, `SpanEvent`, `SpanStatus`, `SpanKind`, `SpanLink`, `Resource`, `InstrumentationScope`, ID generators |
| `telemetry/collector.py` | weevr | `SpanBuilder` (mutable), `SpanCollector` (accumulator) |
| `telemetry/payloads.py` | weevr-core | `HookResult`, `HookStatus`, `LookupResult`, `GateResult` |
| `telemetry/tree.py` | weevr-core | `RunTelemetry`, `LoomNode`, `WeaveNode`, `ThreadNode`, `StepRecord`, `ParamOrigin` |
| `telemetry/summary.py` | weevr-core | `RunSummary` and its rollup models (`ThreadRollup`, `WeaveRollup`, `RunTotals`) |
| `telemetry/provenance.py` | weevr-core | Copies load-time param and registry provenance (names and locations, never values) onto the tree |
| `telemetry/results.py` | weevr-core | `ValidationResult`, `AssertionResult`, `AssertionStatus`, `ExportResult`, `ColumnSetResult` |
| `telemetry/checks.py` | weevr-core | `CheckResult`, one evaluated check of any kind, and `ValidationResultRow`, its `validation_results` row |
| `telemetry/quarantine.py` | weevr-core | `QuarantineRow`, one set of rejected rows as a `quarantine` row, and `QuarantineReason` |
| `telemetry/record.py` | weevr-core | `TelemetryRecord` (the OTel `LogRecord` mirror), the event vocabulary `EventName` and its specs `EVENTS`, stability markers, `SeverityNumber` |
| `telemetry/serialize.py` | weevr-core | `to_json_line` / `from_json_line`, the JSON-line form every text sink shares |
| `telemetry/sink.py` | weevr-core | The `TelemetrySink`, `RunArtifactSink` and `CheckResultSink` protocols, `RunContextInfo`, the level-to-severity map |
| `telemetry/sinks/` | weevr-core | The built-in `cell` (`CellSink`), `stdout` (`StdoutSink`) and local `file` (`FileSink`) sinks, and `build_declared_sinks`, which builds the sinks a config declares |
| `telemetry/sinks/` | weevr | The Spark-bound sinks: `log4j` (`Log4jSink`), `run_store` (`RunStoreSink`), `delta` (`DeltaSink`), and the OneLake writer for run files; and the network sinks `eventhouse` (`EventhouseSink`, streaming ingestion over `requests`) and `otlp` (`OtlpSink`, the `weevr[otlp]` extra) |
| `telemetry/defaults.py` | weevr | The default sinks of a run, by invocation (notebook kernel or not) |
| `telemetry/dispatch.py` | weevr | `SinkDispatcher`: builds, rules and delivers one run's records, and mirrors them to `weevr.telemetry.records` |
| `telemetry/run_lifecycle.py` | weevr | Opens a run on its sinks and closes it whatever happened |
| `telemetry/attributes.py` | weevr-core | The published attribute list, tiers and size caps, and the rule every emitted attribute passes |
| `telemetry/redaction.py` | weevr-core | Secret masking: by key name, by known value, and credentials written inside values |
| `telemetry/context.py` | weevr-core | The attribution (run, node, step) every weevr log record carries |
| `telemetry/history.py`, `telemetry/delta_row.py` | weevr-core | The `execution_history` row and the `delta` sink's row |
| `telemetry/environment.py` | weevr-core | `RunEnvironment` and its parts: where a run ran, on what and as whom |
| `telemetry/measurement.py` | weevr-core | `Measurement` and `InstrumentKind`: metric values carried on tree nodes and records |

## Design decisions

- **OTel-compatible but not OTel-dependent** — Span IDs (16-char hex), trace
  IDs (32-char hex), and status codes match OTel conventions. This allows
  export to any OTel backend without requiring the OTel SDK as a runtime
  dependency. The SDK can be added later as an optional integration.
- **Per-thread collectors** — Concurrent threads each get their own collector.
  No locks, no contention. Merging happens only after thread completion, when
  the executor is back in single-threaded control flow.
- **Immutable spans, mutable builders** — `ExecutionSpan` is frozen for safe
  sharing across threads and inclusion in result objects. `SpanBuilder`
  provides a natural accumulation API during execution. The `finish()` method
  enforces the transition from mutable to immutable.
- **One tree, derived views** — The tree is the single record of a run. The
  summary, `RunResult.diagnostics` and `RunResult.warnings` are computed from
  it, so they cannot disagree with it.
- **No spans for pipeline steps** — Spark evaluates steps lazily, so a span
  around one would time plan construction, not execution. Steps are
  `StepRecord`s on the thread node, and their row counts are opt-in because
  counting adds an observed-metrics node to the Spark plan.
- **Two views of the same data** — The telemetry tree (`LoomNode` →
  `WeaveNode` → `ThreadNode`) provides hierarchical navigation for
  programmatic access; `to_spans()` yields the flat list used for
  serialization and export.

## Further reading

- [Observability](observability.md) — User-facing guide to sinks, the
  `telemetry:` block, spans, and telemetry access
- [Implement Custom Telemetry Sink](../how-to/implement-custom-telemetry-sink.md)
  — Send records to a system the built-in sinks don't reach
