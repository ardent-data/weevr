# Implement a Custom Telemetry Sink

**Goal:** Access structured telemetry from a `RunResult` and export it to an
external system such as a Delta table, a monitoring dashboard, or a logging
service.

This how-to post-processes the finished `RunResult`: your code runs after
`ctx.run()` returns and reads the telemetry tree. A later 2.0 prerelease
adds sinks the engine calls itself while a run executes; the tree you read
here is the same one they receive.

## Prerequisites

- A working weevr pipeline that produces a `RunResult`
- Target system credentials or write access (e.g., a Lakehouse Delta table)

## Telemetry overview

Every `ctx.run()` call in execute mode returns a `RunResult` whose `telemetry`
attribute is a `RunTelemetry`. Its `root` is a tree node matching the config type
that was executed:

| Config type | Root node | Contents |
|---|---|---|
| Thread | `ThreadNode` | Execution span, validation results, assertion results, row counts, watermark state |
| Weave | `WeaveNode` | Execution span, per-thread nodes in `threads`, keyed by thread name |
| Loom | `LoomNode` | Execution span, per-weave nodes in `weaves`, keyed by weave name |

## Step 1 -- Extract telemetry from a RunResult

```python
from weevr import Context

ctx = Context(spark, "my-project.weevr")
result = ctx.run("daily.loom")

telemetry = result.telemetry
if telemetry is None:
    print("No telemetry available (non-execute mode)")
```

For a loom execution, drill into per-weave and per-thread nodes:

```python
loom = telemetry.root
for weave_name, weave in loom.weaves.items():
    print(f"Weave: {weave_name}, duration: {weave.duration_ms / 1000:.1f}s")

    for thread_name, thread_telem in weave.threads.items():
        print(f"  Thread: {thread_name}")
        print(f"    Rows read:    {thread_telem.rows_read}")
        print(f"    Rows written: {thread_telem.rows_written}")
        print(f"    Quarantined:  {thread_telem.rows_quarantined}")
```

`rows_written` is `int | None` — `None` means the write succeeded but
its count could not be attributed to the engine's own commit. Sinks
should carry the null through (and alert on it) rather than coalescing
it to zero, which would read as "wrote nothing".

A failed thread has a node too, with `status == "failure"`, the error text
in `error`, and the coded error in `diagnostics`. A thread skipped by a
condition has no node; its weave lists it in `threads_skipped`.

For a compact record that needs no tree walk, `result.run_summary` holds
the run's status, per-thread entries, totals and diagnostics as a versioned
`RunSummary`. It is `None` outside execute mode. See the
[observability guide](../guides/observability.md#run-summary).

## Step 2 -- Write telemetry to a Delta table

Flatten the telemetry hierarchy into rows and write to a dedicated telemetry
table:

```python
from datetime import datetime, UTC

# This example assumes a loom run, whose root is a LoomNode.
rows = []
for weave_name, weave in telemetry.root.weaves.items():
    for thread_name, t in weave.threads.items():
        row = {
            "run_timestamp": datetime.now(UTC).isoformat(),
            "loom": result.config_name,
            "weave": weave_name,
            "thread": thread_name,
            "status": t.status,
            "rows_read": t.rows_read,
            "rows_written": t.rows_written,
            "rows_quarantined": t.rows_quarantined,
            "duration_ms": int(t.duration_ms or 0),
            "load_mode": t.load_mode,
        }
        rows.append(row)

df = spark.createDataFrame(rows)
df.write.format("delta").mode("append").save("Tables/weevr_telemetry")
```

To ship spans to a tracing backend, flatten the tree:

```python
for span in telemetry.to_spans():
    print(span.name, span.status, span.duration_ms, span.parent_span_id)
```

`to_spans()` returns every span in tree order: each node's span, then its
`child_spans` (read, validation, write and export actions, hooks, lookups),
then its children's. Each span's `links` point at the upstream threads and
lookups it depended on.

## Step 3 -- Configure structured logging

weevr emits structured JSON log lines during execution. The log level is
controlled via the `Context` constructor:

```python
ctx = Context(spark, "my-project.weevr", log_level="verbose")
```

Available levels: `minimal`, `standard` (default), `verbose`, `debug`. Each log
entry is a JSON object with fields including `timestamp`, `level`, `logger`,
`message`, and optional context attributes (`weevr_thread`, `weevr_weave`,
`weevr_loom`, `trace_id`, `span_id`).

To route these logs to an external system, attach a custom Python logging
handler to the `weevr` logger:

```python
import logging

weevr_logger = logging.getLogger("weevr")
weevr_logger.addHandler(your_custom_handler)
```

## Step 4 -- Export validation and assertion details

Validation and assertion results are available per-thread:

```python
thread_telem = telemetry.root.weaves["my_weave"].threads["my_thread"]  # any ThreadNode

for vr in thread_telem.validation_results:
    print(f"Rule: {vr.rule_name}, passed: {vr.rows_passed}, failed: {vr.rows_failed}")

for ar in thread_telem.assertion_results:
    print(f"Assertion: {ar.assertion_type}, status: {ar.status}, details: {ar.details}")
```

An assertion's `status` is `passed`, `failed` (it was evaluated and did not
hold) or `errored` (it could not be evaluated; an `E111` diagnostic is on the
thread's node). Alert on both of the last two.

Coded problems are on each node's `diagnostics`; `telemetry.all_diagnostics()`
lists them for the whole run:

```python
for d in telemetry.all_diagnostics():
    print(d.code, d.severity, d.node, d.message)
```

These objects are Pydantic models, so you can serialize them to JSON with
`vr.model_dump_json()` for ingestion into monitoring tools or alerting systems.
The whole tree serializes with `telemetry.model_dump_json()` and reads back with
`RunTelemetry.model_validate_json()`, with weevr-core alone.
