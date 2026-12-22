# Implement a Custom Telemetry Sink

**Goal:** Send a run's telemetry to a system the
[built-in sinks](../guides/observability.md#built-in-sinks) don't reach,
such as a monitoring service, a tracing backend, or a table of your own
design.

There are two ways to do it:

- **A sink** (`TelemetrySink`) — the engine calls it while the run
  executes, with every record in order. Use it to stream progress, to
  alert while a run is still going, or to write each run somewhere as
  it closes.
- **Post-processing** — your code reads the finished `RunResult` after
  `ctx.run()` returns. Use it for a one-off export from a notebook, or
  when you need the whole telemetry tree at once.

## Prerequisites

- A working weevr pipeline
- Write access to the target system (for example a lakehouse Delta table)

## Step 1 -- Write a sink

A sink is any object with a `name`, a `level` and three methods. It
needs no base class: `weevr.telemetry.TelemetrySink` is a
`runtime_checkable` protocol.

```python
from weevr.telemetry import RunContextInfo, RunSummary, SeverityNumber, TelemetryRecord


class AlertSink:
    """Collects a run's error records and posts them when the run closes."""

    name = "alerts"
    level = "minimal"  # warnings and errors only

    def open(self, run: RunContextInfo) -> None:
        self._run = run
        self._errors: list[TelemetryRecord] = []

    def emit(self, record: TelemetryRecord) -> None:
        if record.severity_number >= SeverityNumber.ERROR:
            self._errors.append(record)

    def close(self, summary: RunSummary) -> None:
        if summary.status != "success":
            post_alert(  # your own client
                run_id=summary.run_id,
                config=f"{summary.config_kind}:{summary.config_name}",
                status=summary.status,
                errors=[str(record.body) for record in self._errors],
            )
```

The engine calls, for every run, in order and on the calling thread:

1. `open(run)` once, with the run's identity (`RunContextInfo`: `run_id`,
   `trace_id`, `correlation_id`, `mode`, `config_kind`, `config_name`,
   the project's `id` and `name`, `started_at`).
2. `emit(record)` for each `TelemetryRecord` at or above the sink's
   level, in execution order: `run_started`, then each node's
   `node_started`, its actions, steps and diagnostics and its
   `node_completed`, then `run_completed`.
3. `close(summary)` once, with the run's `RunSummary` — also when the
   run raised, and in every mode.

`level` is `minimal`, `standard`, `verbose` or `debug`, the lowest
record severity the sink receives (`WARN`, `INFO`, `DEBUG`, `TRACE`).
Lifecycle records and step statistics are `INFO`, planned steps are
`DEBUG`, and a diagnostic carries its own severity.

A record mirrors an OpenTelemetry `LogRecord`: `timestamp`,
`severity_number`, `severity_text`, `body`, `attributes` (all named
under `weevr.*`), `trace_id`, `span_id` and `event_name`. Records are
redacted before any sink sees them. Every event, its attributes and its
stability marker are listed in
[`record.json`](../reference/json-schema.md); build on `stable` events,
since an `experimental` one may change in a minor release.

## Step 2 -- Pass the sink to Context

```python
from weevr import Context

ctx = Context(spark, "my-project.weevr", sinks=[AlertSink()])
result = ctx.run("daily.loom")
```

`Context` checks each object against the protocol and its `level` when
it is built, and raises `TypeError` or `ValueError` for one that
doesn't fit. The sink receives each record before the
[default sinks](../guides/observability.md#default-sinks) and the ones
the config declares. A sink named like a default (`cell`, `stdout`,
`log4j`, `run_store`) replaces that default.

The same sink object serves every run of the Context, one after
another, so reset its state in `open`.

## Step 3 -- Keep the sink safe for the run

- **It can't fail the run.** A sink that raises is logged once, counted
  in `RunSummary.sink_errors` and reported as `E120` on the run's root;
  it keeps receiving records and the run's status stands.
- **It runs inline.** Delivery is synchronous: a slow `emit` slows the
  run. Buffer, and do slow work (network calls, table writes) in
  batches or in `close`.
- **Records interleave.** Threads running in parallel deliver in turn,
  under one lock: each thread's records keep their order, and
  `attributes["weevr.node.path"]` says which node a record belongs to.
  Node records carry the thread's place in the run in
  `weevr.progress.ordinal` and `weevr.progress.total`.

To write one line of JSON per record, use the same serializer as the
built-in text sinks:

```python
from weevr.telemetry import to_json_line

line = to_json_line(record)  # compact, fixed key order
```

## Step 4 -- Receive the run's files (optional)

A sink that writes run artifacts can also implement
`weevr.telemetry.sink.RunArtifactSink`: two more methods the engine
calls before `close`.

```python
import json

from weevr.telemetry import RunContextInfo, RunSummary, RunTelemetry, TelemetryRecord
from weevr.telemetry.summary import RunArtifact


class TreeArchiveSink:
    """Hands each execute run's telemetry tree to an archive of your own."""

    name = "tree_archive"
    level = "standard"

    def open(self, run: RunContextInfo) -> None:
        self._key = f"{run.config_name}/{run.run_id}.json"
        self._tree: RunTelemetry | None = None

    def emit(self, record: TelemetryRecord) -> None:
        pass  # this sink needs only the finished tree

    def artifacts(self) -> list[RunArtifact]:
        return [RunArtifact(kind="file", name="telemetry.json", uri=archive_uri(self._key))]

    def receive_telemetry(self, telemetry: RunTelemetry | None) -> None:
        self._tree = telemetry

    def close(self, summary: RunSummary) -> None:
        tree = self._tree.model_dump(mode="json") if self._tree is not None else None
        archive_put(self._key, json.dumps(tree))  # your own client
```

`artifacts()` is listed on `RunSummary.artifacts`, so the summary names
what the sinks write. `receive_telemetry` gets the run's finished
telemetry tree, redacted, or `None` when the run has none.

## Step 5 -- Receive check results (optional)

A sink that keeps data quality outcomes can also implement
`weevr.telemetry.CheckResultSink`: one more method, `receive_check`, called
for each validation rule, assertion and quality gate as the run evaluates it.

```python
from weevr.telemetry import CheckResult, RunContextInfo, RunSummary, TelemetryRecord


class FailedCheckSink:
    """Reports the checks that did not pass when the run closes."""

    name = "failed_checks"
    level = "minimal"

    def open(self, run: RunContextInfo) -> None:
        self._failed: list[CheckResult] = []

    def emit(self, record: TelemetryRecord) -> None:
        pass  # this sink needs only the checks

    def receive_check(self, check: CheckResult) -> None:
        if check.status != "passed":
            self._failed.append(check)

    def close(self, summary: RunSummary) -> None:
        for check in self._failed:
            label = check.check_name or check.check_type
            post_alert(f"{check.node_path}: {label} {check.status}")  # your own client
```

The sink gets every check whatever its `level` and the config's
`telemetry.spans`, including the one that stopped the run. `status` is
`passed`, `failed` or `errored`, and `blocking` says whether failing the check
stops its loom, weave or thread. Strings are redacted. Preview mode evaluates
no checks to report. To query past results instead, read the
[check history](../guides/observability.md#check-history) the built-in
`run_store` sink writes.

## Post-processing a RunResult

Without a sink, read the finished result. Every `ctx.run()` in execute
mode returns a `RunResult` whose `telemetry` is a `RunTelemetry`. Its
`root` is the node of the config that ran:

| Config type | Root node | Contents |
|---|---|---|
| Thread | `ThreadNode` | Execution span, validation, assertion and hook results, row counts, watermark state |
| Weave | `WeaveNode` | Execution span, hook results, per-thread nodes in `threads`, keyed by thread name |
| Loom | `LoomNode` | Execution span, hook results, per-weave nodes in `weaves`, keyed by weave name |

`telemetry` is `None` outside execute mode and when the config's
`telemetry.spans` is off.

### Walk the tree

```python
telemetry = result.telemetry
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
its count could not be attributed to the engine's own commit. Carry the
null through (and alert on it) rather than coalescing it to zero, which
would read as "wrote nothing".

A failed thread has a node too, with `status == "failure"`, the error text
in `error`, and the coded error in `diagnostics`. A thread skipped by a
condition has no node; its weave lists it in `threads_skipped`.

For a compact record that needs no tree walk, `result.run_summary` holds
the run's status, per-thread entries, totals and diagnostics as a versioned
`RunSummary` — the same summary a sink's `close` receives. It is `None`
outside execute mode. See the
[observability guide](../guides/observability.md#run-summary).

### Write rows to a Delta table

Flatten the hierarchy into rows of your own shape:

```python
# This example assumes a loom run, whose root is a LoomNode.
rows = []
for weave_name, weave in telemetry.root.weaves.items():
    for thread_name, t in weave.threads.items():
        rows.append(
            {
                "run_id": result.run_summary.run_id,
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
        )

df = spark.createDataFrame(rows)
df.write.format("delta").mode("append").save("Tables/weevr_thread_runs")
```

To keep every record instead, declare the built-in `delta` sink:
`telemetry.sinks.<name>: {type: delta, table: ...}`.

To ship spans to a tracing backend, flatten the tree:

```python
for span in telemetry.to_spans():
    print(span.name, span.status, span.duration_ms, span.parent_span_id)
```

`to_spans()` returns every span in tree order: each node's span, then its
`child_spans` (read, validation, write and export actions, hooks, lookups),
then its children's. Each span's `links` point at the upstream threads and
lookups it depended on.

### Export validation and assertion details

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

## Python logging

weevr configures no logging handler. Every record a run delivers is
also logged to the `weevr.telemetry.records` logger, with its
attribution (`run_id`, `trace_id`, `node_path`, ...) on the
`LogRecord`. To route records through Python logging instead of a sink,
attach your own handler:

```python
import logging

weevr_logger = logging.getLogger("weevr")
weevr_logger.setLevel(logging.INFO)
weevr_logger.addHandler(your_custom_handler)
```

In a Fabric notebook, Python logging output reaches the cell only, never
the driver logs; see
[Telemetry on Fabric](../guides/observability.md#telemetry-on-fabric).
