# Execution Settings

The `execution:` block controls runtime behavior — thread parallelism and
output samples. It is declared at the **top level** of a loom or weave
file:

```yaml
# nightly.loom
execution:
  max_parallel_threads: 3   # capacity-wide default

# facts.weave — inherits the cap, turns samples on only
execution:
  capture_samples: true
```

The log level and span collection are telemetry settings: they live in
the `telemetry:` block (`telemetry.level`, `telemetry.spans`), described
in the [Observability guide](observability.md#the-telemetry-block). The
v1 keys `execution.log_level` and `execution.trace` fail the load with
`C112`, naming the key that replaces each; `weevr migrate` moves them
(see [migration rule 12](../reference/migration-rules.md#12-move-executionlog_level-and-executiontrace-under-telemetry)).

## Fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_parallel_threads` | `int >= 1` | unset | Upper bound on concurrently executing threads within a weave's parallel group; unset means unbounded |
| `capture_samples` | `bool` | `false` | Capture 10-row output/quarantine samples at write time for display. Preview always samples regardless. |

## How loom and weave blocks combine

The effective settings for each weave merge **field-level**: a field the
weave explicitly sets wins; otherwise the loom's value applies; otherwise
the default. In the example above, the `facts` weave runs with
`capture_samples: true` *and* the loom's cap of 3 — declaring a
samples-only block does not drop an inherited capacity cap.

This is a deliberate exception to the usual cascade rule where value
blocks replace whole-value. The `execution:` block is the only top-level
block that merges per field.

## Thread parallelism

Threads inside a weave execute in dependency-ordered groups; threads
within a group run concurrently. By default each group's worker pool is
sized to the group, so six independent facts contend for the same Spark
executors at once. `max_parallel_threads` bounds that concurrency:

```yaml
execution:
  max_parallel_threads: 3
```

With a cap of 3, a six-thread group never has more than three threads in
flight. Groups still execute sequentially, and dependency ordering and
failure routing are unchanged. Size the cap to your Fabric capacity — a
good starting point is the number of concurrent Spark jobs your pool
serves without queueing.

When spans are collected (`telemetry.spans`, on by default), the weave
span records the effective cap and the per-group thread counts, so a
capped run is identifiable in `RunResult` telemetry.

## Thread-scoped execution is not applied

`execution:` on a *thread* — whether authored in the thread file or
arrived via a `defaults.execution` block — is declared but **not
applied** in v1.x, in any invocation shape. Within a weave the cap is a
group property.

`defaults.execution` is therefore not a recognized declaration site: it
cascades to thread scope, where execution settings do not apply. A run
whose configs declare either form logs a warning at start naming the
unapplied fields and pointing at the top-level block:

```text
WARN: loom 'nightly' declares defaults.execution (capture_samples) — thread-scoped
execution settings are not applied. Move them to the top-level execution
block on the loom or weave.
```

## Output samples

Sample capture re-executes the working DataFrame's lineage, so it is
off by default. Enable it per loom or weave:

```yaml
execution:
  capture_samples: true
```

When disabled, result rendering shows a hint in place of the sample
table. Preview mode always captures samples — previewing is what it is
for. Like every `execution:` field, thread-scoped declarations are
accepted but not applied in v1.x and produce a run-start warning.
