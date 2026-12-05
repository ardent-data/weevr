# Send Telemetry to an Eventhouse

**Goal:** Keep every run's records and spans in an Eventhouse, and query
them with KQL: recent runs and their outcomes, slow threads, one run's
timeline, or the weevr runs a pipeline started.

## Prerequisites

- A working weevr pipeline on Fabric
- An Eventhouse and a KQL database in a Fabric workspace
- The identity that runs weevr may create tables in that database and
  ingest into them. In Fabric that is the user running the notebook or
  Spark job definition (for a scheduled run, its owner).

## Step 1 -- Copy the database's Query URI

Open the KQL database in the Fabric portal and copy its **Query URI**
from the database details, for example
`https://trd-abc123.z2.kusto.fabric.microsoft.com`. Use the query URI,
not the ingestion URI.

## Step 2 -- Declare the sink

Add an `eventhouse` sink to the `telemetry:` block of your project's
`weevr.yaml`, so every run of the project writes to it, or of the loom,
weave or thread you run:

```yaml
telemetry:
  sinks:
    eventhouse:
      type: eventhouse
      uri: https://trd-abc123.z2.kusto.fabric.microsoft.com
      database: ops_telemetry
```

| Key | Default | Meaning |
|-----|---------|---------|
| `uri` | *required* | The database's Query URI (`https://...`) |
| `database` | *required* | The KQL database's name |
| `records_table` | `weevr_records` | Table the records are written to |
| `spans_table` | `weevr_spans` | Table the spans are written to |
| `level` | `standard` | Lowest level of record written; `verbose` adds `step_planned` records |

Sinks apply from the config you run; see
[Declaring sinks](../guides/observability.md#declaring-sinks).

## Step 3 -- Run

Run as usual. In Fabric the sink needs nothing installed and no
credentials: it writes as the user running the notebook or job. When
the run closes, the sink creates its two tables if they don't exist
yet and streams the run's rows into them; they are typically
queryable within seconds. With `telemetry.spans: false` the run keeps
no span tree, so only the records table gets rows.

To match a weevr run to the pipeline run that started it, pass the
pipeline's run id as the correlation id
([Orchestration](../guides/orchestration.md)):

```python
result = ctx.run("nightly.loom", correlation_id=pipeline_run_id)
```

## Step 4 -- Query

Recent runs and their outcomes:

```kusto
weevr_records
| where event_name == "run_completed"
| project timestamp, run_id, correlation_id,
          config = tostring(attributes["weevr.config.name"]),
          status = tostring(attributes["weevr.status"]),
          duration_ms = todouble(attributes["weevr.duration_ms"])
| order by timestamp desc
| take 50
```

The slowest threads of the last week:

```kusto
weevr_spans
| where start_time > ago(7d) and name startswith "thread:"
| summarize runs = count(), p95_ms = percentile(duration_ms, 95) by name
| order by p95_ms desc
```

One run's timeline, each record next to its span:

```kusto
let runId = "<run_id>";
weevr_records
| where run_id == runId
| join kind=leftouter (weevr_spans | where run_id == runId | project trace_id, span_id, span = name)
    on trace_id, span_id
| project timestamp, event_name, span, severity_text,
          node = tostring(attributes["weevr.node.path"]),
          status = tostring(attributes["weevr.status"]), body
| order by timestamp asc
```

The weevr runs of one pipeline run:

```kusto
weevr_records
| where correlation_id == "<pipeline run id>" and event_name == "run_completed"
| project timestamp, run_id, config = tostring(attributes["weevr.config.name"]),
          status = tostring(attributes["weevr.status"])
```

## The tables

Each table has one column per field of a record or a span, plus the
run's. The sink creates them with `.create-merge table`, which adds
missing columns and never drops one, so a newer weevr only ever adds
columns. `attributes`, `body`, `events`, `links` and `resource` are
`dynamic`: read a value with `attributes["weevr.status"]`.

**Records** (`weevr_records`) -- one row per record:

| Column | Type | Holds |
|--------|------|-------|
| `timestamp` | `datetime` | When the event happened |
| `observed_timestamp` | `datetime` | When weevr recorded it |
| `severity_number` | `int` | OTel severity number (9 is INFO, 13 WARN, 17 ERROR) |
| `severity_text` | `string` | Severity name |
| `body` | `dynamic` | The message of a log line or diagnostic; empty for lifecycle events |
| `attributes` | `dynamic` | The record's `weevr.*` attributes |
| `trace_id` | `string` | The run's trace id |
| `span_id` | `string` | The span the record belongs to |
| `trace_flags` | `int` | OTel trace flags |
| `event_name` | `string` | `run_started`, `node_completed`, `diagnostic`, ... |
| `dropped_attributes_count` | `int` | Attributes weevr dropped from the record |
| `run_id` | `string` | The run's id |
| `correlation_id` | `string` | The id passed to `Context.run`, if any |

**Spans** (`weevr_spans`) -- one row per span of the run:

| Column | Type | Holds |
|--------|------|-------|
| `trace_id`, `span_id`, `parent_span_id` | `string` | The span's place in the run's trace |
| `name` | `string` | `weave:sales`, `thread:orders`, `write`, ... |
| `kind` | `string` | OTel span kind; always `INTERNAL` |
| `status`, `status_message` | `string` | `UNSET`, `OK` or `ERROR`, and the error message |
| `start_time`, `end_time` | `datetime` | When the span started and ended |
| `duration_ms` | `real` | Milliseconds from start to end |
| `attributes`, `events`, `links` | `dynamic` | The span's attributes, events and links |
| `trace_flags` | `int` | OTel trace flags |
| `trace_state` | `string` | W3C trace state; empty |
| `dropped_attributes_count`, `dropped_events_count`, `dropped_links_count` | `int` | What weevr dropped from the span |
| `resource` | `dynamic` | The run's resource: project, engine and environment |
| `scope_name`, `scope_version` | `string` | `weevr` and the engine version |
| `run_id`, `correlation_id` | `string` | As in the records table |

The sink keeps nothing of its own: retention is the table's, set with a
retention policy on the database or tables.

## Outside Fabric

Outside a Fabric session there is no notebook user to write as. Install
the extra, and pass the sink to `Context` with a function that returns
a token for the Eventhouse:

```bash
pip install 'weevr[eventhouse]'
```

```python
from weevr import Context
from weevr.telemetry.sinks.eventhouse import EventhouseSink

sink = EventhouseSink(
    uri="https://trd-abc123.z2.kusto.fabric.microsoft.com",
    database="ops_telemetry",
    token_provider=get_eventhouse_token,  # returns a bearer token
)
ctx = Context(spark, project="my-project", sinks=[sink])
```

With no `token_provider` outside Fabric, the sink uses `azure-identity`'s
`DefaultAzureCredential` when that package is installed.

## Troubleshooting

A sink that can't write never fails the run: the run reports `E120`
with the reason, counts the sink in `RunSummary.sink_errors`, and its
status stands.

- **Streaming ingestion is off.** The error says so; turn it back on
  with `.alter database ops_telemetry policy streamingingestion enable`.
- **HTTP 401 or 403.** The running identity can't create the tables or
  ingest into them; check its permissions on the database.
- **No token.** Outside Fabric, a sink declared in YAML has no user to
  write as; pass it to `Context` with a `token_provider`, or install
  `azure-identity` ([Outside Fabric](#outside-fabric)).
- **The sink needs requests.** Outside Fabric, install
  `weevr[eventhouse]`.
- **Outbound access protection.** In a workspace with it on, an
  Eventhouse outside the workspace needs a managed private endpoint
  ([Sinks that send over the network](../guides/observability.md#sinks-that-send-over-the-network)).
