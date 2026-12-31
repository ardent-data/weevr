# Fabric Runtime

This guide covers running weevr on Microsoft Fabric, including environment
setup, Lakehouse integration, and tips for moving between development and
production.

## Runtime compatibility

weevr 2 runs on **Fabric Runtime 2.0**:

| Component  | Runtime 2.0 |
|------------|-------------|
| Python     | 3.13        |
| PySpark    | 4.1.x       |
| Delta Lake | 4.2.x       |

The `weevr` wheel declares `requires-python = ">=3.13,<3.14"`. `weevr-core`, the
Spark-free config model, validation, and planner, declares `">=3.12,<3.14"`, so
tooling can validate configs outside a Spark session. Every release is tested
against PySpark 4.1.1 with Delta 4.2.0.

Fabric Runtime 1.3 ships Python 3.11, which can't install weevr 2. Items that
stay on Runtime 1.3 use weevr 1.x until that runtime's support ends in March 2027;
see [Compatibility](../reference/compatibility.md#support-window-for-weevr-1x).

### Notes for Runtime 2.0

- **Delta table protocol.** Tables that Runtime 2.0 creates have deletion
  vectors enabled, which upgrades their Delta protocol (reader version 3,
  writer version 7). Runtime 1.3 reads these tables and merges into them, so
  items on both runtimes can share them. A protocol upgrade can't be undone,
  though: such a table stays out of reach of older Delta readers. Tables that
  Runtime 1.3 created keep their protocol when Runtime 2.0 writes to them.
  To create a table without deletion vectors, set
  [`storage.deletion_vectors: false`](table-storage.md#who-can-read-the-table).
- **Incremental state.** Watermark and CDC state carries over between the
  runtimes in both directions, so incremental threads continue where they
  stopped after a move.
- **ANSI mode and the Native Execution Engine.** What weevr does itself gives the
  same result with either setting. Your own SQL follows the session; see
  [below](#ansi-mode-and-the-native-execution-engine).
- **Libraries.** An Environment published for Runtime 1.3 holds packages built for
  Python 3.11. After you change its runtime, publish it again, or the session fails
  with "No module found".
- **Storage and languages.** Runtime 2.0 deprecates WASB paths (`wasb://`) and
  SparkR. weevr needs neither; use `abfss://` paths.
- **Variant columns.** Runtime 2.0 can store `variant` columns, but Direct Lake can't
  load a table with one, and the SQL analytics endpoint leaves the column out. See
  [Variant columns in a table](semi-structured-data.md#variant-columns-in-a-table).
- **ORC and map keys.** Spark 4 compresses ORC files with zstd by default, and
  treats a map key of `-0.0` as `0.0`. This matters only to SQL and exports of your
  own that use them.

### ANSI mode and the Native Execution Engine

With ANSI mode on (`spark.sql.ansi.enabled`), Spark stops a query that divides by
zero, overflows, or casts text that is no number. With it off, which is Fabric's
default on Runtime 2.0, the same query gives `NULL`. weevr never changes the setting.

**What weevr does itself doesn't depend on it.** Casts, joins, keys, merges, format
conversions and fill values give the same result, or the same error, with ANSI mode
on or off and with the Native Execution Engine on or off. In particular:

- A value a [`cast` step](../reference/yaml-schema/thread.md#cast) or a `type:` in
  [`target.columns`](../reference/yaml-schema/thread.md#targetcolumns-columnmapping)
  can't cast stops the thread, or becomes null, as its `on_error` says. So does a
  value a [`variant_extract` step](semi-structured-data.md) can't read.
- Where a step compares or combines a number with text, the text is read as a number
  to compare them (`01` matches 1, and `n/a` matches nothing), and a column that
  receives both is text. A `map` with `case_sensitive: false` compares everything as
  text.

One case is left to Spark, and so to the session: structs, arrays and maps of
different types in one `union` or `coalesce` column.

**SQL you write follows the session.** That is every `expr`, `filter`, `when:`,
measure, rule, assertion and `sql` statement. To get the same result in any session,
use the `try_` functions:

| Instead of | Write | On a bad value |
|------------|-------|----------------|
| `cast(amount as int)` | `try_cast(amount as int)`, or a `cast` step | null |
| `total / quantity` | `try_divide(total, quantity)` | null |
| `to_date(day, 'dd/MM/yyyy')` | `cast(try_to_timestamp(day, 'dd/MM/yyyy') as date)` | null |
| `price * quantity` | `try_multiply(price, quantity)` | null on overflow |

Don't rely on ANSI mode to catch bad data in your SQL while the Native Execution
Engine is on. On Runtime 2.0's default release channel (checked December 2026),
planning a query can turn the setting off
([details](../reference/guarantees.md#nee-ansi-may-reset-during-planning)). The early
access channel keeps it, and runs the queries that need it outside the native engine.
Use a `cast` step with `on_error: abort`, or a validation rule.

**We strongly recommend the Native Execution Engine.** weevr's results don't change,
so all that is left to compare is speed: run your own workload with each setting. In
a test of a million rows in December 2026, the operations weevr generates
gave identical rows with it on and off, on both release channels. Counts taken while a
Delta table is written can be missing with it on; see
[Observability](observability.md#per-step-row-counts).

### Choosing a runtime

Runtime 2.0 is the default for new workspaces. Changing a workspace's runtime
also moves its existing items the next time they start a session. To keep an
item on one runtime, attach it to a published **Environment** set to that
runtime, or set the runtime under **Workspace settings** >
**Data Engineering/Science** > **Spark settings**.

To move an existing workload from Runtime 1.3, follow
[Move to Runtime 2.0](../how-to/move-to-runtime-2.md). See
[Compatibility](../reference/compatibility.md) for supported versions.

## Installing weevr

### Option 1 -- Fabric Environment (recommended for production)

An Environment pins both the runtime and the weevr version, so scheduled runs
are reproducible and don't depend on PyPI at session start:

1. In your workspace, select **New item** > **Environment**.
2. Set the Environment's runtime to **1.3** or **2.0**.
3. Under **Libraries**, add `weevr` as a public library with an exact version.
4. Select **Publish**.
5. Attach the Environment to your notebook or Spark Job Definition, or set it
   as the workspace default under **Workspace settings** >
   **Data Engineering/Science** > **Spark settings**.

### Option 2 -- `%pip` install (development)

For interactive work in a Fabric Notebook, install weevr at the top of the
first cell, pinned to the version you want:

```python
%pip install weevr==<version>
```

This installs from PyPI for the duration of the Spark session. An unpinned
install takes the newest release on every run, and any `%pip` install from
PyPI fails in a workspace with outbound access protection, so use an
Environment for production.

### Option 3 -- wheel upload

If your workspace has restricted network access, download both the
`weevr` and `weevr-core` `.whl` files from PyPI and upload them to a
Lakehouse Files area. Both wheels are required because `weevr` declares
`weevr-core` as a same-version runtime dependency:

```python
%pip install \
    /lakehouse/default/Files/libs/weevr-1.19.0-py3-none-any.whl \
    /lakehouse/default/Files/libs/weevr_core-1.19.0-py3-none-any.whl
```

Replace the version numbers with the actual wheel filenames; both
wheels publish to PyPI in lockstep at the same version on every
release.

### Option 4 -- inline package in a Spark Job Definition

For production jobs, declare weevr in the Spark Job Definition's
**Referenced libraries** section. This avoids install latency on each run
and ensures reproducible builds. The job's main file calls weevr's command
line; see [Orchestration](orchestration.md#spark-job-definition).

## Lakehouse integration

Fabric Lakehouses expose Delta tables through `abfss://` paths. weevr reads
and writes these tables using standard Spark DataFrame APIs, so any path
that Spark can resolve works in thread configuration.

### Path formats

Fabric provides several ways to reference Lakehouse tables:

```yaml
# Relative path — resolves within the attached Lakehouse
target:
  path: Tables/dim_customer

# Absolute abfss:// path — cross-Lakehouse or cross-workspace.
# Delta sources take the table alias or the path in `alias`.
sources:
  raw_orders:
    type: delta
    alias: "abfss://workspace@onelake.dfs.fabric.microsoft.com/lakehouse.Lakehouse/Tables/raw_orders"
```

!!! tip "Use variables for environment portability"

    Hard-coding `abfss://` paths makes configs environment-specific.
    Use YAML variable injection to keep configs portable across
    dev, staging, and production workspaces.

### Variable injection for Lakehouse paths

Define environment-specific values as runtime parameters and reference them
in thread configuration:

**staging/stg_customers.thread**

<!-- weevr-snippet: {params: {bronze_base: Tables, silver_base: Tables}} -->
```yaml
kind: thread
config_version: "2.0"

sources:
  raw_customers:
    type: delta
    alias: "${param.bronze_base}/customers"

target:
  path: "${param.silver_base}/stg_customers"

write:
  mode: overwrite
```

Pass environment-specific values through the `Context`:

```python
from weevr import Context

ctx = Context(
    spark,
    "my-project.weevr",
    params={
        "bronze_base": "abfss://prod-ws@onelake.dfs.fabric.microsoft.com/prod.Lakehouse/Tables/bronze",
        "silver_base": "abfss://prod-ws@onelake.dfs.fabric.microsoft.com/prod.Lakehouse/Tables/silver",
    },
)
result = ctx.run("nightly.loom")
```

This pattern lets the same YAML configs run in any environment by swapping
the runtime parameters. Declare the names in a `params:` block on the loom or
weave to type-check them and fail early when one is missing; an undeclared
reference still binds but warns `P120`. The binding rules are in the
[Params guide](params.md).

### Workspace and lakehouse of the session

`${fabric.workspace_id}`, `${fabric.lakehouse_id}`, and
`${fabric.workspace_name}` read where the notebook is running. `Context`
takes them from the Spark session, so a connection written with them follows
the workspace it runs in:

```yaml
connections:
  local:
    type: onelake
    workspace: ${fabric.workspace_id}
    lakehouse: ${fabric.lakehouse_id}
```

`table:` without `connection:` names a table in the attached lakehouse without
any `${fabric.*}` reference; with no lakehouse attached, the `workspace` and
`lakehouse` passed to `Context` take its place (see the
[Connections guide](connections.md#the-default-connection)).

These values come only from the session; runtime params never supply them.
When the session lacks one, a reference without a `:-` fallback fails with
`P110`. Loading a config outside Fabric with `load_config()` or
`load_resolved()` leaves the references in place and warns `P113`, unless you
pass `fabric_context=`; see [Fabric values](params.md#fabric-values).

## Workspace and capacity considerations

### Workspace-level isolation

Each Fabric workspace maps to its own Lakehouse namespace. Keep weevr
config projects scoped to a single workspace when possible. Cross-workspace
reads require full `abfss://` paths and appropriate access permissions.

### Capacity sizing

weevr executes threads concurrently within a weave using a
`ThreadPoolExecutor`. The number of simultaneous Spark operations depends
on the capacity allocated to your workspace:

- **Small/Medium capacities** -- Limit weave concurrency to avoid Spark
  job queue contention. Use sequential weaves for heavy workloads.
- **Large capacities** -- Weave-level parallelism is effective. Threads
  that are independent in the DAG execute simultaneously.

Cache configuration also affects memory. If you are caching lookup tables
across threads, ensure executor memory is sized accordingly. See
[Cache a Lookup](../how-to/cache-a-lookup.md) for details.

### Spark configuration

Fabric sets Spark configuration at the capacity and workspace level. weevr
does not override Spark settings. If you need to tune shuffle partitions,
executor memory, or other Spark properties, configure them through:

- **Workspace Spark settings** in the Fabric portal
- **Spark session configuration** in notebook `%%configure` cells
- **Spark Job Definition** configuration for production jobs

### Logs and telemetry

weevr configures no logging and never changes a log4j level. In a
notebook, a run reports to the cell (`cell` sink), the Spark driver log
(`log4j` sink) and the Run Store (`run_store` sink); in a Spark Job
Definition, to standard output (`stdout` sink), which lands in the
driver's stdout log, and the Run Store. Python output from a notebook
never reaches the driver logs, so route records to Log Analytics, Event
Hubs or Azure Storage through the `log4j` sink and a Diagnostic Emitter
on the Environment.

Two log settings belong to the Environment's Spark properties, not to
weevr: the driver's log4j level for the `weevr` logger, which must be
lowered for a `log4j` sink at `verbose` or `debug` to write its lines,
and the level of Spark's own loggers, to quiet their `INFO` output. See
[Telemetry on Fabric](observability.md#telemetry-on-fabric).

## Development vs production

```d2
direction: right

local: Local Development {
  style.fill: "#E3F2FD"
  spark_local: "SparkSession\nmaster('local[*]')" {style.fill: "#BBDEFB"}
  delta_local: "Delta Lake\n(filesystem)" {style.fill: "#BBDEFB"}
  params_dev: "Context(params=...)\nbronze_base: ./data/bronze\nsilver_base: ./data/silver" {style.fill: "#BBDEFB"}
}

staging: Staging Workspace {
  style.fill: "#FFF3E0"
  spark_stg: "Fabric Spark\n(managed session)" {style.fill: "#FFE0B2"}
  delta_stg: "Delta Lake\n(OneLake)" {style.fill: "#FFE0B2"}
  params_stg: "Context(params=...)\nbronze_base: abfss://stg-ws@...\nsilver_base: abfss://stg-ws@..." {style.fill: "#FFE0B2"}
}

prod: Production Workspace {
  style.fill: "#E8F5E9"
  spark_prod: "Fabric Spark\n(managed session)" {style.fill: "#C8E6C9"}
  delta_prod: "Delta Lake\n(OneLake)" {style.fill: "#C8E6C9"}
  params_prod: "Context(params=...)\nbronze_base: abfss://prod-ws@...\nsilver_base: abfss://prod-ws@..." {style.fill: "#C8E6C9"}
}

yaml: Same YAML Configs {
  style.fill: "#F3E5F5"
  note: |md
    Thread, weave, and loom configs
    are **identical** across environments.
    Only the params passed to Context differ.
  |
}

yaml -> local: dev params
yaml -> staging: staging params
yaml -> prod: prod params

local -> staging: promote {style.stroke-dash: 3}
staging -> prod: promote {style.stroke-dash: 3}
```

### Local development

For local iteration, use a standalone Spark installation:

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("weevr-local")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .getOrCreate()
)
```

Local Delta tables write to the filesystem. Pass relative paths in the
`params` you give `Context` for local runs, so that `Tables/stg_customers`
resolves to a local directory.

This approach lets you run the full weevr pipeline -- threads, weaves, and
looms -- without a Fabric workspace. The same YAML configs work in both
environments.

### Production

In production, weevr runs inside a Fabric Notebook or Spark Job Definition
where the `spark` variable is pre-initialized by the runtime:

```python
from weevr import Context

ctx = Context(spark, "my-project.weevr")
result = ctx.run("nightly.loom")

assert result.status == "success", result.summary()
```

!!! warning "Do not call `SparkSession.builder` in Fabric"

    Fabric provides a managed `spark` session. Creating a new session
    with `SparkSession.builder` can cause unexpected behavior. Always use
    the pre-existing `spark` variable.

### Running from a Fabric Pipeline

Fabric Pipelines can invoke Notebooks as activities. This is the standard
pattern for scheduled execution:

1. Create a Notebook that calls `ctx.run()`.
2. Add the Notebook as a **Notebook activity** in a Fabric Pipeline.
3. Pass runtime parameters (e.g., `run_date`) through Pipeline parameters
   that map to notebook widgets or cell parameters.

See [Run from Fabric Pipeline](../how-to/run-from-fabric-pipeline.md) for
a step-by-step walkthrough, and [Orchestration](orchestration.md) for Spark
job definitions, Apache Airflow jobs, exit codes, and shared sessions.

## Troubleshooting

### No matching distribution found for weevr

The session is on Runtime 1.3 and the requested version is weevr 2, which
needs Python 3.13. Check with `spark.version`: `3.5.x` is Runtime 1.3. Move the
item to Runtime 2.0 as described under [Choosing a runtime](#choosing-a-runtime),
or install weevr 1.x there. A plain `%pip install weevr` on Runtime 1.3 installs
the latest 1.x, because pip skips releases whose Python requirement the session
doesn't meet.

### Package not found after install

If `%pip install weevr` succeeds but `from weevr import Context` fails,
restart the Python process with `notebookutils.session.restartPython()` and
import again. The install can upgrade packages the session has already loaded,
such as `pydantic`, and the running kernel keeps the old copies until it
restarts. Installing through an Environment avoids this.

### Permission denied on abfss:// paths

Ensure your Fabric workspace identity has **Contributor** or **Admin** access
to the target Lakehouse. Cross-workspace reads also require explicit sharing.

### Slow first run

The first execution in a Fabric session incurs Spark startup overhead. This
is a Fabric characteristic, not a weevr issue. Subsequent runs reuse the warm
session and are significantly faster.

## Next steps

- [Your First Loom](../tutorials/your-first-loom.md) -- Build a complete
  pipeline from scratch
- [Observability](observability.md) -- Monitor execution with structured
  telemetry
- [Compatibility](../reference/compatibility.md) -- Supported version
  matrix
