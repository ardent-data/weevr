# Add Validation Rules

**Goal:** Define pre-write validation rules on a thread to catch data quality
issues before they reach the target table. Choose for each rule
whether bad rows are reported, quarantined, or stop the thread.

## Prerequisites

- An existing thread YAML with sources, steps, and a target
- Understanding of Spark SQL expression syntax (rules are evaluated as boolean
  expressions)

## What happens when a rule fails

Each validation rule has an `on_failure` action that decides what happens to
the rows that fail:

| `on_failure` | Behavior |
|---|---|
| `warn` | The failure is reported. Every row is loaded. |
| `quarantine` (default) | Failing rows are kept in the project's [Run Store](../reference/project-layout.md#run-store). Clean rows are loaded. |
| `abort` | Any failing row stops the thread. No data is written. |

`severity` (`info`, `warn` or `error`) only labels the result in telemetry and
reports. It never changes what happens to a row. Leave it out and it follows
the action: `warn` for `on_failure: warn`, otherwise `error`.

A rule that Spark can't evaluate (it names a column the data doesn't
have, an unknown function, or has a syntax error) is never skipped
silently. Under `quarantine` or `abort` the thread fails before any
data is read or written, with an error naming the rule and Spark's
reason. Under `warn` the thread runs, the rule is
reported as not applied, and a warning naming it is logged and added to
the result's warnings. Preview behaves the same way.

```d2
direction: down

eval: Evaluate Rules {
  style.font-size: 18
}

warn: "on_failure: warn" {
  style.fill: "#FFF3E0"
  action: Report and load every row
}
quarantine: "on_failure: quarantine" {
  style.fill: "#FFEBEE"
  aside: Keep failing rows in the Run Store
  proceed: Clean rows proceed to target
}
abort: "on_failure: abort" {
  style.fill: "#F8D7DA"
  stop: Stop the thread — no data written
}

eval -> warn: rows pass or fail
eval -> quarantine: rows fail
eval -> abort: any row fails
```

## Step 1 -- Add validation rules to a thread

Add a `validations` section to your thread YAML. Each rule needs a `name`
and an `expr` (a Spark SQL boolean expression), and can set `on_failure`:

```yaml
kind: thread
config_version: "2.0"

sources:
  customers:
    type: delta
    alias: bronze.customers

steps:
  - derive:
      columns:
        full_name: "concat(first_name, ' ', last_name)"

validations:
  - name: email_not_null
    expr: "email IS NOT NULL"
    on_failure: quarantine
  - name: positive_balance
    expr: "balance >= 0"
    on_failure: abort
  - name: phone_length
    expr: "LENGTH(phone) >= 10"
    on_failure: warn
  - name: valid_status
    expr: "status IN ('active', 'inactive', 'suspended')"
    on_failure: warn
    severity: info

target:
  path: Tables/dim_customers

write:
  mode: overwrite
```

Rules are evaluated in a single pass over the DataFrame. Each row is tagged
with pass/fail for every rule, then routed by the rule's `on_failure` action.

## Step 2 -- Understand quarantine behavior

Rows that fail a rule with `on_failure: quarantine` are left out of the target and
kept in the project's [Run Store](../reference/project-layout.md#run-store). Every
run's rows are kept: no run replaces another's.

Each time a thread rejects rows, two things are written before the target is:

1. **A Parquet folder** under `Files/weevr_<name>/quarantine/`, with the rejected rows.
   A row is there once, with the columns and types it had after the thread's steps,
   plus `__reasons`: a list with the `name` and `detail` of each rule it failed. For a
   rule, `detail` is its expression. A column of your own named `__reasons` stops a
   thread that has rows to quarantine ([`E127`](../reference/diagnostics.md#e127)).
2. **A line in the `quarantine` table** that says what was rejected and where it is:

| Column | Description |
|---|---|
| `run_id` | The run, as in `execution_history` |
| `audit_run_id` | The run id in the thread's audit columns (`${run.id}`) |
| `correlation_id` | The id passed to `Context.run`, if any |
| `project_id`, `project_name` | The project |
| `node_path`, `thread` | The thread, and its path in the run (`daily/sales/orders`) |
| `target` | The table the rows were meant for |
| `kind` | `rule`, or `type` for a [type that doesn't fit](../guides/schema-drift.md#rows-that-are-set-aside) |
| `rows` | Rows rejected, each counted once |
| `reasons` | Per rule, or per column for `type`: its name, how many rows it rejected and, for a rule, its severity (JSON) |
| `row_schema` | The columns and types in the folder (JSON) |
| `path` | The folder |
| `quarantined_at` | When (UTC) |

A run that rejects nothing writes neither.

If the rows or their line can't be written, the thread fails with
[`E135`](../reference/diagnostics.md#e135) and its target gets none of the batch. When
only the line fails, the folder stays without one: the error names it, so that you can
delete it. A thread that has rows to quarantine and no Run Store, such as one in a project held in
memory, fails with [`E134`](../reference/diagnostics.md#e134). So does
`execute_thread` called without a `quarantine_store`. To run without a Run Store, use
`on_failure: warn` or `abort`.

A thread that fails later, after its rows were quarantined, keeps its folder and line. Join
`run_id` to `execution_history` to see which runs failed.

!!! warning "Quarantined rows are business data"
    The folders are files. Permissions set on tables, including column and row security,
    don't cover them, so give `Files/` the same care as the source of the data.

!!! warning "Aborting rules stop early"
    If any `on_failure: abort` rule has failing rows, the thread stops
    immediately. No row is loaded, and none is quarantined. Use
    `abort` for invariants that indicate corrupted or fundamentally invalid
    source data.

    Preview mode is the one exception: it skips the per-rule result
    computation, so a failing `abort` rule doesn't stop it and sampled data is
    always shown with quarantined rows split out — the view you are
    previewing for. Execute mode still stops.

### Not with deletes

A rule that quarantines can't be combined with `write.on_no_match_source: hard_delete` or
`soft_delete`, on a merge or a dimension target. The thread fails when its config loads, with
[`C402`](../reference/diagnostics.md#c402) at each such rule and at the `write` setting. A
quarantined row isn't in the batch, so the merge would see its key as gone from the source and
delete or flag the good row already stored for it. Choose one:

- `on_failure: abort` on those rules: a failing row stops the thread before it writes.
- `on_no_match_source: ignore`: failing rows are quarantined, and rows that leave the source stay
  in the target.

A rule that sets no `on_failure` quarantines, so it counts too. A
[`write.scope`](../concepts/execution-modes.md#limit-a-write-to-a-part-of-the-table) doesn't
change this: the quarantined row's key is in the scope.

## Step 3 -- Look at quarantined rows and load them again

Start from the table to find the folder. In a lakehouse with schemas:

```sql
SELECT quarantined_at, thread, kind, rows, reasons, path
FROM weevr_sales.quarantine
WHERE target LIKE '%dim_customers'
ORDER BY quarantined_at DESC
```

A folder is a source like any other. A thread that takes its path as a param can fix
the rows and load them:

<!-- weevr-snippet: {path: fixes/reload_customers.thread, params: {folder: Files/rejected}} -->
```yaml
kind: thread
config_version: "2.0"

params:
  folder:
    name: folder
    type: string
    required: true

sources:
  rejected:
    type: parquet
    path: "${param.folder}"

steps:
  - drop:
      columns: [__reasons]
  - derive:
      columns:
        email: "coalesce(email, 'unknown@example.com')"

validations:
  - name: email_not_null
    expr: "email IS NOT NULL"
    on_failure: quarantine

target:
  path: Tables/dim_customers

write:
  mode: append
```

```python
ctx = Context(spark, "my-project.weevr", params={"folder": path})
ctx.run("fixes/reload_customers.thread")
```

Keep the original thread's validation rules on this one, as above, so that rows that are
still wrong are quarantined again. weevr doesn't record which folders were loaded again: loading one
twice with `mode: append` adds its rows twice. Use `mode: merge` when the target has a key.

Read one folder at a time. Rows rejected in different runs, or for different reasons,
can have different columns and types, and Spark can't always read those together.

### Clean up

weevr never deletes quarantined rows. Remove the folders first, then their lines, so that a
clean-up that stops halfway still shows what is left:

```python
from datetime import UTC, datetime, timedelta

cutoff = datetime.now(UTC) - timedelta(days=90)
old = f"quarantined_at < TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}+00:00'"

for line in spark.table("weevr_sales.quarantine").where(old).collect():
    notebookutils.fs.rm(line["path"], True)

spark.sql(f"DELETE FROM weevr_sales.quarantine WHERE {old}")
```

## Step 4 -- Add post-execution assertions

Assertions validate outcomes after data is written. They only report: no
assertion stops a thread, whatever its `severity`. To stop on a failed check, use a
validation rule before the write, or a
[quality gate](../reference/yaml-schema/weave.md#severity-and-on_failure) with
`on_failure: abort`. They check properties of
the final target dataset:

```yaml
assertions:
  - type: row_count
    min: 100
    max: 1000000
    severity: warn
  - type: column_not_null
    columns:
      - customer_id
      - email
    severity: error
  - type: unique
    columns:
      - customer_id
    severity: error
```

Available assertion types:

- `row_count` -- Verify the target row count falls within bounds
- `column_not_null` -- Verify specified columns contain no nulls
- `unique` -- Verify specified columns form a unique key
- `expression` -- Evaluate a custom Spark SQL expression
- `fk_sentinel_rate` -- Verify the share of foreign-key values landing on
  sentinel members (e.g. `-1` unknown) stays under a threshold. See the
  [thread schema](../reference/yaml-schema/thread.md#assertions) for its
  fields and the [Resolve guide](../guides/resolve.md#fk_sentinel_rate-assertion)
  for worked examples

## Step 5 -- Verify results via telemetry

After execution, inspect the `RunResult` to see validation outcomes:

```python
from weevr import Context

ctx = Context(spark, "my-project.weevr")
result = ctx.run("staging/stg_customers.thread")

# Check overall status
print(result.status)  # "success", "failure", or "partial"

# Access per-rule results through telemetry (thread-level runs).
# For weave/loom runs, drill into the nested nodes:
# result.telemetry.root.weaves["name"].threads["name"]
if result.telemetry:
    thread = result.telemetry.root
    for vr in thread.validation_results:
        print(f"{vr.rule_name}: {vr.rows_passed} passed, {vr.rows_failed} failed")

    for ar in thread.assertion_results:
        print(f"{ar.assertion_type}: {ar.status} - {ar.details}")
```

The telemetry object contains `rows_quarantined`: the number of source rows
diverted to quarantine, each counted once however many rules it failed. With
`rows_written` for the main target, `rows_read` equals `rows_written` plus
`rows_quarantined` for an overwrite or an append.

### Results over time

An execute run that writes to a
[Run Store](../reference/project-layout.md#run-store), as runs do by default,
also adds its results to the store's `validation_results` table: one row per
validation rule, assertion and quality gate, including the rule that stopped a
thread. See
[Check history](../guides/observability.md#check-history) for the columns and
a query that lists recent failures.
