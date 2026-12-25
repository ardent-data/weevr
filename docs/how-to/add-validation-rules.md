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
| `quarantine` (default) | Failing rows go to `{target}_quarantine`. Clean rows are loaded. |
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
  aside: Write failing rows to quarantine table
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

When a rule with `on_failure: quarantine` fails, the offending rows are split from the
main DataFrame and written to a quarantine Delta table at
`{target_path}_quarantine`. The quarantine table includes metadata columns:

| Column | Description |
|---|---|
| `__rule_name` | Name of the failed validation rule |
| `__rule_expression` | The Spark SQL expression that was evaluated |
| `__severity` | Severity the failure is reported with |
| `__quarantine_ts` | Timestamp when the row was quarantined |

All original data columns are preserved alongside these metadata columns, making
it straightforward to inspect and reprocess quarantined records.

The table holds one row per failed rule, so a source row that fails two
quarantine rules appears twice, once for each rule. Each run that quarantines rows
replaces the table. Rows set aside for a
[type that doesn't fit](../guides/schema-drift.md#rows-that-are-set-aside) go to the
same table, with columns of their own.

!!! warning "Aborting rules stop early"
    If any `on_failure: abort` rule has failing rows, the thread stops
    immediately. No data is written to the target or quarantine table. Use
    `abort` for invariants that indicate corrupted or fundamentally invalid
    source data.

    Preview mode is the one exception: it skips the per-rule result
    computation, so a failing `abort` rule doesn't stop it and sampled data is
    always shown with quarantined rows split out — the view you are
    previewing for. Execute mode still stops.

## Step 3 -- Add post-execution assertions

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

## Step 4 -- Verify results via telemetry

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
`rows_quarantined` for a plain write. The quarantine table itself can hold
more rows, one per failed rule.

### Results over time

An execute run that writes to a
[Run Store](../reference/project-layout.md#run-store), as runs do by default,
also adds its results to the store's `validation_results` table: one row per
validation rule, assertion and quality gate, including the rule that stopped a
thread. See
[Check history](../guides/observability.md#check-history) for the columns and
a query that lists recent failures.
