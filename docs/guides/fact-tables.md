# Fact Tables

weevr supports fact table target validation through the `fact:`
block. This declares foreign key column metadata and sentinel
value conventions for FK integrity checking.

## Quick Start

```yaml
target:
  path: Tables/fact_orders
  fact:
    foreign_keys:
      - sk_customer
      - sk_product
      - sk_date
```

## FK Column Validation

The engine validates that all declared `foreign_keys` columns
exist in the output DataFrame after transforms. Missing columns
raise an execution error with a clear message.

This catches configuration drift early — if a column is renamed
or dropped upstream, the fact validation fails before any data
is written. The existence check inspects only the schema, so it
adds no compute cost to the run.

## Sentinel Values

Declare sentinel value conventions used by your FK columns:

```yaml
fact:
  foreign_keys: [sk_customer, sk_product]
  sentinel_values:
    invalid: -4
    missing: -1
```

Defaults:

| Code | Default Value | Meaning |
|------|--------------|---------|
| `invalid` | -4 | Business key was incomplete |
| `missing` | -1 | No lookup match found |

These values align with the sentinel defaults used by the
[`resolve` step](resolve.md). The resolve step assigns these
sentinel SKs when FK lookups fail or BKs are incomplete.

### Sentinel Advisory

After a successful write, the engine checks each FK column for
the declared sentinel values and logs a warning for any column
that contains none. A fact whose FKs never carry sentinels
usually means the resolve step is not wired up for that column,
or lookup failures are being silently dropped upstream.

The advisory is:

- **Exact** — every row is considered, not a sample. Columns
  with many distinct values cannot produce false warnings.
- **Post-write** — evaluated against the written Delta table,
  where column statistics make the scan cheap. All FK columns
  are checked in a single pass, so cost does not grow with the
  number of foreign keys.
- **Advisory only** — it never blocks or fails the run. Only
  the pre-write existence check is enforcing.

Because the check reads the written table, it sees the table's
full contents: on `append` or `merge` targets, sentinels present
in historical rows satisfy the check even if the current run
added none. FK columns that are renamed or excluded by target
column mapping are skipped.

## Relationship to Dimension Targets

`dimension:` and `fact:` are mutually exclusive on a single
target. A thread produces either a dimension or a fact table.

Accumulating snapshot patterns use `fact:` combined with
`write.mode: merge` and standard `keys:` configuration.

## Foreign-Key Hashes

A fact can hash its business keys into foreign keys with `keys.additional_keys`. They match the
dimension's surrogate keys only when both tables make them from the same type, algorithm and
`hash_encoding`. The type that counts is the one each target stores, not the one its source
sends. A `type:` on a column that renames the business key (`expr: customer_id`) doesn't count.
Give the business key the same type in both tables (see
[The type a key is made from](dimension-modeling.md#the-type-a-key-is-made-from)).

## Example: Transactional Fact

```yaml
kind: thread
config_version: "2.0"
sources:
  orders:
    type: delta
    alias: Tables/stg_orders
steps:
  - derive:
      columns:
        order_amount: "quantity * unit_price"
target:
  path: Tables/fact_orders
  fact:
    foreign_keys:
      - sk_customer
      - sk_product
      - sk_date
    sentinel_values:
      invalid: -4
      missing: -1
write:
  mode: append
```

## Example: Accumulating Snapshot

```yaml
target:
  path: Tables/fact_order_fulfillment
  fact:
    foreign_keys:
      - sk_customer
      - sk_order_status
write:
  mode: merge
  match_keys: [order_id]
  update_rules:
    set_once: [ship_date, delivery_date]
```

Each order has one row, which later loads fill in. `set_once` keeps a milestone that is
already set, whether the later row has no date or another one. Use `ignore_nulls`
instead when a corrected date should replace the stored one. See
[Rules for single columns](../concepts/execution-modes.md#rules-for-single-columns).

## Example: Periodic Snapshot

One row per account and month, with one month reloaded at a time:

```yaml
params:
  period: {name: period, type: string, required: true}

load:
  mode: incremental_parameter

pre_steps:
  - type: quality_gate
    check: expression
    name: period_has_rows
    expr: "(SELECT count(*) FROM raw.account_balances WHERE period = '${param.period}') > 0"
    on_failure: abort

steps:
  - filter:
      expr: "period = '${param.period}'"

target:
  alias: curated.fact_account_snapshot
  storage:
    cluster_by: [period]

write:
  mode: overwrite
  scope:
    where: "period = '${param.period}'"
```

The run replaces the month in one commit and leaves the other months alone. Running it again
gives the same table. An account that is gone from the source is gone from the month too. The
whole thread is in `examples/fact_account_snapshot.thread`.

- **The filter and the scope use the same condition.** When they disagree, the thread stops with
  [`E148`](../reference/diagnostics.md#e148) and writes nothing.
- **The gate stops an empty extract,** which would otherwise empty the month.
- **To undo a reload,** restore the version from before it. `DESCRIBE HISTORY` shows each run's
  condition, and the files have to be there still, so do it before a `VACUUM` removes them:

    ```sql
    RESTORE TABLE curated.fact_account_snapshot TO VERSION AS OF 41;
    ```

To reload several months at once, filter on a list and use `scope: {columns: [period]}`. See
[Limit a write to a part of the table](../concepts/execution-modes.md#limit-a-write-to-a-part-of-the-table).
