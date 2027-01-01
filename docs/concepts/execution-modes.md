# Execution Modes

weevr has two distinct concepts that share the word "mode":

- **Run modes** — the `mode` argument to `ctx.run()`, which controls *what
  the engine does* (execute, validate, plan, preview).
- **Data modes** — the `load` and `write` blocks on a thread, which control
  *how data is read* and *how data is written*.

This page covers both.

## Run modes

The `mode` argument to `Context.run()` controls how far the engine
progresses through the plan → execute → aggregate pipeline.

```d2
direction: right

config: YAML Config {style.fill: "#E3F2FD"}

validate_phase: Validate {
  style.fill: "#FFF3E0"
  parse: Parse
  resolve: Resolve
  check: Check DAG
  exists: Check sources exist
  parse -> resolve -> check -> exists
}

plan_phase: Plan {
  style.fill: "#E8F5E9"
  deps: Build dependencies
  topo: Topological sort
  cache: Cache analysis
  deps -> topo -> cache
}

preview_phase: Preview {
  style.fill: "#F3E5F5"
  read: Read sources
  transform: Transform (sampled)
  read -> transform
}

execute_phase: Execute {
  style.fill: "#FFEBEE"
  read_all: Read sources
  transform_all: Transform
  write: Write targets
  read_all -> transform_all -> write
}

config -> validate_phase
validate_phase -> plan_phase
plan_phase -> preview_phase
plan_phase -> execute_phase

validate_stop: "validate stops here" {
  style.fill: transparent
  style.stroke: transparent
  style.font-color: "#E65100"
}
plan_stop: "plan stops here" {
  style.fill: transparent
  style.stroke: transparent
  style.font-color: "#2E7D32"
}
preview_stop: "preview stops here" {
  style.fill: transparent
  style.stroke: transparent
  style.font-color: "#6A1B9A"
}

validate_phase -> validate_stop: {style.stroke-dash: 3; style.stroke: "#E65100"}
plan_phase -> plan_stop: {style.stroke-dash: 3; style.stroke: "#2E7D32"}
preview_phase -> preview_stop: {style.stroke-dash: 3; style.stroke: "#6A1B9A"}
```

| Mode | What happens | Result contains |
|------|-------------|-----------------|
| `execute` | Full execution: read, transform, write (default) | Status, row counts, telemetry |
| `validate` | Parse config, resolve references, check DAG (cycles, duplicate targets), and check that every source exists (a metadata probe — no data is read). Sources another thread in the run writes don't need to exist yet. Never raises for a config problem | `diagnostics` list |
| `plan` | Build the execution plan and return it without running | `execution_plan` list, `summary()` with cache markers, `explain()` for detailed breakdown |
| `preview` | Run transforms against sampled data, skip writes | `preview_data` DataFrames |

```python
# Validate config without touching data
result = ctx.run("nightly.loom", mode="validate")
for d in result.diagnostics:
    print(d)  # C101 missing-field: Field required (orders.thread:2:1)

# Inspect the execution plan
result = ctx.run("nightly.loom", mode="plan")
print(result.summary())  # compact: execution groups with cache markers
print(result.explain())  # detailed: dependencies, cache targets, thread detail

# Preview transforms without writing
result = ctx.run("nightly.loom", mode="preview")
```

Validate mode reports every config problem in one result and never
raises for one: load errors (parse, schema, references, rules), plan
problems (cycles, unordered writers) and missing sources all land in
`result.diagnostics`, and `status` is `"failure"` when any is an error.
Files that fail to load are left out; the rest are still planned and
probed. Load warnings are included too. Only failures that aren't config
problems, such as a lost Spark session, raise. Each diagnostic has a
stable code — see [Diagnostic Codes](../reference/diagnostics.md).

The other modes raise one `ConfigError` listing every problem, so a
notebook cell stops with the full list. `result.validation_errors` is
deprecated: it returns the same strings as before and will be removed in
weevr 3.0.

Preview limits every source, including lookup-bound sources, to `sample_rows`
(100 by default). A `resolve` step matches those rows against the full lookup,
so foreign keys look as they do in a real run; each lookup a previewed thread
names is read once. Lookups come from the same places as in execution, with
thread lookups over weave lookups over loom lookups. Validate mode never reads
a lookup.

A value that a [`cast`](../reference/yaml-schema/thread.md#cast) can't cast, or a
[`variant_extract`](../reference/yaml-schema/thread.md#variant_extract) can't read, fails the
previewed thread with the same error as a run, but only when it is among the rows
preview shows: a preview that passes doesn't prove the source holds none.

Preview warns about a `variant` column in the output
([`E142`](../reference/diagnostics.md#e142)) unless the target sets `allow_variant: true`.
It doesn't compare the output with the table, so it can name a column a run would discard,
and it doesn't say whether a run would stop with `E143`.

`with:` sub-pipelines run in preview on those sampled rows, so a selective
sub-pipeline can show few or no rows even when a real run would find matches.

### Sources the run itself writes

A weave or loom often has one thread read the table another thread writes, for
example a fact thread reading a dimension built earlier in the same run. Validate
and preview treat these sources differently from the rest:

- **validate** doesn't require them to exist. The run creates them in dependency
  order, so on a fresh environment they're accepted. Sources are matched to the
  run's targets the same way `plan` infers dependencies (alias, path, or a
  connection's table), across every weave in a loom. Every other source is still
  probed, and so is a thread that reads its own target.
- **preview** doesn't pass one thread's output to the next. A thread that reads
  such a table, directly or through a lookup, is skipped while the table doesn't
  exist yet, with a warning that names the path and the thread that writes it.
  Skips don't count as failures, so a run whose other threads preview cleanly
  reports `success`; check `warnings` to see which threads weren't previewed.
  Once the table exists, for example after a first execute, preview reads it
  as usual. With a `threads` or `tags` filter, only the selected threads count
  as writers.

In notebooks, results render automatically as styled HTML when you
evaluate the result in a cell. Each mode gets a tailored report:

- **execute** — executive summary, per-thread detail with flow diagrams
  and data waterfalls, execution timeline, and annotated DAG
- **validate** — check/error report with color-coded status
- **plan** — summary table with embedded DAG diagram
- **preview** — output shape table (columns × rows per thread)

For plan mode, you can also retrieve the DAG diagram directly:

```python
result = ctx.run("nightly.loom", mode="plan")
dag = result.dag()  # single-weave DAG or loom-level swimlane
dag.save("plan.svg")  # export to file
dag  # renders inline in a notebook
```

For per-weave access in a loom, use `result.execution_plan[0].dag()`.
Note that `result.dag()` includes full resolved-thread context (sources,
targets, step counts) while the per-plan accessor does not.

## Data modes

weevr separates *how data is read* from *how data is written*. The load
mode controls source reading. The write mode controls target writing.

## Write modes

The `write` block on a thread controls how shaped data reaches the target
Delta table.

### Overwrite

Replaces the entire target table with the new data.

```yaml
write:
  mode: overwrite
```

Use overwrite for full refreshes, snapshots, and targets where you always
want the complete current state. This is the default write mode.

Overwrite is naturally idempotent -- rerunning the same config with the same
source data produces the same target state.

To replace only a part of the table, such as one month, give the write a
[scope](#limit-a-write-to-a-part-of-the-table).

### Append

Inserts new rows into the target without modifying existing rows.

```yaml
write:
  mode: append
```

Use append for event logs, audit trails, and any target that accumulates
rows over time.

!!! warning "Append is not idempotent"

    Rerunning an append produces duplicate rows. Pair append with an
    incremental load mode (watermark or parameter) to prevent reprocessing
    the same source data. See [Idempotency](idempotency.md) for details.

### Merge

Performs an upsert: matching rows are updated, unmatched source rows are
inserted, and unmatched target rows are optionally deleted.

```yaml
write:
  mode: merge
  match_keys: [customer_id, source_system]
  on_match: update
  on_no_match_target: insert
  on_no_match_source: ignore
```

Merge requires `match_keys` -- the columns used to match source rows to
target rows. Each run's batch must hold each match key once: a batch that
repeats a match key fails before any of its rows are written, with an error
that names the key columns and some of the repeated keys. De-duplicate the
batch on the match keys first, for example with a source `dedup`. A null in
a match key fails the batch the same way (see
[Null keys in a merge](idempotency.md#null-keys-in-a-merge)). The behavior
for each match outcome is independently configurable
([guarantee](../reference/guarantees.md#merge-options-decide-each-outcome)):

| Parameter | Options | Default |
|---|---|---|
| `on_match` | `update`, `ignore` | `update` |
| `on_no_match_target` | `insert`, `ignore` | `insert` |
| `on_no_match_source` | `hard_delete`, `soft_delete`, `ignore` | `ignore` |

`match_keys`, the settings above, `update_when`, `update_rules` and the
`soft_delete_*` settings only apply to a merge. `mode` defaults to `overwrite`, so a
thread that sets one of them without `mode: merge` would replace its target; it
fails when its config loads, with [C404](../reference/diagnostics.md#c404).

#### When a matched row is updated

A merge leaves a matched row alone when nothing in it would change. The row isn't
rewritten, its audit columns stay as they are, and it doesn't appear in the change data
feed. `update_when` decides what counts as a change:

| `update_when` | A matched row is updated when |
|---|---|
| `columns_differ` (default) | a column other than an audit column would get another value |
| `hash_differs` | its [`keys.change_detection`](../reference/yaml-schema/thread.md#keys) hash and a column other than an audit column would get another value |
| `always` | always |

- Two nulls are the same. Maps, structs and variants are compared by their content.
- A soft-deleted row that is in the source again is updated even when its values are the same,
  which clears its flag.
- The stored hash always describes the row as it is stored. If only the hash is missing or out of
  date, for example because the hash column is new, the merge brings it up to date and leaves the
  audit columns as they are. (Two values that count as equal can still differ as text, such as maps
  with their entries in another order. The hash is then that of the source's text.)
- A column whose expression gives another value on every run, such as `current_timestamp()` in
  a `derive` step, makes every row change. Make it an [audit column](../guides/audit-templates.md).
- `hash_differs` doesn't see a change in a column the hash doesn't list: that change is **not
  loaded**, and nothing reports it. Use it to ignore a noisy column on purpose. The table must
  have the hash column, or the thread stops with [`E146`](../reference/diagnostics.md#e146).
- Comparing columns costs little. Merging a million rows of 100 columns on Fabric took about 15%
  longer than `always` when every row changed, and less time than `always` when none did. A
  change hash over all 100 columns, and update rules on top of it, added more. The difference
  depends on the table and the capacity, so measure yours before you switch.

Without deletion vectors, open-source Delta rewrites the files that hold matched rows even when no
row in them changes; Fabric Runtime 2.0 made no commit when tested. See
[Table Storage](../guides/table-storage.md#deletion-vectors-and-merges).

A thread's own `write:` block replaces one inherited from `defaults:` whole, so an
`update_when` in a loom's defaults doesn't reach a thread that has a `write:` block.

#### Rules for single columns

By default an updated row takes every new value. `update_rules` lists the columns that
don't:

```yaml
write:
  mode: merge
  match_keys: [order_id]
  update_rules:
    never: [original_price]
    set_once: [shipped_at, delivered_at]
    max: [last_activity_at]
    ignore_nulls: "*"
```

| Rule | What an updated row gets |
|---|---|
| none | the new value |
| `never` | its stored value |
| `set_once` | its stored value, or the new one while the stored one is null |
| `max`, `min` | the greater or the smaller of the two; a null never wins |
| `ignore_nulls` | the new value, or its stored one when the new one is null |

- Rules act on rows the merge updates. An inserted row takes every value from the source.
- `"*"` stands for the columns no other rule names. It leaves out match keys, audit columns, the
  soft-delete column and the change-detection hash, which can't be named in a rule either. One
  rule at most can use it.
- `ignore_nulls` **can't clear a value**: a null always means "not sent". Leave a column that has
  to become null out of the rule.
- A column that the output doesn't have at all keeps its stored value under any rule, even when a
  warp gives it a default. Without a rule it is written as null, or as that default.
- What counts is the row that results. A smaller value under `max` changes nothing, so the row
  isn't updated.
- When a rule covers a column of the `keys.change_detection` hash, the hash is made from the
  resulting row and not from the source's values. The table then has to store every column of the
  hash, or the thread stops with [`E147`](../reference/diagnostics.md#e147). Other generated keys are
  still made from the source's values, so don't put a rule on a column they are made from. The same
  goes for a hashed column that `target.columns` stores under another name with a cast or an
  expression: the hash is made from the source's column, so don't put a rule on the target's.
- A rule that names a column neither the output nor the table has stops the thread
  ([`E144`](../reference/diagnostics.md#e144)), and so does `max` or `min` on a type without an
  order, such as a map ([`E145`](../reference/diagnostics.md#e145)).

Dimension targets take neither setting. Their
[change-detection groups](../guides/dimension-modeling.md) decide.

#### Soft deletes

For soft deletes, specify the marker column and value:

```yaml
write:
  mode: merge
  match_keys: [customer_id]
  on_no_match_source: soft_delete
  soft_delete_column: is_deleted
  soft_delete_value: true
  soft_delete_active_value: false   # explicit value on retained rows
```

`soft_delete_active_value` is optional — when set, retained rows have
the column populated with that value on every merge. When omitted,
active rows keep whatever value the source supplied (often `null`),
which is the right choice if downstream queries treat `null` as "not
deleted".

`hard_delete` and `soft_delete` act on every target row that isn't in the
run's batch, so they need a batch that is the whole source:
`load.mode: full` (or no `load` block). With an incremental or CDC load,
the batch holds only the changes, and every other row would be deleted
or flagged on each run. A thread that combines them fails when its config
loads with [C488](../reference/diagnostics.md#c488); set `load.mode: full`,
or `on_no_match_source: ignore`
([guarantee](../reference/guarantees.md#merge-delete-needs-a-full-batch)).
When the batch is the whole of a *part* of the table, such as one tenant, a
[scope](#limit-a-write-to-a-part-of-the-table) keeps the deletes inside it.

They can't be combined with a validation rule that quarantines rows either: a
quarantined row would count as gone from the source. That fails the load with
[C402](../reference/diagnostics.md#c402); see
[Not with deletes](../how-to/add-validation-rules.md#not-with-deletes).

Merge is idempotent by match key -- rerunning with the same data produces
the same target state
([guarantee](../reference/guarantees.md#merge-rerun-changes-nothing)).

### Limit a write to a part of the table

`write.scope` says which rows of the target a run owns. An `overwrite` replaces
only those rows
([guarantee](../reference/guarantees.md#overwrite-scope-replaces-only-its-rows)),
and `on_no_match_source` deletes or flags only those
([guarantee](../reference/guarantees.md#merge-scoped-deletes-stay-inside)).

```yaml
# Reload one month
write:
  mode: overwrite
  scope:
    where: "period = '${param.period}'"
```

```yaml
# Reload whichever months the batch holds
write:
  mode: overwrite
  scope:
    columns: [period]
```

```yaml
# One tenant's full extract, merged into a table that tenants share
write:
  mode: merge
  match_keys: [tenant_id, order_id]
  on_no_match_source: hard_delete
  scope:
    columns: [tenant_id]
```

A scope has one of two forms. They differ in what an empty batch does:

| | `where` | `columns` |
|---|---|---|
| The rows owned | Those that meet the condition | Those that hold one of the batch's combinations of values; null is a value too |
| Empty batch | The rows are removed | Nothing changes |
| A value that is gone from the source | Its rows are removed | Its rows stay |
| A batch row outside | The thread stops with [`E148`](../reference/diagnostics.md#e148) before it writes | Can't happen |
| Cost | A merge, and a first write, checks the batch once | The batch is read once more, for its values |

!!! warning "A merge still matches by key in the whole table"

    A scope limits what a merge or a dimension *removes*, not what it matches. A row outside the
    scope whose key is in the batch is updated like any other. When keys are only unique within
    a part, such as an order number per tenant, put the scope's columns in `match_keys` (or
    `business_key`), as in the example above.

Use `where` when you know the part before the run. Use `columns` when the batch
decides, as in a backfill.

!!! warning "The batch has to hold every row of its part"

    What the batch lacks is removed from the scope. A filter that picks *changed
    rows*, such as `modified_date > '${param.since}'`, loses every row of the period
    that didn't change, and weevr can't tell. Filter on the same columns as the
    scope: to reload the months that changed, pass the months.

- **Writes.** A scope needs an overwrite, or a merge or dimension whose `on_no_match_source`
  deletes or flags rows. Anywhere else it would do nothing, and fails the load.
- **Loads.** A scope works with `load.mode: full` and `incremental_parameter`. A watermark or
  CDC load holds only changes, so a thread that has both fails the load.
- **Columns.** A scope names the target's columns, after any renaming, and the output has to
  have them. `columns` takes text, whole numbers, decimals, booleans, dates and timestamps, and
  up to 1,000 combinations of values.
- **`where`** is a Spark SQL condition on the target's own columns, without a table prefix or a
  subquery. A row for which it is null is outside. Params become part of the SQL text, so take
  them from callers you trust.
- **Set it on the thread.** In `defaults` it fails the load: a thread with its own `write` block
  would lose it, and replace the whole table.
- **Empty extracts.** With `where`, an extract that is empty by mistake empties the part. A
  [quality gate](../guides/fact-tables.md#example-periodic-snapshot) before the thread stops that.
- **Rules that quarantine** still can't be combined with deletes. With an overwrite they can: the
  stored version of a quarantined row is replaced along with its part.
- **Layout.** A scope doesn't need a partitioned table. Partitioning or clustering by the
  scope's columns keeps the write to fewer files.

!!! tip "SCD patterns"

    SCD Type 1 and SCD Type 2 are not separate write modes. They come
    from the target's `dimension` block, which builds on merge:
    `track_history: true` versions changed rows (Type 2), and a change
    detection group with `on_change: overwrite` updates rows in place
    (Type 1). See the [Dimension Modeling guide](../guides/dimension-modeling.md).

## Load modes

```d2
direction: right

run1: Run 1 (first load) {
  source: Source\nall rows
  filter: "watermark: none\n(read everything)"
  target: Target\nfull dataset
  wm: "watermark = 2024-04-05"

  source -> filter -> target
  target -> wm
}

run2: Run 2 (incremental) {
  source: Source\nnew + changed
  filter: "watermark > 2024-04-05"
  target: Target\nmerged result
  wm: "watermark = 2024-05-10"

  source -> filter -> target
  target -> wm
}

run3: Run 3 (incremental) {
  source: Source\nnew + changed
  filter: "watermark > 2024-05-10"
  target: Target\nmerged result
  wm: "watermark = 2024-06-01"

  source -> filter -> target
  target -> wm
}

run1 -> run2: next execution
run2 -> run3: next execution
```

The `load` block on a thread controls how source data is bounded on each
execution.

### Full

Reads all source data on every run.

```yaml
load:
  mode: full
```

This is the default. Pair with `write.mode: overwrite` for a complete
refresh, or with `write.mode: merge` for a full comparison merge.

### Incremental watermark

Reads only source rows that have changed since the last successful run.
weevr persists a high-water mark and filters subsequent reads automatically.

```yaml
load:
  mode: incremental_watermark
  watermark_column: modified_date
  watermark_type: timestamp

write:
  mode: append
```

On the first run, all rows are read (no prior watermark exists). On
subsequent runs, only rows where `modified_date` exceeds the stored
watermark are read.

Each run reads a Delta source at the table version current when the run
reads it, so the stored watermark and the written rows come from the same
snapshot. Rows committed to the source while the run is under way are
loaded by the next run. A metastore view declared as `type: delta` can't be
read at a version, so it doesn't get this guarantee: a row committed to the
view's tables during the run can be written and then read again by the
next run. File sources (Parquet, CSV, JSON) keep the file listing taken
when the run reads them.

Watermark loads require an explicit `write.mode` of `append` or `merge`.
The default (`overwrite`) is rejected when the config loads, in every
mode including `mode="validate"`: each run would replace the whole target
with only the incremental slice, silently discarding all previously loaded
history.

The watermark is persisted in a configurable state store -- either as a
Delta table property on the target or in a dedicated metadata table. A
`dedup` on the watermarked (first) source must use
`order_by: "<watermark_column> DESC"`; see
[Watermarks and state](idempotency.md#watermarks-and-state) for the stored
format, recovery after a failed save, and how to seed a watermark.

### Incremental parameter

Incremental boundaries are passed as runtime parameters. weevr does not
manage state -- the caller is responsible for providing the correct range.

```yaml
load:
  mode: incremental_parameter

params:
  start_date:
    name: start_date
    type: date
    required: true
  end_date:
    name: end_date
    type: date
    required: true
```

Use this mode when the orchestration layer (Fabric pipeline, Airflow)
controls the processing window. A thread in this mode with no `${param.*}`
reference in its steps or sources, as written, gets a load warning: the
window would never reach the query.

### CDC

The thread understands change data capture patterns. Source rows carry
operation flags (insert, update, delete) that weevr applies as merge
operations on the target.

```yaml
load:
  mode: cdc
  cdc:
    preset: delta_cdf
```

A CDC thread fails the config load if its primary (first) source sets
`dedup`, since the merge already keeps the latest change per key, or if its
target sets `dimension`, since the dimension merge ignores the operation
column.

CDC mode supports two configuration styles:

- **Preset** -- Use `delta_cdf` to auto-configure for Delta Change Data
  Feed conventions.
- **Explicit** -- Declare the operation column and flag values directly.

The first `delta_cdf` run has no stored version, so it reads the source's
current version as inserts and stores that version. Later runs read only the
changes after it, up to the version current when the run reads them; changes
committed during the run wait for the next one. The source needs Change Data
Feed enabled by the time the second run starts. On a first run against a
target that already holds rows, only new keys insert; existing rows aren't
updated.

A stored version ahead of the source's latest version fails the run, since the
source was recreated or restored and its history no longer holds that version.
[Seed or reset the watermark](idempotency.md#seed-or-reset-a-watermark) to
continue ([guarantee](../reference/guarantees.md#cdc-stored-version-ahead-fails)).

```yaml
load:
  mode: cdc
  cdc:
    operation_column: change_type
    insert_value: "I"
    update_value: "U"
    delete_value: "D"
  # Required for update/delete mappings: the column that orders
  # same-key changes.
  watermark_column: updated_at
  watermark_type: timestamp
```

An explicit mapping that declares `update_value` or `delete_value` must
also declare `watermark_column` — it is the ordering signal that decides
which change wins when one key changes more than once in a window.
Insert-only mappings need no watermark: each row is an insert, so there
is no change order to resolve and the window isn't reduced. Each window
must hold each match key once, so key the feed on an identity that is
unique per record (an event ID rather than a customer ID, for example).
For a log where one key legitimately appears many times, use
`write.mode: append` instead of a CDC merge. The `delta_cdf` preset orders
by commit version natively and rejects `watermark_column`.

The watermark also narrows the read window for append-only CDC history
tables — for example, SAP data landed by Fabric Open Database Mirror,
where every change row carries a change timestamp like `AEDATTM`. Without
it, weevr would re-read the full history on every run.

An explicit mapping reads a Delta source at one table version per run, as
incremental watermark loads do, so the stored watermark matches the changes
merged and a change committed during the run is merged by the next one
([guarantee](../reference/guarantees.md#cdc-window-read-at-one-version)).

Before merging, weevr reduces each change window to the latest state per
key: the `delta_cdf` preset orders changes by commit version; explicit
mappings order by the watermark column. Ties at the same position resolve
by operation precedence — a delete outranks an update, which outranks an
insert — so a key that changes many times between runs merges cleanly to
its final state ([guarantee](../reference/guarantees.md#cdc-latest-change-per-key-wins)).

A delete followed by an insert for the same key is a replacement: the key
ends with the inserted row's values. That holds when the insert comes later
in the window (a row deleted and re-inserted between runs) and when both
share a position. A Delta overwrite or `replaceWhere` emits a delete and an
insert for every row it rewrites at one commit version, so a CDC target fed
by an overwritten source keeps its rows. A replacement of a row the target
holds counts as an update ([guarantee](../reference/guarantees.md#cdc-delete-then-insert-replaces)).

An insert or update for a key the target doesn't hold yet inserts the row,
so a key inserted and then updated in one window lands with its updated
values. A delete for a key the target doesn't hold changes nothing, and so
does an insert for a key whose row is live when no delete comes before it
in the window.

With `on_delete: soft_delete`, a deleted row stays in the target with its
flag set. When its key comes back, an insert or an update for it writes the
change's values and clears the flag: to `soft_delete_active_value`, or to
null when that isn't set. A delete for a row that is already soft-deleted
leaves it as it is ([guarantee](../reference/guarantees.md#cdc-soft-deleted-key-comes-back)).

The run's insert, update, and delete counts are the target rows the merge
changed: a row brought back from a soft delete counts as an update, and a
delete for a key the target doesn't hold, or for a row already soft-deleted,
counts nothing. Neither does an update or a replacement that leaves the row's values as
they are ([`update_when`](#when-a-matched-row-is-updated)). The ordering column is one of
those values, so a change event with a later timestamp updates its row even when
nothing else is different.

[Update rules](#rules-for-single-columns) apply to updates. For a feed that sends only the
columns that changed, and null for the others, use `ignore_nulls: "*"`. Two things to
know about such a feed:

- An insert after a delete, or for a soft-deleted key, is a new row, also when an update follows it
  in the same window. It takes every value from
  the source, whatever the rules, and it doesn't matter whether both changes come in one
  window. An *update* of a soft-deleted key follows the rules and clears the flag.
- When one key changes more than once in a window, only its latest change is applied. The
  columns that an earlier change in the same window sent are lost, so combine a key's changes in a
  step before the write.

A change row whose ordering value is NULL (or unparseable under
`watermark_format`) fails the merge with a clear error: a change that
cannot be placed in the sequence cannot be merged safely.

Every change window needs non-null match keys: the merge matches keys with
`=`, so a row with a null match key could never update or delete its row.
A window with one fails before any of its rows are written
([guarantee](../reference/guarantees.md#cdc-null-match-keys-fail)). An insert-only
window that repeats a match key fails the same way. Replaying a window that was
already merged changes nothing, since an insert for a key whose row is live
is a no-op
([guarantee](../reference/guarantees.md#cdc-replayed-window-is-a-no-op)).
That also means an insert carrying different values for a key whose row is
live is skipped without an error.

### String-typed watermark columns (`watermark_format`)

When a source lands the watermark column as a string rather than a native
Delta `TIMESTAMP` or `DATE` — common for SAP/mainframe extracts and JSON
dumps — declare a Spark `DateTimeFormatter` pattern via `watermark_format`:

```yaml
load:
  mode: cdc
  cdc:
    operation_column: OPFLAG
    insert_value: "I"
    update_value: "U"
    delete_value: "D"
  watermark_column: AEDATTM
  watermark_type: timestamp
  watermark_format: "yyyy-MM-dd HH:mm:ss.SSSSSX"
```

With the field set, weevr parses the column with `try_to_timestamp(col, format)`
(and casts it to a date for `watermark_type: date`) in both the filter
predicate and the high-water mark aggregate. The persisted HWM is stored
as a canonical ISO string and is independent of the source pattern, so
changing `watermark_format` on a later run does not require replaying
state. `watermark_format` is opt-in and only valid with `watermark_type`
of `timestamp` or `date`; pairing it with `int` or `long` is rejected at
config load time.

Rows whose values do not parse against the declared pattern are silently
excluded from both the predicate and the HWM, whatever the session's ANSI
mode: they parse to `NULL`. The practical implication:
if every row fails to parse on the first run, the thread reads zero
rows, captures no HWM, and nothing is persisted. This is the
"zero rows through" diagnostic signal that the format string is wrong;
fix the pattern and re-run. A DEBUG log line is emitted from the reader
whenever `watermark_format` is active, capturing the column, format,
prior HWM, and new HWM — enable DEBUG on `weevr.operations.readers` to
see it.

This field assumes Spark's default time parser policy. Sessions that override
`spark.sql.legacy.timeParserPolicy` will observe whatever parse
semantics Spark applies under that policy.

**Text without a `watermark_format`.** A text column is read as its `watermark_type`,
in the filter, in the stored mark and in the order of a CDC feed's changes: `10` comes
after `9`. A row whose value isn't of that type is loaded by a first run, which reads
everything, and skipped by later ones. The first run of a CDC feed stops on such a
row, as it can't be placed in the order of changes. If no value can be read, the
thread stops instead of loading the whole source on every run.

Delta-typed timestamp and date columns should not set `watermark_format`;
the implicit-cast path is already correct and keeps Delta predicate
pushdown available. Parsing a Delta-typed column has
no functional benefit and would defeat file skipping.

## Choosing the right combination

| Scenario | Load mode | Write mode |
|---|---|---|
| Full snapshot refresh | `full` | `overwrite` |
| Accumulating event log | `incremental_watermark` | `append` |
| Dimension table with updates | `full` or `incremental_watermark` | `merge` |
| CDC from upstream system | `cdc` + `watermark_column` | `merge` |
| CDC insert-only feed, one row per key | `cdc` (insert mapping only) | `merge` |
| CDC via Delta Change Data Feed | `cdc` (`preset: delta_cdf`) | `merge` |
| Externally bounded batch | `incremental_parameter` | `append` or `merge` |
| One period or tenant reloaded in full | `incremental_parameter` or `full` | `overwrite` with a `scope` |

## Next steps

- [Idempotency](idempotency.md) -- Understand rerun safety per mode
- [Artifacts Model](artifacts-model.md) -- How targets map to Delta tables
- [YAML Schema: Thread](../reference/yaml-schema/thread.md) -- Full write
  and load configuration reference
