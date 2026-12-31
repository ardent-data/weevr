# Schema Drift

Schema drift is when a thread's output no longer matches its target table: a
source adds a column, stops sending one, or changes a type. `target.drift` says
what to do about each kind, before anything is written. The result is the same in
every write path: append, overwrite, merge, CDC, and both kinds of dimension.

```yaml
target:
  alias: gold.fact_orders
  drift:
    tables: create       # create | abort
    columns: discard     # discard | add | abort
    data_type: abort     # abort | widen | set_null | quarantine | discard_row
```

The values shown are the defaults, so a target needs a `drift` block only to
change one.

## Options

| Kind | Option | What happens |
|------|--------|--------------|
| `tables` | `create` | A target table that doesn't exist is created |
| | `abort` | The thread stops with `E127`, and nothing is created |
| `columns` | `discard` | A new column is left out of the load, with a warning (`E128`) |
| | `add` | A new column is added to the table (`E133`) |
| | `abort` | The thread stops with `E127` before the write |
| `data_type` | `abort` | The thread stops with `E127` before the write |
| | `widen` | The table's column changes to a type that holds both (`E133`) |
| | `set_null` | Values that don't fit are written as null, with a count (`E130`) |
| | `quarantine` | Rows with values that don't fit are kept in the Run Store, and the rest load (`E131`) |
| | `discard_row` | Rows with values that don't fit are left out, with a count (`E132`) |

Columns weevr generates are never drift: keys, hashes, audit and SCD columns,
`previous_columns` outputs, soft-delete columns, and CDC metadata.

## New and missing columns

A column is **new** when the table doesn't have it. With `add`, it joins the table
in the thread's own write, and rows the run doesn't write get null in it
([guarantee](../reference/guarantees.md#drift-add-columns-keeps-rows)). weevr never
removes a column.

A table column the output **lacks** is written as null in every row the run
writes, with a warning (`E129`). A merge does this to the rows it updates too, so
their stored values in that column are replaced, unless an
[update rule](../concepts/execution-modes.md#rules-for-single-columns) covers the column:
then an updated row keeps its value, and only new rows get null. Set `columns: abort` where a
column that stops arriving should stop the load instead.

The same goes for a field inside a struct, also in an array or a map. It is reported
by its path, such as `address.zip`. A **new** struct field is a type that doesn't fit,
so it stops the thread unless `columns: add` adds it.

On a dimension with `track_history`, a missing column never changes closed
versions, nor the version a run closes. They keep what was true at the time.

A column that a change-detection group names can't be missing: a null there would make
every row look changed. The thread stops with
[`E125`](../reference/diagnostics.md#e125) before the write, whatever `columns` says.

Names that differ only in upper and lower case are the same column, as they are to
Spark and Delta. Column names in `keys` and `dimension` settings are stricter: write
them as the output spells them.

A column that is left out can't make a row look changed: automatic change
detection skips it. A column named in a `target.columns` expression still counts,
because it reaches the table through the mapping.

### With a warp

A [warp](warps.md) doesn't decide what `discard` and `add` treat as new: a column
the table already has keeps loading even if the warp leaves it out. The warp is
used when there is no table yet.

`abort` is stricter. It also stops on a column the warp doesn't list, so use it
when the warp should be the full list of columns.

A column the warp lists and the output lacks gets the warp's default, and isn't
reported as missing. On a dimension with `track_history`, closed versions keep their
values here too. It then follows the same rules as any other column: if the table
doesn't have it, it is new, and if the default doesn't fit the table's type, `data_type`
applies.

## Types

A type **fits** when the table column can hold every value of it without loss:
an `int` for a `bigint` column, a `decimal(10,2)` for a `decimal(12,2)`, a `date`
for a `timestamp`. A type that fits is cast and loaded. It is not drift.

Any other type is drift, even if the values in this batch would fit. A `bigint` for
an `int` column, a `timestamp` for a `date` and a `string` for a number all need a
decision.

With `set_null`, `quarantine` and `discard_row`, weevr looks at each value. A value
fits when casting it to the column's type and back gives the same value. For a
`date` column:

| Incoming `timestamp` | Fits | Why |
|----------------------|------|-----|
| `2026-01-02 00:00:00` | yes | Nothing is lost |
| `2026-01-02 10:30:00` | no | The time of day would be lost |
| null | yes | Null stays null |

Structs, arrays and maps are compared field by field, by name. Their values can't
be judged one by one, so a nested type that doesn't fit stops the thread under
every option. The same goes for `variant` and any other type: Spark would store JSON
text in a `variant` column as text, not as the document. Use a
[`variant_extract`](semi-structured-data.md) step with `keep` to parse it.

With `columns: add`, a new `variant` column that would be the table's first stops the
thread unless the target sets `allow_variant: true`, because Direct Lake can't load a
[table with one](semi-structured-data.md#variant-columns-in-a-table).

To cast on purpose, say so. The type then matches, and there is no drift:

```yaml
target:
  alias: gold.fact_orders
  columns:
    quantity:
      type: int
```

A value that can't be cast to that type stops the thread
([`E137`](../reference/diagnostics.md#e137)). To load it as null instead, set
`on_error: set_null` beside `type`. Both a `cast` step and `target.columns` take
[`on_error`](../reference/yaml-schema/thread.md#cast), and it applies whatever
`drift.data_type` says: that setting only judges types that don't fit the table.

A CDC thread doesn't apply `target.columns`; use a `cast` step there.

### Widening

With `data_type: widen`, the table's column changes to a type that holds its stored
values and the incoming ones. weevr changes the column before the write, and the stored
rows keep their values. Where Delta can't make the change, the thread stops with `E127`,
as under `abort`.

| Table column | Can widen to |
|--------------|--------------|
| `tinyint`, `smallint`, `int` | A larger integer, `double`, or a `decimal` with at least 10 whole digits |
| `bigint` | A `decimal` with at least 20 whole digits |
| `float` | `double` |
| `decimal` | A `decimal` with at least as many whole digits and decimal places |
| `date` | `timestamp_ntz`, if the table has the `timestampNtz` feature |

The new type can be wider than the incoming one. An `int` column that receives a
`decimal(5,2)` becomes a `decimal(12,2)`, because `decimal(5,2)` can't hold every `int`.
Fields inside structs, arrays and maps widen in the same way.

- **New tables** are created with type widening on (`delta.enableTypeWidening`).
- **Existing tables** may have it off. Each run then warns
  ([`S205`](../reference/diagnostics.md#s205)), and a wider type stops the thread. Turn it on
  with the statement in the warning, or with
  [`storage.reconcile: true`](table-storage.md#existing-tables).
- **Readers.** Type widening is a Delta table feature. A reader that doesn't support it,
  such as an older Delta version, can't read the table.
- **`previous_columns`** outputs widen with the column they track. If one can't, because it
  was created with another type, the thread stops with `E127`.
- **Generated keys.** Keys are made from the type the table stores
  ([why](dimension-modeling.md#the-type-a-key-is-made-from)), so changing that type can change
  them. A surrogate or additional key made from a column's text, by hashing or joining, may not
  match its stored rows any more: `5` becomes `5.0` as a `double`. For a column that feeds such
  a key, only an integer that grows to a larger integer is widened. Any other change stops the
  thread with `E127`. Cast the column to the table's type in the thread. If no table column
  holds the value such a key is made from, weevr can't see that value's type change, so the rule
  applies to every column. That is the case when the column is discarded, and when
  `target.columns` changes it, as `trim(name)` does. For a new table, make such a change in a
  step instead; on an existing one that would change the keys. A key that copies its column's
  value (`algorithm: copy` without `output: string`) widens with the column, and an existing key
  (`algorithm: none`) widens like any other column.
- **Match keys.** A `float` column that rows are matched on isn't widened, because its stored
  values don't equal the same numbers as a `double`. The thread stops with `E127`.
- **Generated columns without `widen`.** On a table with type widening on, `columns: add`
  would let Delta widen a generated column, such as an audit column whose expression
  changed. weevr stops the thread with `E127` instead.
- **Change detection.** Hashes are made from the table's types too, so a value that only
  arrives in another type is not a change. Widening the table's column is: the same
  changes make every row of a dimension look changed once:
  a number that becomes a `double`, and a `date` that becomes a `timestamp_ntz`. With
  `hash_encoding: legacy`, so does a column that becomes a `decimal` with more decimal places than it
  had, an integer column included. To undo it, restore the table to the version before the run.
- **Failed runs.** The table is widened before the write. If the write then fails, the
  columns stay widened (`E133`), and the next run continues from there.
- **Generated warps.** With `warp_mode: auto`, the column's new type is written to the warp
  with `widened: true`.

## Rows that are set aside

`quarantine` keeps the rows in the project's
[Run Store](../reference/project-layout.md#run-store), as
[validation rules](../how-to/add-validation-rules.md#step-2-understand-quarantine-behavior)
do: a Parquet folder per set, and a line in the `quarantine` table, with `kind` set to
`type`. When a run rejects rows both ways, both sets are kept, and `rows_quarantined`
counts them all.

A row is kept once, with the target's columns, including generated keys and audit
columns. Every value is in the type it arrived in, also the ones that don't fit.
`__reasons` lists the columns that don't fit:

```text
[{"name": "amount", "detail": "bigint doesn't fit int"}]
```

The rows are saved before the target is written. If they can't be, the thread fails
([`E134`](../reference/diagnostics.md#e134) without a Run Store,
[`E135`](../reference/diagnostics.md#e135) when a write fails) and loads nothing.
`E131` names the folder. To load the rows again, see
[Look at quarantined rows](../how-to/add-validation-rules.md#step-3-look-at-quarantined-rows-and-load-them-again).

### Rules to know

- **Not with deletes.** `quarantine` and `discard_row` can't be combined with
  `on_no_match_source: hard_delete` or `soft_delete`; the load fails with
  [`C402`](../reference/diagnostics.md#c402). The merge would see the rejected row's
  key as gone from the source and delete the good row it has stored. The same goes for
  [validation rules that quarantine](../how-to/add-validation-rules.md#not-with-deletes).
- **CDC uses the latest change.** If a key's latest change is rejected, its stored
  row stays as it was, and an older change in the same window isn't applied. A
  delete applies whatever its other values are, but its match key has to fit, and so do
  the columns a generated match key is made from.
- **Incremental loads move on.** The watermark passes rejected rows, so the next run
  doesn't read them again. To load them, fix the type, then reset the watermark.
- **Keys can't become null.** `set_null` on a match key or business key fails the
  merge ([`E102`](../reference/diagnostics.md#e102)).

## Setting it for a whole project

Each kind is inherited on its own through `defaults.target.drift` in `weevr.yaml`, a
loom or a weave. The nearest one that sets a kind wins, and the thread's own
`target` beats them all:

```yaml
# weevr.yaml
defaults:
  target:
    drift:
      columns: add
      data_type: quarantine
```

A thread that sets only `columns: abort` keeps `data_type: quarantine`. A plan shows
the settings in force and the file each one came from.

## What a run reports

- **Diagnostics**: the codes above, on the thread's node, also when the thread fails
  later.
- **`ThreadNode.drift`**: one entry per kind of drift, with the setting, what was
  done, the columns, and the number of rows for `data_type`. `drift_detected`,
  `drift_columns` and `drift_missing_columns` sum it up.
- **`ThreadResult.drift_report`**: the same entries under `outcomes`, shown as a table
  in notebooks.

## Undoing a change

| Option | What it can lose | How to get it back |
|--------|------------------|--------------------|
| `columns: discard` | The new column's values | Set `add` and reload from the source |
| `columns: add` | Nothing | Restore the table to the version before the run |
| a missing column | Stored values on updated rows | Restore the table to the version before the run |
| `data_type: widen` | Nothing. The table keeps the type widening feature | Restore the table to the version before the run to get the old type back |
| `set_null` | Values that don't fit | Fix the type and reload from the source. A dimension sees no change in those rows, so restore its table to the version before the run first |
| `quarantine` | Nothing | [Load the rows again](../how-to/add-validation-rules.md#step-3-look-at-quarantined-rows-and-load-them-again) from their folder |
| `discard_row` | The rejected rows | Fix the type, reset the watermark, and reload |

## Coming from 1.x

`schema_drift` and `on_drift` are gone, and a load that finds one stops with
[`C110`](../reference/diagnostics.md#c110). The
[migration rules](../reference/migration-rules.md#drift-settings) list what each
combination becomes, and what changes even for a setting that is migrated exactly.
