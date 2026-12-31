# Semi-Structured Data

Event payloads, API extracts and nested files hold JSON documents, structs and
arrays. Three pipeline steps turn them into plain, typed columns:

| Step | Takes | Gives |
|------|-------|-------|
| [`variant_extract`](../reference/yaml-schema/thread.md#variant_extract) | JSON text, or a `variant` column | One typed column per field you name |
| [`explode`](../reference/yaml-schema/thread.md#explode) | An array | One row per item |
| [`flatten`](../reference/yaml-schema/thread.md#flatten) | A struct | One column per field |

## From a JSON column to typed columns

One step reads the document and gives each field its type:

```yaml
kind: thread
config_version: "2.0"
name: stg_orders

sources:
  events:
    type: delta
    alias: bronze.order_events

steps:
  - variant_extract:
      column: payload
      fields:
        order_id: {path: "$.order.id", type: bigint}
        order_date: {path: "$.order.date", type: date}
        amount: {path: "$.total", type: "decimal(18,2)"}
  - drop:
      columns: [payload]

target:
  alias: silver.stg_orders
```

The source column stays until a `drop` step removes it. There is no need to parse
the text first.

### What stops the thread

| In the document | `on_error: abort` (default) | `on_error: set_null` |
|-----------------|-----------------------------|----------------------|
| A value that fits its type | Loaded | Loaded |
| No such path, or a JSON `null` | Null | Null |
| A value that doesn't fit, also inside an array, map or struct | The thread stops | Null in its place |
| Text that isn't valid JSON, empty text, or an object that repeats a key | The thread stops | Every field is null |

A thread that stops reports [`E139`](../reference/diagnostics.md#e139) with the field and
its path, or the source column when the text can't be read, and the number of rows. It
writes none of the batch. As with
[`cast`](../reference/yaml-schema/thread.md#cast), only values the thread uses are
checked. With `set_null`, the step's `failed` statistic counts what was lost.

The step's `on_error` decides about unreadable text. A field can set its own for its
value:

```yaml
- variant_extract:
    column: payload
    fields:
      order_id: {path: "$.order.id", type: bigint}
      discount: {path: "$.discount", type: double, on_error: set_null}
```

### Paths

A path starts with `$`, the whole document. Each level adds one of these:

| Form | Takes | Example |
|------|-------|---------|
| `.name` | A field | `$.order.id` |
| `['name']` or `["name"]` | A field whose name has a dot, a bracket or a space | `$.order['unit.price']` |
| `[0]` | An array item, counted from 0 | `$.lines[0].sku` |

Any other form fails the load with [`C407`](../reference/diagnostics.md#c407). There are
no wildcards: `$.*` is a field named `*`. To read every item of an array, extract it
with a type such as `array<struct<sku:string,qty:int>>` and
[explode it](#one-row-per-array-item).

!!! warning "A misspelled path loads nulls"
    A path that isn't in the document is normal, so it doesn't stop the thread, and
    names are case-sensitive: `$.Order.id` finds nothing in `{"order": {"id": 1}}`.
    Add a [validation rule](../how-to/add-validation-rules.md) for each field that must
    be there:

    ```yaml
    validations:
      - name: order_id_present
        expr: "order_id IS NOT NULL"
        on_failure: abort
    ```

## One row per array item

```yaml
steps:
  - explode:
      column: lines
      as: line
      position: line_no
  - flatten:
      columns: [line]
```

For an order with two lines, this gives two rows, each with `line_no` 0 or 1 and a
column per field of the line (`line_sku`, `line_qty`).

- **Rows without items stay.** An order whose array is null or empty keeps one row,
  with a null item and position. Set `outer: false` to drop such rows.
- **Keys repeat.** Every row of an order has the same `order_id`. A merge needs keys
  that name one row, so add the position to them: `match_keys: [order_id, line_no]`.
  With `outer: true` that position can be null, which a merge key can't be; set
  `outer: false`, or fill it with a [`fill_null`](../reference/yaml-schema/thread.md#fill_null)
  step.
- Maps can't be exploded. `map_entries(tags)` in a `derive` step makes an array of one.

## Columns from a struct

`flatten` replaces a struct column with its fields, where the struct was:

| Setting | `customer: {name, address: {city}}` becomes |
|---------|---------------------------------------------|
| Default | `customer_name`, `customer_address` (still a struct) |
| `recursive: true` | `customer_name`, `customer_address_city` |
| `prefix: false` | `name`, `address` |

A name another column already has stops the thread with
[`E141`](../reference/diagnostics.md#e141), which names every clash. The same goes for the
other two steps. For a very wide struct, `select` or `derive` the few fields you need
instead.

## Replacing hand-written steps

| Before | Now |
|--------|-----|
| `explode(lines)` or `posexplode(lines)` in SQL | `explode`; note that it keeps rows without items |
| `customer.name`, one `derive` entry per field | `flatten` |
| `get_json_object(payload, '$.id')` and a cast | `variant_extract`; bad values stop the thread instead of loading as null |
| `from_json(payload, '...')` and `select` | `variant_extract` |

## Variant columns in a table

Spark's `variant` type stores a parsed document. It is useful between steps, but in a
table it affects who can read it. In Fabric Runtime 2.0 (tested in December 2026):

| Reader | A table with a `variant` column |
|--------|---------------------------------|
| Spark | Reads it |
| SQL analytics endpoint | Reads the table and leaves the column out |
| Power BI Direct Lake | Can't load the table, even for a model that doesn't use the column |

!!! warning "Existing reports show old data"
    When a table that a Direct Lake model already reads gets a `variant` column, the
    model stops refreshing. Its reports keep answering with the rows they had, without
    an error, whether or not the model may fall back to DirectQuery.

A Direct Lake model on the SQL analytics endpoint that never loaded the table can answer
through the endpoint instead, when it may fall back to DirectQuery (the default). Its
refresh still fails.

So weevr stops before the first one reaches a table that others may already read:

| A variant column would go into | What happens |
|--------------------------------|--------------|
| A new table, or one that has a `variant` column | The thread writes it and warns with [`E142`](../reference/diagnostics.md#e142) |
| An existing table without one | The thread stops with [`E143`](../reference/diagnostics.md#e143) before it writes any rows |
| A target with `allow_variant: true` | The thread writes it without a warning |

[`drift.columns`](schema-drift.md) comes first when the table doesn't have the column yet.
By default (`discard`) the column is left out, so the table doesn't change and none of
this applies. `add` puts it in the table, by the rules above. `abort` stops the thread
with `E127`.

When a thread stops with `E143`, rows it had already
[quarantined](../how-to/add-validation-rules.md) and settings changed by
`storage.reconcile` stay. Seeds, wider columns and the batch are not written.

The same rules hold whatever made the column: a `keep`, a `derive`, a source or a warp.
[Exports](exports.md) are not checked: keep variant columns out of a table others read.
A [warp](warps.md) that declares one warns at load with
[`C495`](../reference/diagnostics.md#c495).

When no Direct Lake model reads the table, say so, and keep the document with `keep`:

```yaml
steps:
  - variant_extract:
      column: payload
      fields:
        event_id: {path: "$.id", type: string}
      keep: document
  - drop:
      columns: [payload]

target:
  alias: bronze.events
  allow_variant: true
```

To add `document` to a table that exists without it, also set `drift: {columns: add}`.

`allow_variant` also works under `defaults.target` in `weevr.yaml`, a loom or a weave. It
then covers **every** target below it, so set it there only when no Direct Lake model reads
any of them.

### Remove a variant column

A run can't remove it: weevr keeps a table's columns, and writes null to one the output
lacks, in `overwrite` mode too.

Pause the thread's schedule until step 2 is done. A run in between fills the column with
null, and `warp_mode: auto` writes it back into the warp.

1. Drop the column in the thread, with a `drop` step or by taking `keep` out. Take it out
   of the target's [warp](warps.md) too, also one that `warp_mode: auto` wrote: a column the
   warp lists is added to the output, and the next run would put it back.
2. Overwrite the table without it, in Spark. Give its partitioning or clustering again, as
   an overwrite doesn't keep it:

    ```python
    table = "silver.events"
    (
        spark.read.table(table)
        .drop("document")
        .write.mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("event_date")
        .saveAsTable(table)
    )
    ```

3. Refresh the Direct Lake models.

This rewrites every row; the rows and a dimension's history stay as they are. A dimension
whose `change_detection` uses `columns: auto` covered the column, so its next run sees
every row as changed: with `on_change: version` it opens a new version of each. To avoid
rewriting a table in place, write a new one instead and point its readers there.

The table keeps Delta's `variantType` feature after that. This did no harm to the readers
above, but a reader outside Fabric may refuse a table with a feature it doesn't know.

Fabric can store variant columns *shredded*, with common fields in columns of their own,
which makes reading those fields much faster. That is a property of the table; see
[Table Storage](table-storage.md) for how to set properties.
