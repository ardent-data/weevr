# Dimension Modeling

weevr supports Kimball-style dimension targets with composable
behavioral flags. Instead of selecting an SCD type label, you
declare the specific behaviors you need — versioning, overwrite,
static columns, and previous value tracking.

## Quick Start

A minimal versioned dimension (SCD Type 2 equivalent):

```yaml
target:
  path: Tables/dim_customer
  dimension:
    business_key: [customer_id]
    surrogate_key:
      name: _sk_customer
      columns: [customer_id]
    track_history: true
```

Each business key must appear once per batch. A batch that holds a key
more than once fails before anything is written, naming the key columns
and a few of the repeated keys; de-duplicate the batch on the business key
first (a `dedup` on the source, for example). A null in any business key
column fails the batch the same way, because it doesn't say which entity
the row is: fill, filter or quarantine such rows first
([Null keys in a merge](../concepts/idempotency.md#null-keys-in-a-merge)).
A dimension that deletes unmatched rows can't quarantine, so fill or filter there.

## Composable Behavioral Flags

### track_history

When `true`, the engine maintains row versions with SCD columns:

- `_valid_from` — effective start timestamp
- `_valid_to` — effective end timestamp (`9999-12-31` for current)
- `_is_current` — boolean flag for the active row

Each business key keeps exactly one current row, and closed rows stay as
history ([one current row](../reference/guarantees.md#scd2-one-current-row-per-key),
[history kept](../reference/guarantees.md#scd2-closed-rows-keep-history)).

When `false` (default), the dimension uses standard merge:
match on business key, update on change, insert new
([guarantee](../reference/guarantees.md#dimension-type-1-updates-in-place)).

### change_detection

Declares which columns to monitor for changes and what
action to take. Supports single-group and named-group forms.

**Single group (auto):**

```yaml
dimension:
  business_key: [customer_id]
  surrogate_key:
    name: _sk
    columns: [customer_id]
  track_history: true
  change_detection:
    all_attrs:
      columns: auto
      on_change: version
```

When `change_detection` is omitted, the engine defaults to a
single auto group with `on_change: version` when
`track_history: true`, or `on_change: overwrite` when
`track_history: false`.

**Named groups (hybrid dimension / Type 6):**

```yaml
dimension:
  business_key: [customer_id]
  surrogate_key:
    name: _sk
    columns: [customer_id]
  track_history: true
  change_detection:
    versioned:
      columns: [name, email]
      on_change: version
    overwrite:
      columns: [tier, status]
      on_change: overwrite
    fixed:
      columns: [created_date]
      on_change: static
```

Each group's `on_change` behavior:

| Value | Behavior |
|-------|----------|
| `version` | Close current row, insert new version |
| `overwrite` | Update in place across all versions |
| `static` | Never update, regardless of source |

**Which columns are overwritten.** On a versioned dimension, the
overwrite set is the columns listed in `overwrite` groups, plus the
columns an `overwrite` group with `columns: auto` covers. When no group
uses `columns: auto`, columns that belong to no group also default to
overwrite (the engine logs them as "Unassigned columns default to
overwrite"). Keys, SCD columns, group hash columns, `previous_columns`
outputs, and audit columns are engine-managed and never part of it.

**How overwrite applies.** Whenever an incoming row's overwrite values
differ from a stored row of the same business key, the engine updates
them in place on every version of that key — the current row and all
closed rows — and refreshes the overwrite group's hash. Validity columns
(`valid_from`, `valid_to`, `is_current`) are untouched, and no new
version is created. When a version column changes in the same run, the
current row is closed and the new version inserted as usual, and every
version carries the new overwrite values. Audit columns are written when
a version is inserted; closing a row and in-place overwrite updates leave
them unchanged. The comparison is against the stored values, so a value
that went stale earlier is corrected the next time its key appears in the
source. Because the merge reads every
version of each incoming key, dimensions with long histories read more
rows per merge; clustering or partitioning by the business key keeps
that read narrow.

### previous_columns

Track the previous value of a column before an update:

```yaml
dimension:
  business_key: [customer_id]
  surrogate_key:
    name: _sk
    columns: [customer_id]
  previous_columns:
    _prev_tier: tier
```

When an update changes `tier`, `_prev_tier` receives the old value. An
update that leaves `tier` as it was keeps `_prev_tier` too. weevr
creates the column, with the type of `tier`, on the first load or on a
table that lacks it. It is null for a row that was inserted and never
updated, unless a warp gives it a default.

If `tier` stops arriving, it follows the rules for
[missing columns](schema-drift.md#new-and-missing-columns): the stored value
is replaced with null, and `_prev_tier` keeps it until `tier` changes again.

On a dimension with `track_history`, a change closes the current version
and inserts a new one. `_prev_tier` is set on the version being closed,
to the `tier` it had, and is null on the new version. Read the earlier
value from the closed version there.

## System Member Seeding

Insert Kimball sentinel rows on first write:

```yaml
dimension:
  business_key: [customer_id]
  surrogate_key:
    name: _sk
    columns: [customer_id]
  seed_system_members: true
```

Default members:

| SK | Code | Label |
|----|------|-------|
| -1 | unknown | Unknown |
| -2 | not_applicable | Not Applicable |

Override with custom members:

```yaml
  seed_system_members: true
  system_members:
    - sk: -1
      code: unknown
      label: Unknown
    - sk: -2
      code: not_applicable
      label: Not Applicable
    - sk: -3
      code: error
      label: Error
  label_column: member_label
```

Business-key columns receive the member's `code` when the column
is a string type. For non-string business keys (e.g. an integer
calendar-date key `id = YYYYMMDD`, or a date `as_of_date`), the
column is filled with the type-appropriate default from the same
mapping used by `fill_null mode: type_defaults` — see
[fill_null type defaults](../reference/yaml-schema/thread.md#fill_null)
for the full table. Composite business keys are evaluated per
column.

## General Seed Rows

Any target can declare seed rows:

```yaml
target:
  seed:
    on: first_write
    rows:
      - id: 1
        name: Default Category
      - id: 2
        name: Uncategorized
```

Trigger conditions:

- `first_write` — insert when the table does not exist
- `empty` — insert when the table is empty or missing

Seeds run before the data is written, on every write path, including
`load.mode: cdc`. On a CDC target with `on_delete: soft_delete`, seed rows take
`soft_delete_active_value` unless the row sets the column itself, and a change
to a seed key merges onto it. A seed never changes which data rows land.

Seeds and the first merge commit separately. If a seeded first CDC run fails
during the merge, drop the target before retrying: a retry sees an existing
table, so only insert rows land, and update rows for unseen keys are skipped.

A dimension target can't be combined with `load.mode: cdc`: the config load
fails, since the dimension merge ignores the operation column.

## Pre-computed Keys

Some dimensions arrive with their key already encoded, such as a calendar
dimension whose `date_id` is `20240229`. Hashing it would throw the encoding
away. Two strategies keep it:

- `copy` adopts one column's value as a new key column. The source column
  stays, so use it when both should be kept. The value has the type the
  target stores the source column as; `output: string` casts it to text:

    ```yaml
    dimension:
      business_key: [date_id]
      surrogate_key:
        name: date_sk
        algorithm: copy        # columns default to business_key
    ```

- `none` says the key column already exists and is used as-is; the engine
  generates nothing. `name` is the existing column, and `columns` is not
  allowed. It is only valid on a dimension's `surrogate_key`, and a run whose
  data lacks the column fails with [`E125`](../reference/diagnostics.md#e125):

    ```yaml
    steps:
      - rename:
          columns: {key_v1: customer_key}
    target:
      dimension:
        business_key: [customer_nbr]
        surrogate_key:
          name: customer_key
          algorithm: none
    ```

    Because the column is your data, the target's [`drift`](schema-drift.md) settings apply
    to it as they do to any other column.

`copy` is not a rename. For a pre-existing key with a poor name, rename it in
a pipeline step and declare it with `none`, as above.

`none` can't be combined with `seed_system_members`: the key column belongs
to your data, so the engine won't write sentinel keys such as `-1` into it.
Seed such rows with [general seed rows](#general-seed-rows) instead.

A `copy` or `concat` key is NULL when its input is. The delete and soft-delete
protection of system members compares keys null-safely, so a row whose key is
NULL is never protected by accident.

## Additional Keys

Generate further key columns alongside the surrogate key, such as a durable
entity key next to a version key. The map key is the output column, unless the
entry sets `name`:

```yaml
dimension:
  business_key: [customer_id]
  surrogate_key:
    name: _sk_version
    columns: [customer_id, name, email]
  additional_keys:
    _sk_entity: {}               # columns default to business_key
    region_code:
      columns: [country, region]
      algorithm: concat
      separator: "-"
```

Each entry takes any strategy except `none`: a hash algorithm, `concat`
(two or more columns joined with a `separator`), or `copy`. `concat` writes
each value the way the canonical encoding renders it, whatever the
`hash_encoding`: strings as they are, timestamps as microseconds since the
epoch, decimals without trailing zeros, binary as hex. Format a date or
timestamp in a pipeline step first if the key should hold readable text. See
[keys.surrogate_key](../reference/yaml-schema/thread.md#keyssurrogate_key) for
every field. A fact thread declares the same map under `keys.additional_keys`,
one entry per referenced dimension.

!!! info "Additional keys or change detection?"
    Both hash named sets of columns, but they do different jobs. Additional
    keys are stored key columns and change nothing about how rows merge.
    Change-detection groups carry `on_change` and decide whether a row is
    versioned, overwritten or left alone. If it affects how rows merge, it is
    change detection; if it is just a column, it is an additional key.

## Key Hash Encoding

Surrogate keys, additional keys and change-detection hashes are computed over
an encoding of the input values, chosen by `hash_encoding` on the dimension
(or on a thread's `keys`):

- `canonical` (default): two different sets of values never give the same
  hash input. NULL never hashes like any text, a `|` inside a value can't
  make two keys collide, and values don't depend on the session time zone or
  a decimal's declared scale.
- `legacy`: the 1.x encoding, byte for byte. Values are joined with `|` and
  NULL becomes the text `__NULL__`, so `('a|b', 'c')` and `('a', 'b|c')` share
  a key, and timestamps follow the session time zone.

`concat`, `copy` and `none` compute no hash, so `hash_encoding` doesn't change
their values.

The two encodings never produce the same values. A table must stay on the
encoding its keys were written with: new rows keyed with the other one would
not match the stored keys, and a history-tracking dimension would version
every row. Migrating a 1.x project sets `hash_encoding: legacy` on every block
that hashes ([migration rule 13](../reference/migration-rules.md#13-pin-the-legacy-hash-encoding)).
A config written for a 2.0 preview that writes an existing table needs the
same line.

To move a table to `canonical`, rebuild it, or re-key its rows and every
foreign key that refers to them, in one change. If a run wrote with the wrong
encoding, restore the table to the version before the run (Delta
`RESTORE TABLE ... TO VERSION AS OF`) and run again with the right setting.
Each thread's telemetry records the encoding it used (`hash_encoding`) and how
each key column was derived (`key_strategies`); see
[Observability](observability.md).

### The type a key is made from

A key is made from the value the target stores, not from the type the source sends. If the
target's `id` is a `double`, the integer `1` and the double `1.0` give the same key, so a
source that changes type still finds its stored rows. Change-detection hashes follow the
same rule: a value that only arrives in another type is not a change.

For each input, weevr uses the type of:

1. The target column with the input's own name, including a `type:` that `target.columns`
   gives it. That `type:` counts from the first load, and so does the type of a `default:`
   (an integer column with `default: 0.0` is a `double`). A column that `target.columns`
   computes from something else, such as `trim(id)`, doesn't count.
2. Otherwise, the first column in `target.columns` that only renames the input
   (`customer_id: {expr: id}`). A renamed column that also sets a `type:` holds another value,
   so it doesn't count.

An input that no target column stores keeps the type it arrives in. A thread in
`load.mode: cdc` skips `target.columns`, so only the first rule applies there, without a
`type:`.

Under `drift.data_type: set_null`, `quarantine` or `discard_row`, a value its column can't
hold never gets the key of a value it can: `1.5` in an `int` column doesn't get the key
of `1`. A key with `algorithm: copy` becomes null, or is rejected, with its column, unless it
has `output: string`.

Keys that are meant to join must be made from the same type in both tables. A dimension
that stores `customer_id` as a `bigint` and a fact that stores it as a `string` can give one
customer two keys.

### When stored keys came from another type

A table can hold keys made from another type than its columns have, for example when an
earlier version filled a `double` column from an `int` source. When an input's type differs
from its column's, weevr first makes up to 100 stored keys again. If they came from the other
type, the thread stops with [`E136`](../reference/diagnostics.md#e136) before it writes to
the target. Some old keys can't be made again: a `type:` can drop detail, and text can write one
number in several ways (`01`, `1`). There, the thread also stops when none of the sampled keys
matches the target's type.

These cases aren't caught:

- **A thread that overwrites its table**, which is the default write mode outside dimensions. It
  keeps no stored rows, so it isn't checked. Its keys change on the next run, so rebuild the
  tables that refer to them, or keep the old keys as shown below.
- **A key with an input that no target column stores.** Its old value can't be read back. If
  another input of that key has a type that differs from its target column's, rows can get
  second keys without an error. Before you upgrade, compare the types of such a key's inputs
  with the target's, and keep the stored keys if they differ.
- **A table that already holds keys of both types.** Because the check is a sample, it can pass.
- **Text or a `type:` that changes only some values.** If some of the sampled keys match the
  target's type and none can be traced to the other type, the thread loads. `1` can then get a
  second row beside `01`, and so can `1.2345` when `type: decimal(10,2)` rounds it but most of
  the stored values had two decimal places.
- **A map whose keys have another type** than the column's map keys, unless a `type:` drops
  detail there.

**Keep the stored keys.** This works for every thread. Cast the input to its old type under a new
name, make the key from that column, and leave the column out of the target:

```yaml
steps:
  - derive:
      columns:
        id_key: "cast(id as int)"
target:
  path: Tables/dim_customer
  columns:
    id_key:
      discard: true
  dimension:
    business_key: [id]
    surrogate_key:
      name: customer_sk
      columns: [id_key]
```

In a thread with `load.mode: cdc`, the default `drift.columns: discard` leaves the column
out. With `add`, the table gains the column. With `abort`, set `discard` first.

With `drift.data_type: widen`, a table whose key input isn't stored widens whole numbers only
(see [Widening](schema-drift.md#widening)).

**Rebuild the table.** This works only for a full load that isn't a dimension: run it once with
`write.mode: overwrite`. The keys change, so rebuild every table that refers to them too.

## SCD Column Customization

Override default column names and date boundaries.

Defaults when omitted:

- `columns.valid_from`: `_valid_from`
- `columns.valid_to`: `_valid_to`
- `columns.is_current`: `_is_current`
- `dates.min`: `1970-01-01` (`valid_from` of system members only; an entity's
  first version starts at the time of the run that loads it)
- `dates.max`: `9999-12-31` (current row `valid_to`)

```yaml
dimension:
  columns:
    valid_from: effective_start
    valid_to: effective_end
    is_current: is_active
  dates:
    min: "1900-01-01"
    max: "9999-12-31"
```

## Write Overrides

The `write:` block can override non-dimension merge behaviors:

```yaml
write:
  on_no_match_source: soft_delete
  soft_delete_column: _is_deleted
  soft_delete_value: true  # default; boolean
```

On versioned dimensions (`track_history: true`), `hard_delete` and `soft_delete`
apply to the **current row only**. Closed history rows are never deleted and
never re-stamped — an entity that disappears from the source keeps its full
version history; only its current row is removed or flagged. Seeded system
members are always excluded from both actions.
Neither can be combined with a validation rule that quarantines rows; see
[Not with deletes](../how-to/add-validation-rules.md#not-with-deletes).

When an extract covers only a part of the dimension, such as one tenant, add a
[scope](../concepts/execution-modes.md#limit-a-write-to-a-part-of-the-table), so that
members of other tenants are neither deleted nor flagged:

```yaml
write:
  on_no_match_source: soft_delete
  soft_delete_column: _is_deleted
  scope:
    columns: [tenant_id]
```

The engine manages the soft-delete column: it creates it on the first
write (and adds it to a target written without it), sets
`soft_delete_value` on rows that leave the source, and writes
`soft_delete_active_value` on rows it inserts or brings back (null when
that is unset). The source doesn't need to carry the column.

An entity that comes back after it left the source is current again:

- On a versioned dimension, it gets a new current version. After `hard_delete`,
  the new version follows its closed history; after `soft_delete`, the
  flagged row is closed at that run's time and the new version is active.
- On a standard dimension, a deleted entity is inserted again and a
  soft-deleted one is unflagged in place.

Both need a full load (`load.mode: full`, or no `load` block): they act on
every entity missing from the batch, so an incremental batch would remove or
flag every entity outside it. Other load modes fail at config load.

Forbidden fields when `dimension:` is present:

- `write.match_keys` — derived from `business_key`
- `write.on_match` — derived from change detection
- `write.update_when` and `write.update_rules` — the change-detection groups decide when a row
  is updated and what happens to each column
- `write.mode` — dimension targets always merge
- `keys.business_key` — declared in `dimension:`
- `keys.surrogate_key` — declared in `dimension:`
- `keys.change_detection` — declared in `dimension:`
- `keys.additional_keys` — declared in `dimension:`
- `keys.hash_encoding` — declared in `dimension:`

Setting any of them on a dimension thread fails the config load, with an
error naming the field and the thread's file. The check applies to what
the thread declares itself: `write:` or `keys:` defaults inherited from a
loom or weave don't trip it, since they don't apply to dimension targets.

## SCD Type Mapping

| Traditional Type | weevr Configuration |
|-----------------|---------------------|
| Type 0 | `on_change: static` |
| Type 1 | `track_history: false` |
| Type 2 | `track_history: true`, `on_change: version` |
| Type 3 | `previous_columns` mapping |
| Type 6 | Named groups with mixed `on_change` values |

## Performance

Versioned merges always read the target filtered to
`is_current = true`: change detection and row closing operate on
current rows only, so history depth never affects merge cost.

For dimensions with 100M+ entities, cluster the table by its business
key with [`storage.cluster_by`](table-storage.md), and run `OPTIMIZE`
on a schedule.
