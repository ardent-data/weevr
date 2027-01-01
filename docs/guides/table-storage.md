# Table Storage

`target.storage` sets how the target's Delta table is laid out and maintained: its
clustering, deletion vectors and other table properties. weevr applies it when it
creates the table, and tells you when an existing table differs.

```yaml
target:
  alias: gold.fact_orders
  storage:
    cluster_by: [region, order_date]
    deletion_vectors: false
    optimize_write: true
    properties:
      delta.logRetentionDuration: interval 60 days
```

There are no defaults. A setting you leave out is left to Fabric, and weevr neither
writes nor checks it.

## Settings

| Setting | Delta table property | What it does |
|---------|----------------------|--------------|
| `cluster_by` | none (liquid clustering) | Columns to cluster the table by, in order |
| `deletion_vectors` | `delta.enableDeletionVectors` | Marks deleted rows instead of rewriting their files |
| `optimize_write` | `delta.autoOptimize.optimizeWrite` | Writes fewer, larger files |
| `auto_compact` | `delta.autoOptimize.autoCompact` | Compacts small files after a write |
| `v_order` | `delta.parquet.vorder.enabled` | Writes files in V-Order |
| `properties` | the names you give | Any other table property |
| `reconcile` | none | Alters an existing table to match; `false` unless set |

- **One spelling per setting.** A property that has its own setting isn't allowed in
  `properties` ([`C404`](../reference/diagnostics.md#c404)): use `deletion_vectors`, not
  `delta.enableDeletionVectors`.
- **Cluster or partition, not both.** `cluster_by` with `partition_by` fails the load
  ([`C402`](../reference/diagnostics.md#c402)).
- **Column names.** For a field inside a struct, give its path, such as
  `address.region`. Delta clusters by four columns at most, and only by columns it keeps
  statistics for: by default, the table's first 32.
- **Protocol versions.** Don't set `delta.minReaderVersion` or `delta.minWriterVersion`
  (`C404`). Delta raises them itself for the features a table uses.
- **V-Order.** A Spark session or resource profile that turns V-Order on wins over
  `v_order: false`.

## Setting it for a whole project

Each setting is inherited on its own through `defaults.target.storage` in `weevr.yaml`, a
loom or a weave, and `properties` by name. The nearest one that sets it wins, and the
thread's own `target` beats them all:

```yaml
# weevr.yaml
defaults:
  target:
    storage:
      deletion_vectors: false
      properties:
        delta.logRetentionDuration: interval 60 days
```

A thread that adds `cluster_by` keeps `deletion_vectors: false`. A null counts as not
set, so it doesn't hide an inherited value, and neither does an empty `storage:`.
`cluster_by` names one table's columns, so it can't be set in `defaults`. A plan shows the
settings in force and the file each one came from.

## New tables

Every kind of target gets its settings when weevr creates it: standard and CDC targets,
dimensions, and tables created by seeds or `warp_init`. `partition_by` works for all of
them too.

The first commit holds the rows and the `delta.*` properties. Clustering, and properties
outside `delta.*`, follow in commits of their own. If one of those fails, the thread fails
but the rows are there, and the next run reports the setting as missing. An append without
a watermark adds the same rows again when you rerun it, so fix the setting and delete the
table or its rows first.

## Existing tables

Before each write, weevr compares the table with the settings you declared. It reports each
difference as a warning ([`S202`](../reference/diagnostics.md#s202)), with both values and
the statement that changes it. Validate mode reports the same. If the table's settings can't
be read, that is a warning too ([`S204`](../reference/diagnostics.md#s204)), and the write
goes ahead.

With `reconcile: true`, weevr alters the table to match before it writes, and reports each
change ([`S203`](../reference/diagnostics.md#s203)):

- Only settings you declared are changed. Removing one from the config leaves the table as
  it is.
- If Delta rejects a change, the thread stops before the write.
- A partitioned table can't be clustered in place. Create it again instead.
- A clustering column has to exist in the table first. Changes are made before the write, so
  a column that `drift.columns: add` would add in the same run isn't there yet. Let one run
  add it, then declare it in `cluster_by`.

!!! warning "Shared tables"
    `reconcile` is inherited like the other settings. One line in `weevr.yaml` lets weevr
    alter every target in the project that declares storage settings. Set
    `reconcile: false` on a target whose table other tools manage.

### Type widening

`drift.data_type: widen` declares type widening for the table, as if
`delta.enableTypeWidening: true` were in `properties`. It is on in new tables, and an existing
table without it gets a warning of its own ([`S205`](../reference/diagnostics.md#s205)), or is
altered with `reconcile: true`. See [Widening](schema-drift.md#widening).

### Overwrites

A full overwrite keeps the clustering the table has, whatever the target declares. To
change it, use `reconcile: true` or run the statement from the warning.

An overwrite with a
[scope](../concepts/execution-modes.md#limit-a-write-to-a-part-of-the-table) keeps the
layout too. It rewrites the files that hold rows of the scope, so cluster or partition
the table by the scope's columns.

## Files change with `OPTIMIZE`

Settings affect files written from then on. Existing files keep their layout until
`OPTIMIZE` rewrites them, and clustering takes full effect only then.

weevr doesn't run `OPTIMIZE`. Decide who does for each lakehouse, and schedule it: the
Lakehouse Maintenance activity in a pipeline, or a notebook that runs
`OPTIMIZE gold.fact_orders`.

## Deletion vectors and merges

A merge updates only the rows that change (see
[When a matched row is updated](../concepts/execution-modes.md#when-a-matched-row-is-updated)).
What that saves depends on deletion vectors:

| Deletion vectors | A few rows change | Nothing changes |
|---|---|---|
| On (the default in Runtime 2.0) | One small file with those rows | No commit |
| Off | Every file with a matched row is rewritten | Open-source Delta rewrites the files all the same; Fabric Runtime 2.0 made no commit when tested |

Turn them on for a table that is merged into, unless a reader can't take them.

## Who can read the table

Tables that Runtime 2.0 creates have deletion vectors on, which sets their Delta protocol to
reader version 3 and writer version 7. Fabric's own engines read them, but older Delta
readers outside Fabric can't. Set `deletion_vectors: false` before the first load if such a
reader needs the table. Turning it off later changes the property, but the table's protocol
stays as it is.

## Change data feed

To let another process read a table's changes, such as a CDC thread or a materialized lake
view, turn on its change data feed with a property:

```yaml
target:
  storage:
    properties:
      delta.enableChangeDataFeed: true
```

Changes are recorded from the commit that turns it on. For an existing table, add
`reconcile: true`, or run the statement from the warning.
