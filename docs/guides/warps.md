# Warps

Warps are typed configuration files (`.warp`) that declare the
intended shape of a target table. They enable contract validation,
pre-initialization, stub columns, and documentation independent of
pipeline execution.

## When to use warps

| Scenario | How warps help |
|----------|----------------|
| Prevent accidental type changes | Enforcement catches mismatches |
| Seed an empty table before first run | Pre-initialization from warp |
| Document the expected schema | Human and machine-readable contract |
| Track schema evolution | Auto-generation captures drift columns |
| Add columns not in the pipeline | Warp-only columns appended at write |

## Warp file structure

A `.warp` file is a YAML document with `config_version: "2.0"` and
a list of column declarations.

```yaml
kind: warp
config_version: "2.0"
description: "Customer dimension schema contract"

columns:
  - name: customer_sk
    type: bigint
    nullable: false
    description: "Surrogate key"
  - name: customer_id
    type: string
    nullable: false
  - name: customer_name
    type: string
  - name: email
    type: string
    default: "unknown"

keys:
  surrogate: customer_sk
  business:
    - customer_id
```

### Column fields

| Field | Required | Default | Description |
|-------|----------|---------|-------------|
| `name` | Yes | — | Column name in the target table |
| `type` | Yes | — | Spark SQL type string |
| `nullable` | No | `true` | Whether the column allows nulls |
| `default` | No | `null` | Default value for warp-only append. One that can't be cast to `type` stops the thread ([`E138`](../reference/diagnostics.md#e138)) |
| `description` | No | — | Human-readable column description |
| `discovered` | No | `false` | Set on columns added by `drift.columns: add` |
| `widened` | No | `false` | Set on columns whose type `drift.data_type: widen` changed |

### Top-level fields

| Field | Required | Default | Description |
|-------|----------|---------|-------------|
| `kind` | Yes | — | Document kind: `warp` |
| `config_version` | Yes | — | Schema version (`"2.0"`) |
| `description` | No | — | Human-readable description of the contract |
| `columns` | Yes | — | Column declarations (see above) |
| `keys` | No | — | Surrogate and business key metadata (see below) |
| `auto_generated` | No | `false` | Set to `true` on warps weevr generates from pipeline output |

### Keys section

The `keys` section is documentation metadata. It identifies
surrogate and business keys for downstream tooling and plan
output. Keys are not enforced at runtime.

## Discovery

weevr resolves a thread's warp when the config is loaded, from the
thread file's directory and the project root. A thread pulled in by a
weave or loom uses its own file's directory; an inline thread uses the
directory of the file that defines it. This works the same whichever
[source](../reference/api/config.md#config-sources) holds the project
(a local folder, OneLake, or an in-memory item definition), and for
every target kind (alias, path, `abfss://` path, or connection).

1. **Explicit reference** — set `target.warp` to the warp file
   name (with or without `.warp` extension). Searched in the
   thread file's directory first, then the project root. A name
   containing `/` resolves relative to the project root. A missing
   file fails the config load, naming the locations searched.
2. **Auto-discovery** — when `target.warp` is not set, weevr
   looks for `<target name>.warp` in the thread file's directory,
   then the project root. The target name is the alias's last dot
   segment, the path's last segment, or the connection target's
   `table`. Nothing found means no warp — not an error.
3. **Opt-out** — set `target.warp: false` to disable discovery.

```yaml
# Explicit reference
target:
  alias: gold.dim_customer
  warp: dim_customer

# Auto-discovery (finds dim_customer.warp automatically)
target:
  alias: gold.dim_customer

# Opt-out
target:
  alias: gold.dim_customer
  warp: false
```

!!! note "Threads built in code"
    A `Thread` constructed directly and passed to `execute_thread`,
    without the config loader, has no thread file or project root. For
    such threads an explicit `target.warp` is looked up beside the
    target path, no auto-discovery happens, and `warp_mode: auto` writes
    beside a local path target only (alias and remote targets are skipped
    with a warning). Load configs through `Context` or `load_config` to
    get the resolution above.

### Which warp each thread uses

Plan and validate runs show the warp each thread resolved to. The
summary gains a `Warps:` section, with `explicit` for a warp named by
`target.warp`, `auto` for one discovered by the target's name, and
`none` for no warp:

```text
Warps:
  dim_customer: auto dim_customer.warp
  fact_orders: explicit warps/fact_orders.warp
  stg_orders: none
```

The same data is on `RunResult.warp_uses`, a mapping from thread name
to a `WarpUse` (`how`, `file`), or `None` for a thread with no warp.

### Unused warp files

A validate run warns `C315 orphan-warp` for each `.warp` file in the
project that no thread can use: it matches no target's name and no
`target.warp` names it. Such a file is usually a typo or a leftover
from a renamed target, and the thread it was meant for silently runs
without a contract. The check reads every config document in the
project, not only the one being validated, so a warp used by another
loom is not reported.

A target name built from `${...}` can't be matched without resolving
params, so a warp written for such a target is reported too; name it
from the thread's `target.warp` to clear the warning.

It runs by default for local and in-memory projects. For a remote
project (such as one in OneLake) each read is a network call, so it is skipped with a note; pass
`orphan_warps=True` to `Context.run()` (or `--orphan-warps` on the
[command line](../reference/api/context.md#command-line)) to run it
anyway, or `orphan_warps=False` to turn it off.

## Enforcement

Warp enforcement validates the pipeline output against the warp
contract. `on_warp_violation` decides what a violation does:

| Action | Behavior |
|------|----------|
| `warn` (default) | Log findings, continue execution |
| `abort` | Stop the thread on any violation |
| `ignore` | Skip the check |

Set it on the target or cascade from defaults:

```yaml
target:
  alias: gold.dim_customer
  on_warp_violation: abort

# Or cascade from loom/weave defaults
defaults:
  target:
    on_warp_violation: warn
```

### Findings

Enforcement checks three categories:

- **Missing columns** — warp declares a column not in the output
- **Type mismatches** — output column type differs from warp
- **Nullable violations** — nulls in a non-nullable warp column

All findings are reported together (no short-circuit). In
`abort` mode, all findings are included in the error.

## Effective warp

The effective warp merges three column sets:

1. **Declared** — columns from the warp file
2. **Warp-only** — warp columns absent from pipeline output
   (appended with default or null)
3. **Engine** — audit, SCD, and soft-delete columns managed by
   the engine

Warp-only columns are appended after enforcement, before write.
Engine columns are excluded from enforcement checks.

## Auto-generation

Set `warp_mode: auto` to write or update the `.warp` file after
each successful run. The generated file includes `auto_generated:
true` as a marker.

- If the thread loaded a warp (explicitly or by discovery), that file
  is rewritten in place — including a hand-written warp you
  referenced.
- Otherwise weevr writes `<target name>.warp` in the thread file's
  directory, where the next run discovers it.
- Only a local project folder can be written to. A thread with
  `warp_mode: auto` in a project loaded from a remote source (such as
  OneLake) or from memory fails the load with `C493 auto-warp-read-only-source`, so no run
  quietly drops the warp it was asked to write. Run such a project from
  a local folder to generate its warps, or remove `warp_mode: auto`;
  `drift.columns: add` doesn't need it.

```yaml
target:
  alias: gold.dim_customer
  warp_mode: auto
```

When combined with `drift.columns: add`, new pipeline columns
are marked with `discovered: true` in the generated warp. With
`drift.data_type: widen`, a column that grew is marked with
`widened: true`. Markers, defaults and descriptions already in the
warp are kept.

## Pre-initialization

Set `warp_init: true` to create the Delta table from the
effective warp before the first pipeline run. Requires a warp.

```yaml
target:
  alias: gold.dim_customer
  warp: dim_customer
  warp_init: true
```

The table gets the target's `partition_by` and
[storage settings](table-storage.md), and the warp has to declare the
columns they name. Pre-initialization is a no-op if
the table already exists.

For dimension targets, SCD columns (effective date, current flag,
etc.) are engine-managed and not known at pre-init time. Declare
them in the warp if using `warp_init` with dimension targets.

## Variant columns

A warp can declare a column as `variant`, like any other type. In Fabric, Direct Lake
can't load such a table, so the load warns with [`C495`](../reference/diagnostics.md#c495)
unless the target sets `allow_variant: true`. See
[Variant columns in a table](semi-structured-data.md#variant-columns-in-a-table).

With `warp_init` and `drift.columns: add`, a `variant` column that the output has and the
warp doesn't list is added to the table the run has just created. If that run fails, the
empty table stays, and the next run stops with
[`E143`](../reference/diagnostics.md#e143) as for any existing table.

## Configuration reference

| Key | Level | Default | Description |
|-----|-------|---------|-------------|
| `target.warp` | Thread | `null` | Warp reference or opt-out |
| `target.warp_mode` | Thread | `null` | `auto` for auto-gen |
| `target.warp_init` | Thread | `false` | Pre-init from warp |
| `target.on_warp_violation` | Cascadable | `warn` | Enforcement mode |
| `target.allow_variant` | Cascadable | `false` | Whether `variant` columns are intended |

See [Schema Drift](schema-drift.md) for the `target.drift` settings, and
[how they use a warp](schema-drift.md#with-a-warp).
