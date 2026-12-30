# Connections

Connections let you declare a Fabric lakehouse once by name and reference it
from sources, targets, and exports throughout a thread. Instead of embedding
workspace and lakehouse GUIDs — or hardcoded `abfss://` paths — in every
source and target block, you define the connection in one place and refer to
it by a short name.

## When to use connections

| Pattern | Use this |
|---------|----------|
| A table in the attached lakehouse, by table name | `table:` alone (the `default` connection) |
| Single-lakehouse thread, tables registered in the metastore | `alias:` |
| Single-lakehouse thread, raw OneLake path | `alias:` for Delta sources, `path:` for targets and file sources |
| Reading from or writing to a different workspace or lakehouse | `connections:` |
| Multiple threads sharing the same remote lakehouse | `connections:` at project, loom, or weave level |
| Connections shared by every loom in the project | `connections:` in `weevr.yaml` |
| Portability across environments without changing GUIDs | `connections:` with `${fabric.*}` |

## Connection block structure

Connections are declared in a `connections:` map at the thread, weave, loom,
or project (`weevr.yaml`) level. Each key is a logical name; the value is a connection object.

```yaml
connections:
  staging:
    type: onelake
    workspace: "a1b2c3d4-0000-0000-0000-111111111111"
    lakehouse: "e5f6a7b8-0000-0000-0000-222222222222"
    default_schema: staging
```

### Connection fields

| Field | Required | Description |
|-------|----------|-------------|
| `type` | Yes | Connection type. Only `onelake` is supported. |
| `workspace` | Yes | Workspace name or GUID. |
| `lakehouse` | Yes | Lakehouse name or GUID. |
| `default_schema` | No | Default schema for tables in this connection. |

Every field accepts a literal, `${param.x}`, `${param.x:-fallback}` or `${fabric.*}`
(see [The environment seam](#project-connections-and-the-environment-seam)).

Once declared, a connection is referenced from a source or target using
`connection: <name>` together with `table: <table_name>`.

## Names or GUIDs

`workspace` and `lakehouse` take either a name or a GUID, from a literal or
through a param:

- Give both as names or both as GUIDs. OneLake rejects a path that pairs a
  workspace GUID with a lakehouse name, or the other way round; weevr reports
  that at load (`R207`).
- A value shaped like a GUID (`8-4-4-4-12` hex digits) is used as is.
- A lakehouse given by name resolves to its OneLake item, `<name>.Lakehouse`;
  weevr adds the suffix unless the name already ends with it.
- A workspace name is used as is.

```yaml
connections:
  sales:
    type: onelake
    workspace: Sales-Prod            # resolves to abfss://Sales-Prod@onelake.../SalesLake.Lakehouse
    lakehouse: SalesLake
```

OneLake looks names up when the path is used; weevr calls no Fabric API to
resolve them. A rename breaks a name reference, so where a reference must
survive renames, pass the GUIDs through params. Names with unusual characters
are yours to test.

Notebooks and data often live in different workspaces, so a connection states
its workspace. `${fabric.workspace_id}` with `${fabric.lakehouse_id}` (both
GUIDs) names the session's own workspace and lakehouse.

## The `default` connection

Every run has a connection named `default`: the lakehouse attached to the
session. Without an attached lakehouse, the `workspace` and `lakehouse`
passed to `Context` take its place. A source, target, export or Delta
column set that gives `table:` without `connection:` uses it:

```yaml
sources:
  orders:
    table: orders           # the attached lakehouse's orders table
    schema: raw

target:
  table: fact_orders        # same as connection: default
```

Declaring a connection named `default` at any tier replaces the session's,
like any other name. With neither an attached lakehouse, `Context`
arguments nor a declaration, using it fails with `R203`.

## How sources and targets address a table

| Form | Resolves through | Read and write | Canonical use |
|------|------------------|----------------|---------------|
| `alias: schema.table` | The Spark catalog of the session | `spark.table` / `saveAsTable` | Tables registered in the attached lakehouse |
| `path:` (relative, `Tables/...`, `Files/...`) | Spark, against the attached lakehouse | Path read / write | Files and folders in the attached lakehouse |
| `path: /lakehouse/default/...` | The session's mounted lakehouse, as `abfss://` | Path read / write | Avoid; use `table:` or a relative path |
| `connection:` + `table:` | The named connection | `abfss://` path read / write | Any lakehouse, any workspace |
| `table:` alone | The `default` connection | `abfss://` path read / write | A table in the attached lakehouse, by name |

`alias:` and relative `path:` don't go through `default`: Spark resolves them
itself, so a `default` you declare doesn't move them. A `/lakehouse/...` mount
path always means the session's mounted lakehouse; a `default` you declare
doesn't move it either. Targets and exports given a mount path warn at load
(`R206`): weevr 1.x could not write them (OneLake rejected the path), so a config
may carry one that never ran.

## Project connections and the environment seam

Connections declared in `weevr.yaml` apply to every loom, weave, and thread in
the project. A connection of the same name declared lower down shadows the
project's; the nearest declaration wins. Loom and weave lookups see project
connections too, and `run_store.connection` is resolved against the
connections in `weevr.yaml` when the loaded config doesn't declare that name.

The project's `params:` are the seam between environments. The project
declares the connection once, and each environment supplies the values that
differ. The invoker supplies runtime params; weevr reads no Variable Library
itself, so a Notebook or pipeline that wants Variable Library values fetches
them and passes them in (`Context(params=...)`). A Notebook scheduled under a
service principal can't read a Variable Library through `notebookutils`; pass
the values from a pipeline instead.

A connection field resolves where the connection is declared, with that
scope's bindings: a runtime param beats the declared default, and a
`${param.x:-fallback}` applies only when nothing binds `x`. A param pinned on
an entry below the declaring tier doesn't change the connection (`P122`); to
specialize it for one weave or thread, declare a connection of the same name
there.

```text
# weevr.yaml
kind: project
config_version: "2.0"
id: 8f9d2c4e-5b1a-4c7e-9a36-2d4f8e1b7c05
name: sales

params:
  curated_workspace_id:
    name: curated_workspace_id
    type: string
    required: true
  env:
    name: env
    type: string
    default: dev

connections:
  curated:
    type: onelake
    workspace: "${param.curated_workspace_id}"
    lakehouse: "curated_${param.env}"
```

`${param.x}` in a project connection resolves with the project-scope
bindings: runtime values over the project's declared defaults. A required
project param with no value fails every load in the project (`P101`), not just
loads that use the connection. See the [Params guide](params.md) for binding
rules.

## Cross-lakehouse example

A common pattern is reading from a raw lakehouse and writing to a curated one
in a different workspace.

```yaml
connections:
  raw_lh:
    type: onelake
    workspace: "aaaaaaaa-0000-0000-0000-000000000001"
    lakehouse: "bbbbbbbb-0000-0000-0000-000000000002"
    default_schema: raw

  curated_lh:
    type: onelake
    workspace: "cccccccc-0000-0000-0000-000000000003"
    lakehouse: "dddddddd-0000-0000-0000-000000000004"
    default_schema: curated

sources:
  orders:
    connection: raw_lh
    table: orders

  customers:
    connection: raw_lh
    table: customers

target:
  connection: curated_lh
  table: fact_orders
```

The engine constructs the `abfss://` path for each source and target at
execution time from the workspace, lakehouse, schema, and table name.

## Auto-detection with `${fabric.*}`

When all lakehouses are within the current Fabric session's workspace, you
can use `${fabric.workspace_id}` and `${fabric.lakehouse_id}` rather than
hardcoding GUIDs. `Context` reads these values from the active Spark
session when it loads the config. Runtime params never supply them; for
loading outside Fabric, see [Params: Fabric values](params.md#fabric-values).

```yaml
connections:
  current:
    type: onelake
    workspace: "${fabric.workspace_id}"
    lakehouse: "${fabric.lakehouse_id}"

sources:
  orders:
    connection: current
    table: raw_orders

target:
  connection: current
  table: fact_orders
```

This pattern makes threads portable: the same YAML file runs correctly in
development, test, and production workspaces without modification.

Available `${fabric.*}` variables:

| Variable | Description |
|----------|-------------|
| `${fabric.workspace_id}` | GUID of the current Fabric workspace |
| `${fabric.lakehouse_id}` | GUID of the active lakehouse in the session |
| `${fabric.workspace_name}` | Display name of the current workspace |

## Schema overrides

`default_schema` on a connection applies to all tables unless overridden.
Use `schema:` on a source or target to use a different schema for that
specific table.

```yaml
connections:
  archive:
    type: onelake
    workspace: "aaaaaaaa-0000-0000-0000-000000000001"
    lakehouse: "bbbbbbbb-0000-0000-0000-000000000002"
    default_schema: current_year

sources:
  transactions:
    connection: archive
    table: transactions         # resolves to current_year.transactions

  historical:
    connection: archive
    schema: prior_year          # overrides default_schema
    table: transactions         # resolves to prior_year.transactions
```

The `schema:` field on a source or target always takes precedence over
`default_schema` on the connection.

## Checks and where values come from

Connection names are checked when the config loads, before any data is read
and without a Spark session:

| Code | When |
|------|------|
| `R201` | A source, target, export, lookup or column set names a connection its scope doesn't declare. |
| `R202` | A thread loaded on its own names a connection that only a weave or loom could declare (warning). |
| `R203` | `default` is used with no attached lakehouse, `Context` arguments or declaration. |
| `R205` | `validate` can't check a `default` reference without an attached lakehouse (info). |
| `R206` | A target or export path is a `/lakehouse/` mount path (warning). |
| `R207` | A connection's workspace and lakehouse mix a name and a GUID. |

The load's own checks (all but `R203` and `R205`) give the file, pointer and
line to fix. `R201`, `R202` and `R206` point at the reference or path; one that
came from a `defaults:` block is reported in that block. `R207` points at the
connection's declaration, and its message names the first place that uses it.

`validate` and `plan` results list each connection the config uses: the tier
and file that declare it, and for each field whether its value is a literal,
a param (with the param's source), `${fabric.*}`, or the session's.
`result.summary()` prints it, and the plan view shows it as a table.

To read the same list without Spark, load the config and use the document's
`connection_bindings`:

```python
from pathlib import Path

from weevr.config import load_resolved

project = Path("project.weevr")
loaded = load_resolved(project / "nightly.loom", project_root=project)

for binding in loaded.document.connection_bindings:
    print(binding.name, binding.tier, binding.file)
    for field, bound in binding.fields.items():
        print("  ", field, bound.kind, bound.params, bound.value)
```

`kind` is `literal`, `param`, `fabric` or `session`. A value that only a
session supplies is `None`.

## Platform notes

- **OneLake security.** Admin, Member and Contributor roles bypass it.
  weevr neither enforces nor honours OneLake security; run writes as an
  identity whose targets aren't restricted.
- **Outbound access protection.** In a workspace with it on, reading a
  lakehouse in another workspace needs a managed private endpoint to it.
- **Shortcuts and mirrored tables.** A connection to a lakehouse reads
  shortcut tables like any other; point it at the lakehouse that holds the
  shortcut. Mirrored tables are read-only, and writing through a shortcut
  is untested.

## Source, target, and export references

Connections work the same way in sources, the primary target, and exports. A
connection always resolves to a full `abfss://` path, so it doesn't depend on the
attached lakehouse or the working directory. For how a plain relative `path` or
`alias` resolves instead, see
[How relative locations resolve](../reference/yaml-schema/thread.md#how-relative-locations-resolve).

**Source:**

```yaml
sources:
  products:
    connection: staging
    table: raw_products
```

**Target:**

```yaml
target:
  connection: curated_lh
  table: dim_products
```

**Export (delta type only):**

```yaml
exports:
  - name: compliance_copy
    type: delta
    connection: archive
    table: fact_orders_archive
```

!!! note "Export connections"
    The `connection` field on exports, and `table:` alone, are only valid when
    `type: delta`.
    Parquet, CSV, JSON, and ORC exports use `path:` instead.

## Cascade and override

Connections cascade from project to loom to weave to thread, the nearest
declaration winning. Define shared connections in `weevr.yaml` or at the loom
level to make them available everywhere; override at the thread
level when a specific thread needs a different endpoint.

```yaml
# loom.loom
connections:
  shared_raw:
    type: onelake
    workspace: "${fabric.workspace_id}"
    lakehouse: "bbbbbbbb-0000-0000-0000-000000000002"
```

```yaml
# my_thread.thread — override shared_raw with a different lakehouse
connections:
  shared_raw:
    type: onelake
    workspace: "${fabric.workspace_id}"
    lakehouse: "eeeeeeee-0000-0000-0000-000000000005"
    default_schema: overridden
```

The most specific level always wins. A thread-level connection with the
same name as an outer connection replaces it entirely for that thread.

## Migration from manual `abfss://` paths

If you have existing threads using hardcoded `abfss://` paths in a Delta
source's `alias` or in `target.path`, you can migrate to connections
gradually.

**Before:**

```yaml
sources:
  orders:
    type: delta
    alias: "abfss://aaaaaaaa-0000-0000-0000-000000000001@onelake.dfs.fabric.microsoft.com/\
      bbbbbbbb-0000-0000-0000-000000000002/Tables/raw/orders"

target:
  path: "abfss://aaaaaaaa-0000-0000-0000-000000000001@onelake.dfs.fabric.microsoft.com/\
    bbbbbbbb-0000-0000-0000-000000000002/Tables/curated/fact_orders"
```

**After:**

```yaml
connections:
  lh:
    type: onelake
    workspace: "aaaaaaaa-0000-0000-0000-000000000001"
    lakehouse: "bbbbbbbb-0000-0000-0000-000000000002"

sources:
  orders:
    connection: lh
    schema: raw
    table: orders

target:
  connection: lh
  schema: curated
  table: fact_orders
```

Connections are also more maintainable when the same lakehouse is referenced
across multiple threads: update the GUID in one place rather than in every
file.

## Column sets via connections

Named column sets defined at the project, loom, or weave level can also resolve their
mapping table through a connection. This is the right pattern when the
mapping data lives in a reference lakehouse that is **not** the attached
notebook lakehouse — for example, a portable loom that runs against
arbitrary workspaces and reads its column dictionary from a centralized
reference lakehouse.

```yaml
connections:
  ref:
    type: onelake
    workspace: "aaaaaaaa-0000-0000-0000-000000000001"
    lakehouse: "cccccccc-0000-0000-0000-000000000003"

column_sets:
  sap_dictionary:
    source:
      type: delta
      connection: ref
      schema: dictionary
      table: sap_column_renames
      from_column: raw_name
      to_column: friendly_name
      filter: "system = 'SAP'"
```

The `connection + table` form is mutually exclusive with the `alias`
form — the validator rejects any `ColumnSetSource` that sets both.
When `connection` is set, `table` is required and `path` is rejected;
`schema` is optional and selects the schema within the connection's
lakehouse. Use `connection` whenever the mapping table is not
guaranteed to exist in the active Spark catalog at execution time.
The `alias` form continues to work for column sets backed by tables
in the attached lakehouse.
