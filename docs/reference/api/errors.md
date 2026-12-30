# Errors API

The `weevr.errors` module defines the exception hierarchy used throughout
the framework. All weevr-specific exceptions inherit from a common base
class for consistent error handling.

## Diagnostics: match on codes, not messages

Every config problem weevr reports is a **diagnostic** with a stable code,
such as `C101` (`missing-field`) or `D101` (`circular-dependency`). An
exception carries its diagnostics in `.diagnostics`. Codes are the
contract: a code never changes meaning and is never reused. Message text
is written for people and may be reworded in any release, so don't match
on it. Look up any code in [Diagnostic Codes](../diagnostics.md); the
record itself is in the [Diagnostics API](diagnostics.md).

Each diagnostic names where the problem is: the authored `file`, a JSON
`pointer` into it, and the `line` and `column`, plus `resolved_path` into
the resolved document. `expected` lists allowed keys or values when they
are known, and `hint` says what to change. A value inherited from a
`defaults:` block is reported in the file that declared it.
`location_fallback` is `True` when `file` and `pointer` can't name where
the value was written: a value from a parameter or a `${…}` reference,
or a block several tiers merged, where they name the config that received
it or the reference.

One load reports every problem in the project together. The exception
has the class of its first problem, so existing `except` clauses keep
working, and printing it lists one problem per line:

```text
2 config problems:
  - C103 invalid-value: Input should be 'overwrite', 'append' or 'merge' (orders.thread:9:3)
  - C101 missing-field: Field required (customers.thread:2:1)
```

```python
from weevr.config import load_config
from weevr.errors import ConfigError

try:
    load_config("project.weevr/nightly.loom")
except ConfigError as e:
    for d in e.diagnostics:
        print(d.code, d.file, d.line, d.expected)
```

`e.message` is unchanged and `e.plain_text()` returns the error as text
without its diagnostics. `e.cause` still holds the underlying exception
(for a schema error, pydantic's `ValidationError`) for debugging; it is
not part of the contract.

::: weevr.errors
    options:
      members: true
      show_root_heading: true
      show_source: false

---

## Error Troubleshooting Catalog

This section provides actionable guidance for every exception class in
`weevr.errors`. Each entry explains when the error is raised, common
causes, and how to resolve it.

### Exception hierarchy

```d2
direction: down

WeevError: WeevError {
  ConfigError: ConfigError {
    ConfigParseError
    ConfigSchemaError
    ConfigVersionError
    VariableResolutionError
    ReferenceResolutionError
    InheritanceError
    ModelValidationError
    LookupResolutionError
    ConfigLocationError
  }
  ExecutionError: ExecutionError {
    SparkError
    StateError
    HookError
    ExportError
    WarpEnforcementError
    SchemaDriftError
  }
  DataValidationError
}
```

---

### WeevError

Base exception for all weevr errors. Not raised directly — catch this to
handle any weevr-specific exception.

```python
from weevr.errors import WeevError

try:
    result = ctx.run("daily.loom")
except WeevError as e:
    print(e)  # one line per diagnostic
    for d in e.diagnostics:
        print(d.code, d.file, d.line)
```

**Related:** All exceptions below inherit from `WeevError`.

---

### ConfigError

Base exception for configuration-related errors. Carries optional
`file_path` and `config_key` context.

Any `ConfigError` raised while loading a config, through `load_config()`
or `Context.load()`, sets `file_path` to the file the problem was found
in. When the problem is in a thread or weave pulled in through `ref:`,
`file_path` names that referenced file rather than the file you loaded.
Problems with the reference entry itself, such as an unresolvable entry
`params` value or a duplicate thread name, name the file that contains
the entry. A `ReferenceResolutionError` for a missing file names the
file that couldn't be found.

```python
from pathlib import Path

from weevr.config import load_config
from weevr.errors import ConfigError

try:
    load_config("project.weevr/nightly.weave", project_root=Path("project.weevr"))
except ConfigError as e:
    print(f"{e.file_path}: {e.message}")
```

**Common causes:**

- No `weevr.yaml` at the project root (`C209`)
- Unsupported file extension (not `.thread`, `.weave`, or `.loom`)
- Declared config name does not match filename stem
- Circular dependency detected in weave thread ordering
- Invalid `foreach` block structure in step list
- `foreach` inside a `with:` sub-pipeline
- `write` or `keys` field a dimension target forbids, including `write.mode`
- `resolve` step or source `lookup` that names an undefined lookup

**Resolution:**

1. Verify the project directory contains `weevr.yaml`
2. Check that all config files use typed extensions
3. Ensure the `name:` field matches the filename (or omit it)

**Example:**

<!-- weevr-snippet: {path: orders/fact_orders.thread, expect: ConfigError} -->
```yaml
# This file is saved as "orders/fact_orders.thread"
# but declares a different name — triggers ConfigError
name: wrong_name  # should be "fact_orders" or omitted
kind: thread
config_version: "2.0"
sources:
  orders:
    type: delta
    alias: raw.orders
target:
  alias: gold.fact_orders
```

**Related:** [Configuration Keys](../configuration-keys.md)

---

### ConfigParseError

Raised when a YAML file cannot be read or parsed.

**Common causes:**

- File not found at the specified path
- Empty or null YAML content
- Invalid YAML syntax (indentation, special characters)
- YAML content is not a dictionary (e.g., a list or scalar)
- Missing required `config_version` field
- `config_version` not in `"major.minor"` format

**Resolution:**

1. Verify the file exists at the expected path
2. Validate YAML syntax with a linter or `yamllint`
3. Ensure the file starts with key-value pairs (a YAML mapping)
4. Add `config_version: "2.0"` as the first field

**Example:**

```yaml
# Invalid — missing config_version
sources:
  orders:
    type: delta
    alias: raw.orders

# Fixed
kind: thread
config_version: "2.0"
sources:
  orders:
    type: delta
    alias: raw.orders
```

**Related:** [YAML Schema: Thread](../yaml-schema/thread.md)

---

### ConfigSchemaError

Raised when the configuration structure does not match the expected schema.

**Common causes:**

- Required fields missing (e.g., `sources` or `target` in a thread)
- Unknown config type passed to validation
- Required parameter with no value: nothing supplied it and its declaration
  has no default (`P101`)
- Parameter value does not match declared type (wrong type for int, bool,
  date, etc.) (`P102`)
- Date parameter not in `YYYY-MM-DD` format, or timestamp parameter not in
  ISO 8601 format (`P103`)

**Resolution:**

1. Compare your config against the
   [YAML Schema Reference](../yaml-schema/thread.md) for required fields
2. Check that all declared parameters are supplied with correct types. The
   parameter errors name the declaring file and point at `/params/<name>`.
3. Use `YYYY-MM-DD` for date parameters and ISO 8601 for timestamps; see the
   [coercion table](../../guides/params.md#type-coercion)

**Example:**

```yaml
# Invalid — thread missing required 'target' field
kind: thread
config_version: "2.0"
sources:
  orders:
    type: delta
    alias: raw.orders
steps:
  - filter:
      expr: "status = 'active'"
# Missing: target

# Fixed — add target
target:
  path: Tables/stg_orders
```

**Related:** [Configuration Keys](../configuration-keys.md),
[YAML Schema: Thread](../yaml-schema/thread.md)

---

### ConfigVersionError

Raised when the `config_version` is not supported.

**Common causes:**

- Major version does not match the supported version
- Unknown config type for version validation

**Resolution:**

1. Set `config_version: "2.0"` — this is the only supported version
2. Check that the file extension matches the intended config type

**Example:**

```yaml
# Invalid — unsupported version
kind: thread
config_version: "2.0"
sources:
  orders:
    type: delta
    alias: raw.orders

# Fixed
config_version: "2.0"
```

---

### VariableResolutionError

Raised when a `${param.x}` or `${fabric.x}` reference cannot be resolved
and has no default value (`P110`), when a reference names no namespace
(`${x}`, `P111`), or when it names an unknown namespace, hierarchy key, or
Fabric key (`P112`). Under `strict_params` it is also raised for the param
warnings that become errors: a `${param.x}` no declaration covers (`P120`), a
runtime param nothing declares or references (`P121`), and a `${fabric.x}`
left unresolved because the load has no Fabric context (`P113`).

**Common causes:**

- Param referenced in config but not supplied by runtime params, an entry
  pin, or a declared default
- Typo in the param name
- A v1 bare reference (`${env}`) that needs its namespace
- A `${fabric.x}` read through `load_config()` or `load_resolved()` with a
  `fabric_context` that lacks the key

**Resolution:**

1. Supply the missing parameter at runtime through the context:
   `Context(spark, "my-project.weevr", params={"env": "prod"})`
2. Declare it with a default in a `params:` block, or add an inline fallback
   in the config: `${param.env:-dev}`
3. Check for typos: the `P110` hint suggests the nearest declared name and
   gives a `params:` block to paste
4. Rewrite a bare reference as the `P111` message shows; see
   [Moving off bare references](../../guides/params.md#moving-off-bare-references)

**Example:**

```yaml
# This will fail if "env" is not supplied at runtime
sources:
  orders:
    type: delta
    alias: ${param.env}.raw.orders

# Fixed — add a default value
sources:
  orders:
    type: delta
    alias: ${param.env:-dev}.raw.orders
```

**Related:** [Config Resolution](../../guides/config-resolution.md),
[Params](../../guides/params.md)

---

### ReferenceResolutionError

Raised when a referenced config file cannot be loaded or when circular
references are detected.

**Common causes:**

- Referenced file does not exist at the resolved path
- Circular reference chain (A references B which references A)
- Incorrect relative path in `ref:` entries

**Resolution:**

1. Verify the referenced file exists relative to the project root
2. Check for circular `ref:` chains between weaves and threads
3. Use typed extensions in references (`.thread`, `.weave`, `.loom`)

**Example:**

<!-- weevr-snippet: {expect: ReferenceResolutionError} -->
```yaml
# Weave referencing a non-existent thread
kind: weave
config_version: "2.0"
threads:
  - ref: orders/fact_orders.thread  # file must exist at this path

# Circular reference — thread A depends on thread B's target,
# and thread B depends on thread A's target
```

**Related:** [Thread, Weave, Loom](../../concepts/thread-weave-loom.md)

---

### InheritanceError

Raised when the configuration inheritance cascade fails. Reserved for
future use — not currently raised.

**Intended for:** Failures during loom → weave → thread default merging.

---

### ModelValidationError

Raised when the fully resolved configuration fails to hydrate into a
typed model (Thread, Weave, or Loom).

**Common causes:**

- Semantic validation failure after variable resolution
- Field values that pass schema validation but fail model constraints
- Inconsistent combinations of settings that are only detectable after
  all variables are resolved

**Resolution:**

1. Check each diagnostic's code, `file` and `line` for the field that failed
2. Verify that resolved variable values produce valid combinations
3. Run with `mode="validate"` to test config without executing

**Example:**

```python
# Validate config without running — reports every problem, raises none
result = ctx.run("daily.loom", mode="validate")
for d in result.diagnostics:
    print(d)
```

---

### ConfigLocationError

Raised when a config, source or target location can't be resolved. It is
also a `ValueError`.

**Common causes:**

- An absolute path or URI where a path relative to the project belongs
  (`C311`)
- A path that climbs out of its root (`C303`)
- A source or target naming a connection no scope declares (`R201`)

**Resolution:**

1. Write references relative to the project root
2. Declare the connection in the thread, weave or loom `connections` block

---

### LookupResolutionError

Raised while a thread runs when a lookup can't be used: a lookup's declared
columns are missing from its source, a `unique_key` check fails with
`on_failure: abort`, `values` / `unique_key` is set without `key`, or a
source's `lookup` names a lookup the thread can't see.

An undefined source `lookup` usually fails earlier, with a `ConfigError` at
load. This error reports it at run time for a thread file loaded on its own,
where the load only warns because a weave or loom may define the lookup.

**Common causes:**

- Typo in the `lookup` field of a source definition
- Thread uses `lookup: foo` but the weave does not declare a `foo` entry
  in its `lookups` block
- Thread was moved to a different weave that does not define the lookup

**Resolution:**

1. Check that the lookup name in the thread's source matches a key in the
   weave's `lookups` block
2. Verify the thread is referenced by the correct weave
3. If the lookup was renamed, update all thread references

**Example:**

```yaml
# Thread source references a lookup
sources:
  products:
    lookup: dim_product   # must exist in the weave's lookups

# Weave must define it
lookups:
  dim_product:            # matches the thread's lookup reference
    source:
      type: delta
      alias: silver.dim_product
```

**Related:** [YAML Schema: Weave](../yaml-schema/weave.md)

---

### ExecutionError

Base exception for runtime execution failures. Carries optional context:
`thread_name`, `step_index`, `step_type`, and `source_name`.

**Common causes:**

- Source read failure (Delta table not found, file path invalid)
- Pipeline step failure (invalid Spark SQL expression, missing columns)
- Write failure (target path not accessible, schema mismatch)
- Merge mode missing `write_config` or `match_keys`
- Target has no `alias` or `path` configured
- Unsupported source type
- Rows to quarantine and no Run Store to keep them in (`E134`), or a Run Store that can't be
  written (`E135`)
- A table whose stored keys were made from another type than its columns have (`E136`)
- A value that can't be cast by a `cast` step or a `type:` in `target.columns` (`E137`)
- A fill value, pivot value, warp default or CDC operation value that can't be cast to its column's
  type (`E138`)
- JSON that a `variant_extract` step can't read, or a value that doesn't fit its type (`E139`)
- A step that reads a column of the wrong type (`E140`), or makes one whose name is taken (`E141`)
- The first `variant` column of an existing table, without `allow_variant: true` (`E143`)

**Resolution:**

1. Check the error message for the thread name and step index
2. Verify source tables/files exist and are accessible
3. For merge mode, ensure `write.match_keys` is declared
4. Test expressions in Spark SQL directly to isolate syntax issues
5. For `E134`, set `run_store.connection` in `weevr.yaml` or pass `Context(run_store=...)`; for
   `E135`, check that the run can write to the folder in the message and to the Run Store's
   `quarantine` table
6. For `E136`, keep the stored keys or rebuild the table, as
   [the guide shows](../../guides/dimension-modeling.md#when-stored-keys-came-from-another-type)
7. For `E137`, find the values with `try_cast(<column> as <type>) IS NULL AND <column> IS NOT NULL`
   on the step's input, then correct them, or set
   [`on_error: set_null`](../yaml-schema/thread.md#cast)
8. For `E139`, find the rows with `column IS NOT NULL AND try_parse_json(column) IS NULL`, or the
   values with `variant_get(try_parse_json(column), '<path>', 'variant')`
9. For `E143`, drop the `variant` column, or read
   [what it does to the table](../../guides/semi-structured-data.md#variant-columns-in-a-table) and
   set `allow_variant: true`

**Example:**

```yaml
# Will fail — merge mode requires match_keys
write:
  mode: merge
  # Missing: match_keys

# Fixed
write:
  mode: merge
  match_keys: [customer_id]
```

**Related:** [Add a Thread](../../how-to/add-a-thread.md),
[Execution Modes](../../concepts/execution-modes.md)

---

### SparkError

Raised for Spark-specific execution failures. Reserved for future use —
not currently raised. `ExecutionError` is used for all runtime failures.

---

### StateError

Raised when watermark state cannot be read from or written to the
configured store. Carries optional `store_type` context.

**Common causes:**

- Target path contains backtick characters (unsupported by table
  properties store)
- Failed to read watermark from table properties or metadata table
- Failed to write watermark after successful execution
- Metadata table path is not accessible
- Metadata table could not be created at `table_path`
- Stored watermark value can't be parsed for the `watermark_type`
- First run with no stored or recorded watermark into an append target that
  already holds rows

**Resolution:**

1. Remove backticks from target paths
2. Verify the target Delta table exists and has table properties enabled
3. For metadata table store, verify the `table_path` is accessible
4. Check Spark permissions for reading/writing table properties
5. For an unparseable stored value or a first run into a non-empty append
   target, [seed or reset the watermark](../../concepts/idempotency.md#seed-or-reset-a-watermark)
   or truncate the target for a full reload

**Example:**

```yaml
# Will fail with StateError — backticks not allowed
target:
  path: "Tables/`my_table`"

# Fixed
target:
  path: Tables/my_table
```

**Related:** [Idempotency](../../concepts/idempotency.md),
[Execution Modes](../../concepts/execution-modes.md)

---

### HookError

Raised when a hook step (in `pre_steps` or `post_steps`) fails and its
`on_failure` policy is set to `abort`. Carries hook-specific context:
`hook_name`, `hook_type`, and `phase`.

**Common causes:**

- A `quality_gate` check failed (e.g., source freshness exceeded
  `max_age`, row count outside bounds, table does not exist)
- A `sql_statement` hook produced an error
- An `expression` quality gate evaluated to false
- A gate's check could not be evaluated (its table is missing, its SQL is
  invalid)

A gate's error carries [`Q101`](../diagnostics.md#q101) when the check did not
hold and [`Q102`](../diagnostics.md#q102) when it could not be evaluated. The
error of any other hook step holds no diagnostic itself; the run's result
reports it as [`E103`](../diagnostics.md#e103).

**Resolution:**

1. Check the error message for the hook name and phase (`pre` or `post`)
2. For quality gate failures, verify the underlying data condition
   (source freshness, row counts, table existence)
3. To make the hook non-blocking, set `on_failure: warn` instead of
   `abort`. A gate's `severity` changes only how the failure is reported,
   never whether it stops the run
4. For SQL statement errors, test the SQL directly in Spark

**Example:**

```yaml
pre_steps:
  # This will raise HookError if the source is older than 24h
  - type: quality_gate
    name: check_freshness
    check: source_freshness
    source: raw.orders
    max_age: "24h"
    on_failure: abort    # raise HookError on failure

  # Change to warn to log the issue without aborting
  - type: quality_gate
    name: check_freshness
    check: source_freshness
    source: raw.orders
    max_age: "24h"
    on_failure: warn     # log warning and continue
```

**Related:** [YAML Schema: Weave](../yaml-schema/weave.md)

---

### ExportError

Raised when an export write fails and its `on_failure` policy is set to
`abort`. Carries export-specific context: `export_name`, `export_type`,
and `thread_name`.

**Common causes:**

- Export path is not writable or does not exist
- Complex column types incompatible with the export format (e.g.,
  arrays/maps in CSV)
- Spark format writer error (invalid options, codec not available)

**Resolution:**

1. Check the error message for the export name and format type
2. Verify the export path is accessible and writable
3. For format compatibility issues, simplify the schema or use a
   format that supports complex types (Delta, Parquet)
4. To make the export non-blocking, set `on_failure: warn` instead of
   `abort`

**Example:**

```yaml
exports:
  # This will raise ExportError if the write fails
  - name: compliance_copy
    type: delta
    alias: compliance.orders
    on_failure: abort    # raise ExportError on failure

  # Change to warn to log the issue without aborting
  - name: archive
    type: parquet
    path: /archive/orders/
    on_failure: warn     # log warning and continue
```

**Related:** [Exports guide](../../guides/exports.md)

---

### WarpEnforcementError

Raised when warp contract enforcement finds violations and
`on_warp_violation` is set to `abort`. Carries a `findings`
list with details about each violation.

**Attributes:**

- `findings` — `list[dict[str, str]]` with keys: `type`
  (`missing_column`, `type_mismatch`, `nullable_violation`),
  `column`, `expected`, `actual`
- `thread_name` — name of the thread that failed

**Common causes:**

- Pipeline output is missing a column declared in the warp
- A column's Spark type differs from the warp declaration
- A non-nullable warp column contains null values

**Resolution:**

1. Inspect `findings` to identify which columns failed
2. Fix the pipeline to produce the expected columns and types
3. Or update the warp to reflect the actual output schema
4. Set `on_warp_violation: warn` to log findings without failing

**Example:**

```yaml
target:
  alias: gold.dim_customer
  warp: dim_customer
  on_warp_violation: abort  # raises WarpEnforcementError
```

**Related:** [Warps guide](../../guides/warps.md)

---

### SchemaDriftError

Raised with `E127` before the write when the output doesn't match the target table
and `target.drift` says to stop, or when the target table doesn't exist under
`drift.tables: abort`. Its diagnostic lists the columns in `expected`.

**Key attributes:**

- `thread_name` — thread where the drift was found
- `drift_report` — `extra_columns`, `missing_columns`, `type_mismatches`,
  `baseline_source`, and `outcomes` (one entry per kind of drift)

**Common causes:**

- A source added a column, or stopped sending one, under `drift.columns: abort`
- A source or a step changed a column's type to one the table can't hold
- The warp doesn't list every column, under `drift.columns: abort`

**Resolution steps:**

1. Read the columns and types in the message
2. For a type, set `target.columns.<name>.type` or add a `cast` step to cast on
   purpose, or choose another `drift.data_type`
3. For a new column, add it to the table and the warp, or set
   `drift.columns: add`

```yaml
target:
  alias: gold.dim_customer
  drift:
    columns: abort  # raises SchemaDriftError on new and missing columns
```

**Related:** [Schema Drift guide](../../guides/schema-drift.md)

---

### DataValidationError

Raised when rows fail a validation rule with `on_failure: abort`.
The thread stops immediately — no data is written.

Also raised when a rule that quarantines or aborts can't be evaluated
(`Q201`). Its `results` then holds that rule's `ValidationResult`, with
`applied` false.

**Common causes:**

- One or more rows fail a rule with `on_failure: abort`
- Source data violates an invariant that should never occur

**Resolution:**

1. Inspect the source data for the failing condition
2. Check the validation rule expression for correctness
3. Consider `on_failure: quarantine` if the rule
   should allow partial writes. It
   [can't be combined with unmatched-row deletes](../../how-to/add-validation-rules.md#not-with-deletes)

**Example:**

```yaml
validations:
  # This will abort the thread if ANY row has a null customer_id
  - name: customer_id_required
    expr: "customer_id IS NOT NULL"
    on_failure: abort

  # Set bad rows aside instead of stopping
  - name: customer_id_required
    expr: "customer_id IS NOT NULL"
    on_failure: quarantine  # bad rows go to the Run Store
```

**Related:** [Add Validation Rules](../../how-to/add-validation-rules.md)
