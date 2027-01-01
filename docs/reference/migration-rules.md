# Migration Rules (v1 to v2)

weevr 2.0 does not read v1 documents. Loading one fails with `C203`, and
the error names `weevr migrate`, the weevr-cli command that upgrades a
project. The engine itself ships no migration code. This page is the
specification that command implements: a fixed set of text edits that
turn a v1 project folder into a v2 one.

The rules are deterministic. Given the same folder and the same project
`id`, every implementation produces the same bytes. The weevr repository
proves them against fixture projects (`tests/fixtures/migration/v1/`)
and their expected results (`tests/fixtures/migration/v2/`).

## Scope

A migration runs on one **project folder**, the folder that holds the
project's looms, weaves and threads. That folder becomes the v2 project
root (the folder holding `weevr.yaml`).

Every file under the folder is handled once:

| File | Handling |
|------|----------|
| `.thread`, `.weave`, `.loom`, `.warp` | Migrated when it is a v1 document |
| `.yaml`, `.yml` | Migrated when it is a v1 document and its kind can be detected |
| Anything else (`.csv`, `.md`, `.sql`, ...) | Copied unchanged |
| Files under a folder whose name starts with `.`, and `.platform` files | Copied unchanged |

A file is a **v1 document** when it parses as YAML, its root is a
mapping, and its root `config_version` is a 1.x version: the string
`"1.<minor>"` or the bare number `1.<minor>`. Anything else, including a
file that is not UTF-8 or fails to parse, is copied unchanged.

Extensions match case-insensitively (`.Thread` is a `.thread` file).

The rules edit block-style YAML. A v1 document whose root is not a block
mapping starting at column 0 (flow style, JSON, or an indented root) is
copied unchanged. So is one whose edits would not have exactly the
effect the rules describe, for example because a key the rules edit is
written in quotes (`"config_version": "1.0"`) or a `config_version` sits
somewhere other than the places rule 2 names. A tool checks this by
parsing its output and comparing it with the original plus the intended
changes.

A tool should report every `.thread`, `.weave`, `.loom` or `.warp` file
it did not migrate, since the v2 engine will reject it.

Tools may parse a document to decide which rules apply. The edits
themselves are made on lines of text, never by writing the parsed YAML
back out (see [Edit-preserving output](#edit-preserving-output)).

## Rules

Each rule below names the lines it changes. All rules read the original
document, so the order they are applied in does not change the result.

### 1. Add `kind`

The document's kind comes from its file extension:

| Extension | Kind |
|-----------|------|
| `.thread` | `thread` |
| `.weave` | `weave` |
| `.loom` | `loom` |
| `.warp` | `warp` |

A `.yaml` or `.yml` document has no kind in its name. v1 detected it from
the document's root keys, and migration uses the same order. The first
match wins:

1. A root `type:` whose value is `thread`, `weave`, `loom`, `warp` or
   `params` gives that kind.
2. A root `weaves` key: `loom`.
3. A root `threads` key: `weave`.
4. A root `sources` or `target` key: `thread`.
5. A root `config_version` plus at least one other root key: `params`.

A `.yaml` or `.yml` document that matches none of these was not loadable
in v1 either. It is copied unchanged, and a tool should report it.

**Placement.** The new line is `kind: <kind>`. It goes immediately
before the document's first root key line: the first line that is not
blank, not a comment, not a `%` directive and not the `---` document
marker. Leading comments, blank lines and the `---` marker stay above
it. When that first key is a root `type:` line that rule 3 removes, the
`kind:` line takes its place.

A document that already has a root `kind` key gets no second one.

### 2. Bump `config_version`

A `config_version` whose value is a 1.x version is rewritten to `2.0` in
these places, and only these:

- the root key;
- each inline thread under a weave's root `threads`;
- each inline weave under a loom's root `weaves`, and each inline thread
  under that weave's `threads`.

Text inside a block scalar (`note: |`) is never edited. Only the value
changes:

- `"1.0"` (double-quoted) becomes `"2.0"`.
- `'1.2'` (single-quoted) becomes `'2.0'`.
- `1.0` (a bare number) becomes `"2.0"`. The version must be a string (v1
  rejected a bare number with `C202` too), so the result is always quoted.

Spacing around the colon, and any trailing comment, are kept. A
`config_version` that is not 1.x is left as it is.

### 3. Drop the root `type:`

v2 names the kind with `kind:`, so the root `type:` line is removed when
its value is one of the kind names in rule 1. Only the root key is
removed: a nested `type:` (a source's `type: delta`, a column's
`type: string`) is untouched.

A root `type:` with any other value is kept. In a params document it is
an ordinary parameter, but v2 rejects a root `type` key in every kind,
so a tool should report it for the author to rename.

### 4. Reference weaves by file in looms

In v1 a loom could name a weave without saying where it was. weevr loaded
`<name>.weave` from the project root. v2 needs the file named with
`ref:` (a name with no body fails with `C313`). Two loom entry forms
change, when `<name>.weave` exists at the project root:

- A **plain string entry**, `- dims`, becomes `- ref: dims.weave`.
- A **name-only mapping entry**, one with a `name` key, no `ref`, and no
  keys other than `name` and `condition`, has its `name: facts` line
  rewritten to `ref: facts.weave`. The `condition` lines stay as they are.

```diff
 weaves:
-  - dims
+  - ref: dims.weave
-  - name: facts
+  - ref: facts.weave
     condition:
       when: "table_exists('raw.orders')"
   - ref: weaves/returns.weave
```

The written path is `<name>.weave`, unquoted when the name holds only
letters, digits, `_`, `-`, `.` and `/`, otherwise in double quotes.
The rest of the line (the `-` marker, spacing and any trailing comment)
is kept.

These entries are left unchanged:

- An entry that already has `ref`.
- An inline weave: a mapping with keys other than `name` and `condition`,
  such as `threads`. (v1 loaded a same-named `<name>.weave` file in place
  of an inline body when one existed; v2 never does. A tool should warn
  when an inline weave's name matches a weave file at the project root.)
- An entry whose `<name>.weave` does not exist at the project root. It
  did not load in v1 either; a tool should report it.
- Entries written in flow style (`weaves: [dims]`, `- {name: facts}`).
  A tool should report them.

Thread references in weaves are paths already and need no change. v1
and v2 both resolve `ref:` against the project root.

### 5. Generate `weevr.yaml`

When the project folder has no `weevr.yaml` at its root, one is created
with these four lines, in this order, with `\n` line endings:

```text
kind: project
config_version: "2.0"
id: <id>
name: <name>
```

- `id` is a new random UUID (version 4), written in lowercase with
  hyphens. A tool generates a fresh one for every project it migrates.
- `name` comes from the project folder's name: drop a trailing `.weevr`;
  replace every character other than `A`–`Z`, `a`–`z`, `0`–`9` and `_`
  with `_`; when the result does not start with a letter, prefix
  `project_`; an empty result is `project`; keep at most the first 100
  characters. `sales.weevr` gives `sales`; `2024 sales-eu.weevr` gives
  `project_2024_sales_eu`.

An existing `weevr.yaml` is left as it is.

`requires_weevr` is not written. A tool that writes one before weevr
2.0.0 is final should use `">=2.0.0a1,<3"`: under PEP 440 the
pre-release `2.0.0a2` sorts below `2`, so `">=2,<3"` would reject it.

### 6. Name the namespace of a bare reference

v1 let a document write `${name}` with no namespace. v2 reads only
`${param.x}`, `${fabric.x}`, `${var.x}`, `${run.x}` and the hierarchy
namespaces `${thread.x}`, `${weave.x}` and `${loom.x}`; a bare reference
fails with `P111`. Every bare `${name}` and `${name:-default}` in a
document (a reference whose first segment is none of those namespaces) is
rewritten by the first of rules 7 to 10 that matches. A reference already in
a namespace is not touched.

References are found in every string value of the document: plain,
quoted, and block scalar text. A `#` comment is never edited. The
`:-default` text stays exactly as written through every rewrite, so
`${env:-dev}` becomes `${param.env:-dev}`.

A name is classified in the reference's **scope chain**: the document that
holds it, then the looms and weaves above it, reached by the `ref:` entries
and weave names that rule 4 resolves. A document referenced from more than
one parent takes all of them. The chain is ordered nearest first: the document
itself, then its parents level by level (parents, then their parents), the
documents on one level sorted by project-relative path, each document once, so a
reference cycle ends at the first revisit. The first document in this order
that matches decides. Inline weaves and threads share the chain of the
document that holds them.

Two limits. A reference in a mapping **key** (`${x}: 1`) is not rewritten; a
document holding one is left as v1 and a tool should report it. A reference
nested in another's `:-` default (`${x:-${y}}`) is not supported: the pattern
`${name}` or `${name:-default}` ends at the first `}`, so only the outer
reference is rewritten (`${param.x:-${y}}`) and the inner one stays bare, for
the author to fix.

v1 read a bare name from the runtime parameters first, then from `defaults:`,
then from the Fabric context. The order of rules 7 to 10 keeps that
behavior. A migration has no runtime parameters, so a name only a run could
supply is classified by rule 10 and reported.

### 7. A declared param becomes `${param.x}`

When `x` is declared in a `params:` block of any document in the chain
(or of an inline weave or thread there), `${x}` becomes `${param.x}`.

### 8. A `defaults:` key becomes a param

When `x` is a key of the root `defaults:` block of a document in the chain
and rule 7 did not match, the key is converted to a param declared at the
same tier, and `${x}` becomes `${param.x}`. The nearest document in the chain
that has the key wins, as the v1 cascade did.

The key moves out of `defaults:` and into the same document's `params:`
block as a `ParamSpec`, with the key's value as its `default`:

```diff
-defaults:
-  env: prod
+params:
+  env:
+    name: env
+    type: string
+    default: prod
```

- Only a key a reference names is converted. Other `defaults:` keys stay.
- Placement. When the document has no root `params:`, a new `params:` block
  takes the place of the converted keys' `defaults:` block: it starts at the
  `defaults:` line, with the `defaults:` keys that stay below it. When there is
  a root `params:` block, the new specs follow its last content line.
  Specs are written in the order the keys appear in `defaults:`.
- Indentation. Let `n` be the indent of the `defaults:` entries. A new
  `params:` block puts each name at `n` spaces and its `name`, `type` and
  `default` lines at `2n`. An existing `params:` block keeps its own name
  indent `m`: a new spec there puts the name at `m` and those lines at `m + n`.
  The `name`, `type`, `default` order is fixed.
- When a new `params:` block is created and `defaults:` keys remain, one blank
  line separates them. It is not added when the block is extended, and a
  `defaults:` block left with no keys is removed with its header.
- Every added line takes the line ending of the `defaults:` line (of the last
  `params:` line when the block is extended), or `\n` when that line has none; a
  missing final newline stays missing.
- The key's text and trailing comment are kept as the `default`.
- The `type` follows the value as a YAML 1.1 parser reads it, and the `default` keeps
  the value's text as written: a boolean (`true`, `yes`, `off`) gives `bool`, an
  integer (`500`, `0x1F`, `1_000`) gives `int`, a float (`1.5`, `1.0e+3`) gives
  `float`, a list of strings gives `list[string]`, and everything else, such as
  `1e3` (not a float in YAML 1.1), gives `string`. A date or timestamp written
  without quotes (`2024-01-01`) is quoted in the `default` and typed `string`, as
  v1 substituted its text.
- An embedded reference to a boolean renders as written, `true` or `false`.
  v1 rendered `True` or `False`, so text built from a v1 boolean default
  changes case: with `dry_run: false`, `dry-${dry_run}` gave `dry-False` in v1,
  and its migrated `dry-${param.dry_run}` gives `dry-false`.
- Only a one-line scalar, or a one-line list of strings, in a block `defaults:` is
  converted, and only when the document's root `params:` is absent or a block
  mapping. Any other key, such as a flow mapping, a block list or a null, is not
  converted; a reference to it is classified by rule 10 and reported, and its author
  declares the param.
- Only a document's root `defaults:` is read. The `defaults:` block of an inline
  weave or thread is not converted, and a reference to its keys is classified by
  rule 10 and reported.

### 9. A Fabric key becomes `${fabric.x}`

When `x` is `workspace_id`, `lakehouse_id` or `workspace_name` and rules 7 and
8 did not match, `${x}` becomes `${fabric.x}`. A dotted reference never matches
this rule.

### 10. Everything else becomes `${param.x}`, and is reported

A name that no rule above matches can only have been supplied at run time. It
becomes `${param.x}`, and the migration reports it as a **fallback**: the
reference now needs a `params:` declaration, or the load warns (`P120`). A
fallback is a review signal. It is never an error, and a run that supplies
the value behaves as in v1.

### Dotted names

A dotted bare name, `${a.b.c}`, is classified by its first segment `a`
with rules 7, 8 and 10, and the whole name is prefixed: `${env.lakehouse}` becomes
`${param.env.lakehouse}`. Rule 9 does not apply to a dotted name, since a Fabric
key has no sub-keys. A migration report lists it as a fallback when rule 10 classified
the first segment.

The reference migrator's report lists each reference rewritten, with its rule
(7 to 10, and whether the name was dotted), and marks the fallbacks. It also lists
the documents it left as v1 because the edits would not have had the effect the
rules describe.

The engine's `P111` hint computes the same rewrite for a document that still
holds a bare reference, with two differences. A migration has no run, so its
order is the one above.

- The hint also checks whether the load supplied the name at run time before it
  reads `defaults:`. This only changes the hint's wording, not the namespace it
  suggests.
- For a dotted name whose first segment is not declared, supplied or a `defaults:`
  key, the engine raises `P112` (unknown namespace) and suggests no rewrite. The
  migration writes `${param.a.b}` and reports it as a rule 10 fallback.

### 11. Move `defaults.audit_columns` under `defaults.target`

v2 reads inline audit columns from `defaults.target.audit_columns` only;
`defaults.audit_columns` fails with `C112`. See
[Audit templates](../guides/audit-templates.md#migration-defaultsaudit_columns)
for how the key cascades in v2. When a document's root `defaults:`
block has an `audit_columns:` block, its entries move under `target:` in the
same block, as `defaults.target.audit_columns`:

```diff
 defaults:
-  audit_columns:
-    _loaded_at: "current_timestamp()"
+  target:
+    audit_columns:
+      _loaded_at: "current_timestamp()"
```

- When `defaults:` has no `target:`, a `target:` line is added in the place of
  the `audit_columns:` block, and the block's lines move in by the indent of
  the `defaults:` entries.
- When `defaults.target` has no `audit_columns`, the block moves to the end of
  the `target:` block, indented to match its entries.
- When `defaults.target.audit_columns` exists, the entries merge into it and
  an existing key wins, as the v1 cascade applied the `target` path over the
  old one. Entries whose key is new are appended to the end of the existing
  block, indented to match it. A comment line above an entry moves with it, and
  is dropped when the entry is.
- Only a one-line `key: value` entry is moved, and only when `audit_columns:`
  and `target:` are block mappings. A document with any other shape, such as a
  flow mapping or a block scalar value, is left as v1 and reported.
- Only a document's root `defaults:` is read; the `defaults:` block of an inline
  weave or thread is not changed.

### 12. Move `execution.log_level` and `execution.trace` under `telemetry`

v2 reads the log level from `telemetry.level` and the span setting from
`telemetry.spans`; `execution.log_level` and `execution.trace` fail with
`C112`. Both keys move to a `telemetry:` block in the same document, so a
loom's or weave's override stays at its tier and the cascade carries over.
Each key is renamed and its value is kept as written, comment included:

| v1 key | v2 key |
|--------|--------|
| `execution.log_level` | `telemetry.level` |
| `execution.trace` | `telemetry.spans` |

When the root `execution:` block holds nothing else, its header line
becomes `telemetry:` and the two lines are renamed in place:

```diff
-execution:  # nightly logging
-  log_level: verbose
-  trace: false
+telemetry:  # nightly logging
+  level: verbose
+  spans: false
```

When other keys stay (`max_parallel_threads`, `capture_samples`), the moved
lines leave `execution:` and a new `telemetry:` block follows the last
content line of the `execution:` block. It holds the renamed lines in
their original order, at the indent of the `execution:` entries:

```diff
 execution:
-  trace: false
   max_parallel_threads: 2
+telemetry:
+  spans: false
```

- Every added line takes the line ending of the `execution:` line, or `\n`
  when that line has none.
- Only a one-line `key: value` entry of a block-style root `execution:`
  block is moved. A document with any other shape, such as a flow mapping,
  or one that already has a root `telemetry` key, is left as v1 and
  reported.
- Only a document's root `execution:` is read. The `execution:` block of an
  inline weave or thread is not changed; v2 reports each key there with
  `C112`, naming the `telemetry` key that replaces it.

### 13. Pin the legacy hash encoding

v2 computes surrogate keys, additional keys and change-detection hashes with
the `canonical` hash encoding by default, whose values differ from 1.x. A
table whose keys 1.x wrote would get new keys for new rows beside the old
ones, and a history-tracking dimension would version every row. So every
block that computes key hashes gains `hash_encoding: legacy`, which keeps the
1.x values exactly. See
[Key hash encoding](../guides/dimension-modeling.md#key-hash-encoding).

A block computes key hashes when it is:

- a `keys` mapping that declares `surrogate_key` or `change_detection`;
- a `dimension` mapping under `target`.

Both are read at the document root and in its root `defaults:`. The pinned
line is the block's first entry, at the indent of its entries, and takes the
line ending of the block's header line:

```diff
 keys:
+  hash_encoding: legacy
   business_key: [order_id]
   surrogate_key:
     name: order_sk
```

- A `keys` mapping with only `business_key` computes no hashes and is not
  changed.
- Only a block-style mapping is pinned. A document that has a block computing
  key hashes in any other place or shape, such as an inline weave's or
  thread's `keys`, or a flow mapping, is left as v1 and reported, since
  leaving its keys on the `canonical` encoding would change its stored keys.
- To move a table to the `canonical` encoding later, remove the line and
  rebuild the table, or re-key its rows: the two encodings never give the
  same value.

### 14. Rename options and keys

v2 uses one word for each action, so the options and keys below changed. The
words and what they mean are in
[Option words](configuration-keys.md#option-words). Each edit replaces only the
text of the key or the value it renames: comments, quoting of other values and
flow style stay as they are.

A setting is renamed wherever it can sit: at a document's root, in a
`defaults:` block, in an inline weave or thread, and for steps also under
`with:`. In the table, `*` stands for any name or list position. An empty v2
cell under **Value** means the value stays.

| Setting | v2 key | Value | v2 value |
|---------|--------|-------|----------|
| `validations.*.rule` | `expr` | | |
| `validations.*.severity` | `on_failure` | `info` | `warn`, plus `severity: info` |
| `validations.*.severity` | `on_failure` | `warn` | `warn` |
| `validations.*.severity` | `on_failure` | `error` | `quarantine` |
| `validations.*.severity` | `on_failure` | `fatal` | `abort` |
| `assertions.*.expression` | `expr` | | |
| `assertions.*.severity` | | `fatal` | `error` |
| `pre_steps.*.sql`, `post_steps.*.sql` of a `check: expression` gate | `expr` | | |
| `column_sets.*.on_unmapped` | | `pass_through` | `keep` |
| `column_sets.*.on_unmapped` | | `error` | `abort` |
| `column_sets.*.on_extra` | | `error` | `abort` |
| `column_sets.*.on_failure` | | `skip` | `ignore` |
| `naming.on_collision` | | `error` | `abort` |
| `naming.reserved_words.strategy` | | `error` | `abort` |
| `naming.reserved_words.strategy` | | `drop` | `discard` |
| `naming.reserved_words.fallback` | | `error` | `abort` |
| `naming.reserved_words.fallback` | | `drop` | `discard` |
| `steps.*.map.unmapped` | `on_unmapped` | `keep` | |
| `steps.*.map.unmapped` | `on_unmapped` | `null` | `set_null` |
| `steps.*.map.unmapped` | `on_unmapped` | `validate` | `warn` |
| `steps.*.map.on_null` | `null_value` | | |
| `steps.*.map.target` | `output_column` | | |
| `steps.*.concat.target` | `output_column` | | |
| `steps.*.format.*.on_short` | | `null` | `set_null` |
| `steps.*.string_ops.on_empty` | | `error` | `abort` |
| `steps.*.date_ops.on_empty` | | `error` | `abort` |
| `steps.*.resolve.on_invalid` | `invalid_value` | | |
| `steps.*.resolve.on_unknown` | `unknown_value` | | |
| `steps.*.resolve.on_duplicate` | | `error` | `abort` |
| `write.on_no_match_source` | | `delete` | `hard_delete` |
| `target.columns.*.drop` | `discard` | | |
| `target.warp_enforcement` | `on_warp_violation` | `warn` | |
| `target.warp_enforcement` | `on_warp_violation` | `enforce` | `abort` |
| `target.warp_enforcement` | `on_warp_violation` | `off` | `ignore` |
| `target.dimension.history_filter` | removed | | |
| `failure.on_failure` | `on_failure` | `continue` | `skip_downstream` |

`target.naming` follows the `naming` rows, `resolve.batch` items follow the
`resolve` rows, and `format.columns.*` follows the `format.*` row.

- **Two settings are reported for review,** because their v1 names promised
  something v1 never did. `severity: fatal` on an assertion never stopped a
  thread: assertions run after the write and only report. `on_failure: continue`
  always skipped the failed thread's dependents, as `skip_downstream` does.
- `failure:` holds only `on_failure`, so the setting takes the block's place and
  a comment between the two lines moves above it. An empty `failure: {}` is
  removed. `history_filter` had no effect, so its line is removed.
- `map` with `unmapped: validate` only counted the values its mapping doesn't
  list. `on_unmapped: warn` still keeps them and now also reports how many there
  were ([`E126`](diagnostics.md#e126)).
- **A setting whose words changed must be reported when its value is a
  reference.** Those are the rows with an entry under **Value**. The
  migration doesn't read param values, so `on_collision: ${x}` keeps its text while
  the value behind it may still be a v1 word. That value can come from a param's
  default, a params file, a pin or a runtime param. Report the document, the
  setting and the reference, and change the value wherever it is supplied. A v1
  word that is missed fails the v2 load with `C103`.
- **A rule whose `severity` is a reference leaves its document as v1.** Whether it
  becomes `warn`, `quarantine` or `abort` depends on the value, and a wrong guess
  would change what happens to the rows without an error. Report it, set
  `on_failure` by hand, then migrate the document.
- A document with a renamed setting an edit can't reach, such as one shared
  through a YAML merge key, is left as v1 and reported.

```diff
 validations:
   - name: has_amount
-    rule: amount is not null
-    severity: fatal
+    expr: amount is not null
+    on_failure: abort

-failure:
-  on_failure: skip_downstream
+on_failure: skip_downstream
```

### Drift settings

Part of rule 14. `target.drift` replaces `schema_drift` and `on_drift`, which were
read together:

| `schema_drift` | `on_drift` | v2 |
|----------------|------------|----|
| `adaptive` | any | `drift.columns: add` |
| `strict` | `error` | `drift.columns: abort` |
| `strict` | `warn`, `ignore` or not set | `drift.columns: discard` |
| `lenient` | any | `drift.columns: discard` |
| not set | any | The key is removed: v1 read `on_drift` under `strict` only |

The block takes the place of the first of the two keys, in a thread's `target` and
in `defaults.target` at any level. When a target sets only one of them, the other
is looked up in the scopes around it in the same document.

- **The two keys can sit in different documents,** such as `schema_drift: strict`
  in a loom's `defaults:` and `on_drift: error` in a thread. Neither says enough on
  its own. Both documents are left as v1 and reported, so a second run can't guess.
  To settle it, set both keys in the document lower down, or remove `on_drift` where
  it isn't wanted, then migrate again.
- A document is left as v1 and reported when a key that v1 read has a reference as
  its value: `schema_drift`, or `on_drift` under `strict`.

A v2 document that still has either key fails the load with
[`C110`](diagnostics.md#c110), and so does any other key that `target` or
`target.drift` doesn't have. v1 ignored unknown keys there, so a config can hold one
that never did anything, such as a `mode` under `target` instead of `write`. Remove it,
or move it to the block it belongs to.

Three things change even for a setting that is migrated exactly:

- **Types.** An output type the target column can't hold without loss stops the
  thread in every write mode ([`E127`](diagnostics.md#e127)). A v1 merge cast the
  value and could lose part of it. Set `target.columns.<name>.type` or add a `cast`
  step to cast on purpose, or choose another `drift.data_type`, such as `widen`.
- **Missing columns.** A table column the output lacks is written as null by merges
  too, on the rows they update. A v1 merge failed, or kept the stored value under
  `adaptive`. Use `drift.columns: abort` to stop instead.
- **Warnings.** `strict` with `ignore` left new columns out silently. v2 reports them
  ([`E128`](diagnostics.md#e128)).

A dimension whose source has a column its table doesn't gets **one extra round of
versions or updates** on the first v2 run: v1 counted that column in automatic
change detection, and v2 doesn't, so every row's hash changes once.

### Types of key inputs

v1 made keys and change-detection hashes from the type a value arrived in. v2 makes them from
the type the target stores (see
[The type a key is made from](../guides/dimension-modeling.md#the-type-a-key-is-made-from)).
No rule changes a config for this. Report each thread that hashes, joins or copies as text a key
input whose type differs from its target column's, including one with a `type:` in
`target.columns`:

- **Generated keys.** If the table's keys came from the source's type, the first v2 run of a
  dimension, CDC, merge or append thread stops with [`E136`](diagnostics.md#e136) before it
  writes to the target. Keep the stored keys, or
  rebuild the table; the guide
  [shows both](../guides/dimension-modeling.md#when-stored-keys-came-from-another-type).
  Integers of different sizes give the same keys, so they aren't affected.
- **Keys that change without an error.** A thread that overwrites its table (the default write
  mode) isn't stopped: its keys change on the first v2 run. Rebuild the tables that refer to
  them, or keep the old keys. A key with an input that no target column stores isn't checked
  either. Report both.
- **Change detection.** A tracked column whose source type reads differently from the target's
  (an `int` in a `double` column does; integers of different sizes don't) gives every row **one
  extra round of versions or updates**, as its hash changes once. Nothing stops the run. To undo it,
  restore the table to the version before the run. For an incremental load, also
  [reset the watermark](../concepts/idempotency.md#seed-or-reset-a-watermark), or the same rows
  aren't read again. The next v2 run makes the same round, once.

### Casts and mixed types

A `cast` step and a `type:` in `target.columns` gave null for a value they couldn't cast, with
Fabric's default settings. v2 stops the thread with [`E137`](diagnostics.md#e137) instead. No rule
changes a config for this. To keep loading such values as null, set `on_error: set_null` on the
step or the column. Report these too, as they change results:

| v1, with ANSI mode off | v2 |
|------------------------|----|
| Text with a fraction cast to an integer type (`"1.5"` gave 1) | Can't be cast; cast to a `decimal` first |
| A number out of an integer type's range (300 as a `tinyint` gave 44) | Can't be cast |
| An `int` cast to `binary`, a `boolean` to `timestamp`, a `timestamp` to `boolean`, a `date` to a number | The step fails: Spark has no such cast outside its old rules |
| A small decimal in a `cast` to text, a `concat` or a `format` pattern read `1E-10` | `0.0000000001` |
| Text `1.5` matched the whole number 1 in a `join`, `resolve` or `map` | No match |
| In a null-safe `join`, text that is no number matched a null number | No match |
| Lookup keys `1` and `01` matched one number, unreported | Duplicates, handled as `on_duplicate` says |
| A text watermark column without a `watermark_format` stored its largest text (`9` over `10`), or a value that is no number or date | The largest number, date or time |
| A text ordering column put `9` after `10` in a CDC feed | Ordered as its `watermark_type` |
| A CDC operation value that can't be cast to the operation column's type matched no row | The thread stops with [`E138`](diagnostics.md#e138) |
| A `fill_null` value, `pivot` value or warp default that can't be cast to its column's type gave nulls | The thread stops with [`E138`](diagnostics.md#e138) |

### Quality gates

Apart from an `expression` gate's `sql` (rule 14), `quality_gate` steps keep
their v1 shape, and a gate that worked in v1 needs no edit. v2 rejects gates
that v1 accepted and then ignored or failed midway through a run. No rule
changes them, because the fix depends on what the author meant:

| v1 gate | v2 | Fix |
|---------|----|-----|
| A field its check doesn't use (`check: table_exists` with `max_delta`) | `C404` | Remove the field, or use the check it belongs to |
| A key no gate has (`min_rows:`) | `C110` | Correct or remove the key |
| `row_count_delta` with no bound, which could never fail | `C403` | Add a bound, or remove the gate |
| A `max_age` that isn't a duration (`"24 hours"`) | `C103` | Write it as `"24h"`, `"30m"` or `"1d12h"` |
| A `severity` other than `info`, `warn` or `error`, which v1 ignored | `C103` | Use one of the three; for `fatal`, use `on_failure: abort` to stop the run |

`severity: info`, `warn` or `error` on a gate was ignored in v1 and is
reported in v2.

### Merge keys and merge settings

v2 rejects two things about merges that v1 accepted. No rule changes them: a
migration can't know what the author meant.

**A null in a merge key.** v1 inserted a row with a null match key again on every
run, and a dimension merge treated a null business key as a value. In v2 any merge
fails with [`E102`](diagnostics.md#e102) when a key column is null. This depends on
the data, so no tool can find it in a config. Before upgrading, look for null keys
in the source, and for the rows v1 left in each merge target:

```sql
SELECT count(*) AS null_key_rows
FROM gold.fact_orders
WHERE order_id IS NULL OR source_system IS NULL
```

Fill, filter or quarantine such rows in the thread. A merge that deletes unmatched rows
[can't quarantine](#quarantined-rows), so fill or filter there. weevr doesn't remove the rows
v1 already wrote. No later batch matches them, so delete them by hand, or let
`on_no_match_source` treat them as rows missing from the source.

**Merge settings without `mode: merge`.** v1 ignored `match_keys`, `on_match`,
`on_no_match_target`, `on_no_match_source` and the `soft_delete_*` settings under
`overwrite` and `append`. In v2 they fail the load with `C404`. Report each one with
its file, and whether `mode` was missing: a missing `mode` means `overwrite`, which
replaces the target on every run, so the author may have meant `merge`. Dimension
targets are exempt.

**Merges update only rows that change.** v1 updated every matched row on every run.
In v2 a merge, or a CDC load, leaves a row alone when no column other than an audit column
would change. No rule rewrites this. Report each thread that merges and has audit columns,
because two things read differently afterwards:

- **Audit columns.** `_weevr_loaded_at` and the like mean "last changed", not "last seen by a
  run". `write.update_when: always` on the thread restores v1's behavior.
- **`rows_written`.** For a merge it is now the number of rows inserted, updated and deleted, and
  0 when nothing changed. v1 reported the merge's input rows. An alert on "0 rows written" would
  fire on a healthy rerun; use `rows_read`. An export of a CDC thread now reports the rows
  it exported, not the changes made to the target.

Dimension targets are exempt: they already skipped unchanged rows, and `update_when` fails the
load there with [`C485`](diagnostics.md#c485).

**Unknown keys under `write`.** v1 ignored a key that `write` doesn't have, such as a
misspelled `match_keys`. In v2 it fails the load with [`C110`](diagnostics.md#c110), in a
thread and in `defaults`, and so does a `scope` directly on a thread. Report each one with its
file. Don't remove it: the author may have believed that it worked.

!!! warning "Remove `write.scope` before going back to an older version"
    A version without `write.scope` ignores it, and an overwrite then replaces the whole table.
    Take it out of every thread, or stop those threads, before installing an older version.

### Quarantined rows

No key changes, but rejected rows go somewhere else. v1 wrote them to
`{target}_quarantine` and replaced that table on each run. v2 keeps every run's rows
in the project's [Run Store](project-layout.md#run-store): a Parquet folder per set and a
line in the `quarantine` table (see
[Understand quarantine behavior](../how-to/add-validation-rules.md#step-2-understand-quarantine-behavior)).
Report each thread that quarantines, and check four things:

- **What reads the old tables.** v2 never writes, changes or drops a
  `{target}_quarantine` table. It stays as v1 left it, so a report on it goes stale
  without an error.
- **What they read.** `__rule_name`, `__rule_expression` and `__severity` become the
  `__reasons` list on the row and `reasons` in the table; `__quarantine_ts` becomes
  `quarantined_at`. A row that fails two rules is kept once, not twice.
- **That there is a Run Store.** A thread that has rows to quarantine and none to keep them in
  fails with [`E134`](diagnostics.md#e134).
- **That it doesn't also delete unmatched rows.** v1 accepted `severity: error`, the default, with
  `on_no_match_source: delete` or `soft_delete`, and deleted or flagged the stored row of each
  quarantined one. In v2 the pair fails the load with [`C402`](diagnostics.md#c402). No rule
  changes it, because only the author knows which setting matters more: use `on_failure: abort`
  or `on_no_match_source: ignore` (see
  [Not with deletes](../how-to/add-validation-rules.md#not-with-deletes)).
  Settings inherited from `defaults:` count.

### Example

A v1 thread with a root `type:` and its v2 result:

```diff
-type: thread
-config_version: "1.0"
+kind: thread
+config_version: "2.0"

 sources:
   orders:
     type: delta
     alias: raw.orders
```

A thread whose first key is not `config_version` gets `kind` before its
first key, below the leading comments:

```diff
 # Customer dimension.

+kind: thread
 target:
   alias: gold.dim_customer

 config_version: "2.0"  # set when the thread was created
```

### Python names

Configs carry over by the rules above. Code that builds models in Python
changes too.

Three key classes merge into `GeneratedKey`, exported from `weevr.model`. Its
`columns` and `name` are optional, filled by the block that declares it.

| 1.x class | Import path | 2.0 |
|-----------|-------------|-----|
| `SurrogateKeyConfig` | `weevr.model`, `weevr.model.keys` | `GeneratedKey` |
| `DimensionSurrogateKeyConfig` | `weevr.model`, `weevr.model.dimension` | `GeneratedKey` |
| `AdditionalKeyConfig` | `weevr.model.dimension` | `GeneratedKey` |

`QualityGateStep` becomes a type alias for one class per check. It still
annotates a gate, but can't be called or passed to `isinstance`:

| 1.x | 2.0, from `weevr.model` |
|-----|-------------------------|
| `QualityGateStep(check="source_freshness", ...)` | `SourceFreshnessGate(...)` |
| `QualityGateStep(check="table_exists", ...)` | `TableExistsGate(...)` |
| `QualityGateStep(check="row_count_delta", ...)` | `RowCountDeltaGate(...)` |
| `QualityGateStep(check="row_count", ...)` | `RowCountGate(...)` |
| `QualityGateStep(check="expression", ...)` | `ExpressionGate(...)` |
| `isinstance(step, QualityGateStep)` | `isinstance(step, QualityGateBase)` |

Each class still takes `type="quality_gate"` and its own `check`.

## Edit-preserving output

Only lines a rule names change. Every other line is byte-for-byte
identical, so a migration reviews as a small diff:

- Comments, blank lines, key order, indentation and quoting are kept.
- Each line keeps its own line ending (`\n`, `\r\n` or `\r`). An
  inserted `kind:` line takes the ending of the line it is inserted
  before, or `\n` when that line has none.
- A missing final newline stays missing.
- A UTF-8 byte order mark stays at the start of the file.

Files that are not migrated are copied byte-for-byte.

## Idempotence

Running the rules on a migrated project changes nothing. Its documents
have version `2.0`, so none of them is a v1 document, and `weevr.yaml`
already exists. The fixture test checks this by migrating the v2 result
again.
