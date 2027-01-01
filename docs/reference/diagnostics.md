# Diagnostic Codes

Every problem weevr reports carries a stable code: one letter for the
area and three digits. Match on the code, never on the message. Messages
are written for people and may be reworded in any release; a code keeps
its meaning and is never reused.

Each code also has a kebab-case name that reads well in logs. Names may
be sharpened in a minor release; the code does not change.

| Letter | Area |
|--------|------|
| `C` | Config files: parsing, schema, envelope, references, rules |
| `P` | Variables and parameters |
| `R` | Registries: lookups, column sets, connections |
| `D` | Plan and dependencies |
| `S` | Sources, targets and storage |
| `E` | Execution |
| `Q` | Data quality |

Stability: **stable** codes keep their meaning; **experimental** codes
may change before they are marked stable; **deprecated** codes are no
longer emitted from the version shown.

The record each problem is reported as is described in the
[Diagnostics API](api/diagnostics.md). The same list is available as JSON in
[`diagnostics.json`](https://github.com/ardent-data/weevr/blob/main/docs/schema/diagnostics.json).

!!! note "Generated page"

    This page is generated from the code registry by
    `scripts/generate_diagnostics.py`. Do not edit it by hand.

## C0xx — Reading and parsing

### C001

`config-file-not-found` · error · stable

The config file does not exist.

### C002

`config-file-unreadable` · error · stable

The config file exists but could not be read.

### C003

`config-file-not-utf8` · error · stable

The config file is not valid UTF-8 text.

### C004

`empty-config` · error · stable

The config file is empty or holds only null.

### C005

`yaml-syntax-error` · error · stable

The config file is not valid YAML.

### C006

`config-not-a-mapping` · error · stable

The top level of the config is not a mapping.

### C007

`unsupported-extension` · error · stable

The file extension is not one weevr loads (.thread, .weave, .loom, .warp, .yaml, .yml).

### C008

`item-definition-invalid` · error · stable

A Fabric item definition part is malformed: no path, payload or payload type, a payload type other
than InlineBase64, a payload that is not base64, or a path that is absolute, escapes the item, or
repeats.

## C1xx — Schema shape

### C100

`schema-violation` · error · stable

The config does not match the schema, in a way no more specific code covers.

### C101

`missing-field` · error · stable

A required key is missing.

### C102

`wrong-type` · error · stable

A value has the wrong type: one code for every type (string, number, boolean, list, mapping), and
for a value no member of a union accepts.

### C103

`invalid-value` · error · stable

A value is not allowed: not one of the allowed values, or not in the required form.

### C104

`unknown-step-type` · error · stable

A pipeline or hook step names no known step type.

### C105

`value-out-of-range` · error · stable

A value breaks a length, range or pattern limit.

### C110

`unknown-key` · error · experimental

A key the block does not define.

### C111

`removed-key` · error · stable

A key this version no longer reads; the hint says why it was removed.

### C112

`renamed-key` · error · stable

A key this version reads under a new name; expected names the new key.

## C2xx — Envelope, kind and version

### C201

`missing-config-version` · error · stable

The config has no config_version.

### C202

`invalid-config-version` · error · stable

config_version is not a 'major.minor' string of integers.

### C203

`unsupported-config-version` · error · stable

config_version names a major version this release does not read. A 1.x version is a v1 document; the
hint names the weevr-cli migrate command.

### C204

`unknown-config-kind` · error · stable

The config's kind is not one weevr knows.

### C205

`name-mismatch` · error · stable

The declared name does not match the file name without its extension.

### C206

`missing-kind` · error · stable

The document declares no kind. The hint names the weevr-cli migrate command.

### C207

`kind-extension-mismatch` · error · stable

The declared kind disagrees with the file's typed extension; expected names the kind.

### C208

`engine-version-unsatisfied` · error · stable

The installed weevr is outside the project's requires_weevr specifier, or its version cannot be
determined (no package metadata); the message names the cause.

### C209

`project-root-not-found` · error · stable

The Context's project directory holds no weevr.yaml; expected lists every location probed.

### C210

`reserved-project-block` · error · stable

weevr.yaml declares a project-scope variables block, which is reserved and not yet supported.

## C3xx — References and entry forms

### C301

`reference-not-found` · error · stable

A ref names a file that does not exist, or a named weave has no file or inline body.

### C302

`circular-reference` · error · stable

A ref leads back to a file already being loaded.

### C303

`reference-outside-project` · error · stable

A ref or weave name resolves to a path outside the project root.

### C304

`invalid-reference` · error · stable

A ref is not a path string.

### C305

`missing-entry-name` · error · stable

An inline weave or thread entry has no name.

### C306

`duplicate-entry-name` · error · stable

Two thread entries in a weave have the same effective name.

### C307

`missing-entry-alias` · error · stable

A thread ref appears more than once in a weave without 'as' aliases.

### C308

`invalid-foreach` · error · stable

A foreach block is missing a required part or has a part of the wrong shape.

### C309

`foreach-not-supported` · error · stable

A foreach block appears where steps are not expanded (inside a 'with' sub-pipeline).

### C310

`warp-not-found` · error · stable

A named warp file is not in any searched location.

### C311

`absolute-path-reference` · error · stable

A reference is an absolute path or URI where a path relative to the project belongs.

### C312

`unsupported-reference-scheme` · error · stable

A reference names a scheme (scheme://) where a project-relative path belongs.

### C313

`name-only-entry` · error · stable

A weave or thread entry gives a name but carries neither ref: nor an inline body.

### C314

`relative-data-path-in-memory` · error · stable

A source, lookup source or column set gives a relative file path in a project loaded from memory,
which has no folder to resolve it against.

### C315

`orphan-warp` · warning · stable

A .warp file in the project matches no thread's target and is named by no warp: entry.

### C316

`remote-source-needs-engine` · error · stable

A remote config URI was given where only the core package is used to read it.

### C350

`duplicate-weave-name` · error · stable

Two weave entries in a loom resolve to the same name.

## C4xx — Config rules

### C400

`invalid-config` · error · stable

A config rule was broken, in a way no more specific code covers.

### C401

`empty-collection` · error · stable

A list, mapping or pattern that must have content is empty.

### C402

`conflicting-options` · error · stable

Two or more options that exclude each other are set together.

### C403

`missing-required-option` · error · stable

An option required by the block's kind, mode or other options is not set.

### C404

`option-not-applicable` · error · stable

An option is set that the block's kind or mode does not use.

### C405

`values-must-differ` · error · stable

Two options must hold different values but are equal.

### C406

`value-out-of-order` · error · stable

A range's start comes after its end, or equals it where the rule needs a strict order.

### C407

`invalid-variant-path` · error · stable

A `variant_extract` path isn't one Spark takes: `$`, then `.name`, `['name']`, `["name"]` or `[0]`
for each level.

### C440

`column-in-several-groups` · error · stable

A column is listed in more than one group where each column may belong to only one.

### C441

`incremental-dedup-order` · error · stable

A deduplication on an incremental read does not keep the latest row by the watermark.

### C442

`name-collision` · error · stable

A name or alias collides with another name in the same scope.

### C443

`forward-reference` · error · stable

A name is used before it is declared.

### C444

`duplicate-column` · error · stable

A column name is declared more than once.

### C445

`undeclared-column-reference` · error · stable

A key or reference names a column that is not declared.

### C446

`key-column-count` · error · stable

A generated key has the wrong number of input columns for its strategy: copy takes exactly one,
concat at least two.

### C447

`key-strategy-placement` · error · stable

A generated key uses a strategy its declaration site does not allow: none is only for a dimension
surrogate_key.

### C480

`cdc-requires-merge` · error · stable

A thread in cdc load mode does not write with mode 'merge'.

### C481

`cdc-requires-watermark-column` · error · stable

A cdc mapping with update or delete values has no load.watermark_column to order same-key changes.

### C482

`incremental-watermark-overwrite` · error · stable

A thread in incremental_watermark load mode would overwrite its target with each incremental slice.

### C483

`incremental-parameter-without-param` · warning · stable

A thread in incremental_parameter load mode references no ${param.*} variable in its steps or
sources.

### C484

`watermark-inclusive-append` · warning · stable

An inclusive watermark with write mode 'append' can duplicate rows on re-reads.

### C485

`dimension-derived-write-field` · error · stable

A thread with a dimension target sets a write field the engine derives itself.

### C486

`dimension-write-mode` · error · stable

A thread with a dimension target sets write.mode, but dimension targets always merge.

### C487

`dimension-keys-field` · error · stable

A thread with a dimension target sets a keys field that belongs in the dimension block.

### C488

`merge-delete-partial-load` · error · stable

A thread sets write.on_no_match_source to hard_delete or soft_delete but does not load in full, so
each run would remove every target row outside its batch.

### C490

`scope-defaults-execution-ignored` · warning · stable

A loom or weave declares defaults.execution, which thread-scoped execution does not apply.

### C491

`thread-execution-ignored` · warning · stable

A thread declares an execution block, which is not applied at thread scope.

### C492

`weave-trace-ineffective` · warning · stable

A weave sets telemetry spans: true under a loom whose effective spans setting is false.

### C493

`auto-warp-read-only-source` · error · stable

A thread sets warp_mode: auto in a project loaded from a source the engine can't write to (remote or
in memory).

### C494

`telemetry-setting-ignored` · warning · stable

A thread or weave below the run's root declares a telemetry setting that only a wider scope applies:
a thread's level, spans, redact, user_identity, spark_conf, spark_conf_dump, defaults or step_rows,
a weave's redact, user_identity, spark_conf, spark_conf_dump, defaults or step_rows under a loom, or
sinks on either: a run builds its sinks from its root config only.

### C495

`variant-in-warp` · warning · stable

A warp declares a variant column. In Fabric, Direct Lake can't load a table with one, and the SQL
analytics endpoint leaves the column out. `target.allow_variant: true` says that this is intended.
The columns are in `expected`.

## D1xx — Plan and dependencies

### D100

`plan-failed` · error · stable

A weave's plan could not be built, in a way no more specific code covers.

### D101

`circular-dependency` · error · stable

The threads of a weave depend on each other in a cycle.

### D102

`conflicting-target-writers` · error · stable

Several threads write one target without being ordered or condition-gated.

### D103

`undefined-dependency` · error · stable

A thread declares a dependency on a thread the weave does not define.

### D104

`weave-not-found` · error · stable

A loom lists a weave the loaded config does not hold.

## E1xx — Execution

### E101

`duplicate-batch-keys` · error · stable

A merge batch has duplicate business keys or match keys.

### E102

`null-batch-keys` · error · stable

A merge batch or CDC window has rows with a null key.

### E103

`execution-failed` · error · stable

An uncoded exception failed a thread or the run; the exception class is in `expected`.

### E104

`fact-fk-column-missing` · error · stable

A fact foreign-key column is absent from the output.

### E110

`condition-probe-failed` · warning · stable

A condition builtin could not read its table.

### E111

`assertion-errored` · warning · stable

An assertion could not be evaluated.

### E112

`capture-failed` · warning · stable

A sample, row count or step-stats capture failed.

### E113

`observation-harvest-timeout` · warning · stable

An observation read timed out.

### E114

`fact-sentinel-missing` · warning · stable

A fact foreign-key column holds no sentinel values.

### E115

`no-threads-matched` · warning · stable

The `tags` or `threads` filter matched no thread.

### E116

`orphan-warps-skipped` · warning · stable

The unused-warp check was skipped for a remote project.

### E117

`preview-thread-skipped` · warning · stable

Preview skipped a thread that reads a table this run has not written yet.

### E118

`preview-thread-failed` · error · stable

Preview failed for a thread; the run's status is partial or failure.

### E119

`rows-written-unknown` · warning · stable

A successful write's row count could not be attributed, so it is reported as unknown.

### E120

`sink-failed` · warning · stable

A telemetry sink raised; the run went on, and the sink kept receiving records.

### E121

`sink-fallback` · warning · stable

The log4j sink found no driver JVM (as under Spark Connect) and wrote to standard output instead.

### E122

`run-files-skipped` · warning · stable

Run files were not written: the project has no Run Store and the sink names no path.

### E123

`redaction-disabled` · warning · stable

Telemetry redaction was turned off; secret values may appear in telemetry output.

### E124

`advisory-check-failed` · warning · stable

A post-write advisory check could not run; the exception class is in `expected`.

### E125

`key-input-column-missing` · error · stable

A column a key needs (a business key, or a generated key's input or existing column), or that a
change-detection group names, is absent from the output; or `previous_columns` tracks a column that
neither the output nor the table has. The missing columns are in `expected`.

### E126

`unmapped-values` · warning · stable

A map step with `on_unmapped: warn` met values its mapping doesn't list; they were kept.

### E127

`drift-aborted` · error · stable

The output doesn't match the target table and `target.drift` says to stop, or rows to quarantine
have a column of their own named `__reasons`; no rows were written.

### E128

`drift-columns-discarded` · warning · stable

Output columns the target table doesn't have were left out of the load.

### E129

`drift-columns-missing` · warning · stable

Target columns the output lacks were written as null, or, with an update rule, kept in the rows a
merge updated.

### E130

`drift-values-nulled` · warning · stable

Values that don't fit their target column's type were written as null.

### E131

`drift-rows-quarantined` · warning · stable

Rows with values that don't fit their target column's type were quarantined.

### E132

`drift-rows-discarded` · warning · stable

Rows with values that don't fit their target column's type were left out of the load.

### E133

`drift-table-changed` · info · stable

The target table's columns were changed to match the output: added, or widened.

### E134

`quarantine-without-run-store` · error · stable

The thread has rows to quarantine and no Run Store to keep them in; none of its rows were written.

### E135

`quarantine-write-failed` · error · stable

Quarantined rows, or their line in the Run Store's `quarantine` table, couldn't be written; none of
the thread's rows were written to the target.

### E136

`stored-keys-of-another-type` · error · stable

The target's stored keys were made from another type than its columns have, so stored rows would no
longer match; no rows were written to the target.

### E137

`cast-failed` · error · stable

Values can't be cast to the type a cast step or a target column mapping gives them, and its
`on_error` is `abort`; none of the thread's rows were written. The column is in `expected`.

### E138

`setting-does-not-fit-column` · error · stable

A fill value, a pivot value, a CDC operation value or a warp column's default can't be cast to its
column's type; none of the thread's rows were written. The column is in `expected`.

### E139

`extraction-failed` · error · stable

A `variant_extract` step met text that isn't valid JSON, or a value that doesn't fit its field's
type, and `on_error` is `abort`; none of the thread's rows were written. The source column or the
field is in `expected`.

### E140

`step-input-type` · error · stable

A step reads a column of a type it can't work on, such as an `explode` of text; nothing was written.
The column is in `expected`.

### E141

`step-output-exists` · error · stable

A step would make a column whose name another column already has; nothing was written. The names are
in `expected`.

### E142

`variant-in-target` · warning · stable

A thread writes a variant column. In Fabric, Direct Lake can't load a table with one, and the SQL
analytics endpoint leaves the column out. `target.allow_variant: true` says that this is intended.
The columns are in `expected`.

### E143

`variant-upgrade-blocked` · error · stable

A thread would add the first variant column to an existing table. In Fabric, Direct Lake models on
the table would stop refreshing and keep their old rows. Set `target.allow_variant: true` to allow
it. The columns are in `expected`.

### E144

`update-rule-column-missing` · error · stable

`write.update_rules` names a column that neither the output nor the target table has, so the rule
would do nothing; nothing was written. The columns are in `expected`.

### E145

`update-rule-needs-order` · error · stable

A `max` or `min` rule of `write.update_rules` is on a column whose type has no order, such as a map
or a variant; nothing was written. The columns are in `expected`.

### E146

`change-hash-not-stored` · error · stable

`write.update_when` is `hash_differs`, and the target table has no column for the change-detection
hash, so there is nothing to compare; nothing was written. Add the column to the table, or use
`columns_differ`. The column is in `expected`.

### E147

`change-hash-input-not-stored` · error · stable

An update rule covers a column of the change-detection hash, so the hash is made from the stored
row, and the target doesn't store another column of the hash; nothing was written. The columns are
in `expected`.

### E148

`row-outside-write-scope` · error · stable

The batch has rows that don't meet `write.scope.where`, or for which it is null; nothing was
written. Make the source filter and the scope agree.

### E149

`write-scope-not-usable` · error · stable

`write.scope` can't be applied: it names a column that the output or the target table lacks, or
`where` isn't a true-or-false condition on the target's own columns (no subquery, no table prefix);
nothing was written.

### E150

`write-scope-column-type` · error · stable

`write.scope.columns` has a column whose type can't be a scope, such as a double or a struct, or
whose values don't fit the type the target stores; nothing was written. The columns are in
`expected`.

### E151

`write-scope-too-many-values` · error · stable

The batch has more combinations of `write.scope.columns` values than a scope may have; nothing was
written. Use fewer or coarser columns, or `where`.

## P1xx — Variables and parameters

### P101

`missing-required-parameter` · error · stable

A required parameter has no runtime value and no default.

### P102

`parameter-type-mismatch` · error · stable

A parameter value is not of the type its declaration names.

### P103

`invalid-parameter-format` · error · stable

A date or timestamp parameter is not in the expected ISO format.

### P110

`unresolved-variable` · error · stable

A ${...} variable has no value and no default.

### P111

`bare-variable-reference` · error · stable

A ${...} reference names no namespace: ${x} instead of ${param.x}.

### P112

`unknown-variable-namespace` · error · stable

A ${...} reference starts with an unknown namespace, or names an unknown key of a thread, weave,
loom or fabric namespace.

### P113

`fabric-reference-deferred` · warning · stable

A ${fabric.x} reference is left unresolved because the load has no Fabric context: a core loader
given no fabric_context. An error under strict_params.

### P120

`undeclared-parameter` · warning · stable

A ${param.x} reference is bound, but no params: declaration in its scope chain covers it. An error
under strict_params.

### P121

`unused-supplied-parameter` · warning · stable

A runtime parameter is supplied that nothing in the loaded tree declares or references. An error
under strict_params.

### P122

`pin-ignored-by-upstream-asset` · warning · stable

A weave or thread entry pins a parameter that a registry asset declared above the entry reads; the
asset resolved in its own scope, so the pin does not retarget it. Never an error, even under
strict_params.

### P123

`unconsumed-pin` · warning · stable

A weave or thread entry pins a parameter that nothing beneath the entry reads or declares.

## Q1xx — Quality gates

### Q101

`quality-gate-failed` · error · stable

A quality gate's check did not hold. An error when the gate stopped its loom, weave or thread;
otherwise at the gate's `severity`.

### Q102

`quality-gate-unevaluable` · error · stable

A quality gate's check could not be evaluated. An error when the gate stopped its loom, weave or
thread; otherwise at the gate's `severity`.

## Q2xx — Validation rules

### Q201

`validation-rule-unevaluable` · error · stable

A validation rule that quarantines or aborts cannot be evaluated by Spark.

### Q202

`validation-rule-unapplied` · warning · stable

A validation rule with `on_failure: warn` cannot be evaluated by Spark, so it was not applied.

## R1xx — Lookups and column sets

### R101

`lookup-key-values-overlap` · error · stable

A lookup's key and value columns overlap.

### R120

`undefined-resolve-lookup` · error · stable

A resolve step names a lookup that no visible scope defines.

### R121

`undefined-resolve-lookup-ignored` · warning · stable

A resolve step with on_failure: warn names a lookup that no visible scope defines.

### R122

`undefined-source-lookup` · error · stable

A lookup-bound source names a lookup that no visible scope defines.

### R123

`source-lookup-outside-thread` · warning · stable

A thread loaded on its own has a lookup-bound source whose lookup it does not define.

### R124

`undefined-column-set` · error · stable

A rename step names a column set that no visible scope defines.

### R125

`column-set-outside-thread` · warning · stable

A thread loaded on its own has a rename step whose column set it does not define.

### R140

`unknown-audit-template` · error · stable

An audit template name is neither user-defined nor a built-in preset.

### R150

`chained-thread-repeats-audit-columns` · warning · stable

A thread reads another thread's target and would add the audit columns that target already carries.

## R2xx — Connections

### R201

`undefined-connection` · error · stable

A source or target names a connection no scope declares.

### R202

`connection-outside-thread` · warning · stable

A thread loaded on its own names a connection that neither it nor the project declares.

### R203

`unseeded-default-connection` · error · stable

The default connection is used with no attached lakehouse, no Context workspace and lakehouse, and
no declaration named default.

### R205

`session-seeded-connection` · info · stable

A reference uses the default connection, which validate can't check without an attached lakehouse.

### R206

`fuse-path-write` · warning · stable

A target or export path is a /lakehouse/ mount path; it writes to the session's mounted lakehouse,
which weevr 1.x could not do.

### R207

`mixed-name-and-guid` · error · stable

A connection's workspace and lakehouse mix a name and a GUID; OneLake needs both as names or both as
GUIDs.

## S1xx — Source and target existence

### S101

`source-not-found` · error · stable

A source does not exist at its resolved location.

### S102

`source-probe-failed` · error · stable

A source's existence could not be checked, because probing its location failed.

## S2xx — Delta storage

### S201

`run-store-foreign-project` · warning · stable

The project's own Run Store schema already holds another project's execution history.

### S202

`storage-mismatch` · warning · stable

An existing table doesn't have a setting `target.storage` declares; the message gives the statement
that changes it.

### S203

`storage-reconciled` · info · stable

An existing table was altered to match a `target.storage` setting (`reconcile: true`).

### S204

`storage-state-unreadable` · warning · stable

An existing table's settings couldn't be read, so `target.storage` wasn't compared with them.

### S205

`widening-unavailable` · warning · stable

`drift.data_type: widen` is set, but type widening is off on the existing table, so a wider type
stops the thread.

## Removed and renamed keys

A key listed here fails the load with `C111` (removed) or `C112` (renamed),
naming what to write instead. `*` matches any one key or list item.

| Kind | Key | Replacement or reason | Removed in |
|------|-----|-----------------------|------------|
| thread | `/type` | `/kind` | 2.0 |
| weave | `/type` | `/kind` | 2.0 |
| loom | `/type` | `/kind` | 2.0 |
| params | `/type` | `/kind` | 2.0 |
| warp | `/type` | `/kind` | 2.0 |
| thread | `/defaults/audit_columns` | `/defaults/target/audit_columns` | 2.0 |
| weave | `/defaults/audit_columns` | `/defaults/target/audit_columns` | 2.0 |
| loom | `/defaults/audit_columns` | `/defaults/target/audit_columns` | 2.0 |
| project | `/defaults/audit_columns` | `/defaults/target/audit_columns` | 2.0 |
| thread | `/execution/log_level` | `/telemetry/level` | 2.0 |
| thread | `/execution/trace` | `/telemetry/spans` | 2.0 |
| weave | `/execution/log_level` | `/telemetry/level` | 2.0 |
| weave | `/execution/trace` | `/telemetry/spans` | 2.0 |
| loom | `/execution/log_level` | `/telemetry/level` | 2.0 |
| loom | `/execution/trace` | `/telemetry/spans` | 2.0 |
| project | `/execution/log_level` | `/telemetry/level` | 2.0 |
| project | `/execution/trace` | `/telemetry/spans` | 2.0 |
