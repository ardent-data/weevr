# Guarantees

This page lists what weevr promises about your data, and the platform behavior
those promises rely on. Each entry has a stable name, such as
`merge.batch-match-keys-unique`. weevr's own test suite cites these names, so
every guarantee here has at least one test that checks it.

The concept pages explain how each behavior works and link here for the
promise itself.

## Data guarantees

### A merge batch holds each match key once {#merge-batch-match-keys-unique}

`merge.batch-match-keys-unique`

A merge batch that repeats a match key fails before any of its rows are
written. De-duplicate the batch on the match keys first, for example with a source
`dedup`.

### A null match key fails a merge {#merge-null-match-keys-fail}

`merge.null-match-keys-fail`

A standard merge needs a value in every match key column. A batch with a null
in one, first load included, fails with [E102](diagnostics.md#e102) before any
row or seed row is written.

### Delete and soft delete need a full batch {#merge-delete-needs-a-full-batch}

`merge.delete-needs-a-full-batch`

`on_no_match_source: hard_delete` or `soft_delete` acts on every target row missing
from the batch, so it is only allowed with `load.mode: full` (or no `load`
block). With a `write.scope`, which limits it to a part of the table,
`incremental_parameter` is allowed too. A thread that combines it with any other
load fails when its config loads, with [C488](diagnostics.md#c488), before any
data is read.

### Each merge outcome follows its own option {#merge-options-decide-each-outcome}

`merge.options-decide-each-outcome`

A merge handles each match outcome as its option says, independently of the
other two: `on_match` updates or ignores matched rows, `on_no_match_target`
inserts or ignores source rows with no match, and `on_no_match_source`
deletes, soft deletes or keeps target rows missing from the batch. An update
follows `update_when` and `update_rules`.

### A merge rerun changes nothing {#merge-rerun-changes-nothing}

`merge.rerun-changes-nothing`

Merge is idempotent by match key: rerunning with the same source data leaves
every stored row as it is. A matched row is updated only when a column other
than an audit column would change, and unmatched rows are inserted once. On a
table with deletion vectors, the rerun makes no commit. With
`update_when: always`, matched rows are updated on every run, to the same
values, and audit columns move.

### Scoped deletes stay inside the scope {#merge-scoped-deletes-stay-inside}

`merge.scoped-deletes-stay-inside`

With `write.scope`, `on_no_match_source` acts only on rows in the scope, in a
merge and in a dimension. A batch with a row outside `scope.where` fails with
[E148](diagnostics.md#e148) before anything is written.

### Overwrite replaces the target {#overwrite-replaces-the-target}

`overwrite.replaces-the-target`

Without a `write.scope`, `write.mode: overwrite` replaces the whole target with
the run's rows; no row from before the run remains. Rerunning with the same
inputs produces the same business data.

### A scoped overwrite replaces only its rows {#overwrite-scope-replaces-only-its-rows}

`overwrite.scope-replaces-only-its-rows`

With `write.scope`, an overwrite replaces the rows in the scope and leaves every
other row as it was. A batch with a row outside `scope.where` fails with
[E148](diagnostics.md#e148) before anything is written.

### Incremental reruns don't re-read processed rows {#watermark-reruns-do-not-duplicate}

`watermark.reruns-do-not-duplicate`

An incremental watermark load reads only rows beyond the stored watermark
(strictly greater, unless `watermark_inclusive: true`). Each run processes a
non-overlapping window, so rerunning over an unchanged source writes nothing
again, even with `write.mode: append`.

### A failed state save is recovered from the target's commit {#watermark-failed-save-recovers-from-commit}

`watermark.failed-save-recovers-from-commit`

An incremental append records its new watermark in the Delta commit that
writes the data. If saving the watermark to the state store fails after the
write, the next run finds the newer value in the target's commit history and
continues from it instead of re-appending the same rows. A watermark you set
in the store after that commit takes precedence.

### An unseeded append target with rows fails before writing {#watermark-unseeded-append-target-fails}

`watermark.unseeded-append-target-fails`

A first incremental run that finds no stored or recorded watermark, but an
append target that already holds rows, fails before writing rather than
re-appending the whole source. Seed the watermark or truncate the target (see
[Seed or reset a watermark](../concepts/idempotency.md#seed-or-reset-a-watermark)).
Merge targets are not affected.

### Threads sharing a new watermark store all start {#watermark-shared-store-first-use-succeeds}

`watermark.shared-store-first-use-succeeds`

Parallel threads that share a new `metadata_table` watermark store all succeed
on first use: the store's table is created once, and a thread that loses the
race to create it waits for the other thread's commit instead of failing.

### A CDC window merges each key's latest change {#cdc-latest-change-per-key-wins}

`cdc.latest-change-per-key-wins`

Before merging, weevr reduces each change window to the latest change per
key: the `delta_cdf` preset orders changes by commit version, and explicit
mappings order by the watermark column. When a delete and an update for a key
share its latest position, the delete wins. A delete and an insert at the same
position are a replacement instead
([see below](#cdc-delete-then-insert-replaces)).

### A delete followed by an insert replaces the row {#cdc-delete-then-insert-replaces}

`cdc.delete-then-insert-replaces`

A delete followed by an insert for the same key is a replacement: the key ends
with the inserted row's values, whether the insert comes later in the window or
shares the delete's position. A CDC target fed by an overwritten source keeps
its rows.

### Replaying a merged CDC window changes nothing {#cdc-replayed-window-is-a-no-op}

`cdc.replayed-window-is-a-no-op`

Replaying a change window that was already merged changes nothing, since an
insert for a key whose row is live is a no-op.

### A CDC window with a null match key fails {#cdc-null-match-keys-fail}

`cdc.null-match-keys-fail`

Every change window needs non-null match keys. A window with a null match key
fails before any of its rows are written.

### A soft-deleted key comes back when it reappears {#cdc-soft-deleted-key-comes-back}

`cdc.soft-deleted-key-comes-back`

With `on_delete: soft_delete`, a deleted row stays in the target with its flag
set. When its key comes back, an insert or an update for it writes the
change's values and clears the flag.

### A stored version ahead of the source fails the run {#cdc-stored-version-ahead-fails}

`cdc.stored-version-ahead-fails`

A `delta_cdf` stored version ahead of the source's latest version fails the
run, since the source was recreated or restored and its history no longer
holds that version.

### A CDC run reads its window at one source version {#cdc-window-read-at-one-version}

`cdc.window-read-at-one-version`

A CDC run reads changes up to the source version current when the run reads
them. A change committed while the run is under way waits for the next run,
and the stored watermark or version matches exactly the changes merged.

### A history-tracking dimension has one current row per key {#scd2-one-current-row-per-key}

`scd2.one-current-row-per-key`

With `track_history: true`, a change to a versioned column closes the key's
current row and inserts a new version, so each business key has exactly one
row with `_is_current` true.

### Closed history rows are kept {#scd2-closed-rows-keep-history}

`scd2.closed-rows-keep-history`

With `track_history: true`, later versions and deletes leave the key's closed
rows in place: a new version closes only the current row, and
`on_no_match_source: hard_delete` removes only current rows.

### A change to or from null is a change {#scd2-null-change-is-a-change}

`scd2.null-change-is-a-change`

With `track_history: true`, a versioned column that changes from null to a
value, or from a value to null, closes the key's current row and inserts a
new version, like any other change: change detection maps null to the
`__NULL__` sentinel before hashing. One known defect is outside this
guarantee: because the sentinel is text, a null replaced by the text
`__NULL__`, or the reverse, is currently not seen as a change.

### Overwrite columns are updated on every version {#scd2-overwrite-columns-update-every-version}

`scd2.overwrite-columns-update-every-version`

With `track_history: true`, a changed value in an `overwrite` change
detection group is updated in place on every version of the key, the current
row and all closed rows, without inserting a new version or changing the
validity columns (see
[Dimension Modeling](../guides/dimension-modeling.md)).

### A null business key fails a dimension merge {#dimension-null-business-keys-fail}

`dimension.null-business-keys-fail`

A dimension merge needs a value in every business key column. A batch with a
null in one, first load included, fails with [E102](diagnostics.md#e102) before
any row, seed row or system member is written.

### A standard dimension updates changed rows in place {#dimension-type-1-updates-in-place}

`dimension.type-1-updates-in-place`

A dimension without `track_history` uses standard merge on the business key:
a row whose values changed is updated in place, a new key is inserted, and
`static` columns are never updated. Under `hash_encoding: canonical` (the
default) every change to a hashed value is seen
([`keys.encoding-injective`](#keys-encoding-injective)). Under
`hash_encoding: legacy`, change detection hashes the values joined with `|`
and maps null to the text `__NULL__`, so a `|` moving between adjacent columns,
or a null replaced by the text `__NULL__` (or the reverse), is not seen as a
change (see [Hash encoding](yaml-schema/thread.md#hash-encoding)).

### Distinct keys never share a hash input {#keys-encoding-injective}

`keys.encoding-injective`

Under `hash_encoding: canonical` (the default), every hash a key block computes
(surrogate key, additional keys and change detection) is taken over an encoding
of the input values in which two different tuples of values never produce the same
text. A value is read as the target stores it or, for a key, as it arrived when its
column can't hold it. NULL is distinct from every value, including
the text `__NULL__`, and no character inside a value, such as `|`, can make two
tuples agree. Hash collisions of the algorithm itself are outside this
guarantee.
`hash_encoding: legacy` keeps the 1.x encoding and its known collisions.

### Added columns keep the table's rows {#drift-add-columns-keeps-rows}

`drift.add-columns-keeps-rows`

With `drift.columns: add`, a new output column is added to the Delta table by the
thread's own write (append, overwrite, merge, CDC merge and dimension merge).
weevr never drops columns, so adding one never removes data already in the table.

### Rows failing a quarantine rule are quarantined {#validation-error-rows-quarantined}

`validation.error-rows-quarantined`

A row that fails any validation rule with `on_failure: quarantine` is left out of the
target and kept in the project's Run Store, with the reasons it was rejected; rows that
pass every such rule reach the target. No later run, and no other rejection of the
same run, replaces rows already kept. When rejected rows can't be kept, the thread fails
and the target gets none of the batch (see
[Add validation rules](../how-to/add-validation-rules.md#step-2-understand-quarantine-behavior)).

### A param in a condition is one value {#condition-params-are-values}

`condition.params-are-values`

A `${param.x}` reference inside a condition is always one value and never part
of the expression's syntax, whatever the param holds. Inside quotes, the
param's text becomes part of that string. Outside quotes, a boolean stays a
boolean, a number stays a number, text that spells a number or `true`/`false`
reads as that value, and any other text becomes a string. A param holding
quotes, operators, or words such as `or` can't change how the condition reads.
A condition that is only a reference, `when: "${param.rule}"`, is the exception:
there the param's value is the whole expression (see
[Condition expressions](yaml-schema/weave.md#condition-expressions)).

### The most specific level wins {#inheritance-most-specific-wins}

`inheritance.most-specific-wins`

A thread's config inherits from four tiers: the project, the loom, the weave,
and the thread itself. For each `defaults:` key, the nearest tier that sets it
supplies the whole value, and the thread's own keys beat every tier's. The keys
the cascade merges (`naming`, audit columns, the target policies, `exports`, and
connections) follow their own rule in
[Cascade by key](../guides/config-resolution.md#cascade-by-key).

### A weave runs each thread after its dependencies {#weave-dependencies-run-first}

`weave.dependencies-run-first`

A weave's dependency graph defines which threads must complete before others
can start. A thread depends on the threads declared in its entry's
`dependencies` and on any thread whose target it reads as a source. It starts
only after all of them have completed; threads with no dependency between them
can run in parallel. Dependencies that form a cycle fail with
[D101](diagnostics.md#d101) before any thread runs.

## Operational preconditions

The guarantees above assume you run weevr this way. weevr does not enforce
these preconditions; breaking one can break the guarantees that name it.

### One run of a thread at a time {#runtime-no-overlapping-runs-of-a-thread}

`runtime.no-overlapping-runs-of-a-thread`

Don't start a thread while an earlier run of the same thread is still under
way. Two overlapping runs read the same stored watermark, so both process the
same window, and an append target receives it twice. Nothing in the state
store prevents this. Relied on by
[incremental reruns](#watermark-reruns-do-not-duplicate) and
[failed-save recovery](#watermark-failed-save-recovers-from-commit).

### Storage and driver clocks agree {#runtime-comparable-clocks}

`runtime.comparable-clocks`

Recovery after a failed state save compares the target commit's timestamp,
set by the storage service, with the time the state store was last saved, set
by the Spark driver. The two clocks must differ by less than the time between
one run's state save and the next run's write. Normal clock synchronization
keeps the difference far below that. Relied on by
[failed-save recovery](#watermark-failed-save-recovers-from-commit).

### The recorded watermark is in recent history {#state-stamp-within-history-window}

`state.stamp-within-history-window`

Recovery after a failed state save searches the target's latest 100 commits
for the recorded watermark. If 100 or more commits land on the target between
the failed save and the next run (other threads' state saves on a shared
target, `OPTIMIZE`, other writers), the recorded value is not found and the
stale stored value is used. Relied on by
[failed-save recovery](#watermark-failed-save-recovers-from-commit).

## Platform behavior weevr relies on

Spark, Delta and Fabric behavior that weevr's design takes into account, with
how it was established.

### A Delta read is not pinned across actions {#delta-no-snapshot-pinning-across-actions}

`delta.no-snapshot-pinning-across-actions`

A Delta table read by path or name is resolved again by each Spark action, so
two actions on the same DataFrame can see different table versions; caching
does not pin it, and reading with a version does. This is why incremental and
CDC loads read their window at one version
([one-version reads](#cdc-window-read-at-one-version)). Observed on OSS Spark
4.1.1 with Delta 4.2.0.

### The Native Execution Engine can turn ANSI mode off {#nee-ansi-may-reset-during-planning}

`nee.ansi-may-reset-during-planning`

On Fabric Runtime 2.0 with the Native Execution Engine on, query planning can
leave `spark.sql.ansi.enabled` off even when the session turned it on. weevr
doesn't rely on ANSI mode, and records the setting at the start and end of
each run so a change shows in the run's telemetry. Observed 2026-11-03, and again
2026-12-29 on the default release channel; the early access channel kept the setting.

### Observed row counts on Delta writes {#nee-delta-write-observation-counts}

`nee.delta-write-observation-counts`

weevr's per-step row counts come from Spark observations. On Fabric Runtime
2.0 with the Native Execution Engine on, an observation on a Delta write
reports zero rows, without an error; with the Native Execution Engine off, it
is correct. Treat per-step counts as unreliable on such runs (see
[Observability](../guides/observability.md)). The rows written come from the
Delta commit and are not affected. Observed 2026-12-04, and again 2026-12-29 on the
default release channel; the early access channel counted correctly.
