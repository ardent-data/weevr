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
written. Rows with a null match key are exempt (see
[Null-safe key handling](../concepts/idempotency.md#null-safe-key-handling)).
De-duplicate the batch on the match keys first, for example with a source
`dedup`.

### Delete and soft delete need a full batch {#merge-delete-needs-a-full-batch}

`merge.delete-needs-a-full-batch`

`on_no_match_source: delete` or `soft_delete` acts on every target row missing
from the batch, so it is only allowed with `load.mode: full` (or no `load`
block). A thread that combines it with an incremental or CDC load fails when
its config loads, with [C488](diagnostics.md#c488), before any data is read.

### Overwrite replaces the target {#overwrite-replaces-the-target}

`overwrite.replaces-the-target`

`write.mode: overwrite` replaces the whole target with the run's rows; no row
from before the run remains. Rerunning with the same inputs produces the same
business data.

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

### A CDC window merges each key's latest change {#cdc-latest-change-per-key-wins}

`cdc.latest-change-per-key-wins`

Before merging, weevr reduces each change window to the latest state per key:
the `delta_cdf` preset orders changes by commit version, and explicit mappings
order by the watermark column. Ties at the same position resolve by operation
precedence — a delete outranks an update, which outranks an insert.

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
`on_no_match_source: delete` removes only current rows.

### Null business keys match in a dimension merge {#dimension-null-business-keys-match}

`dimension.null-business-keys-match`

A dimension merge compares business keys null-safely: a row whose business
key is null, or partly null, matches its earlier version and is versioned like
any other key.
