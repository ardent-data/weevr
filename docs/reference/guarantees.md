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
