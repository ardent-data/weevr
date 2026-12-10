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
