# JSON Schema

Machine-readable JSON Schema files are available for all three
weevr configuration types. These schemas are generated from the
Pydantic models that the engine uses for validation, so they
always reflect the accepted configuration surface.

## Schema Files

| File | Description |
|------|-------------|
| [`thread.json`][thread] | Thread configuration |
| [`weave.json`][weave] | Weave configuration |
| [`loom.json`][loom] | Loom configuration |
| [`weevr.json`][combined] | Combined (all of them) |
| [`warp.json`][warp] | Warp schema contract |
| [`project.json`][project] | Project document (`weevr.yaml`) |

[thread]: https://github.com/ardent-data/weevr/blob/main/docs/schema/thread.json
[weave]: https://github.com/ardent-data/weevr/blob/main/docs/schema/weave.json
[loom]: https://github.com/ardent-data/weevr/blob/main/docs/schema/loom.json
[combined]: https://github.com/ardent-data/weevr/blob/main/docs/schema/weevr.json
[warp]: https://github.com/ardent-data/weevr/blob/main/docs/schema/warp.json
[project]: https://github.com/ardent-data/weevr/blob/main/docs/schema/project.json

Run outputs have schemas too, under `output/`:
[`run-summary.json`][run-summary] for the run summary and
[`telemetry.json`][telemetry] for the full run telemetry tree. They
describe the JSON as serialized (`model_dump_json()`), so a consumer in
any language can validate a stored run. The summary schema carries the
summary's `version`; fields marked experimental in it may change in a
minor release. [`execution-history.json`][execution-history] describes
one row of the Run Store's `execution_history` table: flat, every
column nullable, and new columns only ever added.
[`validation-results.json`][validation-results] describes one row of its
`validation_results` table, one evaluated check, and
[`quarantine.json`][quarantine] one row of its `quarantine` table, one set
of rejected rows, with the same rules.
[`delta-sink.json`][delta-sink] describes one row of a `delta` telemetry
sink's table, a record or a run's summary row, with the same rules.

[`record.json`][record] describes one telemetry record, the shape of a
log line, lifecycle event or diagnostic as text sinks write it. Its
`events` key lists every `event_name` with its stability marker and the
attributes it carries (type, whether required, and the attribute's own
marker). A `stable` event's shape changes only in a major release; an
`experimental` event or attribute may change in a minor release; a
`deprecated` event names the version that removes it. Every record also
carries its marker in the `weevr.stability` attribute.

[`attributes.json`][attributes] lists every attribute weevr emits, all
named under `weevr.*`, with its JSON type and tier. Tier 1 holds bounded
values (config-defined names, enums, ids, counts) and may go anywhere,
including span attributes and metric labels. Tier 2 holds unbounded
config-derived values (resolved settings, expressions, error text) and is
never on span or link attributes or metric labels. Span-event attributes
may be tier 2, capped and redacted like records; so may records,
`telemetry.json` and the run summary. Row-level data values never appear,
with one exception: a thread's watermark values
(`watermark_previous_value`, `watermark_new_value`) are run state, kept in
`telemetry.json` as tier-2 values and never on a span or link attribute or
a metric label. The run summary does not carry them. Error text is kept
verbatim apart from secret masking, so an error raised by Spark may quote a
data value from the row it failed on.
A name holding `<...>` stands for a family of names. The file also gives
the size caps: strings are cut at `string_max_bytes` UTF-8 bytes and
lists and mappings at `collection_max_items` entries, with the cut part
replaced by the `truncation_marker` (`…[truncated N]`).

[run-summary]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/run-summary.json
[telemetry]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/telemetry.json
[execution-history]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/execution-history.json
[validation-results]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/validation-results.json
[quarantine]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/quarantine.json
[record]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/record.json
[attributes]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/attributes.json
[delta-sink]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/delta-sink.json

## Usage with LLMs

Paste the contents of `weevr.json` into your LLM context to
enable accurate YAML generation. For a curated reference
document with examples, see
[llms-full.txt](https://github.com/ardent-data/weevr/blob/main/llms-full.txt).

## Usage with IDE Extensions

Many YAML editor extensions support JSON Schema for
autocompletion and validation. Point the extension at the
raw GitHub URL for the relevant schema file:

```text
https://raw.githubusercontent.com/ardent-data/weevr/main/docs/schema/thread.json
```

## Regenerating

Schemas, the output schemas included, are committed as static files and
verified by CI. To regenerate after model changes:

```bash
uv run python scripts/generate_schema.py
```

To check if schemas are up-to-date without writing:

```bash
uv run python scripts/generate_schema.py --check
```
