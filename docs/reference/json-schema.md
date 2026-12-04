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
minor release.

[`record.json`][record] describes one telemetry record, the shape of a
log line, lifecycle event or diagnostic as text sinks write it. Its
`events` key lists every `event_name` with its stability marker and the
attributes it carries (type, whether required, and the attribute's own
marker). A `stable` event's shape changes only in a major release; an
`experimental` event or attribute may change in a minor release; a
`deprecated` event names the version that removes it. Every record also
carries its marker in the `weevr.stability` attribute.

[run-summary]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/run-summary.json
[telemetry]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/telemetry.json
[record]: https://github.com/ardent-data/weevr/blob/main/docs/schema/output/record.json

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
