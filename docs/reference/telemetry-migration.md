# Telemetry Migration (v1 to v2)

weevr 2.0 replaces the v1 telemetry classes with one typed tree. A run's
telemetry is a `RunTelemetry`, and its `root` is the node of the config
that ran: a `LoomNode`, `WeaveNode` or `ThreadNode`, all in
`weevr.telemetry.tree`. The tree serializes to JSON and reads back with
weevr-core alone, so a stored run can be rendered later without the
engine.

This page maps every public field of the v1 telemetry classes to its v2
home. Removed classes have no alias at their old import path.

## What changed

- `ThreadTelemetry`, `WeaveTelemetry` and `LoomTelemetry` become
  `ThreadNode`, `WeaveNode` and `LoomNode`. Each node has a `kind`
  (`"thread"`, `"weave"`, `"loom"`) that identifies it when read back
  from JSON, and a `child_spans` list holding the hook, lookup,
  column-set and CTE spans recorded under it.
- `RunResult.telemetry` holds a `RunTelemetry` instead of the outermost
  telemetry object. Read the old object from `RunResult.telemetry.root`.
  `ThreadResult`, `WeaveResult` and `LoomResult` keep a `telemetry`
  field; it now holds their node.
- The `ThreadTrace`, `WeaveTrace` and `LoomTrace` wrappers and the
  `weevr.telemetry.trace` module are removed. The engine never built
  them; `to_spans()` on `RunTelemetry` or any node flattens the tree
  into spans in tree order.
- `ExecutionSpan` gains `duration_ms`, computed from `start_time` and
  `end_time` (`None` while the span is open) and included in JSON
  output. Nodes expose the same value as `duration_ms`.
- `HookResult`, `LookupResult` and `GateResult` live in
  `weevr.telemetry.payloads`, with no alias at their old paths.

- `ExecutionSpan` also gains `kind`, `status_message`, `trace_flags`,
  `trace_state`, `links` and the `dropped_*_count` fields, as in OTel.
  `RunTelemetry` carries a `resource` and a `scope`.
- Nodes gain outcome fields (`status`, and on a thread `error`,
  `write_mode`, `target_path` and `output_schema`) and `diagnostics`,
  the coded errors and warnings raised while the node ran.
- Nodes gain `measurements`, a list of `Measurement` values (name under
  `weevr.*`, value, unit, and instrument kind `counter`, `gauge` or
  `histogram`). It defaults to empty, so stored runs still load;
  `weevr.telemetry.tree.node_measurements(node)` derives a node's row
  counts and its node, action and lookup durations from its fields.
- `RunResult.run_summary` is a new, versioned `RunSummary`, with a
  published JSON Schema (see [JSON Schema](json-schema.md)).

In the tables below, a v2 home of the form `X.field` means the field
keeps its name and meaning on `X`.

## Telemetry tree

| v1 class | v1 field | v2 home |
|---|---|---|
| `LoomTelemetry` | `resolved_params` | `LoomNode.resolved_params` |
| `LoomTelemetry` | `span` | `LoomNode.span` |
| `LoomTelemetry` | `weave_telemetry` | `LoomNode.weaves` (renamed; same keys, values are `WeaveNode`) |
| `WeaveTelemetry` | `column_set_results` | `WeaveNode.column_set_results` |
| `WeaveTelemetry` | `hook_results` | `WeaveNode.hook_results` |
| `WeaveTelemetry` | `lookup_results` | `WeaveNode.lookup_results` |
| `WeaveTelemetry` | `resolved_params` | `WeaveNode.resolved_params` |
| `WeaveTelemetry` | `span` | `WeaveNode.span` |
| `WeaveTelemetry` | `thread_telemetry` | `WeaveNode.threads` (renamed; same keys, values are `ThreadNode`) |
| `WeaveTelemetry` | `variables` | `WeaveNode.variables` |
| `ThreadTelemetry` | `assertion_results` | `ThreadNode.assertion_results` |
| `ThreadTelemetry` | `audit_columns_applied` | `ThreadNode.audit_columns_applied` |
| `ThreadTelemetry` | `cdc_deletes` | `ThreadNode.cdc_deletes` |
| `ThreadTelemetry` | `cdc_inserts` | `ThreadNode.cdc_inserts` |
| `ThreadTelemetry` | `cdc_updates` | `ThreadNode.cdc_updates` |
| `ThreadTelemetry` | `drift_action_taken` | `ThreadNode.drift[].action`, one entry per kind of drift |
| `ThreadTelemetry` | `drift_columns` | `ThreadNode.drift_columns` |
| `ThreadTelemetry` | `drift_detected` | `ThreadNode.drift_detected` |
| `ThreadTelemetry` | `drift_missing_columns` | `ThreadNode.drift_missing_columns` |
| `ThreadTelemetry` | `drift_mode` | `ThreadNode.drift[].setting`, one entry per kind of drift |
| `ThreadTelemetry` | `export_results` | `ThreadNode.export_results` |
| `ThreadTelemetry` | `load_mode` | `ThreadNode.load_mode` |
| `ThreadTelemetry` | `resolved_params` | `ThreadNode.resolved_params` |
| `ThreadTelemetry` | `rows_after_transforms` | `ThreadNode.rows_after_transforms` |
| `ThreadTelemetry` | `rows_quarantined` | `ThreadNode.rows_quarantined` |
| `ThreadTelemetry` | `rows_read` | `ThreadNode.rows_read` |
| `ThreadTelemetry` | `rows_written` | `ThreadNode.rows_written` |
| `ThreadTelemetry` | `span` | `ThreadNode.span` |
| `ThreadTelemetry` | `step_stats` | `ThreadNode.steps` — `rows_in`/`rows_out` per step (stable; filled only when per-step counting is on: `telemetry.step_rows`, or a `verbose` or `debug` level); the remaining keys under each step's `extras` (experimental) |
| `ThreadTelemetry` | `validation_results` | `ThreadNode.validation_results` |
| `ThreadTelemetry` | `warp_enforcement` | `ThreadNode.warp_enforcement` |
| `ThreadTelemetry` | `warp_name` | `ThreadNode.warp_name` |
| `ThreadTelemetry` | `warp_source` | `ThreadNode.warp_source` |
| `ThreadTelemetry` | `watermark_column` | `ThreadNode.watermark_column` |
| `ThreadTelemetry` | `watermark_first_run` | `ThreadNode.watermark_first_run` |
| `ThreadTelemetry` | `watermark_new_value` | `ThreadNode.watermark_new_value` |
| `ThreadTelemetry` | `watermark_persisted` | `ThreadNode.watermark_persisted` |
| `ThreadTelemetry` | `watermark_previous_value` | `ThreadNode.watermark_previous_value` |

`ThreadNode.steps` keys each former `step_stats` entry by step: a
`<scope>.<step>.<name>` key becomes `extras["<name>"]` on the step
record with that `scope`. The preview metadata changes the same way:
`PreviewThreadMetadata.step_stats` is replaced by
`PreviewThreadMetadata.steps`, a list of the same step records with
sample-scoped counts.

## Trace wrappers

The `*Trace` classes are removed. Their spans are the node spans of the
tree; `to_spans()` on a node or on `RunTelemetry` returns them, followed
by each node's `child_spans`.

| v1 class | v1 field | v2 home |
|---|---|---|
| `LoomTrace` | `span` | Removed: `LoomNode.span` |
| `LoomTrace` | `weaves` | Removed: `LoomNode.weaves` |
| `WeaveTrace` | `span` | Removed: `WeaveNode.span` |
| `WeaveTrace` | `threads` | Removed: `WeaveNode.threads` |
| `ThreadTrace` | `span` | Removed: `ThreadNode.span` |
| `ThreadTrace` | `telemetry` | Removed: the `ThreadNode` itself (the wrapper duplicated it) |

## Spans

| v1 class | v1 field | v2 home |
|---|---|---|
| `ExecutionSpan` | `attributes` | `ExecutionSpan.attributes` (unchanged) |
| `ExecutionSpan` | `end_time` | `ExecutionSpan.end_time` (unchanged) |
| `ExecutionSpan` | `events` | `ExecutionSpan.events` (unchanged) |
| `ExecutionSpan` | `name` | `ExecutionSpan.name` (unchanged) |
| `ExecutionSpan` | `parent_span_id` | `ExecutionSpan.parent_span_id` (unchanged) |
| `ExecutionSpan` | `span_id` | `ExecutionSpan.span_id` (unchanged) |
| `ExecutionSpan` | `start_time` | `ExecutionSpan.start_time` (unchanged) |
| `ExecutionSpan` | `status` | `ExecutionSpan.status` (unchanged) |
| `ExecutionSpan` | `trace_id` | `ExecutionSpan.trace_id` (unchanged) |
| `SpanEvent` | `attributes` | `SpanEvent.attributes` (unchanged) |
| `SpanEvent` | `name` | `SpanEvent.name` (unchanged) |
| `SpanEvent` | `timestamp` | `SpanEvent.timestamp` (unchanged) |

## Result payloads

`ValidationResult`, `AssertionResult`, `ExportResult` and
`ColumnSetResult` stay in `weevr.telemetry.results`. `HookResult`,
`LookupResult` and `GateResult` are in `weevr.telemetry.payloads`.
`HookResult.status` is the `HookStatus` enum; its values are the same
strings as before. `AssertionResult.passed` is replaced by
`AssertionResult.status`, the `AssertionStatus` enum: `passed`, `failed`
(evaluated and did not hold), or `errored` (could not be evaluated, with
an `E111` diagnostic on the thread's node). `passed` is
`status == "passed"`. For an `expression` gate, `GateResult.measured_value`
is a string when Spark returns a value with no JSON form (a decimal or
a date, for example).

| v1 class | v1 field | v2 home |
|---|---|---|
| `ValidationResult` | `applied` | `ValidationResult.applied` (unchanged) |
| `ValidationResult` | `expression` | `ValidationResult.expression` (unchanged) |
| `ValidationResult` | `rows_failed` | `ValidationResult.rows_failed` (unchanged) |
| `ValidationResult` | `rows_passed` | `ValidationResult.rows_passed` (unchanged) |
| `ValidationResult` | `rule_name` | `ValidationResult.rule_name` (unchanged) |
| `ValidationResult` | `severity` | `ValidationResult.severity` (unchanged) |
| `AssertionResult` | `assertion_type` | `AssertionResult.assertion_type` (unchanged) |
| `AssertionResult` | `columns` | `AssertionResult.columns` (unchanged) |
| `AssertionResult` | `details` | `AssertionResult.details` (unchanged) |
| `AssertionResult` | `passed` | `AssertionResult.status` (the `AssertionStatus` enum: `passed`, `failed`, or `errored` when the assertion could not be evaluated) |
| `AssertionResult` | `severity` | `AssertionResult.severity` (unchanged) |
| `ExportResult` | `duration_ms` | `ExportResult.duration_ms` (unchanged) |
| `ExportResult` | `error` | `ExportResult.error` (unchanged) |
| `ExportResult` | `name` | `ExportResult.name` (unchanged) |
| `ExportResult` | `rows_written` | `ExportResult.rows_written` (unchanged) |
| `ExportResult` | `status` | `ExportResult.status` (unchanged) |
| `ExportResult` | `target` | `ExportResult.target` (unchanged) |
| `ExportResult` | `type` | `ExportResult.type` (unchanged) |
| `ColumnSetResult` | `mappings_loaded` | `ColumnSetResult.mappings_loaded` (unchanged) |
| `ColumnSetResult` | `name` | `ColumnSetResult.name` (unchanged) |
| `ColumnSetResult` | `skipped` | `ColumnSetResult.skipped` (unchanged) |
| `ColumnSetResult` | `source_type` | `ColumnSetResult.source_type` (unchanged) |
| `HookResult` | `duration_ms` | `weevr.telemetry.payloads.HookResult.duration_ms` |
| `HookResult` | `error` | `weevr.telemetry.payloads.HookResult.error` |
| `HookResult` | `gate_result` | `weevr.telemetry.payloads.HookResult.gate_result` |
| `HookResult` | `phase` | `weevr.telemetry.payloads.HookResult.phase` |
| `HookResult` | `status` | `weevr.telemetry.payloads.HookResult.status` (now the `HookStatus` enum; same string values) |
| `HookResult` | `step_name` | `weevr.telemetry.payloads.HookResult.step_name` |
| `HookResult` | `step_type` | `weevr.telemetry.payloads.HookResult.step_type` |
| `LookupResult` | `duration_ms` | `weevr.telemetry.payloads.LookupResult.duration_ms` |
| `LookupResult` | `filter_applied` | `weevr.telemetry.payloads.LookupResult.filter_applied` |
| `LookupResult` | `key_columns` | `weevr.telemetry.payloads.LookupResult.key_columns` |
| `LookupResult` | `materialized` | `weevr.telemetry.payloads.LookupResult.materialized` |
| `LookupResult` | `name` | `weevr.telemetry.payloads.LookupResult.name` |
| `LookupResult` | `row_count` | `weevr.telemetry.payloads.LookupResult.row_count` |
| `LookupResult` | `source_size_bytes` | `weevr.telemetry.payloads.LookupResult.source_size_bytes` |
| `LookupResult` | `strategy` | `weevr.telemetry.payloads.LookupResult.strategy` |
| `LookupResult` | `unique_key_checked` | `weevr.telemetry.payloads.LookupResult.unique_key_checked` |
| `LookupResult` | `unique_key_passed` | `weevr.telemetry.payloads.LookupResult.unique_key_passed` |
| `LookupResult` | `value_columns` | `weevr.telemetry.payloads.LookupResult.value_columns` |
| `GateResult` | `check` | `weevr.telemetry.payloads.GateResult.check` |
| `GateResult` | `measured_value` | `weevr.telemetry.payloads.GateResult.measured_value` (a string for an `expression` gate when Spark returns a non-JSON scalar) |
| `GateResult` | `message` | `weevr.telemetry.payloads.GateResult.message` |
| `GateResult` | `passed` | `weevr.telemetry.payloads.GateResult.passed` |
| `GateResult` | `threshold` | `weevr.telemetry.payloads.GateResult.threshold` |

## Log records and warnings

`LogEvent` and `create_log_event` (and the `weevr.telemetry.events`
module) are removed, with no alias. Log lines, lifecycle events and
diagnostics share one record type, `TelemetryRecord` in
`weevr.telemetry.record`, which mirrors the OpenTelemetry `LogRecord`
field for field. Every record names its event in `event_name` (`log`
for a log line) and carries its event's stability marker in the
`weevr.stability` attribute. `docs/schema/output/record.json` lists
every event with its marker and attributes, and
`weevr.telemetry.serialize.to_json_line` writes a record as one line of
JSON with a fixed key order.

`StructuredJsonFormatter` and `configure_logging` (and the
`weevr.telemetry.logging` module) are removed, with no alias. weevr no
longer configures logging: the `weevr` logger gets a `NullHandler` only,
and a run's output goes to its sinks — the `cell` sink for progress in a
notebook cell, the `stdout` sink for JSON lines, the `log4j` sink for
JSON lines in the Spark driver log. Every delivered record
is also logged to `weevr.telemetry.records`, so a handler your
application attaches still receives it. `LogLevel` is still exported
from `weevr.telemetry`.

The log settings move too. `execution.log_level` and `execution.trace`
become `telemetry.level` and `telemetry.spans` (they fail with `C112`;
[migration rule 12](migration-rules.md#12-move-executionlog_level-and-executiontrace-under-telemetry)
moves them). `Context(log_level=...)` still works but is deprecated, in
favor of `telemetry.level` and the `WEEVR_LOG_LEVEL` environment
variable. With nothing configured, a run reports to its
[default sinks](../guides/observability.md#default-sinks): in a notebook
`cell`, `log4j` and `run_store`, elsewhere `stdout` and `run_store`.

| v1 class | v1 field | v2 home |
|---|---|---|
| `weevr.telemetry` | `StructuredJsonFormatter` | Removed with `weevr.telemetry.logging`: the `stdout` sink (`weevr.telemetry.sinks.StdoutSink`) writes each record as one JSON line (`to_json_line`) |
| `weevr.telemetry` | `configure_logging` | Removed with `weevr.telemetry.logging`: weevr configures no logging handler or level; declare sinks under `telemetry.sinks` or pass them to `Context(sinks=...)`, and attach your own handler to the `weevr` logger to receive records logged to `weevr.telemetry.records` |
| `LogEvent` | `attributes` | Removed with `LogEvent`: `TelemetryRecord.attributes` (names under `weevr.*`; every record also carries `weevr.stability`) |
| `LogEvent` | `component` | Removed with `LogEvent`: `TelemetryRecord.attributes["weevr.log.logger"]` (the Python logger name) |
| `LogEvent` | `level` | Removed with `LogEvent`: `TelemetryRecord.severity_number` and `severity_text` (OTel severities: `WARNING` becomes `WARN`, number 13) |
| `LogEvent` | `loom_name` | Removed with `LogEvent`: `TelemetryRecord.attributes["weevr.node.path"]` (the loom/weave/thread path) |
| `LogEvent` | `message` | Removed with `LogEvent`: `TelemetryRecord.body` |
| `LogEvent` | `span_id` | Removed with `LogEvent`: `TelemetryRecord.span_id` |
| `LogEvent` | `thread_name` | Removed with `LogEvent`: `TelemetryRecord.attributes["weevr.node.path"]` (the loom/weave/thread path) |
| `LogEvent` | `timestamp` | Removed with `LogEvent`: `TelemetryRecord.timestamp` (and `observed_timestamp`, the same instant for weevr's own records) |
| `LogEvent` | `trace_id` | Removed with `LogEvent`: `TelemetryRecord.trace_id` |
| `LogEvent` | `weave_name` | Removed with `LogEvent`: `TelemetryRecord.attributes["weevr.node.path"]` (the loom/weave/thread path) |
| `ThreadResult` | `warnings` | Removed: `ThreadResult.telemetry.diagnostics` (the thread node) holds each warning as a coded diagnostic (`Q202` rule not applied, `E119` rows written unknown, `E113` observation read timed out); a failed thread's node holds the error that failed it |
| `RunResult` | `warnings` | Kept as a read-only view, computed on each access (appending to the returned list has no effect): the messages of the run's warning-severity diagnostics (run-level ones, the tree's root, then each node). The constructor no longer takes `warnings=`; run-level diagnostics go to its new `run_diagnostics=` argument. Run-level warnings are coded (`E115` no threads matched, `E116` orphan-warp check skipped, `E117` preview skipped a thread). Errors leave the list: they are in `RunResult.diagnostics`, now also a computed view that can't be assigned (the load's diagnostics, the run-level ones, then every error in the tree, each listed once), including a failure that ends the run and a failed preview thread (`E118`) |
