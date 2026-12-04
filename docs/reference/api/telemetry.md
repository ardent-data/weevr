# Telemetry API

The `weevr.telemetry` module provides telemetry records
(`TelemetryRecord`), the sink protocol (`TelemetrySink`) and the built-in
`cell` and `stdout` sinks, execution span tracking, the run summary
(`RunSummary`), and the telemetry tree attached to a run (`RunTelemetry`,
rooted at a `LoomNode`, `WeaveNode` or `ThreadNode`, with their
validation, assertion, and export results). The
[telemetry migration table](../telemetry-migration.md) maps the v1
telemetry fields to their new homes. Telemetry settings are declared in
the `telemetry:` block (`weevr.model.telemetry.TelemetryConfig`) and
cascade from the project through the loom/weave/thread hierarchy; see
[The telemetry block](../../guides/observability.md#the-telemetry-block).

::: weevr.telemetry
    options:
      members: true
      show_root_heading: true
      show_source: false
