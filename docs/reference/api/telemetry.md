# Telemetry API

The `weevr.telemetry` module provides structured logging, execution span
tracking, and the telemetry tree attached to a run (`RunTelemetry`,
rooted at a `LoomNode`, `WeaveNode` or `ThreadNode`, with their
validation, assertion, and export results). The
[telemetry migration table](../telemetry-migration.md) maps the v1
telemetry fields to their new homes. Telemetry settings cascade
through the loom/weave/thread hierarchy via `ExecutionConfig`.

::: weevr.telemetry
    options:
      members: true
      show_root_heading: true
      show_source: false
