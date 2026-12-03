# Context API

The `Context` class is the primary entry point for running weevr pipelines.
It manages configuration loading, parameter injection, and orchestrates
thread, weave, and loom execution. The `run()` method returns a `RunResult`,
and `load()` returns a `LoadedConfig` — both documented below. The Spark-free
`weevr.config.load_resolved()` returns a `LoadedConfig` too (see the
[Config API](config.md)).

::: weevr.context
    options:
      members: true
      show_root_heading: true
      show_source: false

---

## Result Types

::: weevr.result
    options:
      members: true
      show_root_heading: true
      show_source: false

---

## Project sources

`Context(spark, project, ...)` takes the project as a path, a project name, or
a `ConfigSource` (see the [Config API](config.md#config-sources)):

| `project` | Loaded from | `source_kind` |
|---|---|---|
| Absolute path, or an existing relative folder when neither `workspace=` nor `lakehouse=` is given | That folder | `local` |
| Name, with `workspace=` and `lakehouse=` | `abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>/Files/<name>.weevr` | `remote` |
| Name alone | `/lakehouse/default/Files/<name>.weevr` (the default lakehouse) | `local` |
| `LocalSource`, `RemoteSource`, or `InMemorySource` | The source as given | the source's `kind` |

A source is the project root as given, so it can't be combined with
`workspace=` or `lakehouse=` (a `TypeError`). A `.weevr` suffix on a project
name is optional. Whichever form you use, the
folder must hold a `weevr.yaml`; if it doesn't, the load fails with `C209`,
listing each location probed.

`RunResult.source_kind` records where the project came from (`local`,
`remote`, or `in_memory`). Every run's telemetry carries it as
`RunTelemetry.source_kind` and as the `weevr.source_kind` span attribute, and
the run summary records it as `RunSummary.source_kind`.

### Correlation ids

`ctx.run(..., correlation_id="...")` joins a weevr run to whatever started it,
such as a notebook job, a pipeline run, or an Airflow task. The id is returned
as `RunResult.correlation_id`, recorded as `RunTelemetry.correlation_id` and
`RunSummary.correlation_id`, added to the run's spans as the
`weevr.correlation_id` attribute, and printed on the command line's status
line. It must be a string.

---

## Command line

The engine package runs a config from a Spark job definition, a scheduled job,
or a CI step:

```bash
python -m weevr run nightly.loom --project my-project \
    --workspace <workspace-id> --lakehouse <lakehouse-id> \
    --params '{"run_date": "2026-11-29"}' --correlation-id "$RUN_ID"
```

A Spark job definition's main file calls the same function:

```python
import sys

from weevr.__main__ import main

sys.exit(main(sys.argv[1:]))
```

The engine wheel declares no console script; the `weevr` command belongs to
weevr-cli.

### Arguments

| Argument | Description |
|---|---|
| `ref` | The thread, weave, or loom file, relative to the project root |
| `--project` | Project path, or project name with `--workspace` and `--lakehouse` (same rules as [`Context`](#project-sources)) |
| `--workspace`, `--lakehouse` | Fabric workspace and lakehouse IDs holding the project |
| `--params` | Params as a JSON object, or `@path` to a JSON file holding one |
| `--mode` | `execute` (default), `validate`, `plan`, or `preview` |
| `--correlation-id` | Id of the run that started this one |
| `--tags`, `--threads` | Run only threads with these tags, or only these threads; repeat or comma-separate. Use one or the other |
| `--allow-partial` | Exit 0 when the run is partial |
| `--list-params` | Print the params the config takes as JSON, and exit without running |
| `--orphan-warps`, `--no-orphan-warps` | Validate mode: force the unused-warp check (`C315`) on or off. By default it runs for local and in-memory projects and is skipped for remote ones |

On every completed run, the last line on stdout is a one-line status:

```text
weevr: success loom:nightly in 42.3s (correlation id 7f3c...)
```

When the run doesn't succeed, its error diagnostics are printed to stderr,
each with its code, followed by the same status line, so the last stderr line
names the outcome.

### Exit codes

| Code | Meaning |
|---|---|
| `0` | Success, and `partial` with `--allow-partial` |
| `1` | Failure: a thread, weave, or loom failed, or an unexpected error stopped the run |
| `2` | Usage error: bad arguments, or a `--params` value that isn't a JSON object |
| `3` | Partial: some threads failed, others succeeded |
| `4` | Config error: the project or config failed to load, or a `--mode validate` run found errors. The diagnostics are on stderr |

Exit codes are part of the public contract and change only in a major
release. An orchestrator can retry on `1` and stop on `4`, since rerunning a
config that doesn't load or validate can't succeed. See
[Orchestration](../../guides/orchestration.md) for how Fabric reports them.
