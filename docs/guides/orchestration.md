# Orchestration

A weevr run is always started by something else: a scheduled notebook, a
Spark job definition, a Fabric pipeline, or an Apache Airflow job. weevr has
no privileged invoker. Each one calls the same library, with the same
project, params, and results. This guide shows how to run weevr from each
one, and how to tell from outside whether a run worked.

## Before you schedule anything

- **Install from a pinned Environment.** Attach a Fabric Environment that
  pins the `weevr` and `weevr-core` versions to the notebook or Spark job
  definition (a job can also pin them in its referenced libraries).
  `%pip install` reinstalls on every session, fails under outbound access
  protection, and can pick up a different version between runs. See [Installing weevr](fabric-runtime.md#installing-weevr).
- **Put the project files in OneLake first.** weevr reads a project folder
  (`<name>.weevr` with its `weevr.yaml`). It doesn't fetch projects from Git.
  In a Git-connected development workspace the folder can come from the
  repository; in Test and Prod, publish the tree to the lakehouse with
  weevr-cli as a deployment step, before the first scheduled run.
- **Run as a non-personal identity.** A run reads and writes with the
  identity of whatever started it. For pipelines, set the Notebook
  activity's connection to a workspace identity (or a service principal)
  that has access to the lakehouses and connections the project uses, so
  scheduled runs don't depend on a person's account.
- **One loom per session.** Run one loom per notebook or job by default. The
  Monitoring hub reports health and cost per item, so a runner notebook that
  loops over several looms blends them into one entry and stops at the first
  failure it raises.

## Scheduled notebook

A notebook is the simplest invoker: it has the `spark` session, the default
lakehouse mount, and a parameter cell the scheduler and pipelines can set.

```python
# Parameters cell
run_date = "2026-11-29"
correlation_id = ""  # set by the pipeline or Airflow run that starts the notebook
```

```python
from weevr import Context

ctx = Context(spark, "my-project", params={"run_date": run_date})
result = ctx.run(
    "nightly.loom",
    correlation_id=correlation_id or None,
)
print(result.summary())

if result.status == "failure":
    raise RuntimeError(f"weevr run failed: {result.config_type}:{result.config_name}")
```

```python
# Last cell, at the top level
notebookutils.notebook.exit(result.status)
```

- **Raise on failure.** An exception fails the notebook run, so the
  Monitoring hub, the pipeline, or Airflow sees a failed job. Returning
  normally reports success, whatever `result.status` says.
- **Decide what `partial` means.** A partial run (some threads failed, the
  rest succeeded) doesn't raise in the example above. Add
  `or result.status == "partial"` to the condition if a partial load must
  fail the job.
- **Keep `notebookutils.notebook.exit()` out of `try`/`except`.** Fabric
  ignores an exit call made inside exception handling; it must run at the
  top level. Its value is always a string.
- A failed notebook job reports a generic reason
  (`System_Cancelled_Session_Statements_Failed`), not weevr's. The summary
  printed in the cell output says which thread failed and why.

## Spark job definition

A Spark job definition (SJD) runs a Python main file with command-line
arguments. weevr's command line is built for it: arguments in, exit code out.

Main file:

```python
import sys

from weevr.__main__ import main

sys.exit(main(sys.argv[1:]))
```

Command-line arguments:

```text
run nightly.loom --project my-project --workspace <workspace-id> --lakehouse <lakehouse-id> --params '{"run_date": "2026-11-29"}' --correlation-id nightly-2026-11-29
```

- **Use the workspace and lakehouse form.** A Spark job definition can't
  read `/lakehouse/default`, even with a default lakehouse set: a
  `/lakehouse/default/Files/...` project path fails with `C209` although the
  files are there. Pass `--workspace` and `--lakehouse` and the project name;
  weevr reads `Files/<name>.weevr/` from that lakehouse.
- **Read the driver's stdout for the reason.** The job status shows failure
  for every non-zero exit, but only partly says why: exit code `1` appears in
  the failure code (`..._ExitWithStatus1`) while `4` does not, and the failure
  message is generic. weevr prints its diagnostics to stderr and, when the run
  completes (with any status), a status line as the last line of stdout:

    ```text
    weevr: failure thread:load_orders in 0.6s (correlation id nightly-2026-11-29)
    ```

    When the run doesn't succeed, weevr also writes the status line to stderr,
    as its last write there: Fabric's job error message quotes the last
    stderr line, so it names the outcome rather than an earlier warning. A
    config error (exit `4`) or an unexpected error stops before the status
    line; its diagnostics or error are then the last lines on stderr. Check
    the driver logs for the full diagnostics.

See [Command line](../reference/api/context.md#command-line) for every
argument and the exit codes.

## Fabric pipeline

A pipeline runs weevr through a **Notebook activity** (the notebook above) or
a **Spark job definition activity** (the job above). Either activity fails
when its run fails, so the usual "on failure" path works without parsing
weevr's output.

- Map pipeline parameters to the notebook's parameter cell, or to the job's
  command-line arguments.
- Pass the pipeline run id as the correlation id, so a weevr run can be
  matched to the pipeline run that started it.
- The notebook's exit value (`result.status`) is in the activity's output
  for later activities to branch on, for example to treat `partial`
  differently from `success`.

[Run from a Fabric Pipeline](../how-to/run-from-fabric-pipeline.md) walks
through the notebook version step by step.

## Apache Airflow job

An Apache Airflow job in Fabric triggers the notebook or the Spark job
definition and waits for it. weevr has no Airflow operator of its own; use
the Fabric provider's:

```python
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.microsoft.fabric.operators.run_item import MSFabricRunJobOperator
from airflow.utils.trigger_rule import TriggerRule

with DAG("weevr_nightly", schedule="0 2 * * *", catchup=False) as dag:
    run_loom = MSFabricRunJobOperator(
        task_id="run_nightly_loom",
        fabric_conn_id="fabric_conn",
        workspace_id="<workspace-id>",
        item_id="<notebook-or-sjd-id>",
        job_type="RunNotebook",  # "sparkjob" for a Spark job definition
        wait_for_termination=True,
        deferrable=True,
    )
    publish = EmptyOperator(task_id="publish")
    alert = EmptyOperator(task_id="alert", trigger_rule=TriggerRule.ONE_FAILED)

    run_loom >> [publish, alert]
```

Branch on the Fabric run's status. The notebook raises on failure and the
job exits non-zero, so a failed weevr run is a failed Fabric run. Check that
your provider version fails the task when the run fails; if it doesn't,
branch on the run status it pushes to XCom instead. Pass the
Airflow run id through the notebook's parameters or the job's arguments as
the correlation id.

## Sessions and concurrency

weevr runs the threads of a weave's parallel group on the driver at the same
time, by default as many as the group holds. That suits a session the run
has to itself. When several notebooks share one session (High Concurrency
mode, or a `runMultiple` parent notebook), their threads compete for the same
driver, so cap each loom:

```yaml
# nightly.loom
execution:
  max_parallel_threads: 4
```

Start with a cap of 2 to 4 for a shared session, and keep the cap times the
number of notebooks sharing the session within the driver's cores. See
[Execution Settings](execution-settings.md).

## Watching headless runs

Today a headless run reports through its exit code, the status line, the
diagnostics on stderr, and the job's own logs. Progress events and a stored
run summary for headless runs are planned for a later 2.0 release; until
then, `result.summary()` in a notebook and the driver logs of a Spark job
definition are the detailed record.
