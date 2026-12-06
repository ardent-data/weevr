# Send Telemetry to Azure Monitor

**Goal:** Send every run's spans and records from Fabric straight to
Azure Monitor over OTLP, with no OpenTelemetry Collector in between,
and query them in Log Analytics.

These steps were verified on Fabric Runtime 2.0.

## Prerequisites

- A working weevr pipeline on Fabric
- An Azure subscription where you can create a Log Analytics workspace,
  a data collection endpoint and rule, and assign a role on the rule
- A Microsoft Entra service principal (app registration) with a client
  secret. It can be in the same tenant as Fabric or another one.
- An Azure Key Vault that the identity running weevr can read secrets
  from

## Step 1 -- Create the Azure Monitor resources

Azure Monitor takes OTLP through a data collection endpoint (DCE) and
a data collection rule (DCR) that routes OTLP logs and traces into a
Log Analytics workspace. Follow Microsoft's
[Ingest OTLP data into Azure Monitor](https://learn.microsoft.com/azure/azure-monitor/containers/opentelemetry-protocol-ingestion)
guide: either create an Application Insights resource with **OTLP
support** turned on, which creates the DCE and DCR for you, or deploy
the DCE and DCR from the template it links. weevr sends no metrics, so
an Azure Monitor workspace for metrics is optional.

Note the DCE's **logs ingestion** endpoint
(`https://<dce>.<region>-1.ingest.monitor.azure.com`) and the DCR's
**immutable id** (`dcr-...`). Each signal has its own URL:

```text
https://<dce>.<region>-1.ingest.monitor.azure.com/datacollectionRules/<dcr-immutable-id>/streams/Microsoft-OTLP-Traces/otlp/v1/traces
https://<dce>.<region>-1.ingest.monitor.azure.com/datacollectionRules/<dcr-immutable-id>/streams/Microsoft-OTLP-Logs/otlp/v1/logs
```

The stream names in the URLs are `Microsoft-OTLP-Traces` and
`Microsoft-OTLP-Logs`, even where the rule itself lists
`Microsoft-OTel-*` streams.

## Step 2 -- Let the service principal send

Azure Monitor's OTLP endpoint takes Microsoft Entra tokens only; there
is no key or connection string. Assign the service principal the
**Monitoring Metrics Publisher** role on the data collection rule, and
store its tenant id, client id and client secret in your Key Vault.

## Step 3 -- Install the extra

Install `weevr[otlp]` in the Environment the notebook or Spark job
definition runs on, or with `%pip` in the notebook's first cell:

```python
%pip install 'weevr[otlp]'
```

A notebook run by a pipeline or a schedule installs with `%pip` only
when the run passes `_inlineInstallationEnabled` set to `true`. See
[the `otlp` sink](../guides/observability.md#built-in-sinks) for why a
`pip install` from inside a running session doesn't work.

## Step 4 -- Pass the sink to Context

The token lasts about an hour, so the sink asks for headers each time
it exports a run. `azure-identity`, bundled with Fabric's runtime,
fetches and caches the token:

```python
import notebookutils
from azure.identity import ClientSecretCredential

from weevr import Context
from weevr.telemetry.sinks.otlp import OtlpSink

vault = "https://<your-vault>.vault.azure.net/"
secret = notebookutils.credentials.getSecret
credential = ClientSecretCredential(
    tenant_id=secret(vault, "otlp-tenant-id"),
    client_id=secret(vault, "otlp-client-id"),
    client_secret=secret(vault, "otlp-client-secret"),
)


def azure_monitor_headers() -> dict[str, str]:
    token = credential.get_token("https://monitor.azure.com/.default")
    return {"Authorization": f"Bearer {token.token}"}


streams = (
    "https://<dce>.<region>-1.ingest.monitor.azure.com"
    "/datacollectionRules/<dcr-immutable-id>/streams"
)
sink = OtlpSink(
    traces_endpoint=f"{streams}/Microsoft-OTLP-Traces/otlp/v1/traces",
    logs_endpoint=f"{streams}/Microsoft-OTLP-Logs/otlp/v1/logs",
    headers_provider=azure_monitor_headers,
)
ctx = Context(spark, project="my-project", sinks=[sink])
# pipeline_run_id: a notebook parameter the pipeline sets
result = ctx.run("nightly.loom", correlation_id=pipeline_run_id)
```

The URLs can also go in YAML (`traces_endpoint` and `logs_endpoint` of
an `otlp` sink); the token can't, so a sink that needs one is passed
in code.

## Step 5 -- Query

The data lands in the workspace's `OTelSpans`, `OTelLogs` and
`OTelResources` tables. The first data into a new rule can take 10
minutes or more to appear. Each record's event name is in
`Attributes["event.name"]`.

Recent runs and their outcomes, with the correlation id each was
started with (it is on the run's `run_started` record, and empty for a
run started without one):

```kusto
let started = OTelLogs
    | where TimeGenerated > ago(7d)
    | where tostring(Attributes["event.name"]) == "run_started"
    | project TraceId, correlation_id = tostring(Attributes["weevr.correlation_id"]);
OTelLogs
| where TimeGenerated > ago(7d)
| where tostring(Attributes["event.name"]) == "run_completed"
| project TimeGenerated, TraceId,
          config = tostring(Attributes["weevr.config.name"]),
          status = tostring(Attributes["weevr.status"])
| join kind=leftouter started on TraceId
| project-away TraceId1
| order by TimeGenerated desc
```

The slowest threads of the last week:

```kusto
OTelSpans
| where TimeGenerated > ago(7d) and Name startswith "thread:"
| summarize runs = count(), p95_ms = percentile(DurationMs, 95) by Name
| order by p95_ms desc
```

## Troubleshooting

A sink that can't export never fails the run: the run reports `E120`
with the reason, counts the sink in `RunSummary.sink_errors`, and its
status stands.

- **HTTP 400, `InvalidStream`.** The URL names a stream the rule
  doesn't take; use `Microsoft-OTLP-Traces` and `Microsoft-OTLP-Logs`.
- **Refused as unauthorized.** Check that the token is for
  `https://monitor.azure.com` and that the service principal has
  Monitoring Metrics Publisher on the rule.
- **Nothing in the tables yet.** Allow 10 minutes or more for a new
  rule's first data.
- **Azure Monitor's own exporter.** The releases of
  `azure-monitor-opentelemetry-exporter` current with weevr 2.0
  (1.0.0b45 to 1.0.0b60) don't work alongside the OpenTelemetry version
  the `otlp` extra needs; use the OTLP endpoint as shown.
