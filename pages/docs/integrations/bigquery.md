---
title: BigQuery
icon: lucide/bar-chart-3
summary: Named, parameterized warehouse queries on Google BigQuery
---

`forze[bigquery]` implements the analytics contracts on Google BigQuery — named,
parameterized SQL against pre-provisioned tables, plus optional append. This is
warehouse reads, not OLTP document storage.

## Install

```bash
uv add 'forze[bigquery]'
```

Needs Google BigQuery (or the `goccy/bigquery-emulator` via
`BIGQUERY_EMULATOR_HOST`).

## The client

```python
from forze_bigquery import BigQueryClient

bq = BigQueryClient()
```

`RoutedBigQueryClient` resolves a per-tenant project/credentials.

### Settings

`BigQuerySettings` holds the project, the optional service-account file and
`maximum_bytes_billed`, the ceiling that stops a runaway query costing money — see
[connection settings](index.md#connection-settings).

## Wire it

Each analytics route maps `query_key`s to SQL, keyed by `AnalyticsSpec.name`:

```python
from forze.application.execution import DepsRegistry, LifecyclePlan
from forze_bigquery import BigQueryAnalyticsConfig, BigQueryClient, BigQueryDepsModule, BigQueryQueryConfig, bigquery_lifecycle_step

events = BigQueryAnalyticsConfig(
    dataset="analytics",
    queries={"daily": BigQueryQueryConfig(sql="SELECT day, value FROM analytics.metrics WHERE day = @day")},
)

deps = DepsRegistry.from_modules(BigQueryDepsModule(client=bq, analytics={"events": events}))
lifecycle = LifecyclePlan.from_steps(bigquery_lifecycle_step(project_id="my-project"))
```

## What it provides

| Contract | Keyed by |
|----------|----------|
| Analytics query (`run` / `run_page` / `run_cursor` / `run_chunked`) | `AnalyticsSpec.name` |
| Analytics ingest (`append`) | `AnalyticsSpec.name` (`ingest_relation`) |

## Notes

- **Transport floor.** Each client and tenant client is judged from its API root before it connects; [BigQuery](../running-in-prod/transport-security.md#bigquery) lists what passes.
- **Tables are pre-provisioned**; queries are named Standard SQL with `@param`
  placeholders bound from each query's params model. Forze does **not** rewrite
  read SQL — qualify tables yourself.
- Ingest targets a relation `(dataset, table)`, static or a per-tenant resolver.
- Each query is bounded by its `timeout` (60 s unless set): how long the client waits
  for the job. A per-call `timeout` option lowers it, never raises it. BigQuery keeps
  running a job the client stopped waiting for, so cap a query's cost with
  `maximum_bytes_billed` ([analytics](../reference/contracts/analytics.md)). A query
  timeout is whole seconds. The wait is one deadline across the query call, the job
  polling and the results, counted in wall time, not polls.
- **`BIGQUERY_EMULATOR_HOST` on loopback is an emulator**, reached without
  credentials. Another `https` host keeps them, and another `http` host is refused.
  For an emulator on another host, such as a compose service, construct
  `BigQueryClient(allow_insecure_emulator=True)` (also on `RoutedBigQueryClient`
  and `BigQuerySettings`); startup then logs a warning, and a
  [production posture](../running-in-prod/production-posture.md) refuses it unless
  it exempts `bigquery_client`.
- Out of scope: load jobs, `MERGE`, and DDL — manage those externally.
