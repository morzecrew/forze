---
title: ClickHouse
icon: lucide/bar-chart-3
summary: Named, parameterized warehouse queries on ClickHouse
---

`forze[clickhouse]` implements the analytics contracts on ClickHouse — named,
parameterized SQL against pre-provisioned tables, plus optional append. Like
[BigQuery](bigquery.md), this is warehouse reads, not document storage.

## Install

```bash
uv add 'forze[clickhouse]'
```

Needs a ClickHouse server.

## The client

```python
from forze_clickhouse import ClickHouseClient

ch = ClickHouseClient()
```

`RoutedClickHouseClient` resolves per-tenant host/database/credentials.

### Settings

`ClickHouseSettings` is the mountable form of `ClickHouseConfig`: the same host, port,
credentials and database, as a pydantic model your settings root can carry. With `secure`
set and no port given it resolves 8443 rather than `ClickHouseConfig`'s 8123, which is the
plaintext listener. See [connection settings](index.md#connection-settings).

## Wire it

Each analytics route maps `query_key`s to SQL, keyed by `AnalyticsSpec.name`:

```python
from forze.application.execution import DepsRegistry, LifecyclePlan
from forze_clickhouse import (
    ClickHouseAnalyticsConfig,
    ClickHouseClient,
    ClickHouseConfig,
    ClickHouseDepsModule,
    ClickHouseQueryConfig,
    clickhouse_lifecycle_step,
)

events = ClickHouseAnalyticsConfig(
    database="analytics",
    queries={"daily": ClickHouseQueryConfig(sql="SELECT day, value FROM analytics.metrics WHERE day = {day:Date}")},
)

deps = DepsRegistry.from_modules(ClickHouseDepsModule(client=ch, analytics={"events": events}))
lifecycle = LifecyclePlan.from_steps(
    clickhouse_lifecycle_step(connection=ClickHouseConfig(host="localhost", port=8123)),
)
```

## What it provides

| Contract | Keyed by |
|----------|----------|
| Analytics query (`run` / `run_page` / `run_cursor` / `run_chunked`) | `AnalyticsSpec.name` |
| Analytics ingest (`append`) | `AnalyticsSpec.name` (`ingest_relation`) |

## Notes

- **Tables are pre-provisioned**; queries are named SQL with server-side
  `{field:Type}` params bound from the params model. Read SQL isn't rewritten.
- The lifecycle step takes `connection=ClickHouseConfig(...)` (host, port,
  credentials, database).
- **Transport floor.** Each client and tenant client is judged from `secure` and `port` before it connects; [ClickHouse](../running-in-prod/transport-security.md#clickhouse) lists what passes.
- For stable deep pagination, set `cursor_column` on the query config (keyset)
  instead of offset cursors.
- Each query is bounded by its `timeout` (60 s unless set), sent as
  `max_execution_time` so the server stops it. A per-call `timeout` option lowers it,
  never raises it. It replaces `ClickHouseConfig.timeout` for queries; ingest keeps that
  ([analytics](../reference/contracts/analytics.md)). A query timeout is whole seconds.
- The client's transport waits for an answer `ClickHouseConfig.timeout` plus 5 s, so a
  query may not allow longer than `ClickHouseConfig.timeout`: the socket would cut it
  before the server stops it. Such a route is refused at wiring
  (`clickhouse_read_timeout_too_short`), or when it first resolves if the client is
  configured only at startup. Raise `ClickHouseConfig.timeout` to fit the longest route.
