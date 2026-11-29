---
title: Outbox and inbox table schema
icon: lucide/table
summary: The application-owned outbox, delivery log, HLC checkpoint and inbox tables — columns, indexes and the switches that change them
---

The outbox and inbox tables are application-owned: you apply their DDL with your
migration tool. This is the schema the relay claims from, the columns it reads, and the
ledger a consumer deduplicates on. The wiring that stages and relays events is in the
[Transactional outbox recipe](../recipes/transactional-outbox.md).

## Postgres

Forze declares each Postgres table once, in code. `forze schema sql` prints the statements
below for the relations your `PostgresDepsModule` names and the switches their configs set,
and `forze schema diff` prints what an existing database is missing.
[Upgrading forze's tables](../running-in-prod/upgrading-forze-tables.md) walks through both.
The SQL on this page is that render, for tables in the `app` schema, and a test keeps it so.

For `PostgresOutboxConfig(relation=("app", "outbox"))`:

```sql
CREATE TABLE app.outbox (
    id             uuid        NOT NULL,
    outbox_route   text        NOT NULL,
    event_id       uuid        NOT NULL,
    event_type     text        NOT NULL,
    tenant_id      uuid,
    execution_id   uuid,
    correlation_id uuid,
    causation_id   uuid,
    occurred_at    timestamptz NOT NULL,
    payload        jsonb       NOT NULL,
    status         text        NOT NULL,
    created_at     timestamptz NOT NULL,
    published_at   timestamptz,
    processing_at  timestamptz,
    last_error     text,
    attempts       integer     NOT NULL DEFAULT 0,
    available_at   timestamptz,
    ordering_key   text,
    PRIMARY KEY (id)
);

-- staging an event twice keeps one row (ON CONFLICT (outbox_route, event_id))
CREATE UNIQUE INDEX ON app.outbox (outbox_route, event_id);

-- the claim filters a route's pending, ripe rows and takes the oldest first
CREATE INDEX ON app.outbox (outbox_route, status, created_at);
```

`attempts` is the durable retry counter; `available_at` schedules the next
retry (`NULL` = claimable now); `ordering_key` is the optional delivery
partition key (`NULL` = no partitioning, key falls back to the event id).

The claim index leaves `available_at` out on purpose. The claim orders by `created_at`, and
an index whose third key is `available_at` cannot return rows in that order for
`available_at IS NULL OR available_at <= now()`, so Postgres sorts every pending row of the
route before it takes a batch. `forze schema diff` drops the earlier
`(outbox_route, status, available_at, created_at)` index once it has built this one.

The config's switches change the table:

| Config | Table |
| --- | --- |
| `propagate_trace=True` | Adds `traceparent text` |
| `hlc_ordering=True` | Adds `hlc bigint`, and claims by `(outbox_route, status, hlc, created_at, id)` instead |
| `storage="consume"` | Leaves out `published_at`, which it never writes |
| `tenant_aware=True` on a `(schema, table)` relation | Adds the claim index led by `tenant_id` |

Routes that name one table get one table, with every column and index any of them needs.

### Trace propagation (optional column)

`PostgresOutboxConfig(propagate_trace=True)` persists each event's W3C `traceparent` so
the relay forwards it as the `traceparent` header and the consume side links its span to
the publish span. Opt in **after** `forze schema diff` has added the nullable column
(legacy / `NULL` rows simply carry no parent); independent of `hlc_ordering`.

### Causal ordering (Hybrid Logical Clock)

By default claims are ordered by `created_at` — assigned per flush batch, so
rows staged together share a timestamp and tie arbitrarily, and clocks on
different replicas can disagree. Set `PostgresOutboxConfig(hlc_ordering=True)`
to claim in **causal** order instead: every event carries a Hybrid Logical
Clock stamp that stays close to wall time yet always exceeds any timestamp the
process has observed (including one merged from a consumed event's `forze_hlc`
header), so a reaction sorts after its cause across replicas, and the
time-ordered `id` breaks any remaining tie. Add the column first, then opt in
(legacy `NULL`-`hlc` rows fall back to `created_at`): `forze schema diff` adds `hlc bigint`
and the index `(outbox_route, status, hlc, created_at, id)`, which returns rows in the claim's
order, `(hlc NULLS LAST, created_at, id)`. It drops the earlier
`(outbox_route, status, available_at, hlc, created_at, id)` and
`(outbox_route, status, hlc, created_at)` indexes once it has built that one.

#### Restart monotonicity (clock high-water mark)

The `hlc` column keeps causal order *within* a run, but a runtime's clock lives
in memory: a restart resets it to `(0, 0)`, after which it can re-issue a stamp
at or below one it already relayed whenever wall time had regressed or a peer
merge had carried the clock ahead. Persist the clock's high-water mark so a
restart resumes above its prior emissions. The table is optional and
node-global — one clock per runtime, spanning every tenant, so it is *not*
tenant-partitioned:

```sql
CREATE TABLE app.hlc_checkpoint (
    node_key text   NOT NULL,
    hlc      bigint NOT NULL,
    PRIMARY KEY (node_key)
);
```

`hlc` is the packed `HlcTimestamp`, `physical_ms << 16 | logical`.

Wire it with `PostgresDepsModule(hlc_checkpoint=PostgresHlcCheckpointConfig(relation=("app", "hlc_checkpoint")))`
and add `hlc_checkpoint_recovery_lifecycle_step()` to the runtime's lifecycle.
For an outbox route that flushes inside a transaction
(`OutboxSpec(require_transaction=True)`), the flush then advances the mark (the max
HLC among the rows it stamps) *inside that transaction* — so a committed stamp is
never durable without a mark covering it, and a rolled-back flush never advances it —
while the lifecycle step loads the mark at startup and resumes the clock. A route that
flushes standalone keeps resuming from `(0, 0)`: its mark could not advance atomically
with its rows, so no checkpoint is wired for it. Unwired entirely, every route resumes
from `(0, 0)` as before. A single shared `node_key` (the default)
records one deployment-wide mark; distinct per-replica keys avoid write
contention on one row, and recovery reads the max across all keys either way.

### Consume storage

`PostgresOutboxConfig(storage="consume")` keeps only the rows still to relay. Each relay
pass runs in one transaction, and the table holds `pending` and `failed` rows only:

| Step | `retain` (default) | `consume` |
| --- | --- | --- |
| claim | `UPDATE` to `processing` | `SELECT … FOR UPDATE SKIP LOCKED`: a row lock, no write |
| published | `UPDATE` to `published` | `DELETE` |
| retried | `UPDATE` attempts, `available_at`, back to `pending` | the same, the row stays `pending` |
| parked | `UPDATE` to `failed` | the same |

A row that publishes first time is written twice, inserted and deleted, and never
updated, so nothing published is left for a retention job to prune. Postgres only: Mongo
keeps `retain`.

- **The indexes stay three:** the primary key, the unique index on `(outbox_route,
  event_id)`, which staging deduplicates on, and the claim index, with its `tenant_id`-led
  twin on a tagged table. A retry changes `attempts`, `available_at` and `last_error`, none
  of which an index covers, so it can be a HOT update. Retries are rare, and a row that publishes first time never updates.
- **The dedup window narrows.** Staging an event id again is deduplicated only while its
  row is still in the table, pending or parked as `failed`. Once the row is relayed and
  deleted, the same event id publishes again.
- **A failed pass republishes its batch.** When a mark statement fails, a statement times
  out or the session is cut off, the whole pass rolls back. Every row it claimed is pending
  again, including the ones it already published: up to `max_claim_rows` (100)
  duplicates, where `retain` republishes at most one mark chunk of 32. Lower
  `max_claim_rows` for a smaller window.
- **A failing route backs off on its own.** The background relay step ends the failed pass
  and skips that route until it has waited: one `interval` after the first failure,
  doubling with each consecutive one up to the larger of `retry_max_backoff` and
  `interval`, and a pass that commits resets it. On a step with `tenants=`, only the failing tenant waits; the others keep the
  step's cadence. A wake does not cut the wait short.
- **A pass is bounded.** It stops publishing at `pass_deadline` (default 5 s) and commits
  what it did; the rows it did not reach stay pending, untouched. A publish still running at
  the deadline is cancelled and counted as a failed attempt, though it may already have
  reached the broker, so that event can arrive twice. A destination that swallows the
  cancellation and returns normally counts as published instead: it reached the broker,
  and counting it failed would publish it again. Each statement in the pass, the reclaim
  and the claim included, and each lock wait, is limited to `pass_statement_timeout`
  (default 1 s): on a large table without the claim index above, the claim times out and
  every pass fails. The server cuts the session off once it sits idle in the pass for
  longer than the two durations together. The pass sets these for its own transaction
  only, and only when it opens that transaction. A stricter limit the session already
  has, from the role or the connection's `options`, stays in force.
- **A shutdown drain keeps time to commit.** It stops publishing a fifth of the budget it
  has left before its end, so its last pass commits instead of being cut and rolled back.
  That fifth has to cover the pass's closing statements, each allowed up to
  `pass_statement_timeout`, so keep `shutdown_drain_timeout` at least five times
  `pass_statement_timeout`; the defaults, 5 s and 1 s, just meet it. A closing statement
  that waits on a lock past the drain's end is cut with it, and that pass rolls back.
- **An in-order pass holds its route.** With `in_order=True` on the relay or its step, the
  pass first takes a transaction-scoped advisory lock on the route, and on the tenant when
  the outbox is tenant-aware, so a second in-order pass of the route waits for it to commit
  or roll back instead of skipping its locked rows. Its claim breaks `created_at` ties by
  `id`, since one flush stamps all its rows alike, and stops at the first row still waiting
  out a retry. The wait is cut at `pass_statement_timeout`, and that pass fails and claims
  nothing. An in-order pass refuses to run inside your own transaction
  (`outbox_in_order_nested`): a row it parked would not be durable until you commit.
  `retain` has no in-order passes: its claims commit, so a relay that dies leaves rows
  `processing` that reclaim hands back after newer ones. See
  [Relaying a route in order](../recipes/transactional-outbox.md#relaying-a-route-in-order).
- **A pass inside your transaction sets nothing.** Run an ordinary relay in a transaction of
  your own, for example to check a lease before committing, and the pass becomes a savepoint in it:
  your transaction's timeouts apply, and its rollback returns every row.
- **Staging can wait for a pass.** Staging an event id whose row a pass has deleted but not
  yet committed waits for that pass to end.
- **A destination on the same Postgres client joins the pass.** Its statements run in the
  pass's transaction, under `pass_statement_timeout`, and an SQL error there fails the
  whole pass.
- **A retry policy on the outbox route cannot save a pass.** A statement that fails aborts
  the pass's transaction, so every retry of it fails too; the pass fails and the step
  backs off.
- **Behind pgbouncer, use session or transaction pooling.** The timeouts are set with
  `set_config(..., true)`, which ends with the transaction, so transaction pooling is safe.
  Statement pooling cannot hold a transaction across statements, so it cannot run a pass.

`processing_at` and `published_at` are never written. To move a live table over:

1. Deploy the relays with `storage="consume"`, keeping `reclaim_stale_after` set. Their
   claims take `pending` rows, and reclaim still returns the `processing` rows `retain`
   left behind for the next pass to relay.
2. Leave the `published` rows to your existing retention job.
3. Once no `processing` row is left, you may set `reclaim_stale_after=None`. Once the
   retention job has removed every `published` row, retire it. Only then drop
   `published_at`, and any index that exists only for it:

```sql title="Your migration"
ALTER TABLE app.outbox DROP COLUMN published_at;
```

The retention job reads `published_at`. Keep `processing_at`: reclaim reads it in either
mode, so dropping it while reclaim is on fails every pass. Whether reclaim runs is the
relay's setting, which the declaration cannot see, so the declaration keeps the column and
`forze schema diff` would add it back. Relays in both modes on one route stay
at-least-once: a row a `retain` relay claimed is `processing`, which a `consume` claim never
matches, until it is marked or reclaimed.

#### Delivery log

With published rows deleted, the outbox no longer says what went out. `delivery_log` names
a table the store appends each published row to, in the statement that deletes it:

```python
PostgresOutboxConfig(
    relation=("app", "outbox"),
    storage="consume",
    delivery_log=("app", "outbox_delivered"),
)
```

It takes what `relation` takes, a `(schema, table)` pair or a per-tenant resolver, and
resolves for the same tenant, at the claim, so a resolver that fails does so before the
pass publishes anything. A single log table holds every tenant's records, so a per-tenant
outbox beside one is only as isolated as the log's `tenant_id` filtering: a module that
declares `required_tenant_isolation="namespace"` refuses it, and needs a per-tenant
resolver for the log too. `storage="retain"` refuses the log.

The table is yours: the store only inserts into it. forze declares the table and its
`DEFAULT` partition; the partitions beside it are yours to keep, or the retention step's
(below). Dropping a day's partition is its whole retention. Nothing updates or deletes a
committed row; the only dead
rows are the inserts of passes that rolled back after a mark, which vacuum clears as usual.
It is partitioned on `published_at`:

```sql
CREATE TABLE app.outbox_delivered (
    id           uuid        NOT NULL,
    outbox_route text        NOT NULL,
    event_id     uuid        NOT NULL,
    tenant_id    uuid,
    published_at timestamptz NOT NULL
) PARTITION BY RANGE (published_at);

-- the net for a day nobody added
CREATE TABLE app.outbox_delivered_default PARTITION OF app.outbox_delivered DEFAULT;

-- no unique key: an event staged again after delivery is delivered again
CREATE INDEX ON app.outbox_delivered (event_id);
```

`id` is the outbox row's id. `forze schema diff` accepts the log as a partitioned or a plain
table. Postgres builds no index `CONCURRENTLY` on a partitioned table, so the diff prints a
missing index there as a warning, its statement commented, for you to schedule. Partition
it by day:

```sql title="Your partitions"
-- a partition per day, added days ahead: built apart, then attached
CREATE TABLE app.outbox_delivered_20261018 (LIKE app.outbox_delivered);
ALTER TABLE app.outbox_delivered ATTACH PARTITION app.outbox_delivered_20261018
    FOR VALUES FROM ('2026-10-18 00:00+00') TO ('2026-10-19 00:00+00');

-- retention: drop the oldest day
DROP TABLE app.outbox_delivered_20261011;
```

To have forze keep them, add the retention step to the process that runs the relay. Each
tick it makes the partitions from the current period to `ahead` periods on, and detaches and
drops its partitions whose range ended at least `retention` ago, by the database's clock:

```python
from datetime import timedelta

from forze_postgres import postgres_delivery_log_retention_lifecycle_step

retention = postgres_delivery_log_retention_lifecycle_step(
    specs=[orders_outbox],          # consume-storage routes with a delivery_log
    retention=timedelta(days=7),
    period="day",                   # or "hour"
    ahead=2,
)
```

- **Its partitions are the ones above**, `<log>_YYYYMMDD` for a day and `<log>_YYYYMMDDHH`
  for an hour, in UTC, built apart and then attached, so `forze schema diff` reads the log
  as forze declares it. Each carries the table comment `forze delivery log partition`, and
  only a partition carrying it is dropped: never `DEFAULT`, and never one of yours, whatever
  its name. To hand the step a partition you made, comment it the same way. A delivery
  stays in the log for at least `retention`, and at most one period, one tick's sleep and
  the tick's own run more, while each drop gets its lock within `lock_timeout`; a drop that
  does not waits for a later tick.
- **One worker at a time, one partition at a time.** Every step of a rotation, the read of
  the partitions, each partition made and each dropped, is a transaction of its own that
  first takes an advisory lock for the log; a rotation that finds another replica holding
  it does nothing, so the step runs on every replica. So the log, and `DEFAULT` while an
  attach checks it, are locked for one partition at a time, however many are made or
  dropped. A drop locks the partition before reading its comment again, so a comment you
  clear meanwhile keeps it.
- **Each statement runs at most `lock_timeout`**, 100 ms by default, its lock wait included,
  and a partition that does not finish in time is left for the next tick. A drop holds the
  log across four statements, so startup refuses a `lock_timeout` whose four times is not
  under the route's `pass_statement_timeout`. Postgres refuses `DETACH PARTITION …
  CONCURRENTLY` while a `DEFAULT` partition exists, so a drop's detach takes the same lock a
  drop would.
- **The `DEFAULT` partition is only counted**, up to 10,000 rows, wherever its schema, in
  a transaction of its own: a count that does not finish in time reads as unknown and
  costs no partition. A period whose range it already holds rows in is left unmade, and
  each tick logs the count as a warning until you move those rows out. A table of yours
  that holds a period's name outside the log is reported, and that period left unmade.
- **Ticks keep ahead.** Startup refuses an `interval` (with its `jitter`) that could sleep
  past the partitions made ahead. A log kept per tenant, by a resolver or a client routed
  per tenant, takes `tenants=` as the counter purge step does.
- **Retention bounds the lookup, nothing else.** No forze store reads the log: a row
  staged again after its row was consumed is delivered again, and consumers dedupe through
  the inbox. So the shortest retention your lookups can live with is the one to set.
- To run a rotation from your own scheduler instead, call `rotate_delivery_log(client,
  table, period=..., ahead=..., retention=..., lock_timeout=...)` outside any transaction,
  since each of its steps commits on its own. It returns what it made, dropped and left, and
  refuses the settings the step refuses.

- **A row proves a committed delivery:** the event was published and its row's deletion
  committed. An event can have several rows, one per delivery, when it was staged again
  after its row was consumed. When you answer a tenant, filter on its `tenant_id`, the
  tenant of the outbox row:

    ```sql title="Your query"
    SELECT published_at FROM app.outbox_delivered WHERE event_id = $1 AND tenant_id = $2;
    ```

- **A missing row does not prove the event was not delivered.** A pass that published and
  then rolled back logs nothing, though its consumers may have the event; the pass that
  publishes it again logs it. A row still pending or parked in the outbox has no log row
  yet.
- **A missing partition fails the pass.** With no partition for the day and no default,
  the insert fails, Postgres reporting `no partition of relation … found for row` as a
  check violation, and the delete fails with it. The pass rolls back, so its rows are
  pending again and the batch it published goes out again later. The relay step backs
  that route off as for any failed pass, so a missing partition costs a duplicate batch
  per backoff step rather than a republish storm.
- **Keep the default partition empty.** Postgres refuses to add a day's partition while
  the default holds rows in its range, so rows that land there must be moved out first.
  Add partitions ahead and treat a row in the default as an alert.
- **Attach a day's partition rather than create it in place.** `ATTACH PARTITION` takes a
  `SHARE UPDATE EXCLUSIVE` lock on the log table, which a pass's insert does not wait on;
  it also locks the default partition while it checks it, so only a pass whose row would
  land there waits. `CREATE TABLE … PARTITION OF`, `DETACH PARTITION` and dropping a
  partition each take an `ACCESS EXCLUSIVE` lock on the log table, and with a default
  partition Postgres refuses `DETACH PARTITION … CONCURRENTLY`. A pass whose insert waits
  behind that lock longer than `pass_statement_timeout` fails and backs off, so drop old
  days with a short `lock_timeout`, well under `pass_statement_timeout`, and retry.

### Inbox

For `PostgresInboxConfig(relation=("app", "inbox"))`, the ledger a consumer marks each
message processed in, inside the handler's transaction:

```sql
CREATE TABLE app.inbox (
    inbox_route  text        NOT NULL,
    message_id   text        NOT NULL,
    processed_at timestamptz NOT NULL,
    PRIMARY KEY (inbox_route, message_id)
);
```

A tenant-aware inbox stores `inbox_route` as `t:<tenant_id>:<inbox_route>`, so tenants that
share the table never deduplicate each other's messages, and the table needs no tenant
column.

## Mongo

For Mongo (`MongoOutboxConfig`), documents mirror these fields; recommended
indexes:

```javascript
db.outbox.createIndex({ outbox_route: 1, event_id: 1 }, { unique: true })
db.outbox.createIndex({ outbox_route: 1, status: 1, available_at: 1, created_at: 1 })
db.outbox.createIndex({ outbox_route: 1, status: 1, processing_at: 1 })
// the relay reads each claimed batch back by its claim token
db.outbox.createIndex({ claim_token: 1 }, { sparse: true })
```

`hlc_ordering=True` works the same on Mongo: the packed HLC is stored on each
document and the claim sorts `[(hlc, 1), (created_at, 1), (id, 1)]`. No schema
migration is needed (documents are schemaless), but add an index to match, and
note that Mongo sorts missing-`hlc` rows *first* — so during migration legacy
rows drain oldest-first, the inverse of Postgres `NULLS LAST` (both best-effort):

```javascript
db.outbox.createIndex({ outbox_route: 1, status: 1, available_at: 1, hlc: 1, created_at: 1, id: 1 })
```

#### Restart monotonicity on Mongo

The high-water mark works the same way and needs **no index at all**: the write is
keyed on the document `_id`, and recovery reads one document per node. Wire it with
`MongoDepsModule(hlc_checkpoint=MongoHlcCheckpointConfig(collection=("app", "hlc_checkpoint")))`
and the same `hlc_checkpoint_recovery_lifecycle_step()`:

```javascript
// { _id: <node_key>, hlc: <packed HlcTimestamp> } — created on first advance.
```

The advance is one `$max` upsert, which is what `GREATEST` does in the Postgres
statement: the server keeps the larger value, so concurrent writers never lower the
mark. It rides the ambient session, so inside a transaction it commits — or rolls
back — with the rows it stamps. **Mongo transactions need a replica set**, so on a
standalone server an outbox route with `require_transaction=True` cannot run at all,
and with it the checkpoint has nothing to ride; the mark is only atomic where the
flush itself is.

Two operational notes that differ from Postgres:

- **Give each replica its own `node_key` when more than one flushes concurrently.**
  Two transactions advancing one document contend, and Mongo aborts one with a write
  conflict the flush must retry; Postgres serialises the same contention on a row lock.
- **Keep the keys stable and few** — one per replica, not one per boot. Recovery reads
  every key's document, so per-process keys turn a fixed handful into an unbounded scan.

The mark is written with one atomic compare-and-set on both backends, so two replicas
advancing it concurrently keep the higher value rather than one clobbering the other. That
is asserted rather than assumed: the shared battery forces a second writer into the middle
of a held write, which a read-modify-write implementation cannot survive.

The checkpoint also **cannot be wired on a routed (per-tenant) client**, on either
backend: the mark is node-global while a routed client picks its backend from the bound
tenant, which startup recovery does not have. Both modules refuse that combination at
wiring rather than at the first read.
