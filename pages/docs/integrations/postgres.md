---
title: PostgreSQL
icon: lucide/database
summary: Document storage, search, and transactions on PostgreSQL
---

`forze[postgres]` implements document storage (read + write), full-text / vector
/ hub / federated search, transaction coordination, the transactional outbox /
inbox, idempotency, and durable execution on PostgreSQL. Persistence stays behind
Forze contracts; PostgreSQL tables, indexes, and pools live at the edge.

## Install

```bash
uv add 'forze[postgres]'
```

Needs a reachable PostgreSQL. Search engines may need extensions (PGroonga for
ranked text, pgvector for similarity).

## The client

```python
from forze_postgres import PostgresClient

pg = PostgresClient()
```

Use `RoutedPostgresClient` when the tenant or route decides the DSN — see
[Multi-tenancy](../identity-tenancy-enc/multi-tenancy.md).

### Settings

`PostgresSettings` builds the DSN from parts, so URI grammar — percent-encoding a
password that contains `@`, bracketing an IPv6 host, choosing an `sslmode` that actually
authenticates the server — stays in this package rather than in every application's
settings module:

```python
from forze_postgres import PostgresSettings

pg_settings = PostgresSettings(host="db.internal", port=5432, database="orders", ssl=True)

pg_settings.dsn      # SecretStr("postgresql://postgres:@db.internal:5432/orders?sslmode=verify-full")
pg_settings.config   # PostgresConfig, from the pool fields that are set
```

With `ssl=True`, libpq verifies the server against `~/.postgresql/root.crt` unless
`PGSSLROOTCERT` names another CA file; `PGSSLROOTCERT=system` (libpq 16 or later) uses the system
trust store. If the file is missing and `PGSSLROOTCERT` is unset, the connection is refused.

A plain `BaseModel`, not a `BaseSettings`: mount it on your own root settings class, which
owns the environment prefix and delimiter. `host` has no default — an unset one raises a
configuration error naming the setting rather than connecting to whatever is on localhost.

### Bulk loading

`copy_rows` runs `COPY … FROM STDIN`, the engine's own bulk path — no bind-parameter
ceiling, and 20–79× faster than a multi-VALUES `INSERT` at 10⁴–10⁵ rows:

```python
loaded = await pg.copy_rows(
    ("analytics", "events"),          # (schema, table)
    ("id", "occurred_at", "payload"), # columns, in row order
    rows,                             # tuples, sync or async iterable
)
```

The target is a tuple rather than a string so it cannot arrive pre-joined from an f-string;
both it and the column names are composed as identifiers, which is the part a hand-rolled
`COPY` gets wrong. Rows may be an async iterator and are consumed one at a time, so a
pipeline can stream decode → transform → load without holding the dataset.

One bad row aborts the whole load and nothing is written — there is no skip-bad-rows mode.
The error carries the server's line and column, so a rejected row in a million is locatable.
Inside `transaction()` the copy joins that transaction; a rollback removes every row.

Text format by default lets the server cast, which is what runtime-created tables want. Pass
`binary=True` with `column_types` when you control both sides — but note the two formats want
different Python values for `json`/`jsonb`: text takes JSON *text*, binary takes a mapping.
Passing text in binary mode is refused rather than silently stored as a quoted string.

## Wire it

Map each logical spec name to physical relations, register them on the deps
module, and open the pool from the lifecycle plan:

```python
from forze.application.execution import DepsRegistry, LifecyclePlan
from forze_postgres import (
    PostgresConfig,
    PostgresDepsModule,
    PostgresDocumentConfig,
    PostgresLifecycleModule,
)

orders_pg = PostgresDocumentConfig(
    write=("public", "orders"),
    read=("public", "orders"),
    bookkeeping_strategy="application",  # or "database" with an UPDATE trigger
)

deps = DepsRegistry.from_modules(
    PostgresDepsModule(client=pg, rw_documents={"orders": orders_pg}, tx={"orders"}),
)
lifecycle = LifecyclePlan.from_modules(
    PostgresLifecycleModule(client=pg, dsn="postgresql://…", config=PostgresConfig()),
)
```

### Schema checks at startup

By default, forze checks its own document tables before it serves. Each bound route whose spec
forze ships is compared with its table once the lifecycle step that opens the pool has run, and
a missing column refuses the boot. A spec counts as forze's when the deps module that resolves
it says so (`AuthnDepsModule`, `AuthzDepsModule`, `TenancyDepsModule` and `AuditDepsModule`
do; the kit modules are `ProgressDepsModule`, `RealtimeDocumentsDepsModule` and
`StoredFileDepsModule`), or when the runtime's spec registry catalogues it as framework-owned,
as each contribution
helper does (the progress, realtime and stored-file documents among them). No spec registry is
needed for the first, but the modules say so only when the runtime is given them as modules: the
`Deps` they build, as the identity presets return them, name nothing, so those routes need a
spec registry. A column that a later release added names that release, whose
upgrade notes say how to add it. The check refuses what a spec requires of its table, which is the
columns, their types and nullability, and the index behind each declared guarantee; the other
indexes a spec relies on are `forze schema diff`'s to report. No setting turns the check off: a
step of your own whose `covers` names `postgres_document:<route>` takes that route off it.

```text
Postgres schema validation failed for 'authz_principal_role_bindings read'
(app.authz_principal_role_bindings): missing columns ['scope_tenant_id'].
scope_tenant_id was added in forze 0.25.0; see that release's upgrade notes.
```

To check your own document routes as well, pass the deps module and the spec registry:

```python
pg_deps = PostgresDepsModule(client=pg, rw_documents={"orders": orders_pg}, tx={"orders"})

PostgresLifecycleModule(
    client=pg,
    dsn="postgresql://…",
    documents=pg_deps,
    specs=spec_registry,
)
```

Each route in `ro_documents` and `rw_documents` is paired with the `DocumentSpec` of the same
name, so a document added later is validated too. A framework-owned route the registry
catalogues is checked in the same step, which then stands in for the check above. A bound route
the registry leaves out is left to the check above when forze owns its spec, and is refused with
`postgres_schema_spec_uncatalogued` when the runtime is built otherwise. Both hold whether the
runtime is given `PostgresDepsModule` as a module or as the `Deps` it builds. A route on a
per-tenant relation resolver is skipped with a warning, because its relation names are known only per request. A catalogued document
that nothing binds is refused by the inventory reconciliation when the runtime is built with the
registry. To check a list you build yourself, pass `schema_specs=` instead, built with
`postgres_document_schema_specs(spec_registry, pg_deps, exclude=...)`; it cannot be combined
with `documents=`. A step you build yourself around `PostgresDocumentSchemaValidationHook` sets
`covers` to the targets it validates, `postgres_document:<route>`, or its routes stay findings.

Without a spec registry, forze has no model to compare your own tables with, so each of your
bound routes is a finding (see the rules below). Passing one to `build_runtime(specs=...)` also
turns on inventory reconciliation, which refuses every other bound route the inventory leaves
out, such as a counter or an idempotency route. To check the tables without adopting the
inventory, give the registry to `PostgresLifecycleModule` only. It must catalogue your own
document routes; the framework-owned ones it may leave out. With
`CryptoDepsModule(floor_record=True)`, this setup alone does not run the floor: no deps module
names its spec, so the floor step reads it only from `build_runtime(specs=...)`. Catalogue
`security_floor_contributions()` there, and this registry may leave it out like the other
framework specs. Left out of both, the boot refuses the floor route with
`postgres_schema_spec_uncatalogued`. The module opens the pool too, so it replaces a
`postgres_lifecycle_step` of your own:

```python
from forze.application.contracts.inventory import SpecRegistry

PostgresLifecycleModule(
    client=pg,
    dsn="postgresql://…",
    documents=pg_deps,
    specs=SpecRegistry().register(order_spec),
)
```

A startup step that migrates the schema provides `POSTGRES_MIGRATIONS_CAPABILITY`. Every
schema check, the owned-table check and the catalog warmup run after it, even when the plan runs
its waves concurrently, so none of them reads a table as it was before the migration:

```python
from forze.application.contracts.execution import LifecycleStep
from forze_postgres import POSTGRES_CLIENT_CAPABILITY, POSTGRES_MIGRATIONS_CAPABILITY

migrate = LifecycleStep(
    id="migrate",
    startup=run_migrations,
    requires=(POSTGRES_CLIENT_CAPABILITY,),
    provides=(POSTGRES_MIGRATIONS_CAPABILITY,),
)
```

A document route that no startup step validates is a
[production posture](../running-in-prod/production-posture.md) finding named
`postgres_document:<route>`. Under a production posture it refuses the boot in production;
in an environment the posture names non-production, or with no posture, the runtime logs it as a
warning. The rule says why the route is unchecked:

| Rule | Cause |
|------|-------|
| `not validated at startup; wire PostgresLifecycleModule(documents=, specs=)` | nothing checks this route |
| `not validated at startup: the runtime has no spec registry; wire PostgresLifecycleModule(documents=, specs=), …` | a route of yours: without a registry forze has no model to compare its table with; give a registry to the lifecycle module as above, which reconciles no inventory, or pass it to the runtime |
| `not validated at startup: the introspector is partitioned, so only an Exempt accepts it` | a database per tenant has no catalog to read before a tenant is bound, so every route is a finding whatever a step covers |
| `not validated at startup: its relation is resolved per request, so only an Exempt accepts it` | a per-tenant relation resolver names the table only inside a request, so no startup step can check it, and it is a finding whatever a step covers |
| `not validated at startup: no startup step provides postgres.client` | the client is opened outside the lifecycle plan, so the framework routes' check has nothing to run after; open it in a step that provides `POSTGRES_CLIENT_CAPABILITY` |

A route you check some other way is an exemption, with its reason:

```python
from forze.application.execution import Exempt

Exempt(target="postgres_document:orders", reason="the migration job validates it")
```

A check validates every document it holds before startup fails, and `documents=` puts every
bound route in one check, so one boot names all that need a migration. One refused document raises its own error. Several raise one
`postgres_schema_documents_refused` error whose summary names each, with `details["failures"]`
holding each document's `code`, `summary` and `details`. An error that concerns no single
document, such as a lost connection or a missing tenant partition, stops the checks at once.
The documents refused before it are then raised, with that error as the cause.

A required field must map to a `NOT NULL` column. On a read relation that is a view or a
materialized view, nullability is not checked: Postgres records `NOT NULL` on tables only, so
each column of a view reads as nullable. A write or history relation keeps the check.

To check forze's store tables at startup as well, pass the owned relations of the same deps
module:

```python
from forze_postgres import owned_relations

PostgresLifecycleModule(
    client=pg,
    dsn="postgresql://…",
    owned_schema=owned_relations(pg_deps),
)
```

The step runs the comparison `forze schema diff` runs, and executes nothing it would print. It
refuses to start, with `postgres_owned_schema_invalid` naming every table, when a store table
cannot serve its adapter:

- a missing table, or a missing required column or index;
- a required index still being built with no valid one beside it, since `ON CONFLICT` cannot
  use it yet;
- a column of another type family, or an integer smaller than declared, which a packed HLC or
  an epoch in milliseconds overflows on every write;
- a column that changes what the adapter writes without an error: a `name` column where forze
  declares text, which cuts a value past 63 bytes, so two keys sharing a prefix become one; a
  `char(n)`, which pads a value and ignores its trailing spaces; a
  time column with fewer fractional digits than declared, such as `timestamptz(0)`, which
  rounds every write; or a `numeric` with a smaller scale than declared;
- a column that is `NOT NULL` where forze writes `NULL`;
- a primary key on other columns, or a deferrable one;
- a unique index that breaks a conflict target;
- a relation that is not a table;
- a partitioned table with no partition.

It warns about everything else: an optional column (and an index over it) or a recommended
index missing, a column that refuses a value with an error rather than changing it (a
length-limited text column such as `varchar(36)`, or a `numeric` with fewer integer digits),
an index forze has retired, or a unique index over only some of a declared unique key's
columns, which refuses rows that key allows. A unique index
matches in any column order, since `ON CONFLICT` reads only its set of columns. A relation on a per-tenant resolver is
skipped with a warning. `owned_relations(pg_deps, specs=registry)` also binds the tables of
framework-owned document specs, for `forze schema`; the step leaves those to document schema
validation, which already checks them. The step reads every table in one snapshot, and is skipped when the
introspector needs a tenant that startup has not bound.

### Catalog warmup

Catalog warmup takes the search configs the deps module already holds. Pass its mappings, so a
search added later is warmed too:

```python
PostgresLifecycleModule(
    client=pg,
    dsn="postgresql://…",
    searches=pg_deps.searches,
    hub_searches=pg_deps.hub_searches,
    federated_searches=pg_deps.federated_searches,
)
```

### Locks without Redis

Map each `DistributedLockSpec` name to a lease table in `dlocks`. The same table serves
`ctx.dlock.query(spec)`, `ctx.dlock.command(spec)`, `DistributedLockScope` and the leadership
and singleton lifecycle steps:

```python
from forze_postgres import PostgresDepsModule, PostgresDistributedLockConfig

pg_deps = PostgresDepsModule(
    client=pg,
    dlocks={
        "invoices": PostgresDistributedLockConfig(relation=("app", "dlocks"), tenant_aware=True),
        # Taken from lifecycle hooks with no tenant bound.
        "leader": PostgresDistributedLockConfig(relation=("app", "dlocks"), tenant_global=True),
    },
)
```

`forze schema sql` prints the table ([Store table schema](../reference/store-schema.md)). Each
call is one statement, run outside the caller's transaction, so a lease taken in a
transaction that rolls back is still held. Leases lapse on the database's clock. The fencing
counter is a column that a release keeps, so tokens stay monotonic across restarts, and
nothing loses them the way a Redis without persistence does.

For a section that a Postgres session holds, take an advisory lock on the client instead. A
session lock holds a key for as long as its scope, on a pool connection of its own. A
transaction lock holds it until the transaction ends. Each is exclusive by default, and
`shared=True` makes it shared: shared holders exclude only exclusive ones. So a long writer
holding the key exclusively waits out, and then excludes, many short readers sharing it:

```python
from forze.base.primitives import advisory_lock_key

key = advisory_lock_key("warehouse", workspace_id)

# The build holds the workspace alone for its whole run.
async with pg.advisory_session_lock(key):
    await rebuild(workspace_id)

# Each page that lands shares the key, so it waits while a build runs.
async with pg.transaction():
    await pg.advisory_xact_lock(key, shared=True)
    await land_page(workspace_id, page)
```

- A process that dies closes its connection, and Postgres frees the session lock with it.
- The session lock keeps one pool connection out of the pool until its scope ends.
- Its wait is bounded by the pool's `lock_timeout` and `statement_timeout`, when they are set.
- Behind PgBouncer in transaction mode, a session lock is unsafe: the server session passes to
  another client between statements. Point the client at Postgres, or at a session-mode pool.
- A key is a signed 64-bit `int`. `advisory_lock_key` derives one that is the same in every
  process. Anything else is refused with `advisory_key_out_of_range`.

### Row-level security

Postgres can filter rows itself: a policy on the table compares each row with a setting the
transaction carries. Declare which settings forze sets, and mark the routes whose tables have
policies with `rls=True`:

```python
pg_deps = PostgresDepsModule(
    client=pg,
    session_settings={"app.tenant_id": "tenant_id", "app.user_id": "principal_id"},
    rw_documents={
        "records": PostgresDocumentConfig(
            read=("app", "records"),
            write=("app", "records"),
            bookkeeping_strategy="application",
            rls=True,
        ),
    },
    tx={"main"},
)
```

```sql
ALTER TABLE app.records ENABLE ROW LEVEL SECURITY;
CREATE POLICY by_tenant ON app.records
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
```

A source is `"tenant_id"`, `"principal_id"`, or a callable of the execution context that returns
text or `None`. On a route with `rls=True`:

- Every statement runs in a transaction, with the settings set by `set_config(name, value, true)`
  just before it on its connection. A read that was one autocommit statement gets a short
  transaction. The settings end with the transaction, so a pooled connection passes nothing to
  its next caller.
- A call with a value missing is refused before any statement, with `authentication`, code
  `postgres_session_value_missing`.
- One transaction runs as one identity. A statement that asks for another value of a setting the
  transaction already set is refused with `postgres_session_settings_changed`.
- A transaction opened on a `tx` route sets every value it can resolve when it starts, so raw SQL
  in it sees them.
- Before the first statement on a table, forze checks that row-level security is on. The
  relation must be a table with RLS enabled and at least one policy, and RLS must be forced when
  the connecting role owns it. The role must be neither a superuser nor `BYPASSRLS`. A failed
  check is a `configuration` error, code `postgres_rls_inactive`. Each table a route resolves
  to is checked, and the result is kept for as long as the client that checked it: a routed
  tenant's client rebuilt after a credential change is checked again. A change to the table
  after that is not seen. The check does not read the policies: `USING (true)` passes.
- A document cache on the route is refused (`postgres_rls_cache_refused`). A cache hit returns a
  row without a statement, so no policy checks it.

Write policies with `current_setting(name, true)` and `NULLIF(…, '')`: a connection that once
set a setting reads it as `''`, not `NULL`, and an unset setting should match no row. Connect as
a role that does not own the tables, or force RLS on them.

- `rls=True` applies to every relation the route names, history included.
- A setting name is a custom `<prefix>.<name>`, case-insensitive, outside every route's
  `param_namespace`.
- Only document routes carry the settings. Search, analytics, dynamic reads and procedures send
  none, so a policy like the one above returns them no rows.
- A `tenant_aware` route keeps its `tenant_id` filter, and its tier stays `tagged`.
- An autocommit read becomes four round trips: `BEGIN`, the settings, the read and `COMMIT`. In
  a transaction, each statement adds one.
- A mock route with `rls=True` refuses the same missing values, but does not evaluate policies.
  Test policies against Postgres.

## What it provides

| Contract | Keyed by | Notes |
|----------|----------|-------|
| Document query / command | `DocumentSpec.name` (`rw_documents`, `ro_documents`) | read-write or read-only relations |
| Search | `SearchSpec.name` (`searches`, `hub_searches`, `federated_searches`) | `engine="pgroonga"`, `FtsEngine(...)`, or `VectorEngine(...)` |
| Transactions | route in the module `tx` set | coordinates Postgres-backed ports on one connection |
| Analytics | `AnalyticsSpec.name` (`analytics`) | named, parameterized warehouse SQL — optional; each query is bounded by its `timeout` (60 s unless set) as a tighten-only `SET LOCAL statement_timeout` ([analytics](../reference/contracts/analytics.md)) |
| Outbox / inbox | `OutboxSpec.name` (`outboxes`), `InboxSpec.name` (`inboxes`) | transactional outbox + consumer-side dedup inbox |
| Idempotency | `IdempotencySpec.name` (`idempotencies`) | co-located store — the record commits inside the business transaction; add the optional `owner uuid` column to fence a reclaimed claim ([idempotency](../writing-operation/idempotency.md)) |
| Counter | `CounterSpec.name` (`counters`) | atomic upsert-increment over an app-provided table (admin enumeration included) |
| Distributed lock | `DistributedLockSpec.name` (`dlocks`) | a lease row per key with a durable fencing counter; see [Locks without Redis](#locks-without-redis) |
| Procedures | `ProcedureSpec.name` (`procedures`) | named, governed SQL command / compute; a route in a transaction is bounded by `statement_timeout` (60 s unless set) ([procedures](../data-events/procedures.md)) |
| Durable execution | `durable_step` / `durable_run` / `durable_schedule` | step memo, run store, and cron schedules — optional |

## Notes

- **Transport floor.** Each pool, tenant pool, rotation check and wake listener is judged from its effective `sslmode`; [Postgres](../running-in-prod/transport-security.md#postgres) lists what passes.
- **You own the schema.** Forze *introspects* existing relations; it never
  creates application tables. Provision read / write / history / search relations
  (and extensions) with your migration tool first. For forze's store tables (durable
  execution, outbox and inbox, idempotency, counters, lock leases, principal epochs, rotating
  credentials), `forze schema` prints the SQL and you apply it
  ([Upgrading forze's tables](../running-in-prod/upgrading-forze-tables.md)).
- **Values a column rounds or pads.** An update compares a value as its column stores it, so
  resending an unchanged one writes nothing: `timestamp(p)`, `timestamptz(p)`, `time(p)` and
  `timetz(p)` round to their precision, `numeric(p,s)` to its scale, `real` to single precision,
  and `char(n)` pads with blanks. A `SerializedBy` key locks on that stored value too. The limits:

    - A `time(p)` value that rounds up to `24:00:00` is compared as sent: Postgres stores it, and
      psycopg cannot read it back.
    - `real` assumes the shortest spelling Postgres prints by default since Postgres 12
      (`extra_float_digits` of 1 or more); otherwise an unchanged `real` is rewritten. Forze's
      tests run on Postgres 18.
    - `interval(p)` is compared as sent.
- **Counter lifetimes need one column.** A counter written with a `ttl` stores its lapse
  instant in an optional `expires_at timestamptz` column, which forze declares and
  `forze schema diff` adds to a table that lacks it.

    A table without it keeps working for every call that does not pass a `ttl`; a call
    that does is refused with `configuration` (`counter_ttl_unsupported`) until the column
    exists. The login lockout is the exception: it writes without a `ttl` instead and warns
    once, so logins keep working while its old keys pile up. After the migration a `ttl`
    call picks the column up within a minute, without a restart. A
    lapsed row reads as absent but stays in the table. To delete lapsed rows on a schedule,
    add `postgres_counter_purge_lifecycle_step`. It calls
    `PostgresCounterAdminAdapter.purge_expired()` for each route on an interval, which walks
    the primary key in batches and needs no other index:

    ```python
    from forze.application.contracts.counter import CounterSpec
    from forze_postgres import postgres_counter_purge_lifecycle_step

    lifecycle = lifecycle.with_steps(
        postgres_counter_purge_lifecycle_step(
            specs=[CounterSpec(name="quota")],
            interval=timedelta(minutes=10),  # the default
        ),
    )
    ```

    Each route must be wired in `counters=`, or startup fails with `configuration`. On
    per-tenant routes (`tenant_aware`, a per-tenant table or a database per tenant) pass
    `tenants=`, such as `lambda: shard.tenants`, to purge each tenant's rows in turn; without
    it the step refuses them at startup. With it, a tenant-global route is refused, because
    every tenant's pass would walk the same rows: purge it in a step without `tenants=`. An
    empty shard logs a warning and purges nothing. Racing purges are safe, so run the step on
    every replica. Or schedule a table-wide purge (for example with pg_cron), with a partial
    index so it does not scan the live rows:

    ```sql
    CREATE INDEX ON <counters> (expires_at) WHERE expires_at IS NOT NULL;
    DELETE FROM <counters> WHERE expires_at <= now();
    ```

    See [Lifetimes](../reference/contracts/stores.md#lifetimes-ttl).
- **Bookkeeping.** `bookkeeping_strategy="application"` bumps `rev` /
  `last_update_at` in the write gateway; `"database"` defers to a
  `BEFORE UPDATE … FOR EACH ROW` trigger. `forze schema sql` prints forze's, and the history
  triggers of a route that names `history=`
  ([Bookkeeping triggers](../reference/schema-cli.md#bookkeeping-triggers)), or you supply
  your own. With `history_enabled`, the triggers also write
  history, which forze reads only to merge an update made at an older revision. They write
  either each new row, the created one included, or each superseded row (`OLD`), in which
  case history does not hold the current revision. Startup validation warns when no trigger
  on the write relation fires on `INSERT` and no row trigger fires on both `UPDATE` and
  `DELETE`; it reads when a trigger fires, not what it writes. Validation counts only
  enabled triggers, and on a partitioned table one on the table itself or on every partition.
- **Routed clients** require `introspector_cache_partition_key` on the deps
  module so the catalog cache partitions by tenant.
- **A routed transaction belongs to its tenant.** Calls nested in it stay on that tenant's
  client, even after a rotation replaces the client. A call made after the ambient tenant
  changed is refused with `postgres_tenant_changed_in_transaction`, rather than run on the
  other tenant's database outside the transaction. `client_scope(tenant_id)` names a tenant
  deliberately and is not refused.
- **Connections the server ended.** A restart, a failover, `pg_terminate_backend` or
  `DROP DATABASE … WITH (FORCE)` ends every pooled session at once. The pool pings each
  connection before handing it out, and the first dead one makes it check all its idle
  connections, so requests get live connections instead of failing on dead ones. It then
  opens their replacements at once, up to `max_size` new connections, which is by design.
  The cost is one round trip per checkout of a connection idle for at least `check_idle_after`
  (half a second by default); a transaction checks out once. A connection given back without
  an error more recently, from a checkout shorter than that, has just answered, so it skips
  the ping; if the server ended it in
  that window, the operation it is handed to fails. To ping every checkout, pass
  `PostgresConfig(check_idle_after=timedelta(0))`. The acquire timeout
  covers both the wait for a connection and its ping, except that a ping always gets at least
  a second, or the whole acquire timeout if that is shorter, so a connection handed over just
  before the deadline is not discarded for lack of time. A ping unanswered by then fails, and
  that connection is discarded. The check of the
  idle connections has no such bound: on one that stops answering it waits until TCP gives
  up, and the idle connections it holds stay out of the pool meanwhile. On a network that
  drops connections silently, bound that with libpq's `keepalives_idle` or `tcp_user_timeout`
  in the DSN. The ping is an empty query that carries no session state, so it is safe behind
  pgbouncer in transaction pooling. To skip it, pass `PostgresConfig(check_on_checkout=False)`:
  each dead connection then fails the one operation it is handed to. Routed clients take the
  same `pool_config`.
- **Relations** can be static `(schema, table)` tuples or per-tenant resolvers —
  see [Multi-tenancy](../identity-tenancy-enc/multi-tenancy.md).
- **Locking reads when `read` differs from `write`** (a view, typically). A read with
  `for_update` locks the matching row on the `write` table, by id and tenant, and then reads
  it from `read`. Postgres refuses `FOR UPDATE` on a view that joins with `LEFT JOIN`, and
  reading after the lock returns the row as locked. A row that stops matching while its lock
  is awaited is skipped for the next match, but stays locked until the transaction ends, as
  in Postgres. A read-only document has no `write` table, so its locking read still goes to
  `read`.
- **Plain `Enum` fields.** A document or ingest column holds the member's value, as for a
  `StrEnum` or `IntEnum`, and a filter names that value. Earlier versions wrote
  `Status.OPEN` to a document column and `OPEN` to an ingest one; rewrite those rows, for
  example `UPDATE orders SET status = 'open' WHERE status = 'Status.OPEN'`.
- **Indexes for sorted pages.** A sort on a `NOT NULL` column, or on the record `id`,
  renders without a null placement, so a plain btree index serves it in either direction,
  through a view too. A nullable column keeps the canonical placement (ascending nulls
  first, descending nulls last), which a plain index does not hold: index it with the
  placement your pages use, for example `(created_at DESC NULLS LAST)`. A view's columns
  other than the `id` all read as nullable.
- **Partial indexes and bound filters.** Filter values are sent as parameters, including the
  `is_deleted = false` and `is_current = true` that the soft-deletion and versioned kits
  add. A generic plan, made without the values, cannot prove a partial index's predicate
  such as `WHERE is_deleted = false`. Under the default `plan_cache_mode`, Postgres picks a
  generic plan for a prepared statement only when it estimates no costlier than planning with
  the values, and one that loses such an index usually costs more: in a 100,000-row test the
  index was used on every execution. With `plan_cache_mode = force_generic_plan` the index is
  never used, so keep the default where such indexes matter, or index without the predicate.
- **PGroonga indexes.** Index the searched columns as one column, `USING pgroonga (title)`,
  or as an array, `USING pgroonga ((ARRAY[title, content]))`; each element is a column,
  optionally wrapped in casts or `COALESCE(col, '')`. The search matches against the
  index's own expression, so the planner can use the index. What matches, and in what
  order, is then the index's own tokenizer and normalizer: with the default ones, `python`
  matches the word `python` and not `pythonic`. An index with any other kind of element,
  such as a transform like `lower(title)`, is refused when the search first runs.
- **PGroonga and text outside ASCII.** The default normalizer folds case for ASCII only: on
  PGroonga 4.0.6, `плата` does not match `Плата`, while `plata` matches `PLATA`. For
  Cyrillic or other non-ASCII text, declare a Unicode-aware normalizer on the index, and
  the search, which follows the index's own options, matches regardless of case:

    ```sql
    CREATE INDEX items_title_search ON items
      USING pgroonga (title) WITH (normalizers = 'NormalizerNFKC150');
    ```

- **PGroonga and `ё`.** No NFKC normalizer treats `ё` as `е`, so `елка` does not match
  `Ёлка`. A `NormalizerTable` after the NFKC normalizer, reading a one-row mapping, does:

    ```sql
    CREATE TABLE public.yo_map (target text, normalized text);
    CREATE INDEX yo_map_index ON public.yo_map
      USING pgroonga (target pgroonga_text_term_search_ops_v2) INCLUDE (normalized);
    INSERT INTO public.yo_map VALUES ('ё', 'е');

    CREATE INDEX items_title_search ON items USING pgroonga (title) WITH (normalizers =
      'NormalizerNFKC150, NormalizerTable("normalized", "${table:public.yo_map_index}.normalized", "target", "target")');
    ```

    Name the mapping index with the schema its table is in: unqualified, `CREATE INDEX` fails
    with `relation "yo_map_index" does not exist`. A row is normalized when it is indexed, so fill
    the mapping before building the search index and `REINDEX` it after changing the mapping;
    until then, a row indexed earlier with `ё` matches neither spelling.

- **PGroonga and VACUUM.** On PGroonga 4.0.6 with Groonga 16.0.1 and PostgreSQL 18.1, a
  PGroonga index built while a `VACUUM` or `ANALYZE` (autovacuum included) runs on another
  PGroonga-indexed table can break: searches through it return no rows, or fail with
  `object isn't found: <Sources…>`, until you `REINDEX` it. Build PGroonga indexes when no
  vacuum is running, or reindex them afterwards
  ([pgroonga/pgroonga#1013](https://github.com/pgroonga/pgroonga/issues/1013)).
- **Vector search from stored vectors.** `VectorEngine(column=..., dimensions=...)` with no
  `embeddings_name` resolves no embeddings provider, so none has to be registered. It ranks by
  a caller's `query_vector` (cached embeddings, or vectors from another pipeline) and browses a
  blank query; a text query is refused as a `precondition` error with code
  `search_query_vector_required`, before any SQL runs. Hub and federated searches take no
  `query_vector`, so their vector legs still require `embeddings_name`.
- **Pool metrics.** `instrument_connection_pools({"postgres": client})` exports the pool's
  connections in use and idle, its cap, and the callers waiting for one; a routed client is
  refused. Alert on `in_use` pinned at `max`. See
  [Connection pools](../reference/metrics.md#connection-pools).
