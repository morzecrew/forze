---
title: Multi-tenancy
icon: lucide/users
summary: Three separate questions — who is calling, which tenant they belong to, and how their data stays apart
---

When one deployment serves many customers, three questions that sound alike are
actually distinct — and Forze keeps them apart:

- **Who** is calling — the authenticated principal (`AuthnIdentity`).
- **Which tenant** the request belongs to — `TenantIdentity`.
- **How** that tenant's data stays isolated from everyone else's.

Keeping these separate is what lets the *same* handler serve every tenant
without a line of tenant-handling code in it.

## Binding the tenant to a request

At the boundary — HTTP middleware, typically — a request is authenticated, its
tenant resolved, and both bound to the execution context:

1. **Authenticate** into an `AuthnIdentity` (plus an optional hint, such as a JWT
   `tid` claim).
2. **Resolve** the `TenantIdentity`. A resolver validates any hints against the
   principal's actual memberships — it is authoritative, so a hint can never
   grant access the principal doesn't have. With no hint, a principal with no
   membership, or with several, gets no tenant, and tenant-scoped work refuses it.
3. **Bind** both with `ctx.inv_ctx.bind(...)`, so every adapter can call
   `ctx.inv_ctx.get_tenant()` on its own.

From there, adapters read the tenant themselves. A handler never threads a
`tenant_id` through its arguments — it just asks for the `orders` port and gets
*this* tenant's orders.

!!! warning "Don't authenticate against tenant-scoped data"

    Credential checks run *before* the tenant is resolved. If an authentication
    route reads a tenant-scoped store, bootstrap can deadlock. Keep the
    document routes used during authentication tenant-unaware.

## Where to draw the boundary

Isolation is **layered** — you choose where one tenant's data ends and the
next's begins. The same `TenantIdentity` can decide a marker on each row, the
namespace it lives in, or the whole connection. Forze names these three tiers,
weakest to strongest, and every integration reports which one its wiring
actually reaches:

![A bound TenantIdentity can isolate with a tenant marker, a per-tenant namespace, or a dedicated instance](../_diagrams/light/tenancy-isolation.svg#only-light){ data-src="../_diagrams/light/tenancy-isolation.svg#only-light" }
![A bound TenantIdentity can isolate with a tenant marker, a per-tenant namespace, or a dedicated instance](../_diagrams/dark/tenancy-isolation.svg#only-dark){ data-src="../_diagrams/dark/tenancy-isolation.svg#only-dark" }

| Tier | What tenants share | Reached by |
|------|--------------------|-----------|
| `tagged` | one container — every record carries its tenant, a *filter* a forgotten predicate can leak past | `tenant_aware=True` (a SQL `tenant_id` column, a graph property, a Redis key prefix, an object-store path prefix) |
| `namespace` | a separate container each on one instance — a *name boundary* a query can't cross | a per-tenant resolver on every relation a route names (a Postgres schema, a Mongo collection, a dataset, a bucket, an index, a Redis or queue namespace) |
| `dedicated` | nothing — a separate instance per tenant | a routed client resolving per-tenant credentials |

The names are deliberately storage-agnostic — they classify by the *isolation
you get*, not the switch you flip. The jump that matters is `tagged` →
`namespace`: a `tagged` marker is a *filter* a forgotten predicate can leak past
(a SQL `tenant_id` column, a graph property — table partitioning included, since
pruning still relies on the marker), whereas a `namespace` is a separate
container — a *name-resolution boundary* a query cannot cross.

So `tenant_aware=True` reaches `tagged` on **every** backend. On a key/path store
the marker is a prefix (`tenant:{id}:…` on Redis, a path prefix on object storage, a
prefixed queue name). A per-tenant resolver, and routed clients, reach `namespace`
and `dedicated` the same way everywhere. Wiring rates the switch, not what it
builds: a Redis per-tenant `namespace` rates `namespace` though its keys share one
keyspace, and a `tenant_aware` queue rates `tagged` though each tenant gets a queue
of its own.

### The tenant marker (`tagged`)

The lightest cut: one connection, one shared container, a tenant marker.
`tenant_aware=True` makes the adapter filter every read and stamp every write with
the bound tenant — a `tenant_id` column on Postgres or Mongo, a property on a graph
node, a key or path prefix on Redis or object storage. Correctness rests on the
marker: a forgotten predicate leaks. Combining it with a stronger cut is redundant
— acceptable as defense-in-depth, and startup warns when it spots the overlap.

On Postgres, the database can apply the predicate itself: a document route with `rls=True`
sets the tenant and principal on every statement for the table's policies to read. The tier
stays `tagged`, because what isolates the rows is the policies the application writes. See
[Row-level security](../integrations/postgres.md#row-level-security).

### Per-tenant containers (`namespace`)

A container per tenant — a name boundary a query can't cross. Point a route's
relation — or its named resource, a bucket / dataset / index / namespace — at a
**resolver** instead of a static value, evaluated per request against the bound
tenant:

```python
PostgresDocumentConfig(
    read=lambda tid: (f"tenant_{tid.hex[:8]}", "orders"),
    write=lambda tid: (f"tenant_{tid.hex[:8]}", "orders"),
    bookkeeping_strategy="application",
)
```

Every relation the route names needs a resolver: one static relation holds every
tenant's rows, so the route keeps the tier its `tenant_aware` flag gives. It counts
even when the spec doesn't use it, such as a history table with history off. The
[tenancy matrix](../reference/tenancy-matrix.md) lists the routes
that work differently.

Because the name is only known per request, startup schema validation (which
needs fixed names) skips these routes.

### Routed clients (`dedicated`)

A **routed client** resolves credentials per `TenantIdentity` and pools
connections by fingerprint, so tenants that share an endpoint reuse pools. You
swap it in at [wiring](../writing-operation/wiring.md) time — `RoutedPostgresClient` for
`PostgresClient` — and the specs and handlers don't change. For backend calls the
routed facade doesn't wrap, `client_scope()` yields the current tenant's pooled
inner client.

**Credential rotation.** The fingerprint is a *rebuild* trigger: when a tenant's
stored credentials change, the pooled client is evicted and rebuilt — wire your
secret store's rotation signal to `evict_tenant()`, or set `fingerprint_ttl` to
poll. That model fits credentials that change rarely. A provider that mints
**short-lived tokens** is different: fingerprint only the stable identity
(endpoint, account, key id) and have the client fetch the current token through a
callback per connection or request — feeding the token into the fingerprint would
read every mint as a rotation and tear down a healthy pool.

Eviction affects work *in flight* on the old client too: unguarded (the default)
it is disposed immediately, failing whatever is mid-call; `guarded=True` drains it
only after in-flight operations finish. While it drains, calls nested in an open scope on
it, such as a transaction or a held lock, keep using it, and calls from outside wait for
the replacement. Long-lived streams re-acquire the pooled
client per poll (the routed SQS `consume` does), so a rotation moves the consumer
onto fresh credentials at the next poll instead of tearing it down.

!!! note "Postgres routed clients"

    Set `introspector_cache_partition_key` on the deps module so the schema
    catalog cache partitions by tenant — required when the client is routed.

### Which integration reaches which tier

Each integration derives the tier its wiring reaches, and the **backend sets the
ceiling** — an in-process store can't route a per-tenant connection. Three shapes
cover it:

- A **column store** (Postgres / Mongo / Firestore documents, most analytics) spans
  the whole ladder: `tagged` (column) → `namespace` (schema/collection resolver) →
  `dedicated` (routed client).
- A **key/path store** (Redis, S3/GCS, queues) spans the same ladder: `tagged` (a
  tenant key or path prefix) → `namespace` (a per-tenant namespace or bucket resolver)
  → `dedicated` (routed client).
- An **in-process** backend caps low: DuckDB analytics at `tagged`, the mock at
  `namespace`, with no routed-client equivalent.

The exhaustive per-port breakdown — every integration, its mechanism, and its ceiling
— is the [tenancy matrix](../reference/tenancy-matrix.md).

!!! warning "Isolating messaging you consume"

    A store you *query* under the bound tenant scopes itself. A **stream or queue you
    drain in the background** does not: the consumer runs with no ambient tenant, so
    isolating it means binding the tenant on the *read* side — a **sharded
    gateway/relay** for realtime, or a per-tenant worker for a queue. The outbox stays
    **tenant-global** by default (rows carry their tenant for routing, not isolation;
    the relay binds each row's tenant as it forwards). The per-resource read-side rules
    are in the [tenancy matrix](../reference/tenancy-matrix.md#messaging-you-consume-the-read-side-catch).

## Declaring a minimum

Deriving a tier is descriptive. You can also make it *prescriptive*: set
`required_tenant_isolation` on any deps module and wiring refuses to assemble
anything weaker — a fail-closed floor checked once, at startup, never per
request.

```python
PostgresDepsModule(
    client=RoutedPostgresClient(...),
    required_tenant_isolation="dedicated",  # nothing short of a per-tenant connection
)
```

Each module derives the tier it actually reaches from the config it already
carries — a routed client → `dedicated`, a per-tenant resolver on every relation
a route names → `namespace` (the [tenancy matrix](../reference/tenancy-matrix.md)
lists the exceptions), `tenant_aware` → `tagged` — and raises a clear
configuration error when that's below the floor. A floor a backend can *never*
reach (`dedicated` on in-process DuckDB, or on single-client Neo4j) fails as a
**capability mismatch** rather than a silent misconfiguration, because each
integration's ceiling is known. Leave it unset (the default) and nothing is
enforced.

!!! tip "Where the floor earns its keep"

    Untrusted or self-scoping query paths — a raw SQL hatch, an analytics query
    trusted to filter itself — are only as safe as the store underneath them.
    Declaring `required_tenant_isolation="dedicated"` refuses to wire them
    anywhere a shared store could leak.

A route that executes statement text the framework didn't build carries a second,
undeclarable floor from its `StatementOrigin` — see
[Tenancy matrix → statement origin](../reference/tenancy-matrix.md#the-floor-a-route-cant-lower-statement-origin).

## Provisioning per-tenant infrastructure

The stronger tiers assume the per-tenant container already exists — a schema, a
dataset, a bucket. Onboarding a tenant should create it; offboarding should tear
it down. `TenantProvisionerPort` is that seam, wired through the tenancy module:

```python
from forze.application.integrations.storage import ObjectStorageTenantProvisioner
from forze_identity.tenancy.execution import TenancyDepsModule

TenancyDepsModule(
    tenant_management={"main"},
    authz_route="main",  # detach revokes the roles held in the tenant
    tenant_provisioner=ObjectStorageTenantProvisioner(
        client=s3_client,
        bucket=lambda tid: f"tenant-{tid}",
    ),
)
```

`TenantManagementPort.provision_tenant(...)` records the tenant first, then runs
the provisioner — a failure leaves the record for an idempotent retry —
and `deprovision_tenant(...)` runs the inverse. Provisioners are idempotent and
receive the onboarded `TenantIdentity` **explicitly**: it is generally not the
ambient bound tenant, since an admin onboards tenant X without acting as X.
Compose one per integration with `CompositeTenantProvisioner`, wrap a callable
with `FunctionTenantProvisioner`, or ship nothing (`NoopTenantProvisioner`, the
default) and provision out of band. Forze includes
`ObjectStorageTenantProvisioner` (ensures a bucket) and, from `forze_postgres`,
`PostgresSchemaTenantProvisioner` (`CREATE SCHEMA IF NOT EXISTS`, optionally with a read-only
role confined to the schema, which can log in with the password in the tenant's secret) —
teardown is opt-in wherever it would destroy data.

A tenant-routed client resolves its backend from the ambient tenant, so the database
provisioners (Postgres, MongoDB) refuse one: pass the unrouted admin client for the
deployment the tenants live on. `ObjectStorageTenantProvisioner` accepts a routed S3 or GCS
client and names the onboarded tenant to it, so the bucket is created on that tenant's own
backend with its credentials — which must already resolve when `provision_tenant` runs.

MongoDB has no schema to create — a database exists once something is written to
it — so `MongoDatabaseTenantProvisioner` (`forze_mongo`) writes a marker document
into the tenant's own database instead. The write proves at onboarding that the
connection can reach the tenant's container, and the marker records who is in
that container, so an offboarding that drops the database can refuse when the
name resolves somewhere another tenant lives — and it holds a lock kept outside
that database while it decides, so an onboarding cannot land in the gap between
the check and the drop.

Isolating tenants by data boundary pairs naturally with isolating them by key —
sealing each tenant's data under its own keys is [Encryption](encryption.md).
