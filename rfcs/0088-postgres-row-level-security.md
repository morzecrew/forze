# RFC 0088 — Postgres row-level security

- **Status:** 🚧 In progress — P1 shipped (#1047). P2 and P3 are demand-gated (§12).
- **Scope:** Lets a Postgres deployment enforce tenant and principal isolation in the database
  with row-level security (RLS), on top of the tenant filter forze already writes. A deps module
  names **session settings**: GUCs mapped to values of the invocation, such as the tenant id or
  the principal id. A document route declares `rls=True`. Every statement on such a route then
  runs in a transaction that carries those settings as transaction-local GUCs, including the reads
  and deletes that run as single autocommit statements today. A route whose settings cannot be
  resolved refuses the call. Startup refuses a route whose table is not enforced: RLS off, or
  bypassed by its owner or by a role with `BYPASSRLS`. P1 covers the Postgres document read and
  write gateways, the client, the transaction manager, the mock's refusal and the startup check.
  Search, analytics, dynamic read and procedures on RLS tables are P2, demand-gated. forze writes
  no policies: the application owns them, as it owns its tables. The tenancy tiers do not change;
  an RLS route stays `tagged`, reported as enforced by the database. No contract changes in core.
- **Related:** [`client.py`](../src/forze_postgres/kernel/client/client.py) (`_PendingTx` :441,
  `_materialize_pending` :793, `apply_statement_timeout` :848, `transaction` :1221);
  [`session_settings.py`](../src/forze_postgres/kernel/client/session_settings.py);
  [`read.py`](../src/forze_postgres/kernel/gateways/read.py) (the query-parameter GUCs);
  [`write.py`](../src/forze_postgres/kernel/gateways/write.py) (`_write_tx` :648, `kill` :2284);
  [`txmanager.py`](../src/forze_postgres/adapters/txmanager.py);
  [`wiring.py`](../src/forze/application/contracts/tenancy/wiring.py) (tiers);
  [query parameters](../pages/docs/data-events/query-parameters.md);
  [multi-tenancy](../pages/docs/identity-tenancy-enc/multi-tenancy.md);
  Postgres [row security policies](https://www.postgresql.org/docs/current/ddl-rowsecurity.html).
- **Origin:** An application team moving health data onto forze's document ports needs isolation
  that holds even when a query forgets its predicate, so the database has to enforce it. Today the
  app sets GUCs around its own transactions by hand, which misses every statement forze runs
  outside one.

---

## 1. Summary

A deployment declares which GUCs carry which invocation values:

```python
PostgresDepsModule(
    client=client,
    session_settings={"app.tenant_id": "tenant_id", "app.principal_id": "principal_id"},
    rw_documents={
        "records": PostgresDocumentConfig(read=..., write=..., tenant_aware=True, rls=True),
    },
)
```

and writes its own policies:

```sql
ALTER TABLE app.records ENABLE ROW LEVEL SECURITY;
CREATE POLICY records_tenant ON app.records
    USING (tenant_id = current_setting('app.tenant_id', true)::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true)::uuid);
```

On a route with `rls=True`, forze resolves the values for each statement. It sets them with
`set_config(name, value, true)` in the statement's transaction, opening a short one when the
caller has none, and refuses the call when a value is missing. Within one transaction the
settings are set once, and a later statement asking for different values is refused. At startup,
and again at a route's first use, forze checks that the table has RLS enabled, is not bypassed by
its owner, and is not read by a role that bypasses RLS.

## 2. Motivation

- **Isolation in forze is a predicate forze writes.** The `tagged` tier adds `tenant_id = $n` to
  every read, update and delete, and tags every insert
  ([`base.py`](../src/forze_postgres/kernel/gateways/base.py) `_add_tenant_where` :279,
  `_add_tenant_id` :314). That covers forze's own SQL. It does not cover a view an app writes, a
  raw query through the client port, or a bug in a filter. For regulated data such as health
  records, a review asks what stops a query that forgets its predicate. Only the database can
  answer that.
- **Doing it by hand misses statements.** An app can open `ctx.tx_ctx.scope(...)` and run
  `set_config` inside it. But forze runs a read, and a plain delete, outside any transaction as a
  single autocommit statement ([`read.py`](../src/forze_postgres/kernel/gateways/read.py) `_read_*`;
  `write.py` `kill` :2284). Those statements carry no settings, so a policy reading
  `current_setting('app.tenant_id', true)` sees `NULL` and returns nothing, and an app works around
  it by wrapping every call. The settings have to be forze's to set.
- **The settings must not leak.** forze checks connections out of a pool per statement or per
  transaction. A bare `SET` would ride a pooled connection into the next tenant's request, which is
  why the query-parameter reads set transaction-local GUCs only
  ([query parameters](../pages/docs/data-events/query-parameters.md)).
- **Principals, not only tenants.** Health data is often scoped to a patient or a clinician within
  one tenant. A policy keyed on the principal needs the principal id as a setting, which no tier
  expresses.

## 3. Current state

- **Transaction options.** `PostgresTransactionOptions` (`value_objects.py:16`) has two fields,
  `read_only` and `isolation`. `PostgresClient.transaction(options=...)` (`client.py:1221`) applies
  them only at the root; a nested call opens a savepoint and ignores them. Nothing sets options per
  route or per module: `postgres_txmanager` (`factories/tx.py:15`) builds the manager with defaults.
- **A lazy root carries a deferred setting already.** `PostgresConfig.lazy_transaction` defaults to
  true. A root scope registers a `_PendingTx` (`client.py:441`) and checks out nothing until the
  first statement. `_materialize_pending` (`:793`) then checks out, runs `BEGIN`, and applies a
  carried `statement_timeout`. `apply_statement_timeout` (`:848`) stores the value on the pending
  scope instead of executing it. That is the hook transaction-local settings ride.
- **Transaction-local GUCs, for reads only.** The read gateway's query parameters run
  `SELECT set_config('<ns>.<field>', <value>, true)` inside `client.transaction()`, joining a
  caller's transaction as a savepoint, and reset each value afterwards
  ([`read.py`](../src/forze_postgres/kernel/gateways/read.py) `_apply_params`, `_reset_params`,
  `_bound_params_scope`). The reset exists because a transaction-local setting is not
  savepoint-local: on `RELEASE` it merges into the caller's transaction
  ([`session_settings.py`](../src/forze_postgres/kernel/client/session_settings.py) docstring). The
  write gateway sets no GUCs.
- **Statements outside a transaction.** A read without bound parameters and without a caller
  transaction is one autocommit statement on its own pooled connection (`_statement_conn`,
  `client.py:894`). Writes join a caller's transaction or open a root (`_write_tx`, `write.py:648`),
  except a plain `kill`, which is one statement (`:2284`, "a plain delete is one statement").
- **Tenancy.** Tiers are `none < tagged < namespace < dedicated` (`wiring.py:23`), checked against a
  declared floor by `validate_required_isolation` (`:259`). Adapters get the tenant through
  `tenant_provider=ctx.inv_ctx.get_tenant`, and the principal is `ctx.inv_ctx.get_authn()`
  (`invocation.py:185`, `:192`).
- **No RLS anywhere.** `forze schema sql` renders tables, partitions and indexes; it never emits
  `ENABLE ROW LEVEL SECURITY` or a policy. Neither the introspector nor any startup check reads
  `relrowsecurity` or `relforcerowsecurity`. The only RLS-aware code is the tenant provisioner,
  which refuses to adopt a role with `rolbypassrls` (`tenant_provisioner.py:666`).

## 4. Goals / Non-goals

**Goals**

- Every statement forze runs on a declared route carries the declared settings, inside or outside
  a caller's transaction, without a setting ever outliving its transaction.
- A missing value refuses the call; it never runs the statement with the setting unset.
- A route declared `rls=True` on a table the database does not enforce refuses to serve.
- The settings can name the principal, not only the tenant.
- Statements that already run in a transaction pay no extra round trip.

**Non-goals**

- **Not policy authoring.** forze does not write, render or migrate policies. They depend on the
  app's columns and its access rules, and forze already leaves the app's tables to the app.
- **Not a new tier.** RLS strengthens `tagged` without changing what the tier means: rows of all
  tenants share one table. Adding a rung would touch every integration's tenancy wiring for one
  backend's feature (§5.8).
- **Not an authorization layer.** A policy is a backstop for a forgotten predicate. Operation
  guards and authz stay where they are.
- **Not other databases.** Mongo and the rest have no equivalent that forze could set per
  transaction.

## 5. Design

### 5.1 Declaring the settings

```python
SessionSource = Literal["tenant_id", "principal_id"] | Callable[[ExecutionContext], str | None]

@attrs.define(frozen=True, kw_only=True)
class PostgresDepsModule(...):
    session_settings: Mapping[str, SessionSource] = attrs.field(factory=dict)
    """GUCs every statement on an ``rls`` route carries, each mapped to the invocation value it
    holds: the bound tenant's id, the authenticated principal's id, or a callable's result."""
```

- `"tenant_id"` reads `ctx.inv_ctx.get_tenant().tenant_id`, `"principal_id"` reads
  `ctx.inv_ctx.get_authn().principal_id`, both as text. A callable gets the execution context and
  returns text, or `None` when it has nothing.
- A name must be a custom setting, `<prefix>.<name>`, as Postgres requires of placeholder GUCs.
  The module refuses a name under any route's `param_namespace` (`forze` by default), so a query
  parameter can never overwrite or reset an RLS setting.
- The settings are module-wide because a transaction is: two routes written in one transaction
  carry one set of values.

### 5.2 Declaring a route

```python
PostgresDocumentConfig(read=..., write=..., tenant_aware=True, rls=True)
PostgresReadOnlyDocumentConfig(read=..., rls=True)
```

`rls=True` requires `session_settings` to be non-empty; the module refuses the route otherwise. An
RLS route keeps its `tagged` filter when it is tenant-aware: the database checks what forze already
filters, and forze still never asks for another tenant's rows.

### 5.3 The client: one set of settings per transaction

```python
class PostgresClient:
    async def ensure_local_settings(self, values: Mapping[str, str]) -> None:
        """Carry *values* as transaction-local settings of the current root transaction."""
```

- It requires an open transaction, pending or materialized, and raises `internal` otherwise: it is
  for gateways, which open one first (§5.4).
- The root scope records what it carries. On a pending scope the values are stored and set right
  after `BEGIN` in `_materialize_pending`, in the statement that sets a carried `statement_timeout`,
  so a lazy root pays nothing extra. On a materialized one, missing names are set with one
  `SELECT set_config(name, value, true), …`.
- The same values again are a no-op. A different value for a name already carried raises
  `precondition` with code `postgres_session_settings_changed`: one transaction runs as one tenant
  and one principal, and a later statement asking for another would otherwise run under the
  first's settings.
- A savepoint changes nothing: the settings belong to the root and end with it. So unlike the
  query parameters there is no reset, and nothing merges anywhere it should not.

### 5.4 The gateways

On a route with `rls=True`, every read and write path resolves the values, then:

- **inside a caller's transaction:** calls `ensure_local_settings`, then runs the statement;
- **outside one:** opens a root `client.transaction()`, calls `ensure_local_settings`, runs the
  statement and commits. This covers the reads that run as autocommit statements today, the
  batched reads, and the plain `kill`.

A source returning `None`, or no tenant or principal bound, refuses the call before any statement
with `authentication` and code `postgres_session_value_missing`, naming the setting, never a value.

The wrapped autocommit read pays `BEGIN` and the `set_config` round trips. P1 sends the three
statements in one pipeline where the client can, as `fetch_all_scoped` does at the root, and the
perf gate measures the rest (row 14).

### 5.5 The transaction manager

When the module declares session settings, `PostgresTxManagerAdapter.transaction` resolves them at
a root scope and carries them the way it carries the deadline backstop. A value it cannot resolve is
skipped, not refused: the scope may touch only tables without policies. A route's own
`ensure_local_settings` still compares, so a scope opened as one tenant that reaches an RLS route as
another is refused there. The manager only saves the round trip, and lets raw SQL through the
client port inside the scope see the settings.

### 5.6 Proving the table is enforced

For each RLS route's table, forze checks the catalog:

- `pg_class.relrowsecurity` is true;
- when the connecting role owns the table, `relforcerowsecurity` is true, because an owner bypasses
  its own policies otherwise;
- `pg_policies` holds at least one policy for the table;
- the connecting role is not a superuser and does not have `BYPASSRLS`.

A failure refuses with `configuration` and code `postgres_rls_not_enforced`, naming the table and
the rule. The check runs at a route's first use in the process and is cached, so it cannot be
forgotten. When the lifecycle lists the routes, it also runs at startup, so a deployment fails
before serving rather than on its first request (row 9).

### 5.7 The mock

The mock document adapter accepts `rls` and `session_settings`, and refuses a call whose values
cannot be resolved, with the same code. It does not evaluate policies: it keeps its `tagged`
filter, and the docs say a policy is tested against Postgres.

### 5.8 Reporting the tier

An RLS route derives `tagged`, as it does today, and the wiring report marks it enforced by the
database. `required_tenant_isolation` means what it meant.

### Alternatives considered

- **`PostgresTransactionOptions(local_settings=...)` only.** Smallest change, and it lets an app set
  GUCs on a transaction it opens. It misses every statement forze runs outside one, which is most
  reads, so the app still wraps every call by hand and a forgotten wrap returns nothing or writes
  nothing. Rejected as the whole design; the client API in §5.3 is its safe form.
- **Session-level settings at checkout.** `set_config(name, value, false)` when a connection leaves
  the pool, cleared by the pool's reset. One statement per checkout instead of per transaction, but
  a reset that fails or is skipped leaves one tenant's identity on a connection the next tenant gets,
  and it breaks under PgBouncer's transaction pooling. Rejected: the cost of a leak is the whole
  feature.
- **`SET LOCAL ROLE` per tenant.** A role per tenant, with policies on `current_user`. It needs a
  role for every tenant and grants kept in step, which is the namespace tier's provisioning without
  its separation. Rejected for P1; a callable source and a custom setting express the same policy.
- **A new `enforced` tier.** Lets a deployment demand RLS through `required_tenant_isolation`. It
  changes the lattice every integration reports against, for a Postgres feature. Rejected; the route
  flag and the startup check give the same refusal without it.

## 6. Tests

- **Postgres integration battery**, as a non-owner role without `BYPASSRLS`, over a table with
  tenant and principal policies:
  - reads and writes as tenant A never see or change tenant B's rows, inside and outside a caller's
    transaction, including a plain `kill`, a batched read and a set-based upsert;
  - a policy on the principal limits rows within one tenant;
  - a transaction that reaches the route as another tenant is refused with
    `postgres_session_settings_changed`;
  - a missing tenant or principal is refused before any statement;
  - settings never reach the next request on a reused pooled connection;
  - the startup check refuses RLS off, a policy-less table, an owner without `FORCE`, and a role with
    `BYPASSRLS`.
- **Unit:** the client carries, compares and refuses values on pending and materialized roots; the
  module refuses a setting name under a `param_namespace` and `rls=True` without settings.
- **Mock:** the missing-value refusal, as conformance with the Postgres leg.
- **Perf gate:** an autocommit read on an RLS route against the same read without it.

## 7. Docs

- A section in the multi-tenancy page: what RLS adds to `tagged`, and what it does not replace.
- A recipe with the policy SQL for a tenant and a principal, the role to connect as, `FORCE ROW
  LEVEL SECURITY` for an owner, and `current_setting(name, true)` so an unset value reads `NULL`.
- The Postgres integration page: `session_settings`, `rls=True`, the codes, the startup check, and
  that maintenance jobs reading every tenant need their own client and a role allowed to.

## 8. Out of scope

- **Policies in `forze schema sql`.** forze could render `ENABLE ROW LEVEL SECURITY` and a tenant
  policy for its own tables. Not built: nothing forze owns is served on an RLS route today. P3,
  demand-gated.
- **Search, analytics, dynamic read, procedures.** Each has its own read path and transaction
  rules: dynamic read already sets `SET LOCAL ROLE` in a detached root. P2, one surface at a time,
  when an app serves one from an RLS table.
- **Policy simulation in the mock.** The mock cannot run SQL policies; it would need a second
  implementation of every policy.

## 9. Risks

- **Read as a replacement for authorization.** A policy only filters rows. The docs say operation
  guards still decide who may call what.
- **Background work without a tenant is refused.** A relay or a scheduled job reaching an RLS route
  with no tenant bound fails closed. That is the point, and the docs say such jobs need a client of
  their own. A deployment that only notices in production pays with an outage of that job, not a
  leak.
- **Policies written with `current_setting(name)` error when unset.** The recipe uses the
  `missing_ok` form; forze never runs a statement without the values in any case.
- **An extra round trip per autocommit read.** Measured by the perf gate before P1 ships; the
  pipeline keeps it to one.
- **A policy that disagrees with the filter.** A tenant-aware RLS route filters in SQL and is then
  filtered again by the policy. A policy narrower than the filter hides rows forze expects; the
  integration battery covers the documented policy, not every possible one.

## 10. Unresolved questions

- **The error kind for a missing value** (row 6): `authentication`, as a missing principal reads, or
  `precondition`, as a wiring gap. Settled in P1.
- **Startup wiring** (row 9): whether `PostgresLifecycleModule` lists the RLS routes itself from the
  deps module, or takes them as it takes `schema_specs`. Settled in P1.
- **Pipelining** (row 14): whether the client's pipeline covers a lazy root's first statement, or
  the gateway sends one prepared batch. Settled by the perf gate.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | Settings are transaction-local (`set_config(..., true)`) and only transaction-local. Session-level settings are never used: a pooled connection would carry one tenant's identity to the next. Changing this later means re-proving the pool's reset path for every caller. |
| 2 | `LOCKED` | Every statement forze runs on an `rls` route carries the settings. A statement outside a caller's transaction runs in a short transaction forze opens, including reads and a plain delete that are autocommit statements today. |
| 3 | `LOCKED` | A value that cannot be resolved refuses the call before any statement. A statement never runs with a declared setting unset. |
| 4 | `ASSUMED` | Settings are declared once per deps module, `session_settings: Mapping[str, SessionSource]`, because a transaction spans routes. A source is `"tenant_id"`, `"principal_id"`, or a callable of the execution context returning text or `None`. |
| 5 | `ASSUMED` | A route opts in with `rls=True` on `PostgresDocumentConfig` and `PostgresReadOnlyDocumentConfig`. `rls=True` with no settings is refused at wiring. A tenant-aware RLS route keeps its `tagged` filter. |
| 6 | `OPEN` | The missing-value refusal's kind: `authentication` or `precondition`, with code `postgres_session_value_missing`. Settled in P1 by what a caller should do: authenticate, or fix wiring. **Superseded by row 18.** |
| 7 | `ASSUMED` | One transaction carries one set of values. The client records them on the root scope; the same values again are a no-op, missing names are set once, and a different value raises `precondition` with code `postgres_session_settings_changed`. No reset is needed, since a savepoint never changes them. |
| 8 | `ASSUMED` | A lazy root carries the values on `_PendingTx` and sets them right after `BEGIN`, beside the deadline's `statement_timeout`, so a statement already in a transaction pays no extra round trip. |
| 9 | `OPEN` | The enforcement check runs at a route's first use, always, and at startup when the lifecycle lists the routes. How the lifecycle learns them (from the deps module, or a `schema_specs`-like list) is settled in P1. **Superseded by row 19.** |
| 10 | `ASSUMED` | Enforced means: RLS enabled, `FORCE` when the connecting role owns the table, at least one policy, and a connecting role that is neither superuser nor `BYPASSRLS`. A failure is `configuration`, code `postgres_rls_not_enforced`. Policy coverage per command is not checked. |
| 11 | `ASSUMED` | A setting name must be a custom `<prefix>.<name>` GUC and must not sit under any route's `param_namespace`, so query parameters can neither overwrite nor reset it. |
| 12 | `ASSUMED` | The transaction manager carries resolvable values at a root scope and skips unresolvable ones; the route's own check still refuses a mismatch. It saves a round trip and lets raw SQL in the scope see the settings. |
| 13 | `LOCKED` | No new tenancy tier. An RLS route derives `tagged` and the wiring report marks it enforced by the database. Adding a tier later would change every integration's lattice. **Its wiring-report mark is superseded by row 21; no new tier stands.** |
| 14 | `OPEN` | A wrapped autocommit read sends `BEGIN`, `set_config` and the statement in one pipeline where the client can. The perf gate measures it against the plain read before P1 ships, and settles whether a prepared batch is needed. **Superseded by row 20.** |
| 15 | `ASSUMED` | The mock refuses an unresolvable value with the same code and keeps its `tagged` filter. It does not evaluate policies. |
| 16 | `LOCKED` | forze writes no policies for application tables. The app owns its policies as it owns its DDL; `forze schema sql` for forze-owned tables is P3. |
| 17 | `ASSUMED` | P1 covers the document read and write gateways. Search, analytics, dynamic read and procedures on RLS tables are P2, one surface at a time, each gated on an app serving it. |
| 18 | `ASSUMED` | **A missing session value is `authentication`**, code `postgres_session_value_missing`, refused before any statement: the caller fixes it by authenticating or binding a tenant, and a wiring fault is refused at construction instead. Supersedes row 6. Accepted by the maintainer on 2026-12-03. (D-448) |
| 19 | `ASSUMED` | **The RLS check runs at a table's first use only, for now.** The lifecycle has no list of a deps module's routes; the startup run waits for RFC 0091's startup checks, which give it one. Supersedes row 9, and overrides the startup check that the Scope line, §1 and §5.6 describe. Accepted by the maintainer on 2026-12-03. (D-449) |
| 20 | `ASSUMED` | **The settings go as a separate statement** after `BEGIN`, not in the read's pipeline: an autocommit `SELECT 1` goes from 82 µs to 270 µs, two statements in a transaction from 238 µs to 415 µs. Pipelining them with an autocommit read is a follow-up if an app's read latency needs it. Supersedes row 14. Accepted by the maintainer on 2026-12-03. (D-450) |
| 21 | `ASSUMED` | **No route is marked "enforced by the database"**: no surface reports a route's tenancy, so there is nothing to mark. An RLS route derives `tagged`, and the docs say RLS is on, never that isolation is verified. Overrides row 13's wiring-report mark, the Scope line's "reported as enforced by the database" and §5.8 only; row 13's "no new tier" stands. Accepted by the maintainer on 2026-12-03. (D-451) |
| 22 | `ASSUMED` | **An RLS route refuses any document cache** at wiring, code `postgres_rls_cache_refused`: cache keys are row ids, not the tenant or the principal, so a cached row would reach a caller no policy has checked. Follows from row 2. Accepted by the maintainer on 2026-12-03. (D-452) |

## 12. Phasing

- **P1:** §5.1–§5.8 for Postgres documents: the module and route declarations, the client's
  carried settings, every gateway path, the transaction manager, the enforcement check, the mock's
  refusal, the integration battery, the perf gate, and the docs and recipe.
- **P2 (demand-gated):** RLS routes for the Postgres search engines (including the hub and vector
  legs), analytics, dynamic read and procedures, each when an app serves it from an RLS table.
- **P3 (demand-gated):** `forze schema sql` renders `ENABLE ROW LEVEL SECURITY` and a tenant policy
  for forze-owned tables served on RLS routes.
