---
title: Identity & access
icon: lucide/key-round
summary: Authentication as verify-then-resolve, and authorization as decision plus scope
---

Identity answers two questions, in order: **is this credential real**
(authentication), and **may this principal do what they're asking**
(authorization). Forze keeps both behind contracts in a separate plane,
`forze_identity`, so swapping an identity provider never reaches your handlers.

## Authentication: verify, then resolve

Proving a credential is valid and deciding *who* it represents are two separate
jobs. They meet at a single value object — and that's the whole design.

![Verification emits a VerifiedAssertion; resolution turns it into an AuthnIdentity](../_diagrams/light/authn-verify-resolve.svg#only-light){ data-src="../_diagrams/light/authn-verify-resolve.svg#only-light" }
![Verification emits a VerifiedAssertion; resolution turns it into an AuthnIdentity](../_diagrams/dark/authn-verify-resolve.svg#only-dark){ data-src="../_diagrams/dark/authn-verify-resolve.svg#only-dark" }

- **Verify** — a verifier proves the credential against its issuer (a JWT
  signature, an API-key hash, OIDC JWKS) and emits a **`VerifiedAssertion`**:
  vendor-flavoured proof carrying the issuer, subject, and claims.
- **Resolve** — a `PrincipalResolverPort` maps that assertion to a canonical
  **`AuthnIdentity`** with a `UUID` `principal_id`.

The verifier never invents a principal; the resolver never re-checks a
signature. The `VerifiedAssertion` is the entire seam between them — which is
why several verifiers (first-party JWT, OIDC, API keys) can sit behind one
orchestrator and feed the same resolver.

The assertion can also say *how* the holder authenticated: an `AuthnContext` holding
[RFC 8176](https://www.rfc-editor.org/rfc/rfc8176) `amr` values (`pwd` for a password, `otp` for a
TOTP code, `hwk` or `swk` for a [passkey](../integrations/authn.md#passkeys), with `mfa` when it
verified the user) and an `auth_time`, the moment the oldest factor of that check passed (for a
password login, the password). The orchestrator copies it onto `AuthnIdentity.context`. Only a
factor check sets it: a login, or a reauthentication of the current session. A refresh or a
tenant switch carries it unchanged. An API key carries none, and neither does an external IdP's
token under the shipped verifiers; a custom verifier can set one on its `VerifiedAssertion`. A
boundary that rebuilds the identity from ids (MCP, Temporal, Inngest, a durable run) drops it. A
[step-up guard](../integrations/authn.md#step-up) reads it.

This is what keeps the rest of Forze provider-agnostic: your domain, tenancy,
and authorization code only ever see a `UUID` principal. Switching from Google
OIDC to internal SSO is a new verifier/resolver pair — not a change to a single
handler.

## Resolving to a principal

Three first-party resolvers cover the common shapes — the choice is about
whether you need stored accounts:

| Resolver | Maps subject → principal by… | Storage |
|----------|------------------------------|---------|
| **`JwtNativeUuidResolver`** | trusting a subject that's already a UUID (first-party Forze JWTs) | none |
| **`DeterministicUuidResolver`** | deriving a stable UUID from `(issuer, subject)` | none |
| **`MappingTableResolver`** | looking up `(issuer, subject)` in a table, with optional just-in-time provisioning | a mapping document |

## Plugging in a provider

A route's verifiers and resolver are registered under its `AuthnSpec`'s **name**. The
spec only says which credential families the route accepts, and owns no vendor knowledge:

```python
from forze.application.contracts.authn import AuthnSpec

api_authn = AuthnSpec(
    name="api",
    enabled_methods=frozenset({"token", "api_key"}),
)
```

An integration supplies the verifier factory, and `AuthnDepsModule` registers it for that
route through `token_verifiers={"api": ...}`, with a matching `resolvers` entry. The
[identity reference](../reference/contracts/identity.md#replacing-one-port) lists which
field registers each port.

Providers ship as integrations — see [OIDC](../integrations/oidc.md) and
[authentication](../integrations/authn.md). The
[external IdP recipe](../recipes/external-idp-oidc.md) wires a third-party identity
provider end to end.

Browsers and machine clients can sit on different routes. A first-party access token signed with
ML-DSA is several kilobytes, more than a cookie holds, so it goes to machine clients, which send
it in an `Authorization` header. Browsers stay on classical tokens until opaque server-side
sessions exist. Until then, a browser route and a machine route are
[two authn modules](../integrations/authn.md#signing-keys) in one app, each with its own signer.

## Authorization: may they?

Once a request carries an `AuthnIdentity`, authorization decides what it may do.
Two questions, two ports:

| Question | Port | Resolved via |
|----------|------|--------------|
| May this principal run this operation? | `AuthzDecisionPort` | `ctx.authz.decision(spec)` |
| Which rows may they see? | `AuthzScopePort` | `ctx.authz.scope(spec)` |

(A third slice — grant management — provisions the roles, permissions, and
bindings those decisions read.)

Two permission keys are **reserved by default**: a principal holding `admin`
or `<resource_type>.admin` (e.g. `invoice.admin`) bypasses the `owner_id`
ownership check on resources. Don't reuse those names for unrelated app
permissions — or change the convention via
`AuthzKernelConfig(owner_override_permissions=...)`: pass an empty set to
always enforce ownership, or your own keys (the literal `{resource_type}`
placeholder is substituted at evaluation time).

Enforcement belongs on the **operation plan**, not scattered across routes — so
it's authoritative for every caller, HTTP or not. Using the [stage
hooks](../core-concepts/application-layer.md) from the application layer: a `BeforeStep`
authorizes the operation, and a `wrap` step injects scope filters into
list/search queries. Both read the bound `AuthnIdentity` and `TenantIdentity` to
build the decision.

### Permissions derived from state

"Active member of X" is state, not a binding, and syncing bindings from it drifts. A
`PermissionProvider` derives permissions per decision from documents or reviewed configuration,
and the policy unions them with catalog grants:

| Source | Grants | Wins over |
|--------|--------|-----------|
| Catalog bindings (principal, role, group) | yes | — |
| A provider's `granted` | yes | — |
| A provider's `denied` | no | **every** grant, bindings included |

```python
from uuid import UUID

from forze.application.contracts.authz import DerivedPermissions
from forze_identity.authz import AuthzKernelConfig, permission_providers_lifecycle_step


class ActiveMembers:
    name = "active_members"
    keys = frozenset({"ledger.read", "ledger.write"})

    async def derive(self, principal_id: UUID, ctx) -> DerivedPermissions:
        member = ...  # read the member row through ctx
        if member is None or not member.active:
            return DerivedPermissions(denied=self.keys)  # deactivation closes every route
        return DerivedPermissions(granted=self.keys)


providers = (ActiveMembers(),)
kernel = AuthzKernelConfig(permission_providers=providers)
startup = permission_providers_lifecycle_step(providers)  # optional: fail at boot instead
```

- **Gate on permissions, never on roles** — that is what lets a derived denial close a route.
- A provider **reads and never writes**. It runs for the principal being decided; on a delegated
  call `AuthzBeforeAuthorize` and `AuthzDocumentScopeWrap` decide each actor in turn, so the
  provider runs for each of them: past those two guards, a delegation never exceeds what every
  principal in it holds.
- `keys` declares everything a provider may grant or deny, as a `frozenset`. A declared key with
  no catalog row refuses the first decision per tenant that runs the providers
  (`authz_provider_unknown_keys`), so a typo cannot go unnoticed; register the startup step to
  refuse at boot instead.
- A provider that **raises denies every key it declares** — an outage must not become a bypass.
  So does one whose result is not a `DerivedPermissions`, or names a key outside `keys` (a
  misspelt denial would otherwise deny the misspelling and leave the real key granted), and one
  that misses `permission_provider_timeout` (2 s by default): every decision runs every provider,
  so a hanging one would otherwise stall them all.
- `MockDepsModule(permission_providers=...)` runs the same providers in the mock's decision, so a
  mock-backed test sees a derived denial outrank a seeded grant, and refuses a declaration the
  kernel config would. The mock has no catalog to check keys against, and its scope and grant
  query ports do not run providers.
- Derived grants sit in `EffectiveGrants.derived`, attributed to their provider and apart from the
  catalog's `permissions`, so an administered grant can be told from a derived one.
- The DST invariant `no_permission_after_deactivation` checks that a derived permission closes
  when its state does: no guarded operation succeeds once a deactivation has returned.

### Permissions granted by configuration

Break-glass operators and one-off recipients are better as reviewed deployment config than as
rows an admin can grant at runtime. `ConfigGrantsProvider` declares the keys in code;
`ConfigGrants`, a settings model you mount on your own settings root, lists who holds each:

```python
from pydantic import BaseModel

from forze_identity.authz import AuthzKernelConfig, ConfigGrants, ConfigGrantsProvider


class Settings(BaseModel):  # your settings root
    config_grants: ConfigGrants = ConfigGrants()


# The deployment's value nests under the field you mounted it on:
settings = Settings.model_validate(
    {"config_grants": {"grants": {"ops.break_glass": ["<principal id>"]}}}
)
provider = ConfigGrantsProvider(
    keys=frozenset({"ops.break_glass"}),  # reviewed code, not configuration
    grants=settings.config_grants,
)
kernel = AuthzKernelConfig(permission_providers=(provider,))
```

- **The keys are code.** A configuration naming a key the provider does not declare is refused
  when the provider is built; a declared key it omits, or lists nobody under, is granted to
  nobody. Principals are exact ids: no wildcard, pattern or email match.
- **One source per key.** A key the provider owns may not also be granted through the catalog.
  A role, principal or group binding of it grants nothing whenever it was written, because the
  provider denies each of its keys to every principal it does not list. The startup step, where
  registered, refuses such a binding in the tenant it reads under
  (`authz_config_grant_overlap`); without it, a binding present when a tenant's check first runs
  in a process is logged (`authz.config_grant_overlap`), and one written later is not seen until
  the next start. Nor may another provider declare the
  key: its grants of it would never count, so the declaration is refused.
- The provider reads the configuration once, when it is built.
- Its keys are checked against the catalog like any provider's, so each needs a permission row.
  A provider with no keys at all is refused, as any provider declaring nothing is.

### Gating a route that runs no operation

Where a hand-written route runs no operation, so no hook guards it, `require_permission` makes the
same decision as a FastAPI dependency:

```python
from fastapi import Depends

from forze_fastapi.security import require_permission

ledger_write = require_permission("ledger.write", spec=AUTHZ, ctx_dep=ctx_dep)


@app.post("/ledger/import", dependencies=[Depends(ledger_write)])
async def import_ledger() -> None: ...
```

It runs `AuthzBeforeAuthorize`'s own check (`authorize_action`): derived and config grants count,
each actor of a delegated call is decided too, `may_act` is required when the spec enforces
delegation grants, and the denial is the hook's. It decides an action, not an object: a route
guarding one row by its owner needs an operation and the hook's `resource_factory`. Pass
`resource_type=` when the route is about a resource type, so a
[non-disclosing posture](../reference/errors.md#non-disclosing-denials) renders a refused
permission as that type's not-found; a missing `may_act` grant, like any refusal without a type,
stays a 403.

### Roles in one tenant

A principal-role binding may name the one tenant it holds in. A member can then be `analyst` in
one workspace and `viewer` in another under one role catalog. The catalog (roles, permissions,
and which permissions a role carries) stays shared by every tenant; only the binding is held per
tenant. **A role bound in a tenant never grants outside it.**

A binding holds when it names no tenant, or names the tenant bound on the invocation. With
nothing bound, only bindings that name no tenant hold, whatever `AuthzScope` the call passes.

The tenant a write binds in comes from the invocation too:

| Invocation | `scope` | `assign_role` | `revoke_role` |
|---|---|---|---|
| tenant T bound | none or T | binds in T | refused with `authz.role_held_globally` when the role is held in every tenant; otherwise removes T's binding |
| tenant T bound | U | refused (`authz.scope_tenant_mismatch`) | refused (`authz.scope_tenant_mismatch`) |
| nothing bound | T | binds in T | as with T bound |
| nothing bound | none | binds in every tenant | removes the role everywhere, every tenant's binding included |

A forgotten scope inside a tenant therefore narrows a grant to that tenant and never widens it.
A binding for every tenant is written only with nothing bound: a migration, a seed, or a
platform operator's operation behind a global permission.

```python
role_assignment = ctx.authz.role_assignment(spec)

# Inside a request bound to the workspace:
await role_assignment.assign_role(principal_id, "analyst")
roles = await role_assignment.list_roles(principal_id)  # global roles plus this workspace's
```

Leaving a tenant drops the roles held in it. With `TenancyDepsModule(authz_route=...)`,
`detach_principal(principal, tenant)` calls `revoke_tenant_roles` before it removes the
membership, from whichever tenant the caller is bound to. A principal attached again starts with
no roles in that tenant, and its global roles stay. A tenancy module with `tenant_management`
must name `authz_route` or pass `detach_keeps_roles=True`. `MockDepsModule` does what
`authz_route` does: its `detach_principal` drops the grants seeded for the principal in that
tenant on `MockIdentityConfig.detach_authz_route` (`"main"` by default), and keeps the global
ones and every other route's. `detach_authz_route=None` keeps them all.

A store kept per tenant, through a routed client or a relation per tenant, with ports that are
not tenant-aware under `tenancy_mode="global"`, still reads a binding written before
`scope_tenant_id` existed as held in every tenant. Tenant-aware ports and
`require_invocation_tenant` already read such a binding as the bound tenant's. Inside the tenant a revoke
refuses it and a detach leaves it, and a revoke with nothing bound cannot reach that store.
Backfill each tenant's store with its tenant when you add the column
([the migration](../recipes/provision-identity-postgres.md#authz)).

A role does not imply membership. Whether a principal may enter a tenant stays the
[tenancy plane](multi-tenancy.md)'s question, and a role can be assigned before the principal
joins, as an invite does. Tenant-held bindings belong to `tenancy_mode="global"` over documents
that are not tenant-aware; `require_invocation_tenant` stays a catalog per tenant. On Postgres
the binding table needs one column and a unique index:
[Provision identity on Postgres](../recipes/provision-identity-postgres.md).

### Remembering grants between decisions

Every decision reads the principal's role, group and permission bindings. A busy service can
remember them, per process, for a fixed time:

```python
from datetime import timedelta

from forze_identity.authz import AuthzKernelConfig, GrantsCache

grants_cache = GrantsCache(ttl=timedelta(seconds=30))
kernel = AuthzKernelConfig(grants_cache=grants_cache)
```

- Nothing is cached unless you pass one.
- It remembers the roles and permissions the catalog bindings grant, per principal, tenant and
  scope, up to `max_entries` (10,000 by default), dropping the least recently used first.
- Read on every decision, never cached: whether the principal is active (unless a
  [fast-path admission](../integrations/authn.md#skip-the-eligibility-read) just checked it),
  what providers derive, and delegation (`may_act`) grants. `list_roles` reads the bindings too, and tenant membership
  is outside the cache altogether.
- A revocation reaches the cache when its write commits, so a request elsewhere can still be
  served the revoked grant between the commit and that moment.
- Decisions inside a transaction read the bindings and leave the cache alone: what they read may
  still roll back.
- `assign_role` and `revoke_role` forget the principal in this process once their write commits,
  even when another process made the change first, and in every other process when the kernel
  [broadcasts](#reaching-every-process). **The TTL is how long a change nothing broadcasts can
  keep a removed grant working**, counted from when the cached read began: in other processes
  without a broadcast, and for changes written through plain document commands, which nothing
  announces. After such a change, call `invalidate_grants` with the kernel:

    | Change | Call |
    |--------|------|
    | One principal's own role, permission or group-membership binding | `await invalidate_grants(ctx, kernel, principal_id)` |
    | A role's permissions or parent, a group's roles, permissions or active flag, a deleted role or permission | `await invalidate_grants(ctx, kernel)` |

    It waits for the current transaction to commit, as role assignment does, and broadcasts
    when the kernel does. `grants_cache.forget(principal_id)` and `grants_cache.clear()` act at
    once and in this process only.

- One cache serves one catalog: give each kernel over a different catalog its own.

#### Reaching every process

Without a broadcast, every other process keeps serving a revoked grant until its entry expires.
With one, each committed invalidation writes a marker key through a cache backend that pushes
every write to its subscribers, and each process drops what the marker names: one principal's
entries, or all of them.

```python
from forze.application.contracts.cache import CacheSpec
from forze_identity.authz import GrantsInvalidation, grants_invalidation_lifecycle_step
from forze_redis import RedisCacheConfig

markers = CacheSpec(name="grants_markers")
kernel = AuthzKernelConfig(
    grants_cache=grants_cache,
    grants_invalidation=GrantsInvalidation(cache=markers),
)
caches = {"grants_markers": RedisCacheConfig(namespace="app:grants", invalidation_push=True)}
startup = grants_invalidation_lifecycle_step(kernel)  # in every process, after Redis starts
```

- Give the markers a spec of their own, routed to a cache that pushes invalidations: Redis with
  `invalidation_push=True`, redis-py 8 or later and a RESP3 connection, on a static namespace
  and a client not routed per tenant. The route must not be tenant-aware: a principal is
  forgotten in every tenant anyway. Keys that are not markers are ignored.
- Register the step in every process. Startup fails with `authz_grants_invalidation_unavailable`
  when the port cannot push, declines to, or does not bring its stream up within ten seconds
  (a dropped connection is retried meanwhile; a RESP2 connection or a refused `CLIENT TRACKING`
  fails at once), and with `authz_grants_invalidation_tenant_aware` on a tenant-aware route.
  A broadcast that
  cannot run never falls back to the TTL unnoticed. A `SERVERLESS` runtime refuses the step.
- Decisions use the cache only while the subscription is live, and the cache starts empty each
  time it goes live. Before the step subscribes, after it stops, and once the Redis client
  closes, decisions read the bindings, and `forze.authz.grants_invalidation.bypasses` counts
  each one made outside a transaction.
- It is not instant. Between a commit and the broadcast's arrival another process can still
  serve the revoked grant, as a request in this process can between the commit and the forget.
- A process that may have missed a broadcast drops its whole cache: when its connection drops
  or reconnects, or a keepalive `PING` goes five seconds unanswered. While Redis is down
  nothing arrives and the TTL bounds staleness again; on a flapping connection the cache stays
  correct and stops helping.
- A marker write that fails after the commit is logged
  (`authz.grants_invalidation_publish_failed`) and counted, never raised. The TTL bounds what
  it missed.
- A catalog-wide `invalidate_grants(ctx, kernel)` flushes every process twice: when its marker
  arrives and when the marker expires, `marker_ttl` (one minute) later.
- `instrument_grants_invalidation({"default": kernel.grants_invalidation})` exports the
  publish failures and the flushes; see [Metrics](../reference/metrics.md#grants-invalidation).

## Authn events and login lockout

Authentication flows can narrate themselves. Wire an optional **authn event
sink** and every flow emits a structured `AuthnEvent` — login success/failure,
lockout, token refresh, **refresh-reuse detection** (the token-theft signal),
logout, password change, reset request/completion, principal deactivation:

```python
from datetime import timedelta

from forze.application.integrations.authn import LockoutConfig
from forze_identity.authn import AuthnDepsModule, ConfigurableLoggingAuthnEventSink

authn_module = AuthnDepsModule(
    kernel=kernel,
    authn={"main": frozenset({"password", "token"})},
    events=ConfigurableLoggingAuthnEventSink(),  # one log line per event
    lockout=LockoutConfig(threshold=5, window=timedelta(minutes=15)),
)
```

Emission is **best-effort by contract**: a sink failure (or no sink at all) never
fails the auth flow, and a failed-login event is emitted *after* the verifier's uniform
error, so the Argon2 timing parity between unknown-login and wrong-password failures is
untouched. Events carry `login_digest` (a SHA-256 of the login), never the raw login —
pseudonymization to keep logins out of logs and counter key spaces, not secrecy.

**Lockout** is a fixed window over `CounterPort`: after `threshold` failed attempts
within the window, further attempts raise `throttled` (`code="login_locked"`, HTTP 429)
*before* password verification, and unlock when the window rolls over. The error carries
that unlock instant as `details["retry_at"]`, which the [FastAPI edge](../integrations/fastapi.md#map-errors-to-http)
sends as `Retry-After`; the body still withholds the details. It counts
**login strings, not accounts**, so a nonexistent login locks exactly like a real one —
preserving the no-enumeration posture. The unlock instant is the same for every login
string, so the header discloses nothing either. The current-password check of a password
change counts toward the lockout of the account's username and email, or, with a
[source limit](../integrations/authn.md#limits-per-source) and a client address, toward their
backstop, so a valid session gets no more guesses than the login does; with the source limit
it also spends the client address's budget. A counter that is down refuses checks at the gate,
but once a check has passed, an outage while its keys are reset is logged and the check
stands: a second factor or a new password already spent or stored is never undone by it.

Set `lock_for` to keep a locked login locked past its window, for example
`LockoutConfig(threshold=5, window=timedelta(minutes=15), lock_for=timedelta(hours=1))`. The
attempt that reaches the threshold writes the unlock instant to a separate lock key. The login
stays locked until the window's end or that instant, whichever is later, and `retry_at` (so
`Retry-After`) carries the later one. With `lock_for` the header also shows when the threshold
was reached. That instant is the same for a real and an unknown login, so it still discloses
no account. A lock is never extended, and a success does not lift it. If the lock write fails,
the attempt fails with the store's error, the same for a real and an unknown login, and the
next check writes the lock, counted from that check.

The stored instant decides when the login unlocks, so a counter that cannot expire keys
unlocks on time too. The lock key gets a `ttl` of `lock_for` plus `LOCKOUT_TTL_SKEW`. Redis and
Postgres time that `ttl` on their own clock. If the node that wrote the lock runs ahead of the
others by more than the skew, the key can lapse first. The lock then ends `lock_for` plus the
skew after it started: never shorter than `lock_for`, but before the announced `Retry-After`.

The lockout keeps its counter store bounded. The check that runs on every attempt reads
with `incr(0)`, which creates nothing, so only a failed attempt (or a success resetting
one) writes a key. Each window's key is written with a [`ttl`](../reference/contracts/stores.md#lifetimes-ttl)
of the window plus `LOCKOUT_TTL_SKEW`, counted from the key's creation, so it lapses once
the window is over. The minute covers clock spread between application nodes: a fast node
can create a window's key at its very start while a slow node still counts that window at
its end. The store's own clock offset does not matter. A lapsed key reads as absent at
once; its storage is reclaimed by Redis itself, or by the purge, TTL index or TTL policy you
set up on Postgres, Mongo or Firestore. On Postgres, schedule the purge with
`postgres_counter_purge_lifecycle_step(specs=[CounterSpec(name=LOCKOUT_COUNTER_ROUTE)])`; see
[Postgres](../integrations/postgres.md#notes). On SQLite, each write deletes up to 100 lapsed
counters of its spec, and `sqlite_counter_purge_lifecycle_step` deletes those of every spec on
an interval; see [SQLite](../integrations/sqlite.md#lapsed-counters).

A counter that cannot expire keys never breaks a login. On a Postgres counter table without
the optional `expires_at timestamptz` column, the lockout writes its keys without a `ttl` and
logs a warning once per refusing table naming it and the `ALTER TABLE` to run; it still
counts and locks, and its old window keys keep growing until the column is added. Adding the
column does not reach the rows already written: they keep a `NULL` expiry, which the purge
never deletes. If the lockout has a table of its own, give them one once after the migration,
long enough to outlast any window and lock you configure:

```sql
UPDATE <lockout_counters> SET expires_at = now() + interval '1 day' WHERE expires_at IS NULL;
```

Do not run it on a table other counters share: there a `NULL` expiry is a counter that never
lapses. A custom counter backend that does not report expiry gets no `ttl` either.

## The identity plane

All of this lives in `forze_identity`, separate from the core: `authn`, `authz`,
`tenancy`, `oidc`, and `oauth` subpackages, wired per route via the same deps
modules as any other integration.

For getting started, `forze_identity.builtin` ships presets — file/env API keys
(`local`) and Google / VK / Telegram Login over OIDC (`idp`). They're shipped-in
conveniences, not production defaults: adopt one only once you accept its trust
model (e.g. VK publishes no JWKS, so its preset verifies `id_token`s by
server-side introspection against VK rather than a local signature check).

### Cataloguing what it binds

The plane brings nineteen document specs your application never writes — sessions,
credentials, grants, tenant bindings. If you declare a [spec
inventory](../reference/spec-registry.md), merge them in rather than listing them by hand,
so an identity release cannot leave your catalogue behind:

```python
specs = SpecRegistry().register(order_spec).merge(forze_identity.spec_contributions())
```

Wiring only part of the plane? Name the parts you wire. `spec_contributions()` catalogues
all three planes, and the inventory check refuses a spec catalogued but never bound, so an
authn-only application has to narrow it:

```python
forze_identity.spec_contributions(planes=["authn"])
```

Narrow only for a plane you genuinely do not wire — the check is worth keeping strict, and
it still fires from the bound side if you narrow too far. One caveat that is easy to miss,
and it is the *default*: authn's principal-eligibility gate reads the authz
policy-principal document unless you choose another, so `planes=["authn"]` belongs with a
[gate](../integrations/authn.md#principal-eligibility) that reads no authz document: a factory
over your own registry, `local_identity_deps`'s config gate where no authz store is wired, or
`eligibility="allow_all"`, which checks nobody. Leave the gate on its default, or pass a factory
that reads `authz_policy_principals`, and authn binds an authz document the selection does not
catalogue, which the inventory check will tell you about.

On Postgres, the identity tables are checked at startup with or without an inventory: the
identity deps modules name the documents they resolve when the runtime is given them as modules.
The `Deps` they build, as `local_identity_deps` returns, name nothing, so those routes need the
contributions above. See
[Schema checks at startup](../integrations/postgres.md#schema-checks-at-startup).

Identity settles *who* the caller is; scoping *which data* they may reach is
[Multi-tenancy](multi-tenancy.md).
