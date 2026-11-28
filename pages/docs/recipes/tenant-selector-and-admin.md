---
title: Tenant selector & administration
icon: lucide/building-2
summary: Self-service org-switching and the privileged tenant-admin plane over FastAPI
---

When a principal belongs to several tenants, two jobs appear: letting a user
**switch** between their own organizations, and letting an admin **manage**
organizations and their members. Both are projector-driven route sets that sit on
top of the [authn, authz & tenancy wiring](authn-authz-tenancy-fastapi.md) — no
custom handler code. The tenancy model itself is in
[Multi-tenancy](../identity-tenancy-enc/multi-tenancy.md).

## Tenant selector ("switch organization")

Ship a switcher with one extra projector. `build_tenancy_registry(spec)` reuses
the same authn `spec` (so it can re-mint tokens through that route's lifecycle)
and gives two operations that `attach_tenancy_routes` projects:

- `GET /tenants` — the principal's active memberships (`tenant_id`, `tenant_key`, `is_current`).
- `POST /tenants/{id}/activate` — validates the choice against membership via the
  `TenantResolverPort`, then returns a **new token pair scoped to the selected tenant** (the
  same body as `/login`); the client swaps to the new token.
- `DELETE /tenants/{id}` — leave a tenant. Keyed on the bound principal, so a caller can only
  drop their *own* membership; leaving the tenant on the current token makes its `tid` stop
  matching a live membership, so the next request fails closed (switch or re-authenticate).

```python
from forze_fastapi.routes import attach_tenancy_routes
from forze_kits.aggregates.tenancy import build_tenancy_registry

attach_tenancy_routes(
    router,
    registry=build_tenancy_registry(spec).freeze(),
    ns=spec.default_namespace,
    ctx_dep=ctx_dep,
)
```

The active tenant rides the signed `tid` claim and is re-validated against live membership on
every request, so removing a principal from a tenant invalidates their scoped token at once.
A password login carries no `tid`. A principal with one membership is bound to it anyway; one
with several starts with **no tenant bound**, so the selector answers while every tenant-scoped
operation refuses with `tenant_required` until the client activates a tenant. The code means
"select a tenant": refreshing the token does not clear it, since a refresh keeps the
session's tenant, or its lack of one.
Requires a `TenancyDepsModule` wiring a `tenant_resolver` **and** `tenant_management` route
(see [Wire the planes](authn-authz-tenancy-fastapi.md#wire-the-planes)), and a transaction
manager on the registry's `tx_route` (`"default"`), which the switch issues its session in.

On [cookie auth](../reference/fastapi-routes.md#cookie-mode) the browser never sees the new
token pair, so pass `attach_tenancy_routes` the `AuthnCookieCarrier` you gave
`attach_authn_routes`:

```python
attach_tenancy_routes(
    router,
    registry=build_tenancy_registry(spec).freeze(),
    ns=spec.default_namespace,
    ctx_dep=ctx_dep,
    cookies=cookies,
)
```

The switch then rotates both `HttpOnly` cookies and strips the tokens from its body, as
`/login` does, behind the same CSRF gate. It authenticates from the access cookie, so it does
not belong in `anonymous_paths`.

## Tenant administration

The selector is **self-service** — every op acts on the caller's *own* membership. Managing
*other* tenants and members (create an org, invite/remove a member, list members, deactivate a
tenant) is the privileged inverse, in a separate aggregate:
`build_tenancy_admin_registry(ns)` → `attach_tenancy_admin_routes` (`POST /tenants`,
`GET /tenants/{id}/members`, `POST /tenants/{id}/deactivate`, `POST`/`DELETE /memberships`).

Because *who* may administer a tenant is your authorization model — not something the framework
can define — these ops ship **unguarded**. Bind `AuthnRequired` plus
an `AuthzBeforeAuthorize` on each operation before exposing the router (or keep ops off it with
`include=`):

```python
from forze.application.hooks.authn import AuthnRequired
from forze.application.hooks.authz import AuthzBeforeAuthorize
from forze_fastapi.routes import attach_tenancy_admin_routes
from forze_kits.aggregates.tenancy_admin import TenancyAdminKernelOp, build_tenancy_admin_registry

reg = build_tenancy_admin_registry(spec.default_namespace)
for op in TenancyAdminKernelOp:
    reg = (
        reg.bind(spec.default_namespace.key(op))
        .bind_outer()
        .before(
            AuthnRequired().to_step(),
            AuthzBeforeAuthorize(spec=AUTHZ, action=f"tenants:{op}").to_step(),
        )
        .finish(deep=True)
    )

admin_router = APIRouter(prefix="/admin", tags=["tenant-admin"])
attach_tenancy_admin_routes(
    admin_router, registry=reg.freeze(), ns=spec.default_namespace, ctx_dep=ctx_dep
)
```

`list_members` returns principal ids only (`TenantManagementPort.list_tenant_principals`); join
them with identity-plane details out of band.

### A member's role in the tenant

A member's role in one tenant is a [tenant-held role
binding](../identity-tenancy-enc/identity.md#roles-in-one-tenant), written through the authz
plane:

- **Adding a member:** `attach_principal(principal, tenant)`, then `assign_role` inside the
  tenant. The tenant comes from the bound invocation; an operator with no tenant bound passes
  `scope=AuthzScope(tenant_id=tenant)`. A role may be assigned before the principal joins, as an
  invite does, and it applies only once they enter the tenant.
- **Changing it:** `revoke_role`, then `assign_role`, inside the tenant.
- **Removing a member:** `detach_principal(principal, tenant)`, which `DELETE /memberships`
  calls. It revokes the roles the principal holds in that tenant first, then removes the
  membership, so someone attached again starts with none there. That needs
  `TenancyDepsModule(tenant_management=..., authz_route=...)` naming the authz route whose role
  assignment does the revoking.

A pre-staged role whose invite is declined stays until it is revoked, so revoke it when an
invite is declined.

## Enumerating every tenant

The selector's `list_principal_tenants` answers *"which tenants may this principal see"*, so
anything driven from it visits only the tenants somebody happens to be a member of. To drive
work across the whole deployment — a migration, a per-tenant sweep, an export — use
`TenantManagementPort.list_tenants`, which is not membership-scoped:

```python
tenants, total = await mgmt.list_tenants(limit=100, offset=0)          # every tenant, paged
live, _ = await mgmt.list_tenants(active_only=True)                    # only the live ones
```

`active_only=False` is the default **on purpose**. Deactivating a tenant sets a flag; it does
not delete the row, and it certainly does not delete the tenant's documents, blobs or counters.
A sweep that quietly skipped them would drop real data and report success — so the complete
answer is what you get unless you ask for less. Pass `active_only=True` for a "who is live"
admin view, where that genuinely is the question.

Like the rest of the admin plane, this lists **every** tenant in the deployment, including ones
the caller belongs to none of — put it behind your authz hooks.

Tenants come in id order. To walk them all, page by the last id rather than by offset:
`list_tenants(after=last_id)` never skips or repeats a tenant that existed when the walk
began, where an offset shifts when a tenant is added or removed. A tenant provisioned during
the walk is visited only if its id sorts past the page the walk has reached, so a sweep that
must reach every tenant runs again later. `each_tenant` does the paging:

```python
from forze_kits.integrations.tenants import each_tenant

async for tenant in each_tenant(mgmt, active_only=True):
    ...
```

### Run a pass for every tenant

`for_each_tenant` runs your work once per tenant, with that tenant bound on the context, and
keeps going when one tenant fails:

```python
from forze_kits.integrations.tenants import each_tenant, for_each_tenant

async def maintain(tenant: TenantIdentity) -> int:
    return await compact_lake(ctx, tenant.tenant_id)

fan = await for_each_tenant(
    ctx, each_tenant(mgmt, active_only=True), maintain, what="Lake maintenance"
)
fan.results    # {tenant_id: 12, ...}
fan.failures   # {tenant_id: CoreException(...)}, each already logged
```

A tenant whose work raises is logged as "Lake maintenance failed for tenant" and recorded in
`failures`. Cancellation stops the pass, and so does a wiring error no tenant can clear, such as
a binding the deployment is missing. `tenants` also takes a plain list of ids. With
`concurrency=4`, up to four tenants run at once, each in a task of its own, so their work must
not share a transaction.

## Notes

- **Both build on the base wiring.** The middleware, deps modules, and enforcement hooks come
  from [Authn, authz & tenancy](authn-authz-tenancy-fastapi.md) — these route sets only add the
  org-switch and admin surfaces.
- **The selector is safe to ship as-is; the admin plane is not.** Selector ops are keyed on the
  caller's own principal; admin ops ship unguarded and must carry your authz hooks first.
