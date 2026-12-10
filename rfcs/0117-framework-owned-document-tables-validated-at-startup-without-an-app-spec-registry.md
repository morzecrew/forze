# RFC 0117 — Framework-owned document tables validated at startup without an app spec registry

- **Status:** 🚧 In progress — the maintainer accepted it on 2026-12-10, and P1 is being built.
  Its open questions were settled the same day (§11), except which preset provider carries the
  specs, which is settled in P3 (§10). PR #1154, which makes the startup finding name the
  manual fix, is the stopgap until this ships.
- **Scope:** A core protocol through which a deps module names the framework-owned specs
  it resolves. The deps registry collects them when it freezes, into a **validation-only
  catalogue** that the runtime hands to lifecycle contributors beside the application's own
  spec registry. `PostgresDepsModule` then validates every bound framework document route
  that startup can check, whether or not the application declares an inventory. A route
  behind a partitioned introspector, or whose relation is resolved per request, stays a
  finding as today (§5.5).
  - **Touched:** `forze.application.execution` (the new protocol, `DepsRegistry.freeze`,
    `FrozenDepsRegistry`, `ExecutionRuntime`, `LifecycleContributor`); `forze_postgres`
    (its deps module's startup step and findings); `forze_identity` (`AuthnDepsModule`,
    `AuthzDepsModule`, `TenancyDepsModule`); `forze_kits` (`AuditDepsModule`, and one new
    deps module each for the progress, realtime and stored-file producers).
  - **Contract changes:** a new public protocol; a new `framework` parameter on both
    `LifecycleContributor` methods, which breaks existing implementers; and new deps modules
    in `forze_kits`.
  - **Behaviour change:** a boot that passes today over a drifted framework table refuses.

  Not covered: inventory reconciliation, which never sees the catalogue (§5.4). Also not
  covered: `forze schema`, other backends, the store tables, and how built `Deps` carry
  Postgres startup checks, which is a separate planned change (§8).
- **Related:** [`deps/module.py`](../src/forze_postgres/execution/deps/module.py)
  (`_UNVALIDATED_NO_REGISTRY` :193, `lifecycle_steps` :1117 with its `specs is None` return
  :1136, `startup_expectations` :1146 and its rule :1193);
  [`document_schema.py`](../src/forze_postgres/execution/lifecycle/document_schema.py)
  (`postgres_document_schema_specs` :43 and its `postgres_schema_spec_uncatalogued` refusal
  :143, `framework_document_routes` :150, `framework_document_schema_step` :164);
  [`posture.py`](../src/forze/application/execution/posture.py) (`LifecycleContributor`
  :111); [`deps/registry.py`](../src/forze/application/execution/deps/registry.py)
  (`_declares` :108, `_contributors` :166, `freeze` :518);
  [`deps/frozen.py`](../src/forze/application/execution/deps/frozen.py)
  (`lifecycle_contributors` :89); [`runtime.py`](../src/forze/application/execution/runtime.py)
  (`spec_registry` :145, the unwired warning :364, `_contributed_plan` :451,
  `_unmet_expectations` :470, `_reconcile_spec_registry` :504);
  [`crypto/module.py`](../src/forze/application/execution/crypto/module.py)
  (`_ReportedPlaintextAcceptance` :113, `_names_a_source` :80);
  [`inventory.py`](../src/forze_identity/inventory.py) (`spec_contributions` :204);
  [`inventory/registry.py`](../src/forze/application/contracts/inventory/registry.py)
  (`register_entry` :126);
  [`requirements.py`](../src/forze/application/contracts/deps/requirements.py)
  (`Requirement` :19); [`pyproject.toml`](../pyproject.toml) (import contracts :1145, :1152,
  :1159); RFC 0080 (owned tables, §5.7 framework document tables).
- **Discussion:** [issue #1099](https://github.com/morzecrew/forze/issues/1099);
  [PR #1154](https://github.com/morzecrew/forze/pull/1154) (the stopgap).

---

## 1. Summary

A deps module, or a provider one registers, that resolves documents through a spec forze
ships implements a new core protocol, `FrameworkSpecSource`. It returns those specs as the
package's contribution helper already catalogues them. `DepsRegistry.freeze` merges them into
one frozen, validation-only catalogue on `FrozenDepsRegistry`. The runtime passes that
catalogue to every `LifecycleContributor` in a new `framework` parameter. `PostgresDepsModule`
validates each bound route the catalogue covers once a step provides `postgres.client`. The
identity, audit, progress, realtime and stored-file tables are then checked at startup
without `build_runtime(specs=...)` and without inventory reconciliation. The catalogue never
reaches reconciliation or the inventory route guard.

The "runtime has no spec registry" finding then reaches only the application's own routes.
Two things break: a boot over a drifted framework table now refuses, and every
`LifecycleContributor` changes shape. It ships as one breaking change.

## 2. Motivation

[Issue #1099](https://github.com/morzecrew/forze/issues/1099). An application that binds
`forze_identity` documents on Postgres "the plain way" gets no check of those tables:

```python
build_runtime(
    [PostgresDepsModule(client=client, rw_documents=identity_routes), AuthnDepsModule(...)],
    lifecycle_steps=[postgres_lifecycle_step(dsn=dsn)],
)
```

`PostgresDepsModule.lifecycle_steps` adds nothing without a spec registry (`module.py:1136`).
`startup_expectations` reports each bound route as unvalidated (`:1193`). Without a
production posture, the runtime logs them in one warning (`runtime.py:364`) and the boot goes
on. When a release changes a model forze ships, the first query against it fails. The 0.25.0
`scope_tenant_id` column on `authz_principal_role_bindings` is the real case. With the check
wired, the same boot refuses with the message the operator needs:

```text
Postgres schema validation failed for 'authz_principal_role_bindings read' (ctl.authz_principal_role_bindings): missing columns ['scope_tenant_id']. scope_tenant_id was added in forze 0.25.0; see that release's upgrade notes.
```

Both ways to wire the check cost more than a table check should:

- **`build_runtime(specs=spec_contributions())`** also turns on inventory reconciliation,
  which refuses every bound route the inventory leaves out. Its planes include counters and
  idempotency
  ([`planes.py`](../src/forze/application/contracts/inventory/planes.py) :122, :136), so
  the authn lockout counter, the source-limit counter and any idempotency route must then be
  catalogued too, or `allow_unregistered=True` set.
- **`PostgresLifecycleModule(documents=, specs=)`** validates without reconciling. But it
  replaces `postgres_lifecycle_step`, and its registry must catalogue every bound route, or
  startup is refused with `postgres_schema_spec_uncatalogued` (`document_schema.py:143`).
  That includes the second-factor and passkey routes, which `spec_contributions()` leaves out
  unless `second_factors=True` or `webauthn=True` is passed (`inventory.py:204`).

PR #1154 makes the finding name the second path, but a finding is only as good as the
operator who reads it. These specs are forze's. Which table a release needs should not
depend on whether the application wrote an inventory.

## 3. Current state

Verified against `main`.

- **Where the check is added.** `PostgresDepsModule.lifecycle_steps(specs, plan)` returns
  `()` when `specs is None`, behind a partitioned introspector, or when no step provides
  `postgres.client` (`module.py:1135-1140`). Otherwise
  `framework_document_schema_step(specs, self, covered=...)` (`:1142`) builds one step. That
  step covers the bound routes the registry catalogues as `SpecSource.FRAMEWORK`
  (`framework_document_routes`, `document_schema.py:150`) and that no other step covers.
- **What is reported instead.** `startup_expectations` (`:1146`) walks every bound route.
  Partitioned routes are reported first, then dynamic routes, then any covered route is
  skipped. After that, `specs is None` yields `_UNVALIDATED_NO_REGISTRY` (`:1193`) **before**
  the framework-route check for a missing client (`:1196`). So without a registry, a framework
  route with no client step is reported as "no registry", not "no client".
- **What contributors receive.** `LifecycleContributor` (`posture.py:111`) declares
  `lifecycle_steps(specs, plan)` and `startup_expectations(specs, plan)`. Its `specs` is the
  runtime's `spec_registry` (`runtime.py:145`), passed at `:465` and `:476`. There are three
  implementers in `src/`:
  - `PostgresDepsModule`.
  - `HttpDepsModule` ([`forze_http/.../module.py`](../src/forze_http/execution/deps/module.py)
    :152, :197), which ignores `specs`.
  - `_ReportedPlaintextAcceptance` (`crypto/module.py:113`, methods :140 and :147), the
    provider `CryptoDepsModule` registers (`:373`). Its `startup_expectations` calls
    `_names_a_source`, which treats `specs is None` as "no catalogue to check a name
    against" and accepts the allowance (`:89-90`). Given any registry, it refuses an
    allowance whose name that registry does not catalogue.
- **How contributors are collected.** `DepsRegistry.freeze` collects modules, then
  registered providers, that implement `LifecycleContributor` (`_contributors`,
  `registry.py:166`). A provider counts only when the method is bound to it (`_declares`,
  `:108`). The result is stored as `FrozenDepsRegistry.lifecycle_contributors`
  (`frozen.py:89`). That gives built `Deps` startup checks too.
- **Reconciliation** runs only when the runtime has a `spec_registry`
  (`_reconcile_spec_registry`, `runtime.py:504`). It refuses a spec that is catalogued but
  never bound, and a bound route that is not catalogued.
- **Who knows the framework specs.** Five helpers catalogue them as `SpecSource.FRAMEWORK`,
  and the application calls each one itself:
  - `forze_identity.spec_contributions` (`inventory.py:204`; second factors and passkeys
    are opt-in);
  - `audit_spec_contributions`
    ([`audit/inventory.py`](../src/forze_kits/integrations/audit/inventory.py));
  - `progress_spec_contributions`
    ([`progress/inventory.py`](../src/forze_kits/integrations/progress/inventory.py));
  - `realtime_document_contributions`
    ([`realtime/inventory.py`](../src/forze_kits/integrations/realtime/inventory.py));
  - `StoredFileKitSpec.document_contributions`
    ([`stored_file/spec.py`](../src/forze_kits/domain/stored_file/spec.py) :133).

  No module or provider exposes them to the deps registry.
- **Who resolves them.**
  - `AuthnDepsModule`
    ([`authn/.../module.py`](../src/forze_identity/authn/execution/deps/module.py) :131),
    `AuthzDepsModule`
    ([`authz/.../module.py`](../src/forze_identity/authz/execution/deps/module.py) :41) and
    `TenancyDepsModule`
    ([`tenancy/.../module.py`](../src/forze_identity/tenancy/execution/deps/module.py) :31)
    resolve the identity documents.
  - `AuditDepsModule` ([`audit/port.py`](../src/forze_kits/integrations/audit/port.py) :65)
    holds its `spec`.
  - Three producers have no deps module and no registered provider that holds the spec:
    - progress: `job_record_spec`, read by reporters and projectors;
    - realtime: the mailbox and cursor specs, resolved by `build_realtime_mailbox` when it
      is called;
    - stored files: `StoredFileKitSpec.document`, bound into operations by
      `bind_stored_file_writes`.
  - The built-`Deps` identity presets (`local_identity_deps`,
    [`builtin/local/wiring.py`](../src/forze_identity/builtin/local/wiring.py) :17, and the
    OIDC presets) carry no module.
- **Why Postgres cannot look them up itself.** Three import-linter contracts forbid it:
  - "Nothing imports forze_identity" (`pyproject.toml:1152`);
  - "Only sanctioned consumers may import forze_kits" (`:1145`, only `forze_fastapi`);
  - "Protect integration subpackages" (`:1159`, only `forze_cli` may import
    `forze_postgres`).

  The same constraint is why `FRAMEWORK_COLUMNS_SINCE` is keyed by import path
  ([`owned/documents.py`](../src/forze_postgres/kernel/catalog/owned/documents.py)).
  `Requirement` (`requirements.py:19`) carries a key, a route and a remedy, but no spec.
- **Merging registries is already defined.** `SpecRegistry.register_entry`
  (`inventory/registry.py:126`) folds equal specs together. A `FRAMEWORK` registration
  replaces another source's equal spec, and a different spec under a taken name is refused.
- **Spec names.** Identity routes carry a plane prefix (`authn_token_sessions`,
  `authz_principal_role_bindings`, `tenancy_tenants`). The kit defaults do not, and an
  application may rename them: `audit_events`, `jobs`.

## 4. Goals / Non-goals

**Goals**

- Validate every bound framework document route on Postgres that startup can check, by
  default, with no application spec registry and no inventory reconciliation. Partitioned
  and per-request routes stay findings, as today.
- Keep the knowledge of which specs are framework-owned in the package that ships them,
  reached through a core contract, never through an import from the backend.
- Narrow the "no spec registry" finding to the routes that still need the application's
  action.

**Non-goals**

- Making the inventory optional or weaker. Reconciliation keeps its meaning. The catalogue
  is a different object with one use (§5.4).
- Validating the application's own documents by default. Their specs are the
  application's, and only its registry knows them.
- Removing `build_runtime(specs=)` or `PostgresLifecycleModule(documents=, specs=)`. Both
  remain the way to validate every route in one step.

## 5. Design

### 5.1 The protocol

```python
@runtime_checkable
class FrameworkSpecSource(Protocol):
    """A deps module, or a provider one registers, that resolves specs forze ships."""

    def framework_specs(self) -> SpecRegistry:
        """The framework-owned specs this module may resolve, catalogued as the package's
        contribution helper catalogues them. Every entry is ``SpecSource.FRAMEWORK``."""
        ...
```

It lives in `forze.application.execution` beside `LifecycleContributor` and is exported
with it. It returns a `SpecRegistry`, not bare specs. Each implementer can then return what
its package's helper already builds, so the `identity` flag and disposition match the
application's own `spec_contributions()` registration by construction. The merge with the
application's registry (§5.5) cannot then trip `register_entry`'s conflicting-metadata
refusal.

### 5.2 Collected when the registry freezes

`DepsRegistry.freeze` gains `_framework_specs(modules, store)`, next to `_contributors`. It
merges the registries of the modules that implement the protocol, then of the registered
providers that do, into one `SpecRegistry`, and freezes it. A provider counts as
`_contributors` counts one: through `_declares`, when the method is bound to it. So built
`Deps` carry framework specs too. Which provider of each identity preset implements the
protocol is settled in P3 (§10). `register_entry`'s rules apply:

- equal specs from two modules fold together, for example `authz_policy_principals` from
  both an authn eligibility gate and `AuthzDepsModule`;
- different specs under one name refuse the freeze with `configuration`;
- an entry whose source is not `FRAMEWORK` refuses the freeze.

The result is stored as `FrozenDepsRegistry.framework_specs: FrozenSpecRegistry`, empty when
nothing contributes.

### 5.3 Handed to lifecycle contributors

The runtime passes the catalogue to each contributor in `_contributed_plan` and
`_unmet_expectations`, as a new third parameter. `specs` keeps its meaning: the
application's inventory, or `None`.

```python
def lifecycle_steps(
    self, specs: FrozenSpecRegistry | None, plan: FrozenLifecyclePlan,
    framework: FrozenSpecRegistry,
) -> Iterable[LifecycleStep]: ...

def startup_expectations(
    self, specs: FrozenSpecRegistry | None, plan: FrozenLifecyclePlan,
    framework: FrozenSpecRegistry,
) -> Iterable[WiringFinding]: ...
```

This breaks every implementer's signature, and the break is loud: a `TypeError` when the
runtime is built, and a mypy error on a typed implementer. In `src/` it touches three
implementers. Keeping the signature and changing what `specs` means was rejected. Without an
application registry, `_names_a_source` would then read the framework catalogue as the
inventory and report every plaintext allowance on an application document as `legacy
plaintext allowance names no encrypting source` (`crypto/module.py:89-94`).

### 5.4 Never reconciled

`_reconcile_spec_registry` and the inventory route guard read only `spec_registry`, as
today. The catalogue holds the specs a module *may* resolve. An `AuthnDepsModule` names the
second-factor specs whenever it wires TOTP, even where the application binds them elsewhere
or not at all. Reconciling the catalogue would refuse "catalogued, nothing binds", the cost
issue #1099 asks to avoid.

### 5.5 Postgres reads it

`lifecycle_steps` builds `framework_document_schema_step` from the application's registry
merged with the catalogue, or from the catalogue alone when the application gives none. The
merge follows `register_entry`:
- an equal spec folds together and stays `FRAMEWORK`;
- a different spec under a framework spec's name refuses with `configuration`.

So a framework route that the application's registry omits is still checked. The merge is
local to `PostgresDepsModule`: every other contributor gets `specs` and `framework` as the
runtime holds them. The step and its `covers` are built as today. The early return keeps two
of its causes, a partitioned introspector and no client step, and loses `specs is None`.

`startup_expectations` checks in this order:

```text
partitioned                                  -> _UNVALIDATED_PARTITIONED
a per-request relation                       -> _UNVALIDATED_PER_REQUEST
covered by a step                            -> (no finding)
a framework route, no step provides a client -> _UNVALIDATED_NO_CLIENT
the application has no spec registry         -> _UNVALIDATED_NO_REGISTRY
otherwise                                    -> _UNVALIDATED
```

The no-client check moves above the no-registry check, so a framework route without a
client step is reported for the cause that applies to it. `framework_document_routes`
filters to `SpecPlane.DOCUMENT`, so a non-document entry in the catalogue is ignored here.
One example is the progress transitions outbox.

### 5.6 The no-registry finding narrows

With PR #1154, `_UNVALIDATED_NO_REGISTRY` names `PostgresLifecycleModule(documents=, specs=)`
and `forze_identity.spec_contributions()` with its `second_factors=True` and `webauthn=True`
flags. After this RFC, a framework route is either covered by the default step or reported
for a cause the registry cannot fix: partitioned, per-request or no client. Only the
application's own routes reach the no-registry rule, so it drops the identity clause:

```text
not validated at startup: the runtime has no spec registry; wire PostgresLifecycleModule(documents=, specs=), which reconciles no inventory, with specs cataloguing every bound route
```

The "Startup leaves N check(s) unwired" warning then lists only application routes. For the
issue's wiring it lists nothing.

`PostgresLifecycleModule(documents=, specs=)` still validates, in one step, every bound route
its registry catalogues. A bound route its registry omits is left out of that step instead of
refused:
1. The lifecycle module cannot see the catalogue, since it builds its steps before the
   runtime exists. So it passes those routes to `postgres_document_schema_specs` as
   `exclude=`, and its hook records them (`PostgresDocumentSchemaValidationHook.uncatalogued`).
2. `PostgresDepsModule.lifecycle_steps` sees both the plan and the catalogue. It covers the
   recorded framework routes with the default framework step.
3. It refuses any other recorded route with `postgres_schema_spec_uncatalogued` when the
   runtime is built, whatever the introspector. So an application route the registry omits
   is refused, as today.

That registry therefore no longer needs `spec_contributions()` or its flags. Without the
record, an omitted application route would become an `_UNVALIDATED` finding, only a warning
outside production.

### 5.7 Implementers

| Producer | Package | `framework_specs()` returns |
| --- | --- | --- |
| `AuthnDepsModule` | `forze_identity.authn` | `spec_contributions(planes=["authn"], second_factors=…, webauthn=…)`, with each flag set when the module wires those routes, plus `policy_principal_spec` when its eligibility gate reads it |
| `AuthzDepsModule` | `forze_identity.authz` | `spec_contributions(planes=["authz"])` |
| `TenancyDepsModule` | `forze_identity.tenancy` | `spec_contributions(planes=["tenancy"])` |
| `AuditDepsModule` | `forze_kits.integrations.audit` | `audit_spec_contributions(self.spec)` |
| a new progress deps module | `forze_kits.integrations.progress` | `progress_spec_contributions(spec=…, outbox_spec=…)` over the specs it holds |
| a new realtime documents deps module | `forze_kits.integrations.realtime` | `realtime_document_contributions(mailbox=…, cursor=…)` over the specs it holds |
| a new stored-file deps module | `forze_kits.aggregates.stored_file` | `kit.document_contributions()` for the `StoredFileKitSpec` it holds |
| the provider of each identity preset that returns built `Deps` (`local_identity_deps`, the OIDC presets) | `forze_identity.builtin` | chosen in P3 (§10) |

The three new kit modules have the shape of `AuditDepsModule`: they hold the spec the
application wires, and they implement the protocol. Their names, and whether they register a
port as well, are left to implementation.

Over-contribution is harmless for validation: Postgres checks only the routes it binds
(`framework_document_routes` intersects the catalogue with them), and §5.4 keeps the
catalogue out of reconciliation.

### 5.8 What breaks, and how it ships

- **Boots refuse.** A deployment whose framework table lacks a column its release needs
  stops at startup instead of at the first query. That is the purpose of this RFC. No
  switch turns it off. The only escape is a step of the application's whose `covers` names
  the route's target, `postgres_document:<route>`. The default step leaves covered targets
  out, as it does today, and a covered target is no finding, so it needs no `Exempt`.
- **`LifecycleContributor` changes.** Both methods take a third parameter, `framework`, so
  every implementer outside `src/` must change too.
- **Additive:** `FrameworkSpecSource`, `FrozenDepsRegistry.framework_specs`, and three kit
  deps modules.

The beta allows breaking changes without a deprecation cycle, so no shim ships. The commit
that builds this is a `💥` subject with `!` (`💥 feat(core)!: …`), carrying a
`BREAKING CHANGE:` footer that names both breaks. Its CHANGELOG entry is marked **Breaking**
and tells operators to run `forze schema diff --specs` before upgrading.

### Alternatives considered

- **The warning alone (PR #1154).** It costs one string and changes no contract. But
  checking stays opt-in: every application must read a log line and rewire, and the 0.25.0
  case still boots where nobody reads it. It ships as the stopgap and is kept, narrowed,
  after this (§5.6).
- **`forze_postgres` importing `forze_identity` and `forze_kits`** to know the framework
  specs by route name. This needs no new contract, but import-linter forbids it
  (`pyproject.toml:1145`, `:1152`, `:1159`). It would also tie one backend to every
  framework plane, and it would miss audit, progress and stored-file routes, whose names
  the application chooses.
- **Identity modules adding a Postgres step themselves.** `forze_identity` may not import
  `forze_postgres` (`:1159`), and a module does not know which backend binds its documents.
- **A spec on `Requirement`.** The registry already reads requirements from modules and
  built `Deps` alike. But a requirement is hard: an unbound one refuses the freeze
  (`registry.py:125`). Only a handful of providers declare one, so routes that are optional
  would become required, and documents resolved without a declared requirement would stay
  unchecked.
- **A validation-only flag on `build_runtime(specs=…)`.** It is smaller. But the application
  still has to know to pass the framework contributions, which is the gap #1099 describes.
- **Changing the meaning of `specs` instead of adding `framework` (§5.3).** It keeps the
  signature. But it silently breaks the crypto contributor, and it makes every contributor
  tell an inventory from a catalogue by inspecting entry sources.
- **An opt-out switch on `PostgresDepsModule`.** It would make a test suite against an
  unmigrated database easy to keep green. It would also make the check easy to switch off
  in production, which is the gap this RFC closes. A covering step stays possible, and it is
  deliberately awkward.
- **Kit producers registering an existing object as a provider,** or staying on the
  application-registry path. The first needs no new module, but the objects involved are
  built per call or bound into operations, not registered. The second leaves those tables
  unchecked by default.

## 6. Tests

- **Registry:** a module implementing `FrameworkSpecSource` lands in
  `FrozenDepsRegistry.framework_specs`, and so does a provider implementing it that is
  registered in built `Deps`. A class registered as a factory does not. Two sources naming
  equal specs fold together. Different specs under one name refuse the freeze, and so does a
  non-`FRAMEWORK` entry.
- **Runtime:**
  - each contributor receives the catalogue;
  - a catalogued spec nothing binds is not refused, with or without an application
    registry, which pins §5.4;
  - the crypto contributor reports no finding for an allowance on an application document when
    the runtime has no registry, which guards §5.3.
- **Postgres:**
  - the issue's wiring, `PostgresDepsModule` with identity routes plus `AuthzDepsModule`, a
    pool step and no specs, gets `postgres_framework_document_schema_validate` covering the
    identity routes;
  - a drifted `authz_principal_role_bindings` refuses with the `scope_tenant_id` message,
    using the mocked-introspector pattern `test_startup_schema_checks.py` already uses;
  - application routes stay findings under the narrowed rule;
  - a framework route that the application's registry omits is still checked;
  - a framework route with no client step is reported as no-client;
  - partitioned and per-request routes behave as today;
  - a step of the application's that covers a framework route keeps the default step off
    it;
  - `PostgresLifecycleModule(documents=, specs=)` with a registry that omits a framework
    route leaves it to the default step. One that omits an application route is refused
    with `postgres_schema_spec_uncatalogued` when the runtime is built.
- **Kit modules:** each of the three new modules contributes its helper's registry for the
  specs it holds, and a boot with it wired checks that table.
- **Identity:** each module's `framework_specs()` matches the documents its dependency
  factories resolve. This extends the existing tests that pin each spec group to its
  consumer.
- **Integration:** a Postgres boot against migrated identity tables passes with no
  application registry, and one with a column dropped refuses (with the identity DDL suite
  under `tests/integration/test_forze_authn/`).

## 7. Docs

- `pages/docs/integrations/postgres.md`, "Schema checks at startup": the opening changes
  from "When the runtime has a spec registry" to "by default", and the rules table row
  narrows (§5.6). The `PostgresLifecycleModule(documents=, specs=)` paragraph says its
  registry need not catalogue framework routes, and it drops the `spec_contributions()`
  flags advice.
- The progress, realtime and stored-file pages show their new deps module wired (P2).
- `pages/docs/running-in-prod/upgrading-forze-tables.md`: run `forze schema diff --specs`
  before upgrading, because startup now refuses a drifted framework table.
- `pages/docs/identity-tenancy-enc/identity.md`: drop the pointer that says the identity
  tables are checked only through `spec_contributions()`.
- A CHANGELOG **Breaking** entry under `Changed`.

## 8. Out of scope

- **`forze schema` using the catalogue.** The CLI loads a `PostgresDepsModule` through
  `--deps`, not the identity modules, so it has no catalogue to read. `--specs` stays. It
  would change if the CLI learned to load a whole deps registry.
- **Other backends.** No backend but Postgres checks framework documents at startup. The
  protocol is backend-neutral, so one could read `framework` later.
- **Store tables.** The owned-table check (`owned_schema`) is a separate mechanism and is
  unaffected.
- **How built `Deps` carry Postgres startup checks.** That is a separate planned change.
  Here, built `Deps` carry the catalogue through their registered providers (§5.2). Which
  preset provider carries the specs is settled in P3, together with that change (§10).

## 9. Risks

- **Boots that passed now refuse.** This is intended, but it lands on upgrade. Mitigations:
  the refusal names the table, the column and the release; the docs and the changelog say
  to run `forze schema diff --specs` first.
- **Application test suites.** A suite that builds a runtime with `PostgresDepsModule`, the
  identity modules and a pool step, then enters a scope against an unmigrated database,
  fails at startup. No switch turns the check off, so such a suite either migrates its
  database or covers the targets with a step of its own (§5.8).
- **Name collisions.** Without an application registry, an application document bound under
  a framework spec's name would be checked against forze's model and refused. Identity names
  are prefixed. The kit defaults (`jobs`, `audit_events`) are not, but a kit contributes only
  when its module is wired. With an application registry, `register_entry` refuses a
  different spec under a taken name.
- **Third-party contributors break.** They break loudly, with a `TypeError` on the missing
  `framework` parameter when the runtime is built.
- **Two sources of truth.** A module's `framework_specs()` and its package's helper could
  drift. They are built from the same group constants, and the tests in §6 pin each module
  to what it resolves.

## 10. Unresolved questions

- **Which provider of each built-`Deps` identity preset implements the protocol**
  (`local_identity_deps`, the OIDC presets). This is settled in P3, together with the
  planned change to how built `Deps` carry Postgres startup checks. It is decision row 16.

The other six questions this RFC raised were settled on 2026-12-10. Their answers are
decision rows 5, 6, 10, 11, 12 and 13.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | The framework catalogue never reaches `reconcile_specs` or the inventory route guard. It holds what a module *may* resolve, so reconciling it would refuse unbound specs and bring back the cost #1099 exists to remove. |
| 2 | `LOCKED` | `forze_postgres` learns framework specs only through the core protocol, never by importing `forze_identity` or `forze_kits`. The import-linter contracts forbid the imports, and keeping them out keeps one backend from depending on every framework plane. |
| 3 | `ASSUMED` | `FrameworkSpecSource.framework_specs() -> SpecRegistry` lives in `forze.application.execution` beside `LifecycleContributor`. Implementers return what their package's contribution helper builds, so metadata matches an application's own registration by construction. |
| 4 | `ASSUMED` | `DepsRegistry.freeze` merges the implementers' registries into `FrozenDepsRegistry.framework_specs` (frozen, empty by default) under `register_entry`'s rules. It refuses a non-`FRAMEWORK` entry and a different spec under a taken name. |
| 5 | `LOCKED` | Both `LifecycleContributor` methods take a third parameter, `framework: FrozenSpecRegistry`. `specs` keeps its meaning, the application's inventory or `None`. Changing what `specs` means was rejected: it silently breaks the crypto contributor (§5.3). Settled 2026-12-10. |
| 6 | `LOCKED` | An application registry that omits a framework spec is merged with the catalogue where Postgres reads it, so every framework route is checked. The merge follows `register_entry`, and a different spec under a framework spec's name refuses (§5.5). Settled 2026-12-10. |
| 7 | `ASSUMED` | `PostgresDepsModule` adds the framework step whenever the catalogue covers a bound route and a step provides `postgres.client`. The no-client rule is checked before the no-registry rule. `_UNVALIDATED_NO_REGISTRY` reaches only application routes and drops its identity clause (§5.6). |
| 8 | `ASSUMED` | Identity modules contribute per plane, plus the second-factor and passkey groups when they wire those routes, plus `policy_principal_spec` from an authn gate that reads it. Over-contribution is harmless, because Postgres checks only bound routes and decision 1 keeps the catalogue out of reconciliation. |
| 9 | `ASSUMED` | `AuditDepsModule` contributes `audit_spec_contributions(self.spec)`, which carries the application's chosen name. |
| 10 | `LOCKED` | Each kit producer without a deps module gets one small deps module that implements the protocol, in the shape of `AuditDepsModule`: progress, the realtime mailbox and cursor, and stored files (§5.7). Their names, and whether they also register a port, are left to implementation. Settled 2026-12-10. |
| 11 | `LOCKED` | Registered providers that implement the protocol are collected too, as `_contributors` collects lifecycle contributors (through `_declares`), so built `Deps` carry framework specs (§5.2). Settled 2026-12-10. Which preset provider carries them is row 16. |
| 12 | `LOCKED` | No switch turns the default framework check off. The only escape is a step of the application's whose `covers` names the route's target; the default step leaves it out, and a covered target is no finding (§5.8). Settled 2026-12-10. |
| 13 | `LOCKED` | `PostgresLifecycleModule(documents=, specs=)` leaves a framework route its registry omits to the default framework step, instead of refusing it. Settled 2026-12-10. The mechanism is row 17. |
| 14 | `ASSUMED` | It ships as one breaking change with no shim: `💥 feat(core)!: …` with a `BREAKING CHANGE:` footer naming the boot refusal and the `LifecycleContributor` change, and a **Breaking** CHANGELOG entry. |
| 15 | `ASSUMED` | Postgres is the only reader for now. Other backends and `forze schema` keep their current paths (§8). |
| 16 | `OPEN` | Which provider of each built-`Deps` identity preset (`local_identity_deps`, the OIDC presets) implements the protocol. Settled in P3, together with the planned change to how built `Deps` carry Postgres startup checks (§10). |
| 17 | `ASSUMED` | Row 13's mechanism (§5.6). The lifecycle module passes the routes its registry does not catalogue to `postgres_document_schema_specs` as `exclude=`, and records them on its hook. `PostgresDepsModule.lifecycle_steps` covers the recorded framework routes with the default step. It refuses the rest with `postgres_schema_spec_uncatalogued` when the runtime is built, so an application route the registry omits is still refused. |

## 12. Phasing

- **Before:** PR #1154, the stopgap: the finding names the manual fix.
- **P1, one PR, which closes #1099 for the identity and audit tables:**
  - the protocol;
  - the collection at freeze, from modules and registered providers;
  - the `framework` parameter on both `LifecycleContributor` methods;
  - Postgres reading the catalogue merged with the application's registry, with the
    narrowed rule;
  - the lifecycle module leaving omitted framework routes to the default step;
  - the three identity modules and `AuditDepsModule`;
  - docs and changelog.
- **P2, one PR:** three new `forze_kits` deps modules, one each for progress, the realtime
  mailbox and cursor, and stored files. Each implements the protocol in the shape of
  `AuditDepsModule`, and its page shows it wired. This is additive, so it carries no
  breaking marker of its own.
- **P3:** the identity presets that return built `Deps`. The provider that carries their
  specs is chosen here (row 16), with or after the planned change to how built `Deps` carry
  Postgres startup checks.
