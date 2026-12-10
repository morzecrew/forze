# RFC 0091 — Startup schema checks by default

- **Status:** ✅ Complete — shipped (#1068).
- **Scope:** Two defaults for Postgres document tables, through one small core mechanism.
  (1) **forze checks its own tables at startup.** On a runtime with a spec registry, a document route
  whose spec is catalogued as a framework spec (identity, authz, audit, progress, realtime, stored
  files) is validated against the live table at startup without the application listing it, so a release that adds a column, as 0.25.0
  added `scope_tenant_id` to the role-binding table, refuses the boot with the missing columns named
  instead of failing every read. (2) **Production refuses unvalidated document routes.** A deployment
  serving Postgres document routes with no startup validation gets a production-posture finding per
  route, so it is refused in production unless it exempts the routes; environments listed in
  `ProductionPosture.non_production` log the findings instead. The mechanism: deps modules may contribute lifecycle steps, and may declare checks they
  expect some step to provide; the runtime adds the first to the plan and reports the second, when
  unmet, through the posture channel that exists. Store tables (RFC 0080's opt-in check) are not
  changed here. No change to `DocumentSpec` or to the document ports.
- **Related:** [`module.py`](../src/forze_postgres/execution/lifecycle/module.py)
  (`PostgresLifecycleModule`, `schema_specs`); [`document_schema.py`](../src/forze_postgres/execution/lifecycle/document_schema.py)
  (`postgres_document_schema_specs`, the validation step); [`runtime.py`](../src/forze/application/execution/runtime.py)
  (posture enforcement at construction); [`posture.py`](../src/forze/application/execution/posture.py)
  (`WiringFinding`, `Exempt`); [`value_objects.py`](../src/forze/application/contracts/execution/value_objects.py)
  (`LifecycleStep`); [RFC 0061](0061-production-posture.md); [RFC 0080](0080-shipped-schema-migrations-for-forze-owned-tables.md)
  (row 13, the store check's opt-in; row 36, documents left to the document step).
- **Origin:** An application team upgraded to 0.25.0 without adding `scope_tenant_id`; every grant
  read then failed at runtime with a schema mismatch. They also found document validation is off unless
  wired, with nothing saying so.

---

## 1. Summary

A deployment with a spec registry that wires nothing new gets this at startup:

- every framework-owned document route is validated against its table; a missing column refuses the
  boot, naming the route, the columns, and the release note to follow;
- in production, each of its own document routes validated nowhere is a posture finding, and the
  posture refuses the boot: `postgres_document:app.orders: not validated at startup`. It either wires
  the validation, which is now one argument (`PostgresLifecycleModule(documents=deps,
  specs=registry)`), or exempts each route by its target.

Environments listed in `ProductionPosture.non_production` see the first and log the second. A runtime
with no spec registry cannot describe any table, so every document route is a finding that says so
(§5.3).

## 2. Motivation

- **A framework release changes framework tables.** 0.25.0 added `scope_tenant_id` to the role-binding
  table and said so as **Breaking**. A deployment that missed the note found out from every grant read
  failing with `SCHEMA_MISMATCH_CODE`: the Postgres gateway projects the read model's columns explicitly,
  and a missing one raises `UndefinedColumn` (`forze_postgres/kernel/client/errors.py:231-242`). forze
  knows the shape of its own tables; it should check them before serving, not on every request.
- **The existing check is opt-in and silent.** `PostgresLifecycleModule(schema_specs=...)` validates
  documents at startup, registered only when the list is non-empty (`module.py`), and building the list
  takes `postgres_document_schema_specs(registry, deps)`. A deployment that does not know about it gets
  no validation and no word that it has none.
- **`lenient_read_fields` is not an answer.** It drops a field from the projection and fills it from its
  default on every read, so `scope_tenant_id` would read `None` even after the migration and every
  tenant-scoped binding would read as global. A startup refusal is the safe failure.

## 3. Current state

- **Document validation** is a lifecycle step, `postgres_document_schema_validation_lifecycle_step`
  (`document_schema.py:185`), checking read, write and history columns against the models plus
  bookkeeping. `PostgresLifecycleModule` registers it only when `schema_specs` is non-empty. The specs
  come from `postgres_document_schema_specs(registry, deps)` (`:33`), which pairs each bound route with
  its catalogued `DocumentSpec`, refuses a bound route with none, and already treats framework specs
  differently (no unique-index reports for them).
- **The lifecycle module knows neither the deps nor the specs.** It takes the client, the DSN, search
  configs for warmup, `schema_specs` and `owned_schema` (`module.py`). Nothing contributes a lifecycle
  step except the app composing the plan.
- **The runtime knows all three.** `ExecutionRuntime` holds the frozen deps, the frozen lifecycle plan
  and an optional `spec_registry`, and enforces `self.deps.posture_findings` at construction
  (`runtime.py`, `__attrs_post_init__`). Findings come from deps modules that implement `PostureAware`
  (`posture.py:66`); a finding names a target and a rule, never a value, and `Exempt` matches a target.
  The posture refuses in every environment not listed in `ProductionPosture.non_production`; an unset
  environment is production.
- **Store tables** have their own opt-in check, `PostgresLifecycleModule(owned_schema=...)`, accepted
  as opt-in in RFC 0080 (row 13).
- **Lifecycle steps** are graph steps with an `id` and `depends_on` (`value_objects.py`).

## 4. Goals / Non-goals

**Goals**

- A framework table that does not match its release refuses the boot, with no wiring beyond the spec
  registry the runtime already takes.
- Production cannot serve an application's document routes unvalidated without saying so.
- Wiring the validation takes one argument, not a helper call and a list.

**Non-goals**

- **Not lenient reads.** A missing column stays a refusal.
- **Not migrations.** forze names what is missing; `forze schema diff` and the release notes say how to
  add it.
- **Not the store tables.** Their check stays opt-in per RFC 0080 row 13; extending the posture to them
  is a later decision.
- **Not other databases.** Mongo has no columns to miss.

## 5. Design

### 5.1 Steps a deps module contributes

```python
@runtime_checkable
class LifecycleContributor(Protocol):
    def lifecycle_steps(self, specs: FrozenSpecRegistry | None) -> Iterable[LifecycleStep]:
        """Steps the runtime adds to the plan, given the specs it was built with."""
```

The frozen deps registry keeps providers, not modules, so contributors are collected where posture
findings already are: when the deps registry freezes, while the modules are still in hand. It carries
them, and the modules' `StartupExpectation`s (§5.2), on `FrozenDepsRegistry`. The runtime calls each
contributor with its spec registry at construction and adds the steps to the lifecycle plan. Wiring
passed as built `Deps` carries no module, so it contributes no step and declares no expectation, as it
reports no module findings today. A contributed step whose id the plan already holds is refused, as two
steps with one id are today. A contributed step names the steps it runs after in `depends_on`, as any
step does.

`PostgresDepsModule` contributes one step when the runtime has a spec registry: document validation over
the routes whose catalogued spec is `SpecSource.FRAMEWORK`. It depends on the pool step of its client,
found by the client rather than by a step id the app may have renamed (row 5). Without a spec registry it
contributes nothing, since it has no models to check columns against, and §5.3 reports the gap.

A module whose introspector is partitioned (`introspector_cache_partition_key` set: a routed client, a
database per tenant) cannot read any catalog at startup, when no tenant is bound. It contributes no
step, its routes stay uncovered, and §5.3 reports them. The existing step's silent skip on
`introspection_partition_required` becomes a warning naming the routes it left unchecked, for a
hand-built `schema_specs` on such a client.

### 5.2 Checks a module expects

```python
@final
@attrs.define(frozen=True, slots=True)
class StartupExpectation:
    provides: str      # the tag a step must declare, e.g. "postgres.document_schema"
    target: str        # one unchecked route, e.g. "postgres_document:app.orders"
    rule: str          # the finding's words, e.g. "not validated at startup"

class LifecycleStep(GraphStep):
    provides: frozenset[str] = frozenset()
    covers: frozenset[str] = frozenset()   # which targets' items it checks, e.g. route names
```

`PostgresDepsModule` expects `postgres.document_schema` for every document route it binds, one
expectation per route, so an `Exempt` names one route. The validation step declares
`provides={"postgres.document_schema"}` and the routes it checks in `covers`. At construction the runtime
matches expectations against the plan: a route no step covers is unmet.

### 5.3 Reporting what is unmet

Unmet expectations become one `WiringFinding(source="forze_postgres", target=..., rule=...)` per route,
through the same channel as `posture_findings`:

- with a `ProductionPosture`, they refuse the boot in production, and an `Exempt` naming a route's
  target accepts that route;
- without one, or in an environment listed in `ProductionPosture.non_production`, the runtime logs
  them once as a warning.

The rule says why the route is unchecked: `not validated at startup`; `not validated at startup: the
runtime has no spec registry`; or `not validated at startup: the introspector is partitioned`. Without a
spec registry this covers the framework routes too, since forze cannot tell them apart without one: in
production they refuse the boot like any other, and elsewhere the warning names the remedy, passing the
registry.

`check_wiring` reports them too, so a test can assert a deployment's wiring is complete.

### 5.4 One-argument wiring

```python
PostgresLifecycleModule(client=client, dsn=dsn, documents=deps, specs=registry)
```

`documents` and `specs` together build `schema_specs` with `postgres_document_schema_specs(specs,
documents, exclude=...)`, leaving out the framework-spec routes, which the contributed step validates,
so no route is checked twice. `schema_specs` stays for a deployment that builds the list itself; a list
that includes framework routes checks them a second time, which costs one more catalog read and reports
the same columns. Passing both is refused.

### 5.5 What a framework table's refusal says

The validation step's message already names the route and the columns. For a framework spec it adds the
release that introduced each missing column when the spec records it, so a refusal reads: `authz role
bindings (authz_role_bindings): missing column scope_tenant_id, added in 0.25.0; see the upgrade notes`.
Specs record it as `columns_since={"scope_tenant_id": "0.25.0"}`; where that mapping lives is left
open by §11, row 8.

### Alternatives considered

- **Probe the column at first use and read leniently.** Lets code roll out before the migration. But the
  role-binding table is authorization data: a read that fills `None` makes every scoped binding global,
  and the store-table probes that work this way serve counters and idempotency, not grants. Rejected for
  framework tables; the user chose the boot check.
- **Default-on validation for every document route.** Stronger, and no posture needed. But it requires a
  spec registry the lifecycle module never had, changes boots in every environment at once, and RFC 0080
  chose opt-in for the comparable store check. Rejected; production refuses through the posture instead,
  and framework tables, whose shape forze owns, are checked everywhere.
- **A warning at startup only.** No breaking change. But a warning in a boot log is read after the
  incident. Rejected for production; kept for environments listed in `non_production`.

## 6. Tests

- **Runtime:** contributors and expectations collected at freeze reach a runtime built from the frozen
  registry; a contributed step is added and ordered after its client's pool step; a duplicate id is
  refused; an unmet expectation refuses in production, an `Exempt` naming one route accepts that route
  and not its neighbour, and it is logged in an environment listed in `non_production`; `check_wiring`
  reports it.
- **Postgres integration:** a role-binding table without `scope_tenant_id` refuses the boot with the
  column and its release named, with nothing but a spec registry wired; the same table with the column
  boots. A partitioned introspector contributes no step and reports its routes; a runtime without a spec
  registry reports every document route with that rule.
- **Lifecycle module:** `documents` with `specs` validates every bound application route and leaves the
  framework routes to the contributed step; with `schema_specs` too it is refused.

## 7. Docs

- The Postgres integration page: what is validated by default, the one-argument wiring, and the posture
  finding with its exemption.
- The production posture page: the new finding.
- The changelog: **Breaking** for production deployments with unvalidated document routes, with the two
  ways to resolve it.

## 8. Out of scope

- **The store tables.** Expecting `postgres.owned_schema` the same way is one more expectation, left for
  a decision on RFC 0080 row 13.
- **Framework specs without a registry.** Framework deps modules could contribute their own specs, so a
  runtime with no registry still checks framework tables. A protocol of its own, left until a deployment
  without a registry needs it.
- **Other contributors.** Mongo's index check, search warmup and others could use `LifecycleContributor`;
  each is its own change.

## 9. Risks

- **A breaking boot in production.** A deployment that never wired validation is refused after
  upgrading. The finding names the routes and both remedies, and the changelog says so.
- **Spec registry absent.** A runtime built without one gets no framework-table step, because forze has
  no model to check a table against. Every document route is then a finding naming that cause: production
  refuses, and a non-production environment logs it, so a framework table there can still serve
  mismatched until the registry is passed. Row 1 is scoped to a runtime with a registry for this reason.
- **Partitioned introspectors.** A database per tenant cannot be checked before a tenant is bound. Its
  routes are findings rather than silently passed.
- **Startup time.** One catalog read per validated route. The existing step already does this for any
  deployment that wired it.

## 10. Unresolved questions

- **How a contributed step finds its client's pool step** (row 5): a `provides` tag on the pool step
  (`postgres.pool:<client id>`), or the step id the lifecycle module used. Settled in implementation.
- **Recording `columns_since`** (row 8): on the spec, or in a table beside the identity specs. Settled in
  implementation.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | On a runtime with a spec registry, a framework-owned document table that does not match its release refuses the boot. It is never read leniently: the role-binding table is authorization data, and a defaulted column would widen grants. Without a registry, or behind a partitioned introspector, the route is a finding instead (rows 11 and 12). |
| 2 | `ASSUMED` | Deps modules may contribute lifecycle steps (`LifecycleContributor.lifecycle_steps(specs)`), which the runtime adds to the plan at construction. A duplicate step id is refused. |
| 3 | `ASSUMED` | `PostgresDepsModule` contributes document validation over its framework-spec routes when the runtime has a spec registry and its introspector is not partitioned, and nothing otherwise. |
| 4 | `ASSUMED` | Deps modules may declare `StartupExpectation`s; steps declare `provides` and `covers`. The runtime turns an unmet expectation into a `WiringFinding` on the posture channel. |
| 5 | `OPEN` | How a contributed step orders after its client's pool step: a `provides` tag on the pool step, or its id. Settled in implementation. |
| 6 | `LOCKED` | In production an unmet expectation refuses the boot unless an `Exempt` names it; in an environment listed in `ProductionPosture.non_production`, or without a posture, it is logged once. Changing the posture's strict default would weaken RFC 0061. |
| 7 | `ASSUMED` | `PostgresLifecycleModule(documents=deps, specs=registry)` builds `schema_specs` for the application routes, leaving framework routes to the contributed step; passing it and `schema_specs` together is refused. |
| 8 | `OPEN` | A framework spec records the release each later column arrived in (`columns_since`) so the refusal can name it. Where it is recorded is settled in implementation. |
| 9 | `ASSUMED` | Store tables are unchanged: their check stays opt-in (RFC 0080 row 13). |
| 10 | `ASSUMED` | The change is **Breaking** for production deployments with unvalidated document routes, and the changelog names both remedies. |
| 11 | `ASSUMED` | Without a spec registry every document route is a finding whose rule names the missing registry; non-production environments log it. forze cannot check a table it has no model for, and refusing every registry-less boot outside production would break apps that never adopted an inventory. |
| 12 | `ASSUMED` | A module with a partitioned introspector contributes no step and its routes are findings; the existing step's skip on `introspection_partition_required` logs a warning naming the unchecked routes instead of a trace. |
| 13 | `ASSUMED` | One finding per route, target `postgres_document:<route>`, so an `Exempt` accepts one route. |
| 14 | `ASSUMED` | Contributors and expectations are collected when the deps registry freezes, as posture findings are, and carried on `FrozenDepsRegistry`; built `Deps` carry none. **Amended by row 15.** |
| 15 | `ASSUMED` | **Contributors and expectations are collected when the deps registry freezes, as posture findings are: the modules that implement `LifecycleContributor`, then each registered provider that does, an object counted once.** Built `Deps` carry their providers' contributions and no module's. Amends row 14. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1550 (Unit 90). |

## 12. Phasing

One PR: the core protocols and the runtime's handling, the Postgres contribution and expectation, the
lifecycle module's `documents`/`specs`, the refusal message, tests and docs.
