# Unit 61 · RFC 0091 — startup schema checks by default (#1068)

Branch `feat/startup-schema-checks`, PR #1068. §12's one PR in full: the core protocols and the
runtime's handling, the Postgres contribution and expectations, the lifecycle module's
`documents`/`specs`, the refusal message, tests and docs. Rows 5 and 8 were `OPEN` and are settled
here; rows 4 and 14 are departed from. No `LOCKED` row was departed from.

**Drift count: 2.** Thirteen entries, D-523 to D-528, D-542 to D-546, D-572 and D-598: seven
`spec-gap`, four `discovery`, two `drift`. An independent review of the PR found nine issues, among them a runtime
that no longer built when its client was opened outside the plan, and a partitioned introspector
whose routes passed the production check unvalidated; D-542 to D-546 record the fixes.

## D-523 — A contributed step orders after the pool through the existing `postgres.client` capability

- **Touches:** row 5 (`OPEN`), §5.1.
- **Built:** the step `PostgresDepsModule` contributes declares `requires=("postgres.client",)`, the
  capability every Postgres pool step already provides (`postgres_lifecycle_step`,
  `routed_postgres_lifecycle_step`) and the hand-built document step already requires. The graph
  builder lets one step provide a capability, so it names the one pool step of the plan whatever
  its id. No new tag, no step-id lookup.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestTheFrameworkStep::test_it_validates_the_framework_routes_after_the_pool`; `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestContributedSteps::test_a_contributed_step_joins_the_plan_after_the_step_it_requires`; `tests/integration/test_forze_postgres/test_pg_startup_schema_checks.py::test_the_same_table_with_the_column_boots`. Removing the contributed step from the plan fails the core and integration tests (sabotage sweep, `sabotage-0091.py`).
- **Class:** `spec-gap`: the RFC offered a new `postgres.pool:<client id>` tag without noting that
  `GraphStep.requires`/`provides` already express exactly this.
- **Proposed row:** `ASSUMED` — a contributed Postgres step requires `postgres.client`; a plan with
  no step providing it is refused at runtime construction, as the hand-built step's is today.

## D-524 — The release a framework column arrived in is a table in forze_postgres

- **Touches:** row 8 (`OPEN`), §5.5.
- **Built:** `FRAMEWORK_COLUMNS_SINCE` in `forze_postgres/kernel/catalog/owned/documents.py`,
  beside `DOCUMENT_TABLES_SINCE`, keyed by framework spec name
  (`AuthzResourceName.PRINCIPAL_ROLE_BINDINGS` → `{"scope_tenant_id": "0.25.0"}`).
  `postgres_document_schema_specs` copies the entry onto `PostgresDocumentSchemaSpec.columns_since`
  for a spec catalogued as `FRAMEWORK`, and the missing-column refusal names the release.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestTheReleaseAFrameworkColumnArrivedIn` (the table's key and column are pinned to `principal_role_binding_spec`; a framework registration carries the release, an author one does not; the refusal names it) and `tests/integration/test_forze_postgres/test_pg_startup_schema_checks.py::test_a_role_binding_table_without_its_tenant_column_refuses_the_boot`. Dropping the lookup, applying it to author specs, or dropping it from the message each fails a test.
- **Class:** `discovery`: the two options the RFC offered both fail on contact: "on the spec" is
  ruled out by the RFC's own scope (no `DocumentSpec` change), and a table beside the identity specs
  cannot reach forze_postgres (import contract "Nothing imports forze_identity"). A third option,
  an `Annotated` marker on the model field, was rejected: `_validated_fields` in
  `forze/application/contracts/document/specs.py` counts any unknown field metadata as validation,
  which would change how the role-binding model's writes are classified.
- **Proposed row:** `ASSUMED` — the releases are recorded in forze_postgres, keyed by framework spec
  name, beside the document tables' first release.

## D-525 — Steps mark what they check with `covers` only; the expectation is a `WiringFinding`

- **Touches:** row 4 (`ASSUMED`), §5.2.
- **Built:** `LifecycleStep.covers: frozenset[str]` holds the finding targets a step checks
  (`postgres_document:<route>`). A contributor's expectations are `WiringFinding`s, each reported
  unless some plan step covers its target. No `StartupExpectation` type and no `provides` tag.
- **Evidence:** `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestExpectationsNoStepCovers::test_a_covering_step_meets_its_target_and_only_that_one`, `test_an_application_step_meets_them_as_a_contributed_one_does`; `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestOneArgumentWiring::test_documents_with_specs_validates_the_application_routes`. Ignoring `covers`, or removing it from the validation step, fails them.
- **Class:** `discovery`: `GraphStep.provides` already exists as a capability tuple and the graph
  builder refuses a capability provided by two steps, so the contributed framework step and an
  application's own document step could not both declare `provides={"postgres.document_schema"}`.
  The tag also adds nothing a target does not already say: the target names its kind
  (`postgres_document:`). A finding is what an unmet expectation becomes, so it is the expectation.
- **Proposed row:** `ASSUMED` — deps modules declare expected `WiringFinding`s; steps declare the
  targets they `cover`; an uncovered expectation is reported on the posture channel.

## D-526 — Expectations are computed with the spec registry at construction

- **Touches:** row 14 (`ASSUMED`), §5.1, §5.3.
- **Built:** `LifecycleContributor` has two methods, `lifecycle_steps(specs)` and
  `startup_expectations(specs)`. The deps registry collects the contributing modules at freeze and
  carries them on `FrozenDepsRegistry.lifecycle_contributors`; the runtime calls both at
  construction.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestEveryRouteIsExpected` (four rule cases, plus the runtime-level refusal for no registry and for a partitioned introspector); `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestContributedSteps::test_the_frozen_registry_carries_its_contributing_modules`, `test_built_deps_carry_none`. Dropping either rule, or the contributor collection at freeze, fails them.
- **Class:** `spec-gap`: the rule must name the cause (`the runtime has no spec registry`), and only
  the runtime knows whether it has one; values collected at freeze could not say it.
- **Proposed row:** `ASSUMED` — contributors are collected at freeze and carried on
  `FrozenDepsRegistry`; their steps and expectations are computed at construction, given the
  runtime's spec registry.

## D-527 — `check_wiring` sees the startup findings through `ExecutionRuntime.scope_deps`

- **Touches:** nothing in the table covers this (§5.3 says `check_wiring` reports them).
- **Built:** `check_wiring` reads module findings from its context's deps, and a context built
  from modules or from `runtime.deps` knows no lifecycle plan. The runtime now attaches the
  unmet expectations to the registry its scopes resolve from, exposed as
  `ExecutionRuntime.scope_deps` (the inventory guard already lived there). A context resolved from
  it, or one a scope minted (`runtime.get_context`, as facade factories use), carries them. The
  wiring docs now resolve `runtime.scope_deps`.
- **Evidence:** `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestExpectationsNoStepCovers::test_check_wiring_reports_them_from_the_scope_deps`. Not attaching the findings to the scope deps fails it.
- **Class:** `spec-gap`: the RFC did not say how a check that never sees the plan could report
  what the plan leaves uncovered.
- **Proposed row:** `ASSUMED` — the runtime attaches its unmet expectations to the registry its
  scopes resolve from (`scope_deps`); `check_wiring` reports them for a context resolved from it.

## D-528 — `runtime.lifecycle` is the plan with the contributed steps

- **Touches:** nothing in the table covers this.
- **Built:** the constructor still takes `lifecycle=`; the attribute reads the plan with the
  contributed steps merged, so startup, shutdown, the FLEET/SERVERLESS checks and the exit-budget
  log in forze_fastapi all see the step that runs.
- **Evidence:** `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestContributedSteps::test_startup_runs_the_contributed_step` and the `runtime.lifecycle.graph` assertions in the core, unit and integration tests.
- **Class:** `discovery`: the runtime is frozen, and every reader of `runtime.lifecycle` would
  otherwise miss a step that runs.
- **Proposed row:** none.

## D-542 — A contributor sees the plan, and decides which of its checks the plan meets

- **Touches:** rows 2, 4, 12; review findings 1 (no step provides `postgres.client`) and 2 (a
  partitioned introspector behind a step that claims its routes).
- **Built:** `LifecycleContributor.lifecycle_steps(specs, plan)` and
  `startup_expectations(specs, plan)`. The first gets the plan as passed; the second gets the
  plan with every contributed step, and returns only the findings that stand: the runtime no
  longer filters them by `covers`, so a module can refuse to trust a step. `PostgresDepsModule`
  adds no step when no step of the plan provides `postgres.client`; its framework routes then
  carry the rule `not validated at startup: no startup step provides postgres.client`, which
  row 6 handles (logged outside production, refused in it unless exempted). Behind a partitioned
  introspector every route is a finding whatever a step covers, which closes both the
  `documents=` path and a hand-built `schema_specs=` on such a client: the fail-closed option
  for the latter, since `PostgresLifecycleModule` cannot see the partition key without
  `documents=`. With `documents=` on a partitioned module the step also covers nothing, so its
  `covers` stays truthful.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestAClientOpenedOutsideThePlan`, `::TestAPartitionedIntrospector`, `::TestTheFrameworkStep::test_none_when_no_step_provides_the_client`; `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestContributedSteps::test_a_contributed_step_joins_the_plan_after_the_step_it_requires` (the plan a contributor is given).
- **Class:** `spec-gap`, from a review of the PR: the RFC's protocol passes only the specs, and its expectations are
  filtered by `covers` alone; neither the client a check runs after nor a step that covers a
  route it will skip was considered.
- **Proposed row:** amend row 2: "`LifecycleContributor.lifecycle_steps(specs, plan)` gets the
  plan as passed; a module adds no step whose requirements the plan cannot meet, and reports its
  routes instead." Amend row 4: "`startup_expectations(specs, plan)` returns the findings that
  stand for the plan with every contributed step; the module decides which `covers` it trusts."
  Amend row 12: "...its routes are findings whatever a step covers."

## D-543 — One check after the migrations; a rebuilt runtime adds no second one

- **Touches:** rows 2, 5, 7; review findings 5 (a hand-built hook step without `covers`),
  6 (`ExecutionRuntime(lifecycle=rt.lifecycle, ...)` refused a duplicate id) and 7 (framework
  and application routes in separate steps; no way to order the checks after a migration step).
- **Built:** `PostgresDepsModule` adds a step over the framework routes the plan does not
  already cover. So `PostgresLifecycleModule(documents=, specs=)` now validates every bound
  route, framework ones included, in one step, and the deps module adds nothing; one boot names
  every drifted table. A runtime rebuilt from `rt.lifecycle` finds the framework routes covered
  by the step it carries and adds no second one, so `runtime.lifecycle` keeps returning the
  merged plan (the round-trip option, not a separate property). Ordering: new
  `GraphStep.after`, capabilities a step runs after when some step provides them, with no error
  when none does; the schema-check builder sets `after=(POSTGRES_MIGRATIONS_CAPABILITY,)`
  (`"postgres.migrations"`, exported from `forze_postgres`), so an application's migration step
  that provides it runs first on every path (contributed, `documents=`, `schema_specs=`), in
  concurrent waves too. A soft edge in the graph builder was preferred over a contributor that
  adds `requires` only when it sees a provider: the `documents=` and `schema_specs=` steps are
  built by a lifecycle module that never sees the plan. Finding 5: no builder change; a
  migration step providing the capability removes the reason to hand-build the step (adding
  `depends_on`), and the docs and the builder's docstring say a hand-built step sets `covers`.
  The owned-table check and the catalog warmup do not take `after`; out of this scope.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestOneCheckAfterTheMigrations` (one step, one boot naming both, the check after `migrate` for the framework and `documents=` paths, the rebuilt runtime); `tests/unit/test_forze/application/execution/test_planning_builders.py::TestGraphFromSequence::test_after_*`; `tests/integration/test_forze_postgres/test_pg_startup_schema_checks.py::test_one_boot_names_a_drifted_framework_table_and_an_application_one`. The rebuilt-runtime test passed once the previous group's coverage skip landed; it fails when that skip is reverted (sabotage pass).
- **Class:** `drift` and `spec-gap`, from a review of the PR: `spec-gap` for rows 5 and 7 (a migration step and a plan read back were not
  considered; row 7's split made one boot stop at the first step) and drift for row 2, whose
  "a duplicate step id is refused" still holds for a genuine collision but no longer for a
  contributed step whose routes are already covered.
- **Proposed row:** amend row 5: "The contributed step requires `postgres.client` and runs
  `after` `postgres.migrations` when a step provides it." Amend row 7: "`documents=` validates
  every bound route, framework ones included, in one step; the deps module adds a step only
  for framework routes no step covers." Amend row 2: "...A duplicate step id is refused; a
  module adds no step for checks the plan already makes."

## D-544 — The refusal names both fixes; a per-request relation has its own rule

- **Touches:** rows 6 (`LOCKED`, honoured: the posture's handling is unchanged, only the text),
  11, 12, 13; review findings 3 (the refusal ended "Fix the settings, or declare the
  environment non-production") and 4 (a route on a per-tenant relation got the generic rule,
  whose fix cannot clear it).
- **Built:** `refuse_findings` now ends "Fix each one, exempt it by its target with
  `Exempt(target=..., reason=...)`, or declare the environment non-production", for every
  posture refusal. The other fix is in the Postgres rule itself: the generic rule is now
  `not validated at startup; wire PostgresLifecycleModule(documents=, specs=)`. Two rules name
  causes no wiring fixes and say so: `...: the introspector is partitioned, so only an Exempt
  accepts it` and the new `...: its relation is resolved per request, so only an Exempt accepts
  it`, for a route whose read, write or history relation is dynamic and that no step covers.
  Rule order: partitioned, covered (no finding), per-request, no registry, no client step,
  generic. The docs table lists all five.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestEveryRouteIsExpected::test_the_refusal_names_both_fixes`, `::test_a_route_on_a_per_request_relation_names_why_only_an_exemption_accepts_it`, `::test_one_finding_per_route_naming_the_cause`; `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestExpectationsNoStepCovers::test_production_refuses_each_one` (seen failing against the previous refusal text).
- **Class:** `spec-gap`, from a review of the PR: row 13 fixes the target, but no row says what a refusal or a rule tells
  the operator to do, and row 12's cause list omits the dynamic relation that
  `postgres_document_schema_specs` already skipped.
- **Proposed row:** amend row 13: "...Each rule names its cause; a cause no wiring fixes says
  that only an `Exempt` accepts it, and the posture refusal names `Exempt`." Add to row 12:
  "A route on a dynamic relation that no step covers is a finding with its own rule."

## D-545 — The release table is keyed by read model, and lists every later column

- **Touches:** row 8 (`OPEN`, settled again); review finding 8 (the audit table's 0.25.0
  columns were missing, and a key by spec name misses a renamed spec).
- **Built:** `FRAMEWORK_COLUMNS_SINCE` is keyed by the read model's import path, matched over
  the model's MRO by `framework_columns_since`, so a renamed spec and a subclassed model keep the
  hint; it no longer depends on the spec being catalogued `FRAMEWORK`. A CHANGELOG sweep for
  columns added to a forze-owned document table after its first release found three: the
  role-binding table's `scope_tenant_id` (0.25.0), the audit table's `actor_ids` (0.10.0; the
  trail shipped in 0.9.0) and `surface`, `execution_id`, `correlation_id` (0.25.0), and the API-key
  account table's `actor_principal_id`, `hint`, `label` (0.4.0; releases checked with
  `git tag --contains`). Columns added to store tables (durable runs, outbox, idempotency,
  counters) are out of scope: store tables keep their opt-in check (row 9). The versioned
  correction's `subject_id`/`actor_ids` (0.10.0) were left out: its read model is the
  application's, not forze's. The refusal now names columns one release added together
  (`a, b were added in forze 0.25.0; ...`) instead of one sentence per column.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestTheReleaseAFrameworkColumnArrivedIn` (each key imports and names fields of its model; role bindings, API keys, audit; a renamed audit spec catalogued `AUTHOR`; an application model carries none; columns named together).
- **Class:** `drift`, from a review of the PR: row 8 was settled as "keyed by spec name" in D-524, which misses a
  renamed spec; the table also missed entries.
- **Proposed row:** settle row 8: "The release each later column of a forze-owned document table
  arrived in is recorded in `forze_postgres`, keyed by the import path of the read model and
  matched over its MRO."

## D-546 — `check_wiring` on a context without a runtime carries no startup-check finding

- **Touches:** row 14; review finding 9 (`check_wiring` through
  `forze.testing.context_from_modules` misses the findings, and its docstring suggested that
  route for tests).
- **Built:** docs only, as the review allowed. The `check_wiring` docstring keeps
  `runtime.scope_deps` as the example and says a context built without a runtime checks
  resolution only; the production-posture page and the wiring page say the same. A code fix is
  not trivial: `context_from_modules` has no lifecycle plan to judge a check against.
- **Evidence:** `src/forze/application/execution/operations/wiring.py` (`check_wiring` docstring), `pages/docs/running-in-prod/production-posture.md`, `pages/docs/writing-operation/wiring.md`.
- **Class:** `spec-gap`, from a review of the PR: row 14 carries the findings on the frozen registry, but no row says
  which contexts see them.
- **Proposed row:** amend row 14: "...Only a context resolved from the runtime's `scope_deps`
  carries the unmet expectations; one built from modules alone has no plan."

## D-572 — The catalog warmup and the owned-table check run after the migrations

- **Touches:** row 2, D-543's limit "the owned-table check and the catalog warmup do not take
  `after`".
- **Built:** both step builders set `after=(POSTGRES_MIGRATIONS_CAPABILITY,)`, as the schema-check
  builder does. In a concurrent plan the warmup could share a wave with the migration step and
  cache a static search relation's columns as they were before it; the document check reads
  through the same introspector cache, so it could refuse the boot over a column the migration had
  just added. The owned-table check could read a table the migration had not created yet. A plan
  with no step providing the capability orders both as before.
- **Evidence:** `test_startup_schema_checks.py::test_a_step_that_reads_the_catalog_runs_after_the_step_that_migrates`
  (warmup and owned) failed before the change, with both in the migration's wave.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-598 — A step's claim does not accept a route on a per-request relation

- **Touches:** row 12, and D-544's rule order (partitioned, covered, per-request, ...).
- **Built:** the per-request rule now comes before coverage: partitioned, per-request, covered
  (no finding), no registry, no client step, generic. A route whose read, write or history
  relation is dynamic is a finding whatever a step covers, as a route behind a partitioned
  introspector already was. The framework's step never covers such a route, since
  `postgres_document_schema_specs` skips it, so only a hand-built step could claim one, and its
  claim let a production boot accept the route with no `Exempt`, although the rule says only an
  `Exempt` accepts it.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestEveryRouteIsExpected::test_a_step_claiming_a_per_request_route_does_not_accept_it`
  (failed against the previous order: the runtime built).
- **Class:** `spec-gap`, from a review of the PR: D-544's proposed row 12 says "a route on a
  dynamic relation that no step covers", which leaves a covered one accepted.
- **Proposed row:** amend D-544's addition to row 12: "A route on a dynamic relation is a finding
  with its own rule, whatever a step covers."

## Close-out: `LOCKED` rows

- **Row 1, honored.** With a spec registry, a static, unpartitioned introspector and a step of
  the plan that provides `postgres.client`, `PostgresDepsModule` adds a step validating every
  bound route catalogued `FRAMEWORK` that no step of the plan already covers, and a missing
  column raises `postgres_schema_validation_failed` at startup. Nothing reads leniently. Without
  a registry, behind a partitioned introspector, or with no step providing `postgres.client`
  (D-542), it adds no step and the routes are findings (rows 11, 12): refused under a production
  posture unless exempted, logged once outside it (row 6).
  Evidence: `test_pg_startup_schema_checks.py::test_a_role_binding_table_without_its_tenant_column_refuses_the_boot`.
- **Row 6, honored.** The runtime passes the unmet expectations to `ProductionPosture.enforce`
  with the module findings, so `Exempt` and `non_production` apply unchanged; with no posture, or
  in a non-production environment, it logs them once at construction. The posture's strict
  default is untouched. Evidence: `test_lifecycle_contributors.py::TestExpectationsNoStepCovers`
  (`test_production_refuses_each_one`, `test_an_exemption_accepts_its_target_and_not_its_neighbour`,
  `test_outside_production_they_are_logged_once`).

---
