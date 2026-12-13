# Unit 40 · RFC 0039 — the proposal kit

Branch `feat/proposal-kit`, stacked on the amendment that settled §7 Q1 (#958). §5.1 as
amended: the collection over the application's models, its contribution, and `request`, `run`
and `decide` as operations, built against a deterministic proposer and then a model-backed one.

- Rows 9–17 (`ASSUMED`) hold; D-381 to D-384, D-386 and D-387 fill in what they leave open.
- Row 6 (`LOCKED`) holds, and D-385 closes it out without the `factories.py` §5 sketched.

**Drift count: 0.** Seven entries, D-381 to D-387: five `spec-gap`, one of them a departure
(D-383), one `discovery` and one close-out.

## D-381 — The collection is generic over the application's two models

- **Touches:** row 13 (`ASSUMED`): evidence and confidence per item, typed by the application.
- **Built:** `proposal_spec(name, *, change=, evidence=)` returns a `ProposalSpec` holding a
  `DocumentSpec` over pydantic generic models, `ProposalDoc[C, E]` and its siblings
  (`src/forze_kits/integrations/proposal/record.py:168`). Pydantic caches each
  parametrization, so two specs over the same models are one spec in a registry.
- **Evidence:** `tests/unit/test_forze_kits/integrations/test_proposal_kit.py`,
  `test_two_specs_over_the_same_models_are_one_spec`;
  `tests/integration/test_forze_postgres/test_pg_proposal_kit.py`: the items round-trip
  through `jsonb` into the application's models.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0039):** `ASSUMED`. The collection is a `ProposalSpec` over pydantic
  generic models parametrized by the application's change and evidence models.
- **Action:** decided.

## D-382 — `run` is a no-op on a proposal it already ran, and any proposer failure fails it

- **Touches:** row 16 (`ASSUMED`).
- **Built:** a proposal no longer `pending` is returned unchanged, so a retried worker writes
  nothing (`handlers.py:146`). An exception from the proposer, or items sharing a key or
  proposing and asking nothing (`proposal_items_invalid`, `:100`), fails the proposal with the
  error's last 2,000 characters (`:157`). A verdict the proposer hands in is reset to `pending`.
- **Evidence:** `test_proposal_kit.py`, `TestRequestAndRun`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-383 — `decide` stores the verdicts before the effect, in one transaction

- **Touches:** row 15 (`ASSUMED`): the verdicts and the accept effect land together.
- **Found:** the order inside the transaction was unstated. Storing the verdicts first, at the
  revision read, makes a concurrent second decision fail before its effect runs.
- **Built:** the `decide` operation is bound in a transaction on the kit's `tx_route`
  (`kit.py:143`). It updates the proposal at the revision it read, then runs `on_accept` with
  the decided proposal and its accepted items. An effect that raises rolls the verdicts back. A
  decision that loses a race fails the document's revision check (`revision_mismatch`) rather
  than `proposal_decided`, which a later read gets.
- **Evidence:** `test_proposal_kit.py`, `test_an_effect_that_fails_rolls_the_verdicts_back`; `test_pg_proposal_kit.py`,
  `test_an_effect_that_fails_leaves_the_proposal_open`, on Postgres.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0039):** Row 15, extended: the verdicts are stored first, at the
  revision read, and the effect runs after them in the same transaction.
- **Action:** departed.

## D-384 — The decider is who acted

- **Touches:** row 12 (`ASSUMED`) and §2's "acceptance requires a principal".
- **Built:** `decide` refuses with no authenticated principal (`proposal_principal_required`)
  and records `decided_by` as the identity's performer, the nearest actor of a delegated call,
  as an audit row records its actor (`handlers.py:235`).
- **Evidence:** `test_proposal_kit.py`, `test_deciding_needs_a_principal`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-385 — Close-out: a model-backed proposer needs no factory

- **Touches:** row 6 (`LOCKED`); §5's `factories.py`.
- **Kind:** resolved.
- **Built:** the proposer is a plain callable. A model-backed one is the application's function
  calling `ctx.inference.model(spec).predict(...)`, and runs through the same kit, so §5's
  factory taking "an `InferenceSpec` **or** a plain callable" adds nothing a function does not
  already do, and is not built.
- **Evidence:** `test_proposal_kit.py`, `TestAModelBackedProposer`, after the deterministic
  legs, and `test_requesting_running_and_rejecting_write_nothing_downstream`, row 7's property.
- **Proposed row (RFC 0039):** `ASSUMED`. The proposer is a plain callable from the request to
  the draft, and a model-backed one is the application's function calling `ctx.inference`;
  there is no factory over an `InferenceSpec`. Supersedes §5's `factories.py` and §5.1's
  "or one built from an `InferenceSpec`".
- **Action:** decided.

## D-386 — `request` dispatches the run in its transaction, through an optional hook

- **Touches:** rows 15 and 16 (`ASSUMED`), as #958 amended them: the run is scheduled in the
  transaction that creates the proposal, and a pending proposal is reused only on the same
  scope and base.
- **Found:** the rows say where the run is scheduled, not who schedules it. The kit cannot
  enqueue on the application's run store itself, and an application that runs the proposer
  inline, as the tests do, schedules nothing.
- **Built:** `ProposalKit(dispatch=None)`. `request` resolves the base first, from the request
  or `base_of`, and looks for a pending proposal on that scope and base, a missing base
  matching only a missing one (`handlers.py:75`). Otherwise it creates one and calls
  `dispatch(ctx, created)` (`:91`), inside `request`'s transaction on `tx_route`
  (`kit.py:143`). A dispatch that raises rolls the new proposal back. Without the hook the
  caller schedules the run, and the docs page says what a crash after the commit costs.
- **Evidence:** `test_proposal_kit.py`, `test_a_request_against_a_newer_base_gets_a_new_proposal`,
  `test_a_new_proposal_dispatches_its_run_in_the_requests_transaction` and
  `test_a_dispatch_that_fails_leaves_no_pending_proposal`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-387 — The pending uniqueness is a filtered guarantee that the renderer does not print

- **Touches:** row 16 (`ASSUMED`), as #958 amended it: at most one proposal pending per scope
  and base, under concurrent requests.
- **Found:** two concurrent requests both found nothing pending and both created a proposal,
  each dispatching a run. The fix needs no new field: `UniqueTogether` takes a `where`, so the
  collection declares `UniqueTogether(("scope", "base"), where=status pending)`
  (`record.py:206`). Postgres and Mongo keep a filtered uniqueness
  (`unique_together_filtered`), and a store that cannot keep one refuses at wiring. RFC 0080's
  `document_shape` refuses a filtered uniqueness, since a plain unique index cannot keep it
  (`src/forze_postgres/kernel/catalog/owned/documents.py:383`). The collection is `KIT`, so
  nothing prints it anyway, and the application's migration adds the partial index, as the
  docs page shows.
- **Built:** the guarantee; the losing request's create fails as a `conflict`, and nothing
  it dispatched commits.
- **Evidence:** `test_proposal_kit.py`, `test_concurrent_requests_leave_one_proposal_pending`,
  red before the guarantee; `test_pg_proposal_kit.py`,
  `test_one_proposal_is_pending_per_scope_and_base`, which fails when the index is not unique.
- **Class:** `discovery`.
- **Action:** decided.

**Drift count: 0.** Unit 40 holds seven entries, D-381 to D-387: five `spec-gap`, one
`discovery` and one close-out.
