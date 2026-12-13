# Unit 59 · RFC 0095 P1 — per-source limits on password and passkey logins (#1066)

Branch `feat/source-limits`, PR #1066. §5.1–§5.7 for the password and passkey logins: edge
derivation and `trusted_proxies`, the context accessor, the port with both stores, the module and
mock wiring, `SOURCE_LIMITED`, the pair-keyed lockout with its backstop and familiar sources, the
concurrency witness, and the docs with the KMS unlock. Rows 22 and 25 were `OPEN` and are settled
here. One `LOCKED` row was departed from, by the maintainer's decision: D-562 keeps a refused
attempt's unit, where row 2 gives it back. D-499 implements row 3 more fully than the first build
did.

Known limits, not built: an operator's `forget`, or an eviction from the in-process store, while
a check is in flight lets that check's give-back land on the new count when it succeeds: up to
`threshold` extra failed attempts per clearing, adding up over repeated clearings in a window. IPv4
clients translated into one NAT64 /96 share one /64 source. An `AuthnOrchestrator` built by hand
with a limiter and no `client_address` limits nothing, without a warning.

**Drift count: 1.** Twenty entries, D-486 to D-503, D-562 and D-580: thirteen `discovery`, five
`spec-gap`, one `irreducible`, one `drift`. The drift is the maintainer's: a refused attempt keeps
its unit (D-562).

## D-486 — Under a multi-factor policy a passed first factor makes its pair familiar; the ticket keeps the bare key

- **Touches:** row 22 (`OPEN`) and §5.7 "MFA tickets".
- **Built:** with a source limit, a lockout and an address, first-factor failures count on the
  pair key and the backstop for password and passkey logins. A login completed in one step resets
  the pair key and marks it familiar, as §5.7 says. On a route with a multi-factor policy
  (`completes_login=False`) the same happens when the first factor passes; the bare login key is
  not reset and no `LOGIN_SUCCEEDED` is emitted. The ticket keeps the bare first-factor key it
  carries today, so second-factor failures count on the bare key and the principal key as now, and
  a password after a passkey counts on the account's bare login keys. `mfa.py`, the kit handlers
  and `MfaPort.begin` are untouched. Carrying the pair key in the ticket, and marking at
  completion, needs the MFA adapter and the kit's handlers to learn both, in files another open PR
  rewrites, and P2 wraps MFA verification anyway. Only a client that passed the first factor from
  that pair can make it familiar, and familiarity only skips the backstop for that pair. Without
  it, a multi-factor route would never mark the owner's source familiar, and a distributed attack
  on the backstop would lock the owner out. The authn page and `SourceLimitConfig.familiar_for`
  say so.
- **Evidence:** `test_authn_source_limit.py::TestPairKeys::test_mfa_first_factor_marks_the_pair_familiar_and_leaves_the_bare_key`
  fails when the pass path is gated on `completes_login`.
- **Class:** `spec-gap`: the ticket design assumed the MFA adapter changed in P1.
- **Proposed row:** `ASSUMED` — **In P1 a ticket keeps the bare first-factor key, and under a
  multi-factor policy a passed first factor resets its pair key and marks it familiar.** P2, which
  wraps MFA verification, may move the ticket to the pair key and the mark to completion.
  Supersedes row 22's ticket default. Awaiting the maintainer.

## D-487 — A tenant-aware counter route is refused when the limiter is first built

- **Touches:** row 25 (`OPEN`).
- **Built:** `ConfigurableSourceLimit` resolves the counter for `source_limit_counter_route` and
  raises `configuration` (`source_limit_route_tenant_aware`) when its backend is tenant-aware. The
  authn module cannot read another module's counter config when it is built, so the refusal comes
  at the first check. It reads the backend's `tenant_aware` flag, so a route that splits per tenant
  another way, such as a Postgres relation resolved per tenant or a client routed per tenant, is
  not caught.
- **Evidence:** `test_source_limit_wiring.py::test_a_tenant_aware_counter_route_is_refused`.
- **Class:** `spec-gap`: the row turned on whether the config is readable at wiring, and it is not.
- **Proposed row:** `ASSUMED` — **A tenant-aware source-limit counter route is refused with
  `source_limit_route_tenant_aware` when the limiter is first built**, from the backend's
  `tenant_aware` flag. Supersedes row 25. Awaiting the maintainer.

## D-488 — The warning for an `http` check without an address lives in the identity plane's factory

- **Touches:** row 20.
- **Built:** `ConfigurableAuthn` hands the orchestrator a reader over
  `ctx.inv_ctx.get_client_address` that warns once per process when it returns `None` on the
  `http` surface. The orchestrator, in the integrations layer, cannot see the surface. The mock
  module passes the plain accessor, and an app's own check through `SourceLimitDepKey` reads the
  address itself.
- **Evidence:** `test_source_limit_wiring.py::test_a_check_on_http_without_an_address_warns_once`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-489 — `SOURCE_LIMITED` carries what `LOGIN_LOCKED` carries, beside `source`

- **Touches:** row 19.
- **Built:** the orchestrator emits `SOURCE_LIMITED` with `details["source"]`, 16 hex characters
  of the source's digest, plus what `LOGIN_LOCKED` carries on the same path: `login_digest` for a
  password, `method` and `credential` for a passkey. The logging sink logs it at warning, as it
  does `LOGIN_LOCKED`.
- **Evidence:** `test_authn_source_limit.py::TestEvents`;
  `test_authn_event_sinks.py::test_operator_relevant_kinds_log_at_warning[SOURCE_LIMITED]`.
- **Class:** `spec-gap`: the row names the `source` detail only.
- **Proposed row:** none.

## D-490 — `client_address` takes the scope and parsed proxies

- **Touches:** §5.1's sketch `client_address(scope, headers, trusted)`, and row 6.
- **Built:** `client_address(scope, trusted, *, forwarded_header=...)` reads every instance of the
  header from `scope["headers"]`, and takes a `TrustedProxies` parsed once, keeping the parsing off
  the request path.
- **Evidence:** `tests/unit/test_forze_fastapi/test_client_address.py`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-491 — The in-process store never goes below zero and never creates on `decr`

- **Touches:** §5.5, §9 and row 15.
- **Built:** the private counter keeps the counter contract's ttl rules for `incr`, `incr_batch`
  and `reset`. Its `decr` does nothing on a missing entry, as §5.5 says, and stops at zero. So it
  runs the counter battery's checks that need no negative values; the checks that decrement an
  absent counter, and the int64-domain checks, are left out on purpose.
- **Evidence:** `test_source_limit_memory_counter.py`.
- **Class:** `discovery`: §5.5's no-entry rule and §6's "passes the counter battery" cannot both
  hold in full.
- **Proposed row:** none.

## D-492 — The new dep key joins the identity plane's exemption, and its bound runs in the counter battery

- **Touches:** nothing in the table covers this.
- **Built:** `authn_source_limit` joins the other `authn_*` keys in the no-engine-matrix exemption,
  and the mock-coverage guard lists it as an opt-in that must register when enabled. The
  reservation bound is a check in the counter battery
  (`check_source_limit_reserves_before_the_check`), so it runs on the mock, Postgres, Redis, Mongo
  and Firestore legs and on the in-process store.
- **Evidence:** `just quality -s`, `tests/unit/test_mock_coverage_guard.py` and the counter battery
  legs.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-493 — `source_limit_counter_route` without `source_limit` is refused

- **Touches:** nothing in the table covers this.
- **Built:** `AuthnDepsModule` and `MockDepsModule` raise `configuration`
  (`source_limit_route_without_config`), where the route would otherwise wire no limit silently.
- **Evidence:** `test_source_limit_wiring.py::test_a_route_without_a_config_is_refused`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-494 — The code and the event kind are documented in the identity contracts reference

- **Touches:** §7, which puts them in the errors and events references.
- **Built:** `errors.md` lists kinds, not codes, and no page lists event kinds, so `source_limited`
  and `SOURCE_LIMITED` go in the `SourceLimitPort` row of `reference/contracts/identity.md` and the
  authn page's section, where `login_locked` lives.
- **Evidence:** the docs diff.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-495 — A cancellation during the give-back propagates

- **Touches:** row 16, "an error or cancellation during the give-back is logged and never raised".
- **Built:** `SourceLimiter._give_back` logs and swallows an `Exception`, so the check's outcome
  stands, and logs then re-raises `asyncio.CancelledError`. A swallowed cancellation lets the task
  run on as if never cancelled, and `asyncio.timeout` or a `TaskGroup` would misread it. The unit
  is lost until the window ends either way.
- **Evidence:** `TestReservation::test_a_cancellation_during_the_give_back_propagates` fails without
  the `raise`; `::test_a_failing_give_back_is_logged_and_the_outcome_stands`.
- **Class:** `irreducible`.
- **Proposed row:** `ASSUMED` — **An error during the give-back is logged and never raised; a
  cancellation there is logged and propagates.** Supersedes row 16. Awaiting the maintainer.

## D-496 — The integration witness runs at the limiter, five attempts wide

- **Touches:** §6's concurrency witness against Redis and Postgres.
- **Built:** the 50-attempt witness runs through the orchestrator on the in-process store and the
  mock counter (`TestTheConcurrencyWitness`). On real backends, the battery check runs five
  concurrent attempts from one fresh source at threshold 2: exactly two fail and three are
  refused, on Redis, Postgres, Mongo and Firestore. The Redis leg's pool has five connections, and
  a ten-wide burst failed on pool exhaustion instead of the counter's answers.
- **Evidence:** the four integration counter conformance files. A count taken after the check
  fails the battery check on the mock leg and the in-process store.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-497 — The DST leg counts failed checks from the History over one window per run

- **Touches:** §6's DST and row 27.
- **Built:** `test_authn_source_limit_dst.py` runs wrong-password logins from three addresses over a
  verifier that sleeps on the simulated clock. The oracle counts failed checks per source from the
  History, over a one-day window that spans the run, since the History does not carry the
  reservation's bucket. A second leg patches in a limiter that counts after the check and requires
  the oracle to fire.
- **Evidence:** both legs pass; counting after the check fails
  `test_no_source_gets_past_its_threshold`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-498 — TOTP's unpaired principal key is not tested again here

- **Touches:** §6, "TOTP still counts on the unpaired principal key".
- **Built:** nothing. Only the first-factor orchestrator receives the limiter and pair keys; the
  TOTP, recovery-code, MFA and reauthentication adapters receive neither, and their existing tests
  pin their keys.
- **Evidence:** `module.py` passes the limiter to `ConfigurableAuthn` alone.
- **Class:** `spec-gap`: P2 wraps those adapters and is the test's home.
- **Proposed row:** none.

## D-499 — A list that adds up to every address is refused, not only `/0`

- **Touches:** row 3 (`LOCKED`), "a list trusting every peer is refused". This implements it.
- **Built:** `TrustedProxies.parse` collapses the networks of each family and raises
  `source_trust_all_refused` when they cover every IPv4 or every IPv6 address, so
  `["0.0.0.0/1", "128.0.0.0/1"]` and `["::ffff:0.0.0.0/96"]` are refused as `0.0.0.0/0` is. The
  first build refused a single `/0` entry only.
- **Evidence:** `test_client_address.py::TestTrust::test_trusting_every_peer_is_refused`, whose
  three new cases failed before the change.
- **Class:** `discovery`, from an independent review.
- **Proposed row:** none; row 3 says it.

## D-500 — An IPv4-mapped `trusted_proxies` entry is read as its IPv4 network

- **Touches:** rows 3 and 6.
- **Built:** a peer `::ffff:10.0.0.5` is unmapped before the trust test, so an entry written in
  that form, as a dual-stack socket's logs show it, never matched: every client got the proxy's
  address, with no warning. `parse` now reads an entry inside `::ffff:0:0/96` as its IPv4 network.
- **Evidence:** `TestTrust::test_a_mapped_proxy_entry_trusts_the_proxy` (`::ffff:10.0.0.0/104` and
  `::ffff:10.0.0.5`), which failed before the change.
- **Class:** `discovery`, from an independent review.
- **Proposed row:** none.

## D-501 — A given-back attempt leaves no entry in the in-process store

- **Touches:** §9's in-process ceiling and row 15.
- **Built:** the private counter's `decr` deletes an entry it brings to zero. An attempt that is
  given back, a success or a refusal by a locked backstop, then holds no LRU slot, so a client
  rotating through fresh sources cannot evict the sources that failed without failing checks
  itself. §9's ceiling then counts failed checks, not attempts.
- **Evidence:** `test_authn_source_limit.py::TestSources::test_given_back_attempts_hold_no_slot_in_the_in_process_store`
  failed before the change.
- **Class:** `discovery`, from an independent review.
- **Proposed row:** none.

## D-502 — A familiar mark holds the instant it lapses

- **Touches:** row 22's `familiar_for`.
- **Built:** `mark_familiar` stores the instant the mark lapses, in epoch seconds, and
  `is_familiar` compares it with the clock. A counter that cannot expire keys, such as a Postgres
  counter table without `expires_at`, gets the mark without a `ttl`, so a mark that only counted
  as present would have kept its pair familiar forever. The `ttl` now only reclaims storage.
- **Evidence:** `test_authn_source_limit.py::TestPairKeys::test_familiarity_lapses_on_a_counter_that_cannot_expire_keys`
  failed before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-503 — A module with only a source limit registers the limiter

- **Touches:** §5.6, `SourceLimitDepKey` for apps.
- **Built:** `AuthnDepsModule(source_limit=...)` with no authn route used to return an empty
  registration before reaching the limiter. It now registers `SourceLimitDepKey` alone, so an app
  that limits only its own checks, such as a key unlock, can resolve it.
- **Evidence:** `test_source_limit_wiring.py::test_a_module_with_only_a_source_limit_registers_the_limiter`
  failed before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-562 — A refused attempt keeps its unit

- **Touches:** row 2 (`LOCKED`): "gives it back ... on a refusal (its own or the lockout's)"; §5.2
  "A success, a refusal ... give it back"; §5.3's round trips ("a refusal costs two writes").
- **Built:** `SourceLimiter.attempt` no longer returns the unit of an attempt it refuses: the
  refusal counts against the window like a failure. A lockout refusal, a success, an
  infrastructure error and a cancellation still give the unit back. Before, a refused attempt's
  return could still be in flight on a shared counter when an operator's `forget` cleared the
  source, land on the new count, and free a failed attempt there; a flood of refused attempts
  at that moment freed one per pending return, without limit. Now only checks in flight return
  anything, and at most `threshold` are in flight. The cost: a burst past the limit, honest or
  not, uses the rest of the window's budget, so the source stays refused until the window ends
  even if its checks in flight succeed. A refusal costs one write.
- **Evidence:** `tests/unit/test_forze/application/integrations/test_authn_source_limit.py::TestReservation::test_a_refusal_returning_nothing_cannot_undo_a_failure_after_a_reset`
  (the refusal sends no `decr`; a failure after `forget` still refuses the next attempt),
  `test_a_source_over_its_limit_is_refused_until_the_window_ends` (the count holds the refusal),
  `test_fifty_concurrent_wrong_passwords_reach_the_verifier_five_times` (50 units kept, both
  counters); all failed before the change.
- **Class:** `drift`, from a review of the PR: row 2 is `LOCKED`, and a reviewer showed that a
  refusal's give-back lets a reset admit failures without bound. The maintainer chose this
  option on 2026-12-04 over documenting the race or versioning each source's count (one more
  counter round trip a check).
- **Proposed row:** supersedes row 2's refusal clause, `LOCKED` — a check reserves its failure
  before it runs and gives it back on success, on the lockout's refusal, on a non-credential
  error and on cancellation; an attempt the source limit refuses keeps its unit. Settled by the
  maintainer, 2026-12-04.

## D-580 — A password checked outside a login counts on the login backstop

- **Touches:** §5.7 ("Second factors are untouched"; "a password after a passkey pairs and
  backstops the account's login keys"), row 22 (`OPEN`, the same clause), row 23 (first-factor
  keys pair; "without `source_limit`, or without an address, the keys are today's"), row 21
  (P2 consults the limiter in the MFA, reauthentication and password-change checks; unchanged
  here), row 1 (`LOCKED`, kept).
- **Built:** with `lockout` and `source_limit` set and a client address, every password check
  outside a login that shared the bare login keys with the login before this PR now checks and
  counts on `backstop_lockout_key` of each login the account accepts, under `login_backstop`,
  and a pass never resets them. That covers the current-password check of a password change,
  the password re-check of reauthentication, and a `password` second factor after a passkey.
  No familiar-pair skip applies, and none of them reserves anything from the limiter. The
  principal key, the ticket's key and every other factor are unchanged. Before, a login with an
  address counted only on its pair and the backstop while these checks still counted on the
  bare keys, so a session holder (or a passkey holder at the second factor) had extra password
  guesses per window beyond the backstop: the bare key's threshold for a password change, the
  principal key's for a re-check. Without an address or without `source_limit`, each check
  counts on the bare keys as before. The key choice lives in one helper,
  `login_backstops(lockout, limit, client_address, digests)`, exported from
  `forze.application.integrations.authn`; it reads the address only when there is something to
  backstop. `PasswordLifecycleAdapter`, `ReauthenticationAdapter`, `MfaAdapter`,
  `MockPasswordLifecyclePort` and `MockReauthenticationPort` gain `source_limit` and
  `client_address`; every factory passes the module's one limiter and the address reader the
  login uses. The mock has no MFA port. The once-per-process no-address warning now says the
  check runs as without a source limit, not only a login. Docs: the adapters' docstrings,
  `AuthnDepsModule.source_limit` and `reauthentication`, `integrations/authn.md` (Lockout for
  reauthentication, Lockout for MFA, Which logins to name, Limits per source), `identity.md`
  (Lockout).
- **Evidence:** `tests/unit/test_forze_identity/authn/test_source_limit_wiring.py`. Password
  change and reauthentication run on the identity plane and the mock; the MFA tests run on the
  identity plane. For each check: `test_failed_logins_from_many_sources_lock_…` and
  `test_wrong_…_count_toward_the_login_backstop` failed before the change (on both planes where
  the mock has the check); `test_a_passed_…_never_resets_the_backstop` and
  `test_without_an_address_…_counts_as_before` (the same counter keys and values as with
  `lockout` alone) pin the rest, and
  `test_a_failing_knowledge_factor_counts_toward_the_login_backstop` pins the path where a
  knowledge factor that errors is counted as a wrong password. Sabotage, 28 distinct breaks in all,
  each failed at least one test: in each adapter (bare keys; a backstop reset on a pass; the
  address ignored; a failure, or for re-checks a knowledge error, not counted on the backstop;
  the backstop not checked), in the helper, and in each factory (no address reader). The
  knowledge-error test was added after the first sabotage round left that path untested.
- **Class:** `discovery`, from a review of the PR, which flagged the password change; the same
  class was then found in reauthentication and the MFA password factor. The RFC named no keys
  for these checks in P1 and the docs said they counted "as before", which left them on bare
  keys that logins with an address no longer share. The backstop was chosen over having a login
  check the bare keys too, which would bring back the login-wide lock pair keys exist to
  avoid. Row 22 says a password after a passkey "pairs and backstops" the login keys; this
  backstops them and does not pair them, and the ticket still carries the passkey's bare key
  (already noted as P2's to move).
- **Proposed row:** new, `ASSUMED` — with `lockout` and `source_limit` set and a client
  address, a password checked outside a login (the current password of a password change, a
  reauthentication, a `password` second factor) checks and counts on the backstop key of each
  login the account accepts, under `login_backstop`, in place of their bare keys; a pass never
  resets it and no source is familiar there. Principal and ticket keys are unchanged. Without
  an address or without `source_limit`, the bare keys as today (row 1). Consulting the limiter
  itself stays in P2 (row 21).

---
