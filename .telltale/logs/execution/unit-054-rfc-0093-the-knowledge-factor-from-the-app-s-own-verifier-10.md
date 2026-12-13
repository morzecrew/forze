# Unit 54 · RFC 0093 — the knowledge factor from the app's own verifier (#1061)

Branch `feat/knowledge-factor`, PR #1061. The RFC in full, in one PR: §5.1–§5.5, the tests in §6
and the docs in §7. Row 17 was `OPEN` and is settled here. No `LOCKED` row was departed from; one
entry reads row 9 where the row does not name Python's exception hierarchy.

**Drift count: 2**, both cosmetic: a refusal's wording and a test's file. Seven entries, D-455 to
D-461: two `discovery`, three `spec-gap`, two `drift`.

## D-455 — The default adapter reads the account twice, and is exported

- **Touches:** row 17 (`OPEN`).
- **Built:** `PasswordAccountKnowledgeFactor.logins` and `.verify` each read the active account,
  as §5.2 describes. The adapter is exported from `forze_identity.authn.adapters`; its
  configurable factory is not.
- **Evidence:** a default Argon2id verify (`PasswordConfig()`) measured 28 ms at the minimum of 5,
  31.6 ms at the median, so one more indexed read by `principal_id` buys nothing measurable to
  remove. The changelog's migration for direct constructors names the adapter, and the docs
  recipe points an app at it to wrap during a migration, so it has to be exported.
- **Class:** `discovery`: the row left both to implementation.
- **Proposed row:** `ASSUMED` — **The default reads the account in `logins` and again in
  `verify`**, one indexed read beside a ~30 ms Argon2 verify, and `PasswordAccountKnowledgeFactor`
  is exported, since the migration names it; its factory is not. Supersedes row 17. Awaiting the
  maintainer.

## D-456 — "Any other exception" is any `Exception`; a cancellation propagates uncounted

- **Touches:** row 9 (`LOCKED`). A reading of the row, not a departure from it.
- **Built:** `verify_knowledge`, shared by both adapters, classifies a `CoreException` by kind and
  then catches `Exception`. A `BaseException` that is not an `Exception`, such as
  `asyncio.CancelledError`, propagates without a count or `LOGIN_FAILED`. A cancelled check sends
  the caller no answer, so it is no oracle, and counting it would lock users out whenever a client
  disconnects mid-check. In the multi-factor login the ticket's attempt is claimed before the
  check, so a cancellation still spends it.
- **Evidence:** `test_a_cancelled_check_propagates_uncounted` fails if the catch widens to
  `BaseException`; the counted cases are pinned by
  `test_an_unclassified_error_from_the_check_is_counted_then_raised_as_it_is` and, in the
  multi-factor login, `test_a_failed_check_counts_on_every_key_of_the_ticket`.
- **Class:** `spec-gap`: the row says "any other exception" without naming the hierarchy.
- **Proposed row:** `LOCKED` — **Row 9's "any other exception" is any `Exception`**; a
  `BaseException` that is not one, a cancellation, propagates uncounted, since no answer reaches
  the caller. Narrows row 9. Awaiting the maintainer.

## D-457 — The password factor is classified by kind, outside the code-matching handler

- **Touches:** row 9 and §5.3, which has `_check` call `knowledge.verify` inside the existing
  handler.
- **Built:** `MfaAdapter.verify` sends a `PasswordFactor` to `_check_password`, which classifies
  through `verify_knowledge`. The handler matching `_WRONG_FACTOR_CODES` stays for TOTP, recovery
  codes and passkeys. Because that handler matches on `error.code`, it would have counted an
  `infrastructure` error carrying `code="invalid_credentials"`, and counted an unclassified error
  carrying that code twice.
- **Evidence:** `test_an_outage_of_the_apps_store_counts_nothing` and
  `test_a_failed_check_counts_on_every_key_of_the_ticket`, which asserts the exact list of failed
  keys and so fails on a double count.
- **Class:** `discovery`: the handler keys on codes, row 9 on kinds.
- **Proposed row:** none; this implements row 9.

## D-458 — Errors from `enrolled` and `logins` propagate uncounted

- **Touches:** nothing in the table covers this; row 9 governs `verify` only.
- **Built:** both adapters await `enrolled` and `logins` without catching: the error reaches the
  caller, nothing is counted and no event is emitted. No guess has been evaluated when these run,
  and counting would need the keys `logins` failed to return. In the multi-factor login, `logins`
  is read before admission, where the account was read before, so its failure spends no attempt.
- **Evidence:** by construction; no dedicated test.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **`enrolled` and `logins` are not checks**: an error from either
  propagates uncounted, with no event, and in the multi-factor login spends no attempt. Awaiting
  the maintainer.

## D-459 — Blank logins are dropped by the caller as well as by the default

- **Touches:** rows 7 and 8 (`ASSUMED`).
- **Built:** both adapters skip a blank entry of `logins()` before `login_digest`, as the code
  before skipped a blank username or email; the default returns only non-blank logins. A custom
  adapter returning `""` would otherwise charge `login_digest("")`, one key shared by every
  principal whose adapter has that bug.
- **Evidence:** by construction; no dedicated test.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **A check counts on the key of each non-blank login `logins`
  returns.** Narrows row 7. Awaiting the maintainer.

## D-460 — The default factory's refusal names the remedy

- **Touches:** §5.5, "raises `internal` without `kernel.password`, as the adapter's factory does
  today".
- **Built:** still `internal`; the message now reads "The password account knowledge factor
  requires kernel.password; or give the route a knowledge_factors entry", and the module-level
  check adds "(a reauthentication route with a knowledge_factors entry does not)".
- **Evidence:** `test_the_factory_refuses_to_build_without_a_password_service`.
- **Class:** `drift`: the wording changed, the behaviour did not.
- **Proposed row:** none.

## D-461 — The passkey-then-password end-to-end test sits with the passkey tests

- **Touches:** §6, which names `test_authn_mfa_login.py`.
- **Built:** `test_the_apps_own_secret_completes_a_passkey_login_without_a_password_account` is in
  `test_authn_passkeys.py`, which holds the passkey ceremony helpers. The family-rule test is in
  `test_authn_mfa_login.py`.
- **Evidence:** both pass; dropping the module's override hand-off fails the passkey test.
- **Class:** `drift`: placement only.

---
