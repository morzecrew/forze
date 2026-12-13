# Unit 65 · RFC 0095 P2 — the other credential checks (#1074)

Branch `feat/source-limits-p2`, PR #1074. §5.6's P2 paragraph: the current-password check of a
password change, reauthentication with any factor, the TOTP confirmation and MFA verification
each run inside the limiter's attempt, around their existing lockout gate, on the identity plane
and, for the password change and reauthentication, on the mock, which has no TOTP or MFA port.
D-580's "none of them reserves anything from the limiter" ends here, as row 21 planned. Row 22's
ticket key, `OPEN` and left to P2 by D-486, is settled by D-585. D-498's test, TOTP still
counting on the unpaired principal key, lands here for the TOTP confirmation, a code re-check
and a code second factor. No `LOCKED` row was departed from.

Known limits, not built: a ticket's pair is fixed when it is begun, so a verification from
another address reserves from its own source but counts the lockout on the pair of the source
that passed the first factor. Wrong second factors count toward no backstop, as row 22 has it.
A `TotpAdapter`, `ReauthenticationAdapter`, `PasswordLifecycleAdapter` or `MfaAdapter` built by
hand with a limiter and no `client_address` limits nothing, as the orchestrator does (Unit 59).

**Drift count: 0.** Six entries, D-585 to D-590: three `spec-gap`, three `discovery`.

## D-585 — A ticket counts on its login's pair, in a field of its own, and the completing step resets and marks it

- **Touches:** row 22 (`OPEN`), §5.7 "MFA tickets", D-486 (superseded), RFC 0086 rows 68 and 75.
- **Built:** when `MfaAdapter.begin` runs with `lockout`, `source_limit`, a `lockout_key` and a
  client address, the ticket stores `pair_key`, `pair_lockout_key(lockout_key, source)`, beside
  its bare `lockout_key`, and no backstop key. Verification gates and counts on the pair, the
  principal key and the keys a password factor adds, so wrong second factors lock that login
  from that source, as wrong first factors from it would (RFC 0086 row 68). The step completing
  the login, in `verify` or inside `begin` when nothing further is asked, resets the pair and
  marks it familiar for `familiar_for` (row 75). The orchestrator on a route with a multi-factor
  policy (`completes_login=False`) no longer resets or marks the pair when the first factor
  passes, which D-486 did in the meantime. Events still carry the bare `lockout_key` as
  `login_digest`, `LOGIN_LOCKED` included. A ticket without `pair_key`, begun without an address
  or a limiter or before an upgrade, counts on the bare key as before.
- **Evidence:** `test_source_limit_wiring.py::test_wrong_second_factors_lock_the_login_from_their_source_alone`,
  `::test_the_completing_step_resets_the_ticket_pair_and_marks_it_familiar`,
  `::test_a_passed_first_factor_leaves_the_ticket_pair_to_the_completing_step` and
  `::test_a_login_completed_at_begin_resets_its_pair_and_marks_it_familiar`, red before the
  change; `test_authn_source_limit.py::TestPairKeys::test_mfa_first_factor_leaves_its_pair_to_the_completing_step`
  replaces D-486's test. Sabotage: the ticket counting on the bare key, completion leaving the
  pair unreset, completion marking nothing, a login completed in `begin` ignoring the pair, and
  the orchestrator marking at the first factor each failed one to three tests.
- **Class:** `spec-gap`: row 22 puts the pair in the ticket's existing first-factor field, which
  the events also read as `login_digest`; storing it there would have changed what a
  multi-factor login's `LOGIN_FAILED` and `LOGIN_LOCKED` carry, and their key would no longer
  match the same login's single-step events.
- **Proposed row:** replaces row 22's MFA clause, `ASSUMED` — an MFA ticket begun with
  `lockout`, `source_limit` and an address carries the first factor's pair key in `pair_key`,
  beside its bare `lockout_key`, and no backstop key. Second factors gate and count on the pair
  and the principal key; events carry the bare key. The step completing the login resets the
  pair and marks it familiar; a passed first factor under a multi-factor policy resets and marks
  nothing. A ticket without `pair_key` counts on the bare key.

## D-586 — A knowledge-factor error the lockout counts keeps its unit

- **Touches:** row 14 (`ASSUMED`), row 2 (`LOCKED`, kept).
- **Built:** every wrapped check calls `attempt.fail()` exactly where its lockout records a
  failure. For a password that is an `authentication`-kind error, as row 14 says. Reauthentication's
  password re-check and the password second factor check through `verify_knowledge`, which also
  counts an error that is neither `authentication` nor an outage (`infrastructure`, `timeout`)
  as a wrong secret, since an app's verifier may let a wrong secret escape as an exception. That
  error keeps its unit too. An outage gives it back.
- **Evidence:** `test_source_limit_wiring.py::test_a_knowledge_factor_error_counted_as_a_wrong_password_keeps_its_unit`
  (red before the change) and `::test_a_knowledge_factor_outage_gives_the_unit_back`, each for
  reauthentication and the password second factor. Removing `fail()` from either adapter's
  counting path failed seven tests.
- **Class:** `spec-gap`: row 14 names the kind and cites the lockout's rule as its reason; for
  a knowledge factor the lockout's rule is wider. Giving the unit back there would let one
  source call a verifier that throws on wrong secrets without limit while the account's lockout
  fills. Row 2 gives the unit back on a non-credential error; the knowledge factor's contract
  treats this error as a possible wrong secret, so it is read as a credential failure here. If
  the maintainer reads it as a non-credential error, the counting path needs one flag.
- **Proposed row:** amends row 14, `ASSUMED` — a check calls `fail()` exactly where its lockout
  counts a failure: an `authentication`-kind error, and for a knowledge factor any error but an
  outage; anything else gives the reservation back. Accepted by the maintainer on 2026-12-05 as RFC 0095 row 30.

## D-587 — `SOURCE_LIMITED` from a check beyond the login names its stage and principal

- **Touches:** row 19 (`ASSUMED`), D-489.
- **Built:** a refused P2 check emits `SOURCE_LIMITED` with `details["stage"]`
  (`password_change`, `reauthenticate`, `totp_confirmation` or `second_factor`) beside
  `details["source"]`, the `principal_id` of the caller, and a `login_digest` where the check
  has a lockout key of its own: the principal digest for reauthentication and the TOTP
  confirmation, the ticket's bare first-factor key for a second factor. The stages match the
  `stage` these checks' `LOGIN_FAILED` events already carry.
- **Evidence:** `test_source_limit_wiring.py::test_a_refused_check_emits_source_limited`, for
  every check and plane; with the helper emitting nothing, nine tests failed.
- **Class:** `spec-gap`: row 19 names the `source` detail only, and a login has no stage.
- **Proposed row:** none.

## D-588 — Each check's attempt starts after the lookups that check no credential

- **Touches:** row 13 (`ASSUMED`, kept), §5.6 "before any account work".
- **Built:** in every check the order is the source, then the lockout gate, then the check.
  The password change looks up the account and checks its eligibility first, so a principal
  without a password account is refused as before and reserves nothing. MFA verification loads
  the ticket first, so an unknown or spent ticket is refused without reserving, and the ticket
  names the principal and key the event carries. Reauthentication and the TOTP confirmation
  start the attempt first. `MfaPort.begin`, `challenge`, `begin_reauthentication` and
  `begin_enrolment` check no credential and are not wrapped. A TOTP enrolment completed as a
  second factor confirms through `complete_enrolment`, inside the verification's attempt, so it
  reserves once.
- **Evidence:** `test_source_limit_wiring.py::test_a_source_over_its_limit_is_refused_before_the_lockout_and_the_check`
  (no lockout key read, the credential unchecked) and
  `::test_a_lockout_refusal_gives_the_unit_back`, which records one unit held at each gate read,
  for every check and plane. Moving the TOTP confirmation's gate ahead of the attempt failed
  three tests.
- **Class:** `discovery`: §5.6's "before any account work" is written for a login, where the
  caller is unknown; in these checks the caller is the principal, and the lookups before the
  attempt read no lockout counter and disclose nothing to it.
- **Proposed row:** none.

## D-589 — The checks share one helper, and three names join the public exports

- **Touches:** §5.6, row 18.
- **Built:** `source_attempt(limit, client_address, events, *, principal_id, login_digest,
  details)` in `forze.application.integrations.authn`: an async context manager that admits
  everything without a limiter, reads the address per call, enters the limiter's attempt, and
  emits `SOURCE_LIMITED` when a source with an address is refused. The orchestrator's private
  copy now uses it. `pair_lockout_key` and `mark_familiar` are exported beside it, because the
  MFA adapter outside that package needs both. `TotpAdapter` gains `source_limit` and
  `client_address`; `ConfigurableTotpLifecycle` and `AuthnDepsModule` pass the module's one
  limiter and the address reader the logins use.
- **Evidence:** the orchestrator's source-limit tests (`test_authn_source_limit.py`, 36) pass on
  the helper; removing the source limit from the TOTP factory or from the module's TOTP routes
  failed five tests each.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-590 — A passed check's lockout bookkeeping never undoes the check

- **Touches:** §5.7 "Success" and "MFA tickets", row 16 (`ASSUMED`, kept: a counter error at
  the gate still refuses), RFC 0086 row 75.
- **Built:** `settle_success(check)`, exported from `forze.application.integrations.authn`,
  wraps the bookkeeping a passed check runs: an `infrastructure` or `timeout` error is logged
  as one warning and swallowed, so the check stands and its keys keep their failures until
  their window ends; any other error propagates. Three paths use it:
  - `MfaAdapter._complete` resets the ticket's key or pair and marks the pair familiar after
    the ticket is spent and the factor used: a TOTP step, a recovery code, a TOTP credential or
    a passkey stored at enrolment. The reset predates this PR, and the familiar mark made it two
    writes. Before, an outage there raised in place of the login, and neither the ticket nor
    the factor could be presented again. `begin`'s immediate completion shares the method.
  - `MockPasswordLifecyclePort.change_password` reset its keys after it stored the new
    password.
  - `PasswordLifecycleAdapter.change_password` resets before it commits, so a retry worked
    there. It uses the helper too, so both planes answer an outage the same way.

  Left as it was, because a retry works:
  - Reauthentication's password re-check spends nothing before its reset.
  - Its TOTP and passkey re-checks spend the code's step or the ceremony, but run no success
    bookkeeping. A recovery code is refused and never spent.
  - The TOTP confirmation stores its credential and runs no success bookkeeping.
  - The login orchestrator's single-factor success spends nothing a retry needs: a password
    login can be repeated, and a passkey login is one new ceremony away.
- **Evidence:** the tests below failed before the fix, seven cases in all:
  - `test_mfa_adapter.py::TestCompletionOutage::test_an_outage_resetting_the_keys_still_completes_the_login`
    (TOTP, recovery code, TOTP enrolment);
  - `test_passkey_factors.py::test_an_outage_resetting_the_keys_still_completes_a_passkey_enrolment`;
  - `test_source_limit_wiring.py::test_an_outage_resetting_the_keys_still_changes_the_password`
    (identity and mock);
  - `::test_an_outage_marking_the_pair_familiar_still_completes_the_login`.

  Guards that passed before the fix: `::test_any_other_error_resetting_the_keys_propagates`
  (identity and mock) and its MFA twin. Sabotage: the helper swallowing nothing, swallowing
  every error or logging nothing, and each of the four writes moved outside it, failed one to
  seven tests each.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** new, `ASSUMED` — a passed check's lockout bookkeeping (key resets, the
  familiar mark) is best-effort: an `infrastructure` or `timeout` error is logged once and the
  check stands; any other error propagates. A counter that is down still refuses at the gate.

---
