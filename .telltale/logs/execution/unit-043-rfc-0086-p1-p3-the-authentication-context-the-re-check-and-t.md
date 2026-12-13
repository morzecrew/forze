# Unit 43 · RFC 0086 P1–P3 — the authentication context, the re-check and TOTP

Branches `feat/authn-context-step-up` (P1), `feat/authn-reauthenticate` (P2) and
`feat/authn-totp-recovery-codes` (P3), built in parallel after #1003 merged. P1's refinements
were folded into the RFC during its review on #1003; what follows is what P2 and P3 found.
The maintainer accepted every proposed row on 2026-12-01; each is appended to RFC 0086 as
rows 44 to 52.

- Row 9 (`ASSUMED`) is departed from by D-397 and widened by D-398.
- Rows 10, 22, 23, 25, 34, 35, 37 and 41 (`ASSUMED`) are filled in by D-399 to D-405.
- Row 11 (`ASSUMED`) holds; D-405 records how its factor set grows by phase.

**Drift count: 1.** Ten entries, D-397 to D-406: one `drift`, nine `spec-gap`.

## D-397 — The per-principal lockout key leaves the login namespace

- **Touches:** row 9 (`ASSUMED`) and §5.3 step 1, which key the re-check lockout as
  `login_digest(f"principal:{id}")`; §5.7 keys WebAuthn the same way, as
  `login_digest("webauthn:" + rawId)`.
- **Found:** the password login counts failures under the login string as typed, including
  strings that name no account, by design, so unknown logins lock exactly like known ones.
  A key built with `login_digest` from a derived string therefore equals the key of a
  password login typed as that string: anyone who knows a principal's id could lock its
  re-checks and TOTP confirmations by failing logins as `principal:<id>`. P3's independent
  review found it, and P2 reached the same conclusion on its own.
- **Built:** `principal_digest(id)` = `sha256("lockout-principal:" + id)`, a key space of its
  own, used by the password re-check (P2) and TOTP confirmation (P3), and exported so later
  phases reuse it. P5 is building WebAuthn with a separately prefixed digest too.
- **Evidence:** P3's `test_password_logins_named_after_a_principal_do_not_lock_it`, red
  before the change with `login_locked`; P2's sabotage of the key prefix is caught.
- **Class:** `drift` — the RFC named the key, and building it as named would have been the
  defect.
- **Action:** accepted by the maintainer, 2026-12-01; row 44.

## D-398 — A password re-check also counts on the account's logins

- **Touches:** row 9 (`ASSUMED`): re-check failures count on a lockout key per principal.
- **Found:** with the per-principal key alone, a stolen session gets the re-check budget on
  top of the login's budget for guessing the same password: twice the guesses per window.
  #1004 closed the same gap for `change_password`, where the check now counts on every
  login the account accepts.
- **Built:** the password factor checks and records on the principal key and on
  `login_digest(username)` and `login_digest(email)` when the account is active; any locked
  key refuses, with `retry_at` the latest end; a success resets them all. A principal with no
  active password account keeps the principal key alone. The mock re-check port does the
  same over every login seeded for the principal.
- **Evidence:** eight tests red before the change (`DID NOT RAISE` on the shared-budget
  cases); ten mutations caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 45.

## D-399 — `forze_mock` gains a re-check port

- **Touches:** row 34 (`ASSUMED`): `forze_mock` gains only the context and `reissue_tokens`.
- **Found:** the mock-coverage gate requires every new dependency key to have a mock or a
  reasoned exemption, and without a mock re-check port a mock-backed app cannot register
  `reauthenticate` at all.
- **Built:** `MockReauthenticationPort`, registered by `MockDepsModule`. It runs without a
  lockout when the module configures none, and does not apply the acknowledgement refusal,
  as the mock's other ports do.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 46.

## D-400 — Four choices the re-check needed and the RFC left open

- **Touches:** rows 8, 9 and 35 (`ASSUMED`).
- **Found and built:**
  - `reauthentication_unavailable` is an `authorization` error (403), so a client that
    refreshes on every 401 does not loop on it;
  - a reissue that loses its revision-checked write to a concurrent refresh or revocation
    answers `session_revoked`;
  - a locked re-check also emits `LOGIN_LOCKED` with `stage="reauthenticate"`, as the
    password login does;
  - the request body is `{"password": ...}`, which P3 and P6 widen with optional fields
    without breaking a client.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 47.

## D-401 — `recheck_window` lives on `MfaPolicy`

- **Touches:** row 25 (`ASSUMED`) and §5.5, which put the re-check window for disabling TOTP
  and generating recovery codes on `TotpConfig`.
- **Found:** the kit attaches `RecentAuthRequired` to those operations, and `forze_kits`
  cannot import `forze_identity`, where `TotpConfig` lives.
- **Built:** `MfaPolicy(recheck_window=...)` on `AuthnSpec.mfa`, read by the kit.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 48.

## D-402 — The second-factor tables are opt-in for the inventory

- **Touches:** row 10 (`ASSUMED`): nothing new registers under the default policy.
- **Found:** a catalogued spec that no dependency binds fails assembly, so listing the three
  new specs in the default identity inventory would break every app on the default policy.
- **Built:** `SECOND_FACTOR_SPECS` and `spec_contributions(second_factors=True)`; the specs
  are not in `AUTHN_SPECS` or the default `identity_document_names()`.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 49.

## D-403 — A missing keyring refuses through the registry's requirement

- **Touches:** row 23 (`ASSUMED`): startup refuses TOTP without a keyring unless
  `acknowledge_plaintext=True`.
- **Found:** the registry already has a mechanism for a dependency that needs another one,
  with a refusal that names the remedy.
- **Built:** wiring TOTP declares the keyring as a requirement, so a missing one fails
  assembly with `dependency_requirement_unbound`, naming `acknowledge_plaintext`. The adapter
  itself raises `totp_keyring_missing` only when built directly without one. A second
  mechanism lost: two refusals for one omission would drift apart.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 50.

## D-404 — Seven TOTP details the RFC left open

- **Touches:** rows 22, 35, 37 and 41 (`ASSUMED`), and §5.5.
- **Found and built:**
  - a successful confirmation does not reset the principal lockout key, since one right code
    should not wipe a guessing run on another factor (row 41);
  - a code that matches two steps in the window spends the later one, or it would pass again
    at that step (row 22);
  - the purge is a module function, not a store method, so it needs no pepper (row 37);
  - P3 adds only `RECOVERY_CODE_USED`; the enrolment and generation events land with P4's
    others (row 35);
  - no `TotpVerifierDepKey`: one adapter implements both TOTP ports, and P2 and P4 build it
    inside `forze_identity`;
  - disabling or resetting with nothing enrolled answers 204, as a delete of nothing does;
  - the unnamed refusals are `totp_enrolment_invalid` (401: unknown, expired, used or
    another principal's enrolment), `totp_already_enrolled` (409), `totp_secret_unreadable`
    and `totp_lockout_missing`.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 51.

## D-405 — `SecondFactor` and `MfaPolicy` grow by phase

- **Touches:** rows 11 and 17 (`ASSUMED`), which describe the full policy.
- **Found:** each phase can only name what exists by then.
- **Built:** P3's `SecondFactor` is `totp` and `recovery_code`, and its `MfaPolicy` holds
  `factors` and `recheck_window`; P2's `reauthentication` flag joins it at merge. P4 adds
  `password` and the mode, P6 `webauthn`. Widening a literal and adding defaulted fields
  breaks nothing.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 52.


## D-406 — A right password leaves the shared principal count

- **Touches:** row 45 (`ASSUMED`, accepted 2026-12-01) and D-398, whose password re-check
  resets every key it counts on after a success, the principal key included; row 51's rule
  that a success on one factor does not clear another's guessing run; §9's "still bounded".
- **Found:** in review on #1008. TOTP re-checks count on the same principal key, so a holder
  of a session and the password could alternate a wrong code and a right password, and the
  count would start over each time: TOTP guessing without the principal lockout ever binding.
- **Built:** on the P2 branch (`feat/authn-reauthenticate`), a right password resets only the
  password's own login keys; the principal key, shared across factors, is never reset by a
  success and only expires with its window. The mock re-check port does the same.
- **Evidence:** `test_a_password_success_leaves_the_shared_principal_key` and, on both stacks,
  `test_a_right_recheck_keeps_the_principal_count`, red before the change; restoring the reset
  makes all three fail.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0086):** `ASSUMED` — a success resets only the keys of the factor that
  passed; the principal key, shared across factors, is never reset by a success and expires
  with its window, so §9's bound holds. Narrows row 45.
- **Action:** proposed; awaiting the maintainer.


## Decision-row outcomes — 2026-12-01 (RFC 0086)

The maintainer accepted D-406 as proposed, now RFC 0086 §11 row 53. It narrows row 45, which
stands as written.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 53 | Accepted | `ASSUMED` | A success resets only the keys of the factor that passed; the principal key, shared across factors, is never reset by a success and expires with its window | D-406 |

---
