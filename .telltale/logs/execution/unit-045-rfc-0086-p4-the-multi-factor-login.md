# Unit 45 · RFC 0086 P4 — the multi-factor login

Branch `feat/authn-mfa-login`, cut from P3's branch. P4 in full for TOTP and recovery codes:
the ticket, `mfa_challenge` and `mfa_verify`, their routes, and the orchestrator's
`completes_login`; the passkey rules wait for P5 and P6. The maintainer accepted every
proposed row on 2026-12-01; each is appended to RFC 0086 as rows 62 to 70.

- §5.6's `mfa_verify` shape and sample body are departed from by D-417 and D-418.
- §5.6 steps 4, 7 and 9 are overridden by D-421, which a review of the RFC found.
- Rows 35, 42 and 43 (`ASSUMED`) are filled in or widened by D-419, D-420 and D-422.
- D-422 also adds the factor events that rows 51 and 59 left to P4.

**Drift count: 2.** Nine entries, D-415 to D-423: two `drift`, seven `spec-gap`.

## D-415 — The enrolment ticket confirms the TOTP enrolment it started

- **Touches:** §5.6's `mfa_challenge` and step 6.
- **Built:** `mfa_challenge` starts a TOTP enrolment for the ticket's principal, and its
  `enrolment_id` is that enrolment's own token. `MfaPort.verify` takes it as `enrolment_id=`,
  and `confirm_enrolment` confirms. A foreign, expired or missing enrolment fails like a wrong
  code. A wrong code counts on the ticket's key, and on the principal key through
  `confirm_enrolment`'s own lockout; a locked principal key answers `login_locked`.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 62.

## D-416 — `mfa_challenge` answers a TOTP enrolment only

- **Touches:** §5.6's `mfa_challenge`.
- **Built:** `challenge` returns a `TotpEnrolment`, and the operation reuses the TOTP
  enrolment body. The WebAuthn options join with P6.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 63.

## D-417 — The verify body names its factor by its field

- **Touches:** §5.6's `mfa_verify(ticket, factor, …)`.
- **Built:** the body takes `ticket` and exactly one of `totp_code` and `recovery_code`, plus
  `enrolment_id` on an enrolment ticket, as the reauthenticate body does, not a `factor` with a
  code. There is no `password` field, since no ticket lists `password` before P6.
- **Class:** `drift`.
- **Action:** accepted by the maintainer, 2026-12-01; row 64.

## D-418 — A pending login's body carries `access_token_type`

- **Touches:** §5.6's sample body.
- **Found:** the login response inherits `access_token_type`, which cannot be null, so
  `exclude_none` keeps it: a pending body shows `"access_token_type": "Bearer"` beside the four
  fields. There is no ticket `expires_at`.
- **Class:** `drift`.
- **Action:** accepted by the maintainer, 2026-12-01; row 65.

## D-419 — `factor_unavailable` is a 400

- **Touches:** row 42 (`ASSUMED`) and §5.6's refusal codes.
- **Built:** a `precondition` error, not `authorization`, which the non-disclosing posture
  could render as a 404 without its code. `mfa_ticket_invalid` and `invalid_credentials` are
  401, and `login_locked` 429.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 66.

## D-420 — An offered factor the route does not wire refuses construction

- **Touches:** row 43 (`ASSUMED`).
- **Found:** a policy offering `totp` or `recovery_code` on a route that wires neither would
  find no usable factor for anyone, and `optional` would let every login through on the
  password.
- **Built:** `MfaAdapter` raises `mfa_factor_unwired` when it is built; the module does not
  see specs, so it cannot refuse earlier.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 67.

## D-421 — Ticket failures count on the principal key, which no completion resets

- **Touches:** §5.6 steps 4, 7 and 9 and its lockout paragraph, and rows 45 and 53.
- **Found:** counting on the first factor's login key alone gave each login of an account its
  own budget, and a password re-check resets the login keys (row 45). A review of the RFC on
  #1014 raised the second; the first was found while building. With the principal key as the
  ticket's key, as for a first factor with no login string, a completed login reset the key
  row 53 says no success resets.
- **Built:** a ticket's failures count on its key and on the principal key, and both are
  checked before an attempt. A first factor with no login string keys its ticket by the
  principal key. A completed login resets the ticket's key only, and never the principal key,
  even when the two are one. A TOTP enrolment's confirmation counts on the principal key
  itself, so it adds only the ticket's key.
- **Evidence:** `test_failures_lock_the_principal_whichever_login_started_the_ticket` and
  `test_a_login_without_a_login_key_never_resets_the_principal_key`; the second fails with the
  reset restored.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 68.

## D-422 — The login's events, and the factor events P4 was to add

- **Touches:** row 35 (`ASSUMED`), and rows 51 and 59, which leave TOTP's enrolment and
  removal events and recovery-code generation's event to P4.
- **Built:**
  - a locked ticket key emits `LOGIN_LOCKED` with `details={"stage": "second_factor"}`, and
    `SECOND_FACTOR_REQUIRED` carries `factors` (comma-joined) and `enrol`;
  - TOTP's confirmation emits `FACTOR_ENROLLED` with `factor="totp"`, its disable and reset
    `FACTOR_REMOVED` with `revoked_by` (`owner` or `admin`), and recovery-code generation
    `RECOVERY_CODES_GENERATED` with `count`. A removal that finds nothing enrolled emits
    nothing. P4 adds the three kinds; P5 adds the first two as well, and whichever of P4 and
    P5 merges second keeps one definition.
- **Found:** the first build of P4 left these events out; a review of this log on #1014
  pointed at rows 51 and 59.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 69.

## D-423 — The passkey rules wait for P5 and P6

- **Touches:** §5.6's validation, the `mfa_factor_unavailable` backstop and `begin`.
- **Built:** none of them on this branch. The `required` validation with `webauthn` and
  `passkey_uv_satisfies_mfa=False` is subsumed, since `required` needs `totp` here.
  `passkey_uv_satisfies_mfa` exists and nothing reads it. `webauthn` as a factor, its ceremony
  in `mfa_challenge`, passkey enrolment and `password` after a passkey come with P6, and
  wiring the passkey login to `completes_login` falls to whichever of P4 and P5 merges second
  (row 40).
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 70.

## Decision-row outcomes — 2026-12-01 (RFC 0086 P2 to P5)

The maintainer accepted every row proposed by Units 43 to 45 as written. Rows 44 to 52 came
with Unit 43, rows 54 to 61 with Unit 44 and rows 62 to 70 with Unit 45; row 53 has its own
table above.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 44 | Accepted | `ASSUMED` | The per-principal lockout key is `principal_digest(id)`, a key space apart from the login's | D-397 |
| 0086 | 45 | Accepted | `ASSUMED` | A password re-check also counts on the account's logins | D-398 |
| 0086 | 46 | Accepted | `ASSUMED` | `forze_mock` gains a re-check port | D-399 |
| 0086 | 47 | Accepted | `ASSUMED` | `reauthentication_unavailable` is a 403, a reissue that loses its revision check answers `session_revoked`, and a locked re-check emits `LOGIN_LOCKED` | D-400 |
| 0086 | 48 | Accepted | `ASSUMED` | `recheck_window` lives on `MfaPolicy` | D-401 |
| 0086 | 49 | Accepted | `ASSUMED` | The second-factor specs are opt-in for the inventory | D-402 |
| 0086 | 50 | Accepted | `ASSUMED` | A missing keyring refuses through the registry's requirement | D-403 |
| 0086 | 51 | Accepted | `ASSUMED` | TOTP details: replay, the purge, the events P3 adds and the refusal codes | D-404 |
| 0086 | 52 | Accepted | `ASSUMED` | `SecondFactor` and `MfaPolicy` grow by phase | D-405 |
| 0086 | 54 | Accepted | `ASSUMED` | A passkey's lockout key is `sha256("lockout-webauthn:" + rawId)` | D-407 |
| 0086 | 55 | Accepted | `ASSUMED` | Flags and response shape are checked as registered | D-408 |
| 0086 | 56 | Accepted | `ASSUMED` | Startup also refuses three more relying-party settings | D-409 |
| 0086 | 57 | Accepted | `ASSUMED` | `webauthn_registration_failed` is a 400, and labels are bounded | D-410 |
| 0086 | 58 | Accepted | `ASSUMED` | After a stale counter write the re-read applies the counter rule again | D-411 |
| 0086 | 59 | Accepted | `ASSUMED` | The passkey adapters emit `FACTOR_ENROLLED` and `FACTOR_REMOVED` | D-412 |
| 0086 | 60 | Accepted | `ASSUMED` | Eligibility, re-registration and where the unique credential id is enforced | D-413 |
| 0086 | 61 | Accepted | `ASSUMED` | Hint decoys assume an exact login lookup | D-414 |
| 0086 | 62 | Accepted | `ASSUMED` | An enrolment ticket's `enrolment_id` is the TOTP enrolment's own token | D-415 |
| 0086 | 63 | Accepted | `ASSUMED` | Before P6, `mfa_challenge` answers a TOTP enrolment only | D-416 |
| 0086 | 64 | Accepted | `ASSUMED` | The verify body names its factor by its field | D-417 |
| 0086 | 65 | Accepted | `ASSUMED` | A pending login's body also carries `access_token_type` | D-418 |
| 0086 | 66 | Accepted | `ASSUMED` | `factor_unavailable` is a 400 | D-419 |
| 0086 | 67 | Accepted | `ASSUMED` | An offered factor the route does not wire refuses construction | D-420 |
| 0086 | 68 | Accepted | `ASSUMED` | A ticket's failures count on the principal key too, and no completed login resets it | D-421 |
| 0086 | 69 | Accepted | `ASSUMED` | The login's events, and the factor events P4 was to add | D-422 |
| 0086 | 70 | Accepted | `ASSUMED` | P4 ships no passkey rule | D-423 |

---
