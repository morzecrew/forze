# Unit 49 · RFC 0086 follow-up — the principal lock (#1025)

Branch `fix/authn-principal-serialization`, PR #1025, merged 2026-12-02. It fulfils row 74's
deferred atomic enforcement and closes the enrolment-ticket race left open by Unit 47. The
maintainer accepted the three proposed rows on 2026-12-02; they are appended to RFC 0086 as
rows 81 to 83.

**Drift count: 0.** Three entries, D-442 to D-444: one `discovery`, two `spec-gap`.

## D-442 — Creating a credential locks its principal's row

- **Touches:** row 74's "atomic enforcement waits for a per-principal lock".
- **Built:**
  - A passkey registration, and an API-key issue or rotation, read the principal's policy row
    with `require_authentication_allowed(..., for_update=True)` before they write.
  - A deactivation takes that row right after the password account, and before the API keys,
    TOTP and passkeys.
  - A session issue takes it before its caller's API key, to match.
  - The kit runs `webauthn_register_finish` and `issue_api_key` in a transaction on
    `tx_route`, so the lock lasts until the credential commits.
- **Limits:**
  - It serializes on Postgres at read committed, the default. Above that, the count reads the
    snapshot taken before the lock's wait.
  - Mongo and the mock store lock nothing, and neither do `eligibility="allow_all"`,
    `tx_route=None` or a custom gate that ignores `for_update`.
  - A passkey registered while enrolling in the multi-factor login is stored by `mfa_verify`
    before its transaction opens, so its lock lasts only its own statement.
- **Evidence:** `test_pg_principal_serialization.py`, 13 tests: two registrations stopping at
  the cap, and a passkey, an API-key issue or a rotation racing a deactivation, both ways
  round. Each fails without the change, except a rotation the deactivation waits for.
- **Class:** `discovery`: the per-principal lock row 74 waited for already existed, as the row
  a session issue locks.
- **Action:** accepted by the maintainer, 2026-12-02; row 81.

## D-443 — An enrolment ticket is spent right before its passkey is stored

- **Touches:** the race Unit 47 left open: two verifications on one enrolment ticket, each
  with its own registration, could both store a passkey.
- **Built:** the verification spends the ticket right before it stores the passkey. The spend
  is revision-checked, so the one that loses stores nothing, on every store. If the store
  fails after that, the ticket stays spent.
- **Evidence:** `test_one_enrolment_ticket_verified_twice_at_once_stores_one_passkey` in the
  passkey conformance battery fails on the mock, Postgres and Mongo without the change.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 82.

## D-444 — The kit checks a standalone passkey registration inside its transaction

- **Touches:** row 28's "each ceremony is consumed before verification", for
  `webauthn_register_finish`.
- **Built:** that route checks the response inside the kit's transaction, so a refused
  registration rolls back the ceremony's consumption, and the ceremony stays usable until it
  expires. With `tx_route=None` there is no transaction, and a refused registration spends its
  ceremony.
- **Limits:** a registration while enrolling in the multi-factor login is checked by
  `mfa_verify` before its transaction opens, as every factor is, so a refused one spends its
  ceremony.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 83.

## Decision-row outcomes — 2026-12-02 (RFC 0086 follow-up, #1025)

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 81 | Accepted | `ASSUMED` | Creating a credential locks its principal's row | D-442 |
| 0086 | 82 | Accepted | `ASSUMED` | An enrolment ticket is spent right before its passkey is stored | D-443 |
| 0086 | 83 | Accepted | `ASSUMED` | The kit checks a standalone passkey registration inside its transaction | D-444 |

---
