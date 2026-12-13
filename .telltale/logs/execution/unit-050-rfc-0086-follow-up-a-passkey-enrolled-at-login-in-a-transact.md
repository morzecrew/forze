# Unit 50 · RFC 0086 follow-up — a passkey enrolled at login in a transaction (#1031)

Branch `fix/authn-mfa-enrolment-tx`, PR #1031. Rows 81 and 83, as #1025 left them, hold only on
`webauthn_register_finish`; this unit extends them to a registration at `mfa_verify`. The
maintainer accepted the proposed row on 2026-12-03; it is appended to RFC 0086 as row 84.

**Drift count: 0.** One entry, D-445: one `discovery`.

## D-445 — A passkey enrolled at login registers in the kit's transaction

- **Touches:** rows 81 and 83, narrowed to `webauthn_register_finish`, and row 82's "if the
  store then fails, the ticket stays spent".
- **Built:**
  - `MfaPort.verify` takes `registration_tx`, the scope a passkey registration on an enrolment
    ticket runs in, and `AuthnMfaVerify` passes its `tx_route` transaction.
  - The ceremony's consumption, the checks, the principal's row lock, the ticket's spend and
    the insert commit or roll back together.
  - The ticket's attempt is claimed before the scope opens, and a failure is counted after it
    closes, so neither rolls back.
- **Limits:** with `tx_route=None` a refused registration spends its ceremony, and a store
  failing after the spend leaves the ticket spent, as before.
- **Evidence:**
  - `run_refused_enrolment_registration_scenario` in the passkey conformance battery, on the
    mock and Postgres: refused inside the transaction, the ceremony stays usable and the right
    answer to it completes the login; without one, the refusal spends it.
  - `test_a_deactivation_waits_for_a_passkey_enrolled_at_login` in
    `test_pg_principal_serialization.py`.
  - `test_a_passkey_enrolled_at_login_is_checked_and_stored_inside_a_transaction` in the kit's
    passkey tests.
  - Each fails with the scope removed from the adapter.
- **Class:** `discovery`: found reviewing rows 81 and 83, which first claimed the transaction
  for every registration the kit runs.
- **Proposed row (`ASSUMED`):** a passkey enrolled at login registers in the kit's transaction
  too. `MfaPort.verify` takes `registration_tx`, which the kit sets to its `tx_route`
  transaction. The ceremony's consumption, the principal's row lock, the ticket's spend and the
  passkey commit or roll back together, and the ticket's attempt and a failure are counted
  outside it. So rows 81 and 83 hold at `mfa_verify` as on `webauthn_register_finish`, and
  there a store failing after the spend leaves the ticket live; row 82's spent ticket remains
  only under `tx_route=None`. It widens rows 81 and 83 and narrows row 82.
- **Action:** accepted by the maintainer, 2026-12-03; row 84.

## Decision-row outcomes — 2026-12-03 (RFC 0086 follow-up, #1031)

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 84 | Accepted | `ASSUMED` | A passkey enrolled at login registers in the kit's transaction too | D-445 |

---
