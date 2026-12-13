# Unit 47 · RFC 0086 P6 — passkeys through the kit and the multi-factor login

Branch `feat/authn-passkey-ops`, PR #1018. The maintainer accepted the six proposed rows on
2026-12-02, after the first review round; each is appended to RFC 0086 as rows 75 to 80.

- §5.8's `mfa` from a passkey that verified its user held as written: it is recorded at login
  and on a re-check even with `passkey_uv_satisfies_mfa=False`, which only stops a passkey
  from completing a login alone.
- Two verifications racing on one enrolment ticket, each with its own registration, can both
  store a passkey while only one gets tokens; row 74's per-principal lock would close it.

**Drift count: 0.** Six entries, D-428 to D-433: one `discovery`, five `spec-gap`.

## D-428 — A passkey login's ticket counts on the passkey's key

- **Touches:** row 68's "a first factor with no login string keys its ticket by the principal
  key", §5.6's ticket for a passkey first factor; row 54.
- **Built:** `webauthn_login_finish` hands `mfa.begin` the passkey's own lockout key, as
  `password_login` hands it the login's. Second-factor failures then lock that passkey's login,
  and the step completing the login resets it, as under `off`.
- **Evidence:** handing the ticket the principal key instead is caught.
- **Class:** `spec-gap`: §5.6 predates row 54's key for passkeys.
- **Action:** accepted by the maintainer, 2026-12-02; row 75.

## D-429 — Registering and revoking a passkey need a recent factor check

- **Touches:** §5.8's table, which guards the passkey registration and revocation with
  `AuthnRequired` alone.
- **Found:** a passkey logs in alone, so a stolen session registering its own keeps the account
  past every session revocation. In review, a registration begun just inside the window could
  still store its passkey after the window lapsed.
- **Built:** `webauthn_register_begin`, `webauthn_register_finish` and
  `revoke_webauthn_credential` also run `RecentAuthRequired(max_age=recheck_window)` as each
  starts, so the window can end only during a finish's own run.
- **Evidence:** removing the check from any of the three is caught.
- **Class:** `discovery`.
- **Action:** accepted by the maintainer, 2026-12-02; row 76.

## D-430 — A passkey check after a first factor is bound to what began it

- **Touches:** §5.6's "a passkey assertion against a ceremony bound to this ticket", §5.8's
  "a `webauthn_assertion` ceremony bound to the principal".
- **Built:** the ceremony stores the principal's active credential ids and a binding,
  `mfa:<ticket row id>` or `reauthenticate:<session id>`, and is consumed before the binding is
  compared. A principal with no active passkey gets `factor_unavailable`; a re-check begun
  without a session is refused. A registration begun for an enrolment ticket carries the
  ticket's binding, and one begun on the self-service route carries none.
- **Evidence:** the bound-check scenario runs on the mock, Postgres and Mongo; dropping the
  binding, or letting a registration complete an ordinary ticket, is caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 77.

## D-431 — A password after a passkey counts on the account's login keys

- **Touches:** §5.6's lockout paragraph; row 45.
- **Built:** a locked `login_digest` of the account's username or email refuses a password on
  a ticket before it is checked, a wrong one counts on them, and the completing step resets
  them, as a re-check does.
- **Evidence:** dropping the login keys is caught, and a locked login refuses even the right
  password.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 78.

## D-432 — The shapes of passkeys in the multi-factor login

- **Touches:** rows 63 and 64; row 43's `mfa_factor_unavailable`.
- **Built:** `AuthnMfaChallengeDTO` on a route offering `webauthn`, `AuthnTotpEnrolmentDTO`
  elsewhere; `password`, `ceremony_id` and `credential` on `mfa_verify`, the last two on
  `reauthenticate`; an `attestationObject` marks a registration, and the ticket decides which
  kind it accepts. In review, a blank secret on `reauthenticate` became malformed as on
  `mfa_verify`, and the rename's `label` became required, so an omitted one changes nothing.
  `mfa_factor_unavailable` is a `precondition` (400).
- **Evidence:** the route tests pin each body; the blank and label sabotages are caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 79.

## D-433 — P6 is breaking for port implementers

- **Touches:** §5.10's P6 row, which names only the new routes.
- **Built:** `ReauthenticationPort` gains `begin_reauthentication`, `FactorCredentials` gains
  `WebAuthnAssertionCredentials`, and `MfaPort.challenge` and `verify` widen to passkey
  ceremonies and registrations. The changelog carries the **Breaking** note.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 80.

## Decision-row outcomes — 2026-12-02 (RFC 0086 P6)

The maintainer accepted every row proposed by Unit 47; rows 76, 77 and 79 carry what the first
review round added.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 75 | Accepted | `ASSUMED` | A passkey login's ticket counts on the passkey's key | D-428 |
| 0086 | 76 | Accepted | `ASSUMED` | Registering and revoking a passkey need a recent factor check | D-429 |
| 0086 | 77 | Accepted | `ASSUMED` | A passkey check after a first factor is bound to what began it | D-430 |
| 0086 | 78 | Accepted | `ASSUMED` | A password after a passkey counts on the account's login keys | D-431 |
| 0086 | 79 | Accepted | `ASSUMED` | The shapes of passkeys in the multi-factor login | D-432 |
| 0086 | 80 | Accepted | `ASSUMED` | P6 is breaking for port implementers | D-433 |

---
