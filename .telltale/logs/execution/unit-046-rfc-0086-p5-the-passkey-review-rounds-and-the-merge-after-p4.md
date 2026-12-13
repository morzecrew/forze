# Unit 46 · RFC 0086 P5 — the passkey review rounds and the merge after P4

Branch `feat/authn-webauthn`, PR #1016, after three review rounds and a merge of `main` with
P4 (#1015) in it. The maintainer accepted the four proposed rows on 2026-12-01; each is
appended to RFC 0086 as rows 71 to 74.

- Rows 3 and 55 (`hwk` and `swk` by the backup-eligible flag), 60 (where the unique
  credential id is enforced) and §5.7's non-discoverable passkeys with hints off held under
  review as written.
- Row 40 holds: merged second, P5 keeps one `FACTOR_ENROLLED` and `FACTOR_REMOVED` for both
  factor kinds, and the passkey path honours `completes_login`, so under a mode other than
  `off` a passed passkey neither resets its lockout key nor emits `LOGIN_SUCCEEDED`. The
  UV-passkey shortcut in `begin` and the passkey login operation stay with P6 (row 70).

**Drift count: 0.** Four entries, D-424 to D-427: two `discovery`, two `spec-gap`.

## D-424 — The user handle is kept from the first passkey, else keyed

- **Touches:** row 33, §5.7's "The user handle is 32 random bytes per principal".
- **Found:** two ceremonies begun before the first passkey, an enrolment after revoking every
  passkey, or one after a pepper rotation minted a second random handle, so a revoked
  credential left on the authenticator sat beside the new one as a second account.
- **Built:** a registration reuses the handle of the principal's first passkey, revoked or
  not; a principal with none gets an HMAC of the relying party id and the principal id under
  the challenge pepper. A rotation strands every ceremony in flight, since one pepper finds
  them, but before the first passkey it changes the keyed handle, so a registration abandoned
  on the authenticator can stay beside the next.
- **Evidence:** the tests for racing ceremonies, a revocation and a rotation each fail when the
  handle is drawn at random or read from active passkeys only.
- **Class:** `discovery`.
- **Action:** accepted by the maintainer, 2026-12-01; row 71.

## D-425 — A response is held to its ceremony more strictly

- **Touches:** §5.7's assertion steps 3, 4 and 7, and its registration checks.
- **Found:** a padded spelling of the challenge decoded to the issued bytes; a `topOrigin`
  passed beside `crossOrigin: false`; a hinted ceremony accepted a credential its options never
  listed; an integer `authData` made the attestation parser allocate that many bytes; a public
  key no signature could be checked with was stored.
- **Built:** the challenge compared as issued, non-ASCII refused; `topOrigin` refused; the
  listed ids stored on a hinted ceremony and enforced; byte-string `authData` required before
  parsing; the key built before it is stored.
- **Evidence:** each check's sabotage is caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 72.

## D-426 — Startup refuses mistyped passkey settings and missing passkey documents

- **Touches:** rows 30 and 56, §5.7's configuration table.
- **Found:** a float count or length, an integer duration, `127.1` and a percent-escaped
  origin host all passed construction and failed later, or never matched a browser; wiring
  without the passkey documents passed the boot.
- **Built:** each is refused at construction, and the passkey factories declare their
  document ports.
- **Evidence:** each refusal's sabotage is caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 73.

## D-427 — Passkey lists read every page, and the cap can be overrun

- **Touches:** §5.7's "the principal must be under `max_credentials`" and the lifecycle list.
- **Found:** a list refused past 200 rows, which revoked passkeys reach; offset pages skipped a
  passkey revoked between them; simultaneous registrations pass the count together.
- **Built:** keyset pages by id with no cap; a hinted login lists only the oldest
  `max_credentials` real ids. The overrun is documented; atomic enforcement waits for a
  per-principal lock, which identity does not have.
- **Evidence:** the multi-page listing runs on the mock, Postgres and Mongo; offset paging's
  sabotage is caught.
- **Class:** `discovery`.
- **Action:** accepted by the maintainer, 2026-12-01; row 74.

## Decision-row outcomes — 2026-12-01 (RFC 0086 P5 review)

The maintainer accepted every row proposed by Unit 46 as written.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 71 | Accepted | `ASSUMED` | The user handle is the first passkey's, else keyed from the relying party and the principal | D-424 |
| 0086 | 72 | Accepted | `ASSUMED` | A response is held to its ceremony more strictly | D-425 |
| 0086 | 73 | Accepted | `ASSUMED` | Startup refuses mistyped passkey settings and missing passkey documents | D-426 |
| 0086 | 74 | Accepted | `ASSUMED` | Passkey lists read every page, and the cap can be overrun | D-427 |

---
