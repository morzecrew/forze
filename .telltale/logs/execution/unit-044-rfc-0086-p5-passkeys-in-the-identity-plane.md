# Unit 44 · RFC 0086 P5 — passkeys in the identity plane

Branch `feat/authn-webauthn`, cut from P3's branch. P5 in full: the WebAuthn contracts, the
`fido2` verifier and ceremonies over its parsers alone, the credential store and the software
authenticator; P6's operations and routes are not in it. The maintainer accepted every
proposed row on 2026-12-01; each is appended to RFC 0086 as rows 54 to 61.

- Rows 27, 31, 33, 34 and 38 (`ASSUMED`) hold.
- §5.7's lockout key is departed from by D-407, as row 44 foresaw.
- Rows 3, 28, 29, 30, 32 and 35 (`ASSUMED`) are filled in by D-408 to D-414.

**Drift count: 1.** Eight entries, D-407 to D-414: one `drift`, seven `spec-gap`.

## D-407 — The passkey lockout key keeps its own namespace and its case

- **Touches:** §5.7, which keys a passkey's lockout as `login_digest("webauthn:" + rawId)`,
  and row 44.
- **Found:** besides the collision row 44 records, `login_digest` lowercases its input, and
  base64url credential ids differ by case, so two credentials could share one key.
- **Built:** `sha256("lockout-webauthn:" + rawId)`, case kept.
- **Evidence:** the orchestrator sabotage that keys a passkey by the login digest is caught.
- **Class:** `drift`.
- **Action:** accepted by the maintainer, 2026-12-01; row 54.

## D-408 — The flags and the response shape are checked as registered

- **Touches:** rows 3 and 28 (`ASSUMED`) and the §5.7 check order.
- **Found and built:**
  - `hwk` or `swk` comes from the backup-eligible flag stored at registration; an assertion
    whose eligible flag differs from it is refused, and so is a backed-up flag without the
    eligible one (W3C WebAuthn Level 3 §7.2);
  - `crossOrigin: true` is refused as part of the origin step;
  - `id` must equal `rawId`, every binary field must be canonical unpadded base64url, and
    `rawId` is capped at 1,023 bytes on assertions as on registrations; the shape is read
    after the ceremony is consumed.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 55.

## D-409 — Three more relying-party settings refuse startup

- **Touches:** row 30 (`ASSUMED`) and the §5.7 config table.
- **Built:** `rp_id` must be a lowercase host name; an origin carrying its scheme's default
  port, or port 0, is refused, since a browser never sends one; a bare string as `origins` is
  refused rather than read as a sequence of characters.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 56.

## D-410 — Registration refusals are a 400, and labels are bounded

- **Touches:** §5.7, which names no kind for a failed registration.
- **Built:** `webauthn_registration_failed` is a `validation` error (400): a 401 would read as
  the session ending, which a failed registration says nothing about. Labels are capped at 256
  characters (`webauthn_label_invalid`).
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 57.

## D-411 — The counter rule runs again after a stale write

- **Touches:** row 29 (`ASSUMED`) and §5.7 step 10.
- **Found:** a login that loses the revision check on the counter write re-reads the row; the
  RFC did not say what the re-read decides.
- **Built:** the re-read applies the counter rule again, so a lower count is never written.
  The loser of a benign race can be refused and reported as a regression, the safe direction.
- **Evidence:** both race orders are tested; the sabotage that drops the re-read's rule is
  caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 58.

## D-412 — The adapters emit the factor events

- **Touches:** row 35 (`ASSUMED`).
- **Built:** `FACTOR_ENROLLED` and `FACTOR_REMOVED` are emitted by the passkey adapters, at
  registration finish and at revoke, so every caller gets them; P6's operations must not emit
  them a second time. TOTP does not emit them yet; it joins when P4 lands the other events.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 59.

## D-413 — Eligibility, re-registration and the unique id

- **Touches:** §5.7 and §6.
- **Built:**
  - a valid assertion from an ineligible principal gets the eligibility gate's own error, as a
    password does; with the deactivation cascade on (the default), a deactivated principal's
    passkeys are inactive and get the uniform error, which is what §6 asks for;
  - `excludeCredentials` lists only active passkeys, so a device whose passkey was revoked can
    register again;
  - the unique `credential_id` is declared in `required_indexes`, as P3's tables are:
    Postgres enforces it and checks it at startup, Mongo and the mock do not, and sequential
    duplicates are refused on every store by the pre-check.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 60.

## D-414 — Hint decoys assume an exact login lookup

- **Touches:** row 32 (`ASSUMED`).
- **Found:** decoys are keyed by the exact login string, as the RFC says. If an app's account
  lookup were case-insensitive, two spellings of one login would share the real ids but not
  the decoys, which singles the real ids out.
- **Built:** nothing changes in code: the shipped lookup is exact. The passkeys docs say that
  hints assume it.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 61.
