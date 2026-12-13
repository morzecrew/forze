# Unit 95 · RFC 0110 P3 — the strict presets judge the token floor (#1160)

Branch `feature/rfc0110-p3`, from `main` at `8a4ba0b2c`. The rest of §12's P3, after RFC 0100 P2
(#1143). Unit 77 (#1117) shipped §5.8's evidence and §5.1's floor check, the `key_256` property a
bearer record carries from 32 bytes. Unit 84 shipped the strict presets, whose `bearer_secret`,
`mac` and `password_hash` requirements judge those records (D-1250, D-1255), with tests for three
of row 2's four refusals. What was left of §6's "Floor and evidence (P3)":

- a strict preset holding a short configured length at `unknown`, tested against each preset
  rather than a policy written in the test, which D-934 used until the presets existed (D-1800);
- an enforcing preset refusing all four facts in production, by target alone (§6, "each as a
  finding naming keys only"), with F4's "Tenant and purpose" gate: one secret in the refresh and
  invite peppers is refused naming both components and no value;
- the two configurations a strict preset refuses on the way to it, pinned and documented (D-1801);
- a record of §5.8's issuer limitation, which Unit 77 left out and no code can carry (D-1803).

No `src/` change: each claim held when tested. No `CHANGELOG.md` line: tests and one docs
paragraph. Row 1, the only `OPEN` row, stays open: `MIN_TOKEN_BYTES` is 16, nothing is refused by
default, and `test_token_length_floor.py` and
`test_the_freeze_keeps_the_records_and_refuses_nothing_by_default` pass unchanged. No hot path is
touched, so nothing is measured.

Six deliberate breaks were each applied to the committed source, checked to have applied, run
against the new tests, and restored: `key_256` from 16 bytes; the presets' `bearer_secret` asking
no property; a verifier reporting `kid: set` whatever it holds; a pepper's id in its record's
component; a token's length in its record's component; recovery codes reporting a bearer record.
Each failed a new test or case. The new tests pin behaviour that already held, so none failed
before the branch.

**Drift count: 0.** Four entries, D-1800 to D-1803, all `spec-gap`.

## D-1800 — Under the shipped strict presets, a short token stays `unknown`

- **Touches:** row 23 (`ASSUMED`): "Until RFC 0100 lets a record state a property absent, a
  configured length under 32 bytes reads `unknown` (`no_suite`) under a `key_256` requirement,
  not `fail`"; §5.1's `fail`; RFC 0100 row 18 (`ASSUMED`): a shipped preset never changes;
  D-1250's `required_parameters`, which compare values exactly.
- **Found:** RFC 0100 P2 gave a requirement a way to read a parameter, not a record a way to
  state a property absent, and an exact comparison cannot say "at least 32". The presets'
  `bearer_secret` asks `key_256` alone. So row 23's condition is still unmet, and under
  `pq-standard/1`, `pq-high/1` and `pq-diverse/1` it stays unmet: a `fail` needs another
  requirement, which row 18 makes a new preset.
- **Built:** tests only. Each strict preset reads a 16- or 31-byte refresh, invite, reset and
  API-key length as `unknown`/`no_suite`, names only those four components, and passes the
  rest: the challenge token is minted at 32, and recovery codes report no bearer record (row 24).
  An enforcing `PQ_STANDARD` refuses the boot in production as
  `crypto:bearer_secret:authn.refresh_token: unknown: no_suite`, as the authn page says.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_crypto_evidence.py::test_each_strict_preset_holds_a_short_token_at_unknown`
  (six cases), `::test_an_enforcing_strict_preset_refuses_each_fact_naming_no_value`.
- **Class:** `spec-gap`: row 23 left the outcome to RFC 0100 P2, and row 18 already said a
  shipped preset never changes.
- **Action:** decided (row 23 is `ASSUMED`, and it holds).
- **Proposed row:** 23 amendment `ASSUMED`: "Under `pq-standard/1`, `pq-high/1` and
  `pq-diverse/1`, a configured length under 32 bytes reads `unknown` (`no_suite`) for as long as
  they ship: their `bearer_secret` requirement asks `key_256` alone, and a shipped preset never
  changes (RFC 0100 row 18). A `fail` waits for a successor preset."

## D-1801 — A strict preset refuses a verifier without a `kid`, and a ring still staging its name

- **Touches:** row 2 (`ASSUMED`): strict presets refuse "an HMAC issuer without a `kid`"; row 30
  (`ASSUMED`): each HMAC signer in `access_token_verifiers` gets a record "with the issuer's
  facts", `kid` included; D-1250 (proposed for RFC 0100): one strict `mac` requirement asks
  `kid: set` of every record that reports `kid`; row 10 and §5.3's planned rotation, whose old
  secret verifies kid-less tokens for one access-token lifetime; row 21 (`ASSUMED`): on a fleet a
  new pepper joins `previous` before it becomes active, and the ring rules allow an unnamed active
  pepper with a named previous one.
- **Found:** probing the presets over the module. An `Hs256Signer` without a `kid` in
  `access_token_verifiers` fails `mac` with `parameter_mismatch` as `authn.access_token.verify`,
  though row 2 names the issuer only. Row 21's staged ring fails while its unnamed pepper is
  active, as row 2 says. A deployment on the defaults (`access_token_secret`, `bytes` peppers)
  reaches a strict preset through both: §5.3's rotation to a `kid`, and, on a fleet, naming each
  pepper. Neither was tested or documented.
- **Built:** kept as built. A verifier without a `kid` accepts tokens from a key with no
  identity, which is row 2's reason for refusing the issuer, and the strict requirement is RFC
  0100's, frozen by its row 18. The parameter test gains `kidless_verifier` and `staged_ring`. The
  authn page's crypto-evidence section says the move passes through both, and to run
  `PQ_STANDARD.reporting()` until they are gone.
- **Evidence:** `test_crypto_evidence.py::test_the_strict_presets_fail_each_fact_reported_as_a_parameter`,
  the `kidless_verifier` and `staged_ring` cases; `pages/docs/integrations/authn.md`, "Moving to
  a strict preset".
- **Class:** `spec-gap`: rows 2 and 30 together, with §5.3's procedure, show it before any code.
- **Action:** decided (row 2 is `ASSUMED`): kept as Unit 84 built it, which departs from row 2's
  letter; no code changes here.
- **Proposed row:** 2 amendment `ASSUMED`: "Strict presets refuse an HMAC access-token signer
  without a `kid`, issuing or verifying (row 30). A deployment moving from kid-less secrets and
  unnamed peppers passes through configurations a strict preset refuses, §5.3's overlap and row
  21's staged ring, and runs the preset in report mode until they are gone."

## D-1802 — RFC 0058's session id is still not built

- **Touches:** §5.1 ("and for RFC 0058's session id once it exists"); row 2 (`ASSUMED`); D-934,
  which moved it with the presets.
- **Built:** nothing. RFC 0058 is a draft and not scheduled, so there is no session id to report
  or judge.
- **Evidence:** `rfcs/INDEX.md`, the 0058 row ("📝 Draft (not scheduled)").
- **Class:** `spec-gap`: §12's P3 includes a record for a component no phase schedules.
- **Action:** decided (row 2 is `ASSUMED`): it waits for RFC 0058.
- **Proposed row:** none. The session id's record ships with RFC 0058, in the `bearer_secret`
  shape the other tokens report.

## D-1803 — "Every holder can issue" is the authn page's doctrine, not a limitation

- **Touches:** §5.8's `authn.access_token.issue` row ("`kid` set; limitation 'every holder can
  issue'"); §5.5 ("stated in the docs and in the evidence limitation"); row 13 (`ASSUMED`): role
  separation is doctrine and evidence, not a wiring check; RFC 0100 row 37 (`LOCKED`): the
  closed `Limitation` codes, any of which caps a finding at `unknown`.
- **Found:** auditing the phase against §5.8. Unit 77 settled the free-text limitations of §5.1
  (D-931, D-932) and left this one unrecorded. None of the three codes says "every holder can
  issue", and carrying any of them would hold every HS256 issuer at `unknown`, so no strict
  preset could pass a deployment that signs with HS256, with or without a `kid`.
- **Built:** nothing new. The issuer's record carries no limitation, and a named, single-purpose
  HS256 issuer passes each strict preset. The authn page's "Signing keys" says it: "When another
  service verifies, sign with an asymmetric key", since each service holding an HS256 secret can
  issue tokens too.
- **Evidence:** `test_crypto_evidence.py::test_the_default_kernel_reports_every_secret_it_holds`
  (no limitation on any record), `::test_each_strict_preset_holds_a_short_token_at_unknown`
  (the HS256 issuer with a `kid` passes under each preset);
  `pages/docs/integrations/authn.md`, "When another service verifies, sign with an asymmetric
  key".
- **Class:** `spec-gap`: as for D-931, RFC 0100's text shows before any code that the closed
  codes cannot carry it.
- **Action:** decided (row 13 is `ASSUMED`); RFC 0100 row 37 is honored, not flipped.
- **Proposed row:** §5.8 amendment `ASSUMED`: "An HMAC issuer's record carries no limitation;
  that every holder of the secret can issue is the authn page's doctrine (row 13), since RFC 0100
  row 37's codes have none for it and any code would hold the issuer at `unknown`."

## Close-out: `LOCKED` rows

- **Row 5, honored.** No digest is computed, stored or changed: `git diff 8a4ba0b2c -- src` is
  empty, and `test_pepper_rings.py` passes unchanged.
- **Row 6, honored.** No tag is written or parsed, and a pepper id reaches no refusal and no log:
  `test_an_enforcing_strict_preset_refuses_each_fact_naming_no_value` scans the refusal, its
  details, the freeze log and the captured output for both ids and for each secret.
- **RFC 0100 row 2, honored.** A short length reads `unknown` under each preset, never `pass`
  (`test_each_strict_preset_holds_a_short_token_at_unknown`).
- **RFC 0100 row 5, honored.** The refusals ride `production_posture_refused` and `Exempt`; the
  test exempts the keyring's own gaps by target and boots a hardened kernel in production.
- **RFC 0100 row 37, honored.** No limitation is written, the issuer's included (D-1803).

## Close-out: drift total

**Drift count: 0.** Four entries, D-1800 to D-1803, all `spec-gap`.

---
