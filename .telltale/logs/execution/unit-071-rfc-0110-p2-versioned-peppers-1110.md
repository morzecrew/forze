# Unit 71 · RFC 0110 P2 — versioned peppers (#1110)

Branch `feat/token-peppers`. §12's P2: §5.2 in full (`Pepper`, `PepperRing`, tagged digests,
candidate lookups in every adapter that finds a row by digest, `webauthn_handle_key`), the pepper
tests and the rotation docs. P3's strict presets and evidence are not built, and row 1, the only
`OPEN` row, stays a release decision: `MIN_TOKEN_BYTES` stays 16. Nothing stored changes: a bare
`bytes` pepper produces digests byte-identical to the code before the branch, checked against
vectors captured by running that code, and every lookup with one candidate queries by equality as
it did. Rows written the old way are read back through the new code on mock documents and on
Postgres.

**Drift count: 1.** Fifteen entries, D-770 to D-784: eleven `spec-gap`, three `discovery`, one `drift`; D-780 to D-784 came from reviews of the PR.
The drift is row 7's two session candidates per pepper: the unbound digest is tried only under
the unnamed pepper, because no release wrote one under a named pepper (D-770). D-774 records the
break the feature commit is marked for: a `*_pepper` field reads back as a ring, and a short
pepper raises `configuration` instead of `ValueError`. D-777 bounds what the handle-key refusal
can see. D-773 and D-778 add a lookup site and a fleet step the RFC does not list. Fifty-one
deliberate breaks, one per behaviour, each failed the test written for it: forty-nine over the
services, adapters, wiring and redaction, the documented counting queries on Postgres, and the
staged ring of D-778.

## D-770 — Sessions try the unbound digest under the unnamed pepper only

- **Touches:** row 7 (`ASSUMED`): "two per pepper for sessions"; §5.2 Finding by digest ("at
  most six candidates with two previous peppers"); §9 (lookup cost).
- **Built:** `RefreshTokenService.candidate_session_digests` gives, per pepper and active first,
  the digest bound to the audience, and under the unnamed pepper also the unbound digest. Every
  session write goes through `TokenLifecycleAdapter._bound_digest`; the unbound digest is only
  ever found on rows stored before digests bound the audience, and those rows predate named
  peppers. An unbound digest under a named pepper names a row nothing writes. A ring with an
  unnamed pepper and two others gives four candidates, a fully named ring three, and a bare
  pepper the two the lookup tried before, in the same order.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_pepper_rings.py::test_candidates_come_one_per_pepper_active_first`
  pins the tuple, and fails when the unbound digest is added under every pepper;
  `test_a_bare_pepper_digests_as_earlier_releases_did` pins `(bound, unbound)` for a bare pepper
  and fails when the unbound digest is dropped;
  `test_a_session_is_found_under_every_configured_pepper_and_refreshes_under_active` finds a
  legacy unbound row through a ring.
- **Class:** `drift`: row 7 states the count and it was built lower.
- **Proposed row:** 7 amendment `ASSUMED` — sessions try, per pepper, the bound digest, and the
  unbound one under the unnamed pepper only.

## D-771 — The lookup shape, per call site

- **Touches:** row 7 (`ASSUMED`): "by `$in` or one read each, chosen per call site"; §10
  (`$in` or a loop).
- **Built:**
  - **API-key accounts, invites, resets, challenges:** one query. `match_digests` gives equality
    for one candidate, so a single pepper queries exactly as before, and a list, which the query
    DSL reads as `$in`, for more.
  - **Sessions:** the existing loop, one `find` per candidate, active first. A hit under the
    active pepper costs the one read it did, and which row answers never depends on the order a
    backend returns several matches in.
  - **API-key states:** the states store reads by key, so one read per candidate in order, then on
    a miss one row query over all of them (D-772).
- **Evidence:** `test_an_api_key_is_found_under_every_configured_pepper`,
  `test_a_challenge_is_found_under_every_configured_pepper`,
  `test_a_reset_is_found_under_every_configured_pepper`,
  `test_an_invite_is_found_under_every_configured_pepper`, each failing when its site keeps only
  the active candidate; with `match_digests` always scalar the API-key test fails. On Postgres,
  `tests/integration/test_forze_authn/test_pg_pepper_rings.py` runs the membership query and the
  session loop against real tables, and fails under the same breaks.
- **Class:** `discovery`: which ports read by key and which run a query is a fact of the code.
- **Proposed row:** 7 amendment `ASSUMED` — one query (equality for one candidate, `$in` for
  more) for API-key accounts, invites, resets and challenges; one read per candidate for sessions
  and for API-key states.

## D-772 — An API key's state and admission follow the digest it is stored under

- **Touches:** §5.2 Finding by digest ("API keys … through the account query or the
  revocation-states store, both keyed by digest").
- **Built:** `ApiKeyRevocation.find(*digests)` reads the states under each candidate in order: a
  revoked state answers `None`, a proven live one answers, and a failed read falls back to the
  rows. On a miss it reads the row by all candidates and fills the state under the row's
  `key_hash`, so the next verification reads that state. The verifier records
  `AdmittedApiKey(digest=account.key_hash)`, so an issue that re-reads the caller's row finds it
  by equality. Before rings both were the presented key's one digest, which was the stored one.
- **Evidence:** `test_an_api_key_is_found_through_the_revocation_states_under_every_pepper`
  fails three ways: filled under the first candidate, the states read only under the first
  candidate, and the admission recorded under the presented digest.
- **Class:** `spec-gap`: §5.2 names the store, not which digest it is written under.
- **Proposed row:** none.

## D-773 — `refresh_api_key` finds its row by candidates too

- **Touches:** §5.2 Finding by digest (lists sessions, API keys through the verifier's two paths,
  challenges, resets and invites); §12 ("candidate lookups in every adapter"); §5.2's removal
  table ("after every key under it is reissued").
- **Built:** `ApiKeyLifecycleAdapter.refresh_api_key` reads the presented key's row by digest
  before reissuing it. It now tries every candidate, and the key it issues is stored under the
  active pepper: this is how a key under a previous pepper is reissued, which the removal table
  relies on.
- **Evidence:** `test_an_api_key_under_a_previous_pepper_rotates_into_the_active_one`; with the
  active candidate only, the old key's refresh is refused and the test fails.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-774 — A pepper field reads back as a ring

- **Touches:** §5.2 Configuration ("A bare `bytes` is converted to `PepperRing(...)`, so every
  deployment today keeps its exact digests with no change"); row 7.
- **Built:** the six `AuthnKernelConfig.*_pepper` fields and the `pepper` attribute of
  `HmacTokenService`, `ApiKeyService` and `RecoveryCodeService` convert with an attrs converter,
  so reading one back gives a `PepperRing`, where it gave the `bytes` passed in. A short pepper
  raises `configuration` from `Pepper` instead of the `ValueError` of the old `min_len`
  validator, and a `str` of 32 characters, which that validator let through to fail at the first
  HMAC, is refused at construction. The digests do not change. The feature commit is `💥 …!` with
  a `BREAKING CHANGE:` footer, and the `Changed` entry says **Breaking** and to read
  `.active.secret`.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_min_secret_bytes.py` reads each field
  back as `PepperRing(active=Pepper(secret=...))` and expects `configuration` for a pepper one
  byte short; with the converter skipped it fails.
- **Class:** `spec-gap`: §5.2 says what a field accepts, not what it holds.
- **Proposed row:** none; the changelog carries the break.

## D-775 — `Pepper` checks itself in `__attrs_post_init__`

- **Touches:** §5.2's sketch (`validator=attrs.validators.min_len(MIN_SECRET_BYTES)`).
- **Built:** attrs classes here validate in `__attrs_post_init__` and raise `configuration`, so
  `Pepper` refuses a secret that is not `bytes` or is under 32 bytes, and an id that is not a
  string matching `[a-z0-9][a-z0-9-]{0,15}`; `PepperRing` checks its members there too. No
  message carries a secret. A `bytearray` or `memoryview` secret, which worked before rings, is
  copied into `bytes`, so the frozen ring holds no buffer a caller can change. `previous` takes a
  typed converter rather than `converter=tuple`, which mypy reads as an unsolved generic and
  refuses a caller's tuple of peppers.
- **Evidence:** `test_the_ring_refuses_what_it_cannot_keep_apart` (fourteen cases, each check
  removed in turn fails one); `test_no_refusal_carries_a_pepper`;
  `test_a_mutable_buffer_pepper_still_digests_as_before`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-776 — One comparison, in `PepperRing.verify`

- **Touches:** §5.2 Comparing ("the comparison stays `hmac.compare_digest`") and the recovery-code
  scan; the crypto census.
- **Built:** `PepperRing.verify(digest, mac)` picks the pepper by the stored digest's tag,
  computes the MAC under it and compares in constant time. `HmacTokenService.verify_token`,
  `ApiKeyService.verify_key`, `RecoveryCodeService.verify` and so the recovery scan all go
  through it. Each service's HMAC moved into a `_mac` (and `_bound_mac` for sessions) taking the
  secret. The recovery scan computes one HMAC per entry under that entry's pepper, ten for a full
  set where it computed one, and still compares every entry before reading its state. Census rows:
  three removed (the old comparisons), five moved to `_mac` and `_bound_mac`, one added for
  `PepperRing.verify`.
- **Evidence:** `tests/unit/test_crypto_census_guard.py` passes over the moved rows;
  `test_a_digest_verifies_under_the_pepper_its_tag_names` fails when the active pepper is used
  for every digest; `test_recovery_codes_adapter.py::test_the_comparison_visits_every_entry`
  fails without `compare_digest`; `test_a_mixed_recovery_set_matches_each_code_and_compares_every_entry`
  fails when the scan stops at its match.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-777 — The handle key: checked, compared, and kept for good

- **Touches:** row 9 (`ASSUMED`); §5.2 Stable keys.
- **Built:** `AuthnKernelConfig.webauthn_handle_key` must be at least 32 bytes (`configuration`)
  and joins the state-MAC reuse check, which now covers every pepper of every ring as well.
  `AuthnSharedServices` carries it to `ConfigurableWebAuthn`, which passes it to
  `WebAuthnAdapter.handle_key`; without one the adapter keys handles and decoys with the
  challenge ring's active secret. The refusal sits in `AuthnDepsModule`, where `login_hints` and
  the kernel meet (`webauthn_handle_key_missing`). It sees a ring with a previous pepper; it
  cannot see a key removed after the previous pepper is dropped, which moves the decoys as surely.
  The docs say to keep the key for good. The refusal's code is documented in the Passkeys section
  of the authn page, beside the module's other codes; `reference/errors.md` lists kinds, not
  codes, and is unchanged (§7: "if they carry codes").
- **Evidence:** `tests/unit/test_forze_identity/authn/test_webauthn_handle_key.py`: the handle and
  decoys match the pre-branch vectors with no key, and through a rotation with the key; the
  module hands the kernel's key to the adapter; the refusal and its four accepted neighbours.
  `test_the_state_mac_key_may_reuse_no_pepper_of_any_ring_nor_the_handle_key`. Each fails under
  its own break.
- **Class:** `spec-gap`: row 9's refusal covers the overlap only.
- **Proposed row:** 9 amendment `ASSUMED` — the handle key, once set, stays configured; it joins
  the state-MAC reuse check.

## D-778 — On a fleet, a new pepper is read everywhere before it writes

- **Touches:** §5.2 (the rotation: a new active pepper, the old one previous); rows 7 and 8.
- **Built:** a process still on the old configuration cannot find a row another process wrote
  under the new pepper. The docs add a first step: put the new named pepper in `previous` on
  every process while the old one stays active, then switch. The ring rules allow it: an unnamed
  active pepper with a named previous one.
- **Evidence:** `test_a_staged_ring_writes_as_before_and_reads_the_pepper_to_come`; with the
  active candidate only it fails.
- **Class:** `spec-gap`.
- **Proposed row:** 8 amendment `ASSUMED` — on a fleet, the new pepper joins `previous`
  everywhere before it becomes active.

## D-779 — The old refresh pepper stays until the session purge, not only `expires_in`

- **Touches:** row 8 (`ASSUMED`): "the kind's lifetime after the switch for expiring kinds"; §5.2's
  removal table.
- **Built:** the authn page's removal table says to keep the previous refresh pepper for
  `RefreshTokenConfig.expires_in` plus the session purge's `retention` (37 days by default). A
  rotated session row stays findable only while its pepper is in the ring, and reuse detection
  lasts until the purge deletes the row, so dropping the pepper at `expires_in` would end it
  early for rows stored under the old pepper. Invites, resets and challenges keep `expires_in`:
  nothing reads their rows after expiry.
- **Evidence:** the existing "Purge expired sessions" section, which sets the detection horizon
  at the refresh lifetime plus `retention`; `RefreshTokenService.candidate_session_digests` finds
  a row only under a pepper in the ring.
- **Class:** `discovery`; departs row 8 for refresh tokens only.
- **Proposed row:** amend row 8: for refresh tokens, the safe time is `expires_in` plus the
  session purge retention.

## D-780 — A stored digest that is not ASCII is a mismatch

- **Touches:** row 7 (`ASSUMED`): "comparison picks the pepper by tag"; D-776's one constant-time
  comparison.
- **Built:** `PepperRing.verify` compares the expected and stored digests as bytes, the stored one
  encoded with `surrogatepass`. `hmac.compare_digest` refuses `str` operands that are not ASCII
  with `TypeError`, so a malformed stored value under a configured tag stopped a recovery-code
  consume instead of reading as a mismatch.
- **Evidence:** `test_pepper_rings.py::test_a_malformed_stored_digest_does_not_verify` (`p1:é`,
  `é`, a lone surrogate under `p2`, an empty hex part), red before the change.
  `test_second_factor_mock_store.py::test_a_found_challenge_is_compared_in_constant_time` now
  spies on the bytes it compares. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-781 — The session count runs until the purge, not until expiry

- **Touches:** row 8 and D-779; §5.2's countable tags.
- **Built:** the authn page's Postgres count of sessions under a pepper counts every row under its
  tag. It filtered to live rows (`revoked_at IS NULL AND expires_at > now()`), so it reached zero
  while rotated and expired rows that reuse detection still reads were stored, which is the
  window D-779 keeps the pepper for.
- **Evidence:** the docs; `test_pg_pepper_rings.py` already counts by tag alone. Raised by a
  review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** folds into D-779's amendment of row 8.

## D-782 — An explicit passkey handle key is checked at construction

- **Touches:** D-777 (the handle key: checked, compared, and kept); §5.2's secret minimum.
- **Built:** `WebAuthnAdapter.handle_key` was checked only by the kernel config, so direct
  construction took `b""` and keyed handles and decoys with it. `__attrs_post_init__` now refuses
  a value that is not `bytes` or is shorter than `MIN_SECRET_BYTES`, with `configuration`; `None`
  still falls back to the challenge pepper's active secret. Commit b6f9734e4.
- **Evidence:** `test_webauthn_handle_key.py::test_a_handle_key_under_the_secret_minimum_or_not_bytes_is_refused`
  (`b""`, 31 bytes, a `str`, a `bytearray`), red before the change. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-783 — One user handle per principal at a relying party, at store

- **Touches:** the handle reuse in `begin_registration` (a revoked passkey's handle included).
- **Built:** a registration begun before a passkey existed took a handle from the key in force
  then. If the handle key or challenge pepper changed and another registration for the same
  principal finished first, the older ceremony still stored its own handle, and the authenticator
  listed two accounts. `_store` now reads the principal's passkeys at the relying party, revoked
  ones included, in one read that also gives the active count, and refuses (`user_handle`,
  `webauthn_registration_failed`) a handle that differs from a stored one. Beginning again reuses
  the stored handle. Reusing it at finish was rejected: the authenticator has already bound the
  new credential to the ceremony's handle, so that passkey's logins would fail.
- **Evidence:** `test_webauthn_adapter.py::test_a_ceremony_begun_under_another_handle_key_does_not_store_a_second_handle`
  (`revoked` false and true), red before the change; the Postgres WebAuthn integration tests pass.
  Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-784 — Correction to D-783: any stored handle passes, so mixed rows do not lock a principal out

- **Touches:** D-783, whose refusal of "a handle that differs from a stored one" is not edited.
- **Built:** on a backend without a row lock, two first ceremonies racing across a handle-key
  change can both read no passkeys and both store, leaving two handles. D-783's rule then refused
  every later registration, since `begin_registration` reuses one stored handle and another row
  always differs, and revoking did not help because revoked rows count. `_store` now refuses only a
  handle that matches none of the principal's stored ones at the relying party, so the handle a new
  ceremony reuses always passes. The refusal D-783 added still holds: a ceremony that minted its
  own handle while another passkey was stored has a handle no row has. The race can still leave
  two handles; making the first handle's choice atomic with the insert is not built.
- **Evidence:** `test_webauthn_adapter.py::test_handles_already_mixed_do_not_block_a_later_registration`
  (`active`, `revoked`), red before the change; D-783's test still passes. Raised by a review of
  the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## Close-out: `LOCKED` rows

- **Row 5, upheld.** A bare `bytes` pepper is a ring of one unnamed pepper, whose digests are the
  bare hex: `Pepper.stored` returns `mac.hex()` when `id` is `None`. Vectors for refresh (unbound,
  bound with and without an audience, with a context segment), reset, API-key and recovery-code
  digests, the passkey user handle and the hinted-login decoys were captured by running the
  pre-branch code, and the new code reproduces each byte for byte.
- **Row 6, upheld.** A named pepper stores `<id>:<hex>`; the id pattern is checked at
  construction. The tag is applied once, in `Pepper.stored`, to the value stored; the refresh
  service's context and audience-bound keys are derived from the chosen pepper's raw secret, and
  the inner MACs stay raw bytes (`_mac`, `_bound_mac`).

---
