# Unit 70 · RFC 0110 P1 — HS256 key ids and password cost checks (#1106)

Branch `feat/token-secret-rotation`, PR #1106. §12's P1: §5.3 (`Hs256Signer.kid`, the routing rule,
the kid-less refusal), §5.6 (`PasswordConfig` checks and the calibration docs), their tests and the
authn docs sections. P2's peppers and P3's strict presets and evidence are not built. Row 1, the
only `OPEN` row, is a release decision outside P1: `MIN_TOKEN_BYTES` stays 16. No `LOCKED` row was
departed from; rows 5 and 6 are P2's and nothing here touches a digest.

**Drift count: 0.** Seven entries, D-750 to D-756, all `spec-gap`; D-756 came from a review of the PR. The one that changes what the
docs promise is D-752: a login rehashes an outdated password hash only when
`password_rehash_on_login` is on, which §3 and §5.6 read as always. D-753 records that P1 refuses
three kinds of configuration that boot today, where §9 names one, so both feature commits are
marked breaking. D-755 adds a step the planned rotation needs on a fleet. Twenty-one deliberate
breaks, one per behaviour, each failed a test: twelve of the signer and the routing, nine of
`PasswordConfig` and the rehash. The new lines are fully covered by the unit suite. One of them, a default `kid` on `Hs256Signer`, first passed,
because the test built its signer with `kid=None` spelled out; the test now builds it as a
deployment configured before the field existed does, and fails.

## D-750 — An `Hs256Signer` kid is `None` or a non-empty string

- **Touches:** row 10 (`ASSUMED`): `Hs256Signer(secret, kid=None)`; §5.3.
- **Built:** any other `kid` raises `configuration` at construction. Forze writes the header
  itself, so it would write an integer `kid`, and PyJWT then refuses the header on every read
  ("Key ID header parameter must be a string"): the signer would issue tokens nothing verifies.
  An empty string would be a key id that names nothing. `LocalAsymmetricSigner` does not check
  its `kid`, and is left alone.
- **Evidence:** `tests/unit/test_forze_authn/test_signers.py::test_an_hs256_kid_must_be_a_non_empty_string`
  (`""`, `1`, `b"h1"`); without the check no construction raises.
- **Class:** `spec-gap`.
- **Proposed row:** 10 amendment `ASSUMED` — `kid` is `None` or a non-empty string, else
  `configuration` at construction.

## D-751 — The routing refusals carry no error code

- **Touches:** §5.3 ("refused at construction with `configuration`"); §7 (`reference/errors.md`,
  "if they carry codes").
- **Built:** both refusals, two signers sharing a `kid` and more than one without a `kid`, raise
  `configuration` with no code, as `AccessTokenConfig` and `LocalAsymmetricSigner` do for their
  own construction checks; so do the `kid` check and every `PasswordConfig` check. The messages
  name the shared `kid`, a public value, and say what to change. `reference/errors.md` is
  unchanged, since it lists codes.
- **Evidence:** `test_signers.py::test_two_signers_sharing_a_kid_are_refused` and
  `test_two_kidless_signers_are_refused` match on the message and the kind.
- **Class:** `spec-gap`: §7 left it conditional.
- **Proposed row:** none.

## D-752 — A login rehashes only with `password_rehash_on_login`

- **Touches:** §3 Passwords ("A login rehashes a stored hash whose parameters are out of date …
  so a cost change migrates on use"); §5.6 ("raising costs migrates stored hashes on the next
  login"); row 11 (`ASSUMED`).
- **Built:** `Argon2PasswordVerifier._maybe_rehash` runs only when the verifier has a command
  port, and the default wiring gives it one only under
  `AuthnDepsModule(password_rehash_on_login=True)`, which is `False` by default. The docs and the
  `PasswordConfig` docstring say that new costs apply to new hashes, that stored ones keep theirs
  and still verify, and that the flag rehashes them at login. The default is unchanged.
- **Evidence:** `src/forze_identity/authn/execution/deps/deps.py` (`pa_cmd = ... if
  self.rehash_on_login else None`), `module.py` (`password_rehash_on_login` defaults to
  `False`). `test_argon2_password_verifier.py::test_outdated_hash_is_rehashed_when_command_port_wired`
  gains a hash with an 8-byte hash and salt, which `PasswordConfig` now refuses to make; with
  `password_needs_rehash` comparing only the three costs, that case fails.
- **Class:** `spec-gap`: §3 read the verifier without its wiring.
- **Proposed row:** 11 amendment `ASSUMED` — stored hashes migrate at login only with
  `password_rehash_on_login=True`, and the docs say so.

## D-753 — P1 refuses three configurations that boot today, not one

- **Touches:** §9 ("The kid-less refusal breaks a dead configuration"); §5.3; §5.6; row 11;
  RFC 0098 §5.6 (release A: nothing stored changes, every default stays).
- **Built:** besides two signers without a `kid`, P1 refuses two signers sharing a `kid`, where
  the first registered used to win, and a `hash_length` from 4 to 15 or a `salt_length` from 8 to
  15, which Argon2 runs. `time_cost=True` used to hash with one pass and is refused as not an
  integer. And a `kid` issuer with one verifier without a `kid` now sends tokens without a `kid` to
  that verifier, not the issuer. All of it is recorded as breaking: both feature commits are `💥 …!`
  with a `BREAKING CHANGE:` footer, and both `Changed` entries say **Breaking** and what to
  change. Nothing stored changes and every default stays, so release A's rule holds; an existing
  password hash with a short hash or salt still verifies.
- **Evidence:** `test_signers.py::test_two_signers_sharing_a_kid_are_refused`,
  `test_a_kidless_token_verifies_under_the_kidless_verifier_not_the_kid_issuer`;
  `test_authn_crypto_services.py::test_password_config_refuses_a_cost_argon2_cannot_run_with`;
  the short-hash case of the rehash test above verifies before it rehashes.
- **Class:** `spec-gap`: §9 names one of the four.
- **Proposed row:** none; the changelog carries the breaks.

## D-754 — The verify cache's miss across the switch, in one process

- **Touches:** §6 (HS256 rotation: "the verify cache misses across the switch").
- **Built:** the cache belongs to one service instance, and a deploy that drops the old signer
  builds a new instance with an empty cache, so across deploys the miss is trivially true. The
  test verifies a token without a `kid` twice under the overlap (one decode), points the
  live service's route for tokens without a `kid` at the issuing signer, as an existing test
  clears `_verifier_by_kid`, and checks the token is decoded again and refused.
- **Evidence:** `test_access_token_verify_cache.py::test_a_kidless_token_misses_once_its_verifier_is_switched`;
  with the cache comparing only the algorithm, issuer and audience, the token is served from the
  cache after the switch and the test fails.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-755 — On a fleet, the new signer verifies before it issues

- **Touches:** §5.3, the planned rotation, steps 1 to 4; row 10 (`ASSUMED`).
- **Built:** step 1 has the new signer issue under its `kid` at once. In a rolling deploy, a
  process still on the old configuration does not know that `kid` and refuses those tokens as an
  unknown key until it is replaced. The docs add a first step: put `Hs256Signer(secret=new,
  kid="h2")` in `access_token_verifiers` on every process while the old signer still issues,
  then switch. The routing rule allows it: the old issuer is then the one signer without a `kid`.
- **Evidence:** `test_signers.py::test_an_hs256_secret_rotates_with_an_overlap` verifies every
  token of the rotation on that staged service too; with verifiers' `kid`s left unindexed it
  fails. The RS256 case of the lag is
  `test_rotation_revocation_under_fault.py::test_replica_on_the_old_key_rejects_new_key_tokens_fail_closed`.
- **Class:** `spec-gap`.
- **Proposed row:** 10 amendment `ASSUMED` — on a fleet, the planned rotation starts by adding
  the new signer to `access_token_verifiers` everywhere; then it issues.

## D-756 — `hashing_concurrency` is checked with the costs, and verify memory follows the hash

- **Touches:** §5.6 (`PasswordConfig` checks at construction); the memory budget the docs state.
- **Built:** `hashing_concurrency` is checked in `__attrs_post_init__` as an integer of at least 1
  and refused with `configuration`, like the five costs. Its attrs `ge(1)` validator raised
  `ValueError` and let a float such as `1.5` through to the thread pool. The docstring and the
  Password costs section now say a verify runs with the costs its stored hash was made with, so
  `hashing_concurrency × memory_cost` is the peak only once every stored hash carries the
  current costs, and lowering the costs leaves older hashes at their old time and memory until
  they are rehashed.
- **Evidence:** `test_authn_crypto_services.py::test_password_config_refuses_a_cost_argon2_cannot_run_with`
  with `hashing_concurrency` 0, `1.5` and `True`, all three red before the change. Both raised by
  a review of the PR.
- **Class:** `spec-gap`: §5.6 lists the costs and leaves the concurrency bound out.
- **Proposed row:** none.

## Close-out: `LOCKED` rows

- **Rows 5 and 6, not touched.** Both fix the stored digest format of P2's peppers. P1 changes no
  digest, pepper or stored value: the diff touches `signing.py`, `access_token.py`,
  `password.py` and the kernel config's docstrings, and no token, API-key, recovery-code or
  challenge service.

---
