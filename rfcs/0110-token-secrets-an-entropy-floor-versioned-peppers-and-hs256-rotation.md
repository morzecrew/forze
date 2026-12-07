# RFC 0110 — Token secrets: an entropy floor, versioned peppers and HS256 rotation

- **Status:** 🚧 In progress — P1 shipped (#1106). P2 (versioned peppers) shipped (#1110). P3
  shipped in part (#1117): §5.8's evidence in report mode; the strict-preset floor and three of
  row 2's refusals wait for RFC 0100 P2 (EXECUTION-LOG D-934). Whether the default token floor moves from 16 to 32 bytes is a release
  decision (row 1).
- **Scope:** The symmetric secrets behind `forze_identity`'s credentials:
  - the random length of minted tokens and API keys;
  - the six peppers that key their stored digests;
  - the HS256 access-token secret;
  - the Argon2id password costs.

  Four changes:
  - **A 32-byte floor under strict presets.** The default floor is left to a release decision.
  - **Versioned peppers.** Each pepper becomes a ring of one active key and at most two previous
    ones. New digests are tagged with the key's id, and legacy untagged digests verify unchanged
    until their tokens expire or are reissued.
  - **A `kid` on `Hs256Signer`.** An HS256 secret can then overlap during rotation like an
    asymmetric key.
  - **Construction-time checks on `PasswordConfig`.** Calibration uses the benchmark the installed
    argon2-cffi already ships.

  Touches `forze_identity.authn.services`, `AuthnKernelConfig` and the adapters that look tokens
  up by digest. No core contract changes and no client-visible token format change.

  Not covered: ML-DSA access tokens (RFC 0109), cursor-token keys (RFC 0115), the secrets rotator,
  TOTP algorithms, PKCE, and provider-fixed HMACs.
- **Related:**
  - [`_hmac_token.py`](../src/forze_identity/authn/services/_hmac_token.py):
    `MIN_TOKEN_BYTES` :18, `check_token_length` :22, `HmacTokenService` :49, `verify_token` :76;
  - [`refresh_token.py`](../src/forze_identity/authn/services/refresh_token.py): context key :136,
    `calculate_bound_token_digest` :77; [`api_key.py`](../src/forze_identity/authn/services/api_key.py)
    (`calculate_key_digest` :86); [`recovery_codes.py`](../src/forze_identity/authn/services/recovery_codes.py)
    (`digest` :53); [`challenge_token.py`](../src/forze_identity/authn/services/challenge_token.py);
  - [`signing.py`](../src/forze_identity/authn/services/signing.py) (`Hs256Signer` :86);
    [`access_token.py`](../src/forze_identity/authn/services/access_token.py) (`__attrs_post_init__`
    :222, `_verifier_for` :307); [`constants.py`](../src/forze_identity/authn/services/constants.py)
    (`MIN_SECRET_BYTES` :3);
  - [`revocation_states.py`](../src/forze_identity/authn/services/revocation_states.py)
    (`StateMacKeys` :120, the active-plus-previous precedent);
  - [`configs.py`](../src/forze_identity/authn/execution/deps/configs.py) (`AuthnKernelConfig` :38,
    the reuse check :139);
  - digest lookups: [`token_lifecycle.py`](../src/forze_identity/authn/adapters/token_lifecycle.py)
    (`_find_session` :249), [`hmac_api_key.py`](../src/forze_identity/authn/verifiers/hmac_api_key.py)
    :63, [`challenge_store.py`](../src/forze_identity/authn/adapters/challenge_store.py) :95,
    [`password_reset.py`](../src/forze_identity/authn/adapters/password_reset.py) :272,
    [`password_provisioning.py`](../src/forze_identity/authn/adapters/password_provisioning.py)
    :223, [`recovery_codes.py`](../src/forze_identity/authn/adapters/recovery_codes.py) :150;
  - [`services/webauthn.py`](../src/forze_identity/authn/services/webauthn.py) (`user_handle`
    :352, `hinted_credential_ids`, keyed by the challenge pepper);
  - [`password.py`](../src/forze_identity/authn/services/password.py) (`PasswordConfig` :15);
    [`argon2_password.py`](../src/forze_identity/authn/verifiers/argon2_password.py)
    (`_maybe_rehash` :110);
  - [`entropy_source.py`](../src/forze/base/primitives/entropy_source.py) (`SecretEntropy` :181,
    `secure_random_bytes` :251);
  - RFCs: [0058](0058-opaque-server-side-sessions.md), [0069](0069-session-revocation-fast-path.md),
    [0086](0086-second-factors-step-up-multi-factor-login-totp-and-passkeys.md),
    [0095](0095-per-source-limits-on-credential-checks.md),
    [0098](0098-cryptographic-resilience-program.md),
    [0099](0099-crypto-call-site-census-and-inventory-export.md),
    [0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md),
    [0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md),
    [0109](0109-post-quantum-tokens-in-the-identity-plane.md),
    [0115](0115-cursor-token-keys-by-hkdf.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F3 §2
  (the `_hmac_token.py`, HS256/HS512, password, recovery-code, TOTP and PKCE passages) and the
  shared model §3 (the MAC and random-bearer-secret rows), adopted with RFCs 0098–0116.

---

## 1. Summary

**HS256 rotation.** `Hs256Signer` gains an optional `kid`. A kid-less token routes to the one
kid-less verifier if one is configured, and to the issuing signer otherwise. A deployment can then
make a new HS256 secret issue under a `kid`, keep the old secret verifying kid-less tokens for one
access-token lifetime, and drop it.

**Pepper rotation.** Every pepper becomes a `PepperRing`: one active `Pepper` and up to two
previous ones, each named by an id.
- A digest written under a named pepper is stored as `<id>:<hex>`.
- A digest under the unnamed legacy pepper stays the bare hex it has always been.
- A lookup tries the candidate digests under each configured pepper, active first. A comparison
  picks the pepper by the stored digest's tag.
- Removing a previous pepper is the bound on the overlap. The tags make it possible to count what
  is still stored under it.

**Strict presets.** They require 32 random bytes for every machine-generated bearer secret, a named
active pepper, distinct secrets per purpose, and a `kid` on an HMAC issuer. The default floor stays
16 until the maintainers decide otherwise.

**Passwords.** `PasswordConfig` refuses impossible costs at construction. The docs calibrate costs
with `python -m argon2`, which the locked argon2-cffi already ships.

## 2. Motivation

- **An HS256 secret cannot be rotated without refusing every live access token.**
  - `Hs256Signer.kid` is always `None` (`signing.py:95-97`).
  - `AccessTokenService` indexes only verifiers with a `kid` (`access_token.py:222-227`), and routes
    a kid-less token to the issuing signer (`:314-315`).
  - So an old `Hs256Signer` placed in `access_token_verifiers` is never consulted, although that
    field is documented as the rotation overlap (`configs.py:58-64`).
  - Rotating the default signer refuses every access token at once. Clients that refresh recover;
    the rest log in again. This is the one concrete gap in this RFC.
- **A pepper cannot be rotated at all.**
  - Each of the six peppers is one `bytes` (`configs.py:69-131`), and digests must stay
    "byte-identical across releases" (`_hmac_token.py:52-54`).
  - Changing a pepper orphans every stored digest of its kind: live refresh sessions, pending
    invites and resets, every API key and every recovery-code set. API keys have no expiry by
    default (`api_key.py:44`) and recovery codes never expire, so for those two kinds the loss is
    permanent.
  - A secret that cannot be rotated without mass invalidation does not get rotated, and the shared
    model asks that exposed application secrets be rotatable (§6 there, invariant 9).
- **The floor and the defaults disagree.** `MIN_TOKEN_BYTES` is 16 (`_hmac_token.py:18`), while
  every shipped default is already 32: refresh `refresh_token.py:28`, invite `invite_token.py:16`,
  reset `reset_token.py:21`, challenge `challenge_token.py:12`, API key `api_key.py:41`. The shared
  model's random-bearer row asks for 32 under both profiles. The floor permits only what a
  deployment configures on purpose. A strict preset should refuse that, and the default is a
  release decision.
- **Password costs are fixed and unchecked.** `PasswordConfig` carries constants with no
  validators (`password.py:18-22`). A value Argon2 cannot run with fails at the first hash, not at
  boot, and the docs say nothing about matching the costs to the host.

## 3. Current state

**Bearer secrets.**
- `HmacTokenService.generate_token` draws `config.length` bytes from `secure_random_bytes` and
  encodes them as unpadded base64url (`_hmac_token.py:62-65`).
- `check_token_length` refuses lengths under 16 and non-integers (`:22-32`). That floor shipped in
  0.26.0 (2026-12-03), as a breaking change (`CHANGELOG.md:163`).
- `ApiKeyService` is not a subclass, but reuses `check_token_length` (`api_key.py:50`, `:71-82`).
- Recovery codes are ten codes of 10 Crockford characters, 50 bits each, below the floor by design,
  because people type them (`recovery_codes.py:15-22`, `:39-49`).
- **Entropy:** `secure_random_bytes` reads only the `SecretEntropy` seam (`entropy_source.py:181-204`,
  `:251`). `SeededEntropySource` has no `secret_bytes`, so it cannot be bound there (`:107`). An AST
  gate fails the build on raw entropy outside the seam (`tests/unit/test_determinism_guard.py:213`).
  `bind_secret_entropy` (`:230`) is public, with no non-production marker. RFC 0100 owns that marker.

**Digests.**
- **Opaque tokens:** `HMAC-SHA256(pepper, decoded token)`, hex (`_hmac_token.py:69-72`).
- **Refresh tokens** derive keys from the pepper:
  - a token with a context segment is digested under `K = HMAC(pepper, "forze:refresh-token:context")`
    (`refresh_token.py:128-139`);
  - the stored value binds the access-token audience under
    `HMAC(pepper, "forze/refresh-token/audience-bound/v1")` (`:77-103`).
- **API keys:** HMAC the key's UTF-8 text, not decoded bytes (`api_key.py:86-87`).
- **Recovery codes:** HMAC the folded code (`recovery_codes.py:53-64`).
- **The challenge pepper** also keys WebAuthn user handles and a hinted login's decoy ids
  (`services/webauthn.py:346-395`). An existing passkey's stored handle is reused "whatever the
  pepper has become" (`adapters/webauthn.py:292-299`).

**Peppers.**
- Six fields, one `bytes` per purpose: refresh, invite, reset, API key, challenge, recovery code.
  Each is at least `MIN_SECRET_BYTES = 32` (`configs.py:69-131`, `constants.py:3`). Reset and invite
  are kept apart on purpose (`configs.py:99-101`).
- None is versioned.
- The kernel refuses a revocation-state MAC key equal to any other authn secret
  (`configs.py:139-166`). It does not compare peppers with each other.
- The only versioned MAC key is `StateMacKeys`: `active` plus `previous`, sign under the first,
  accept under any (`revocation_states.py:120-160`). That is the precedent this RFC follows.

**Lookups.**
- Stores find rows by digest equality:
  - sessions (`token_lifecycle.py:249-283`), which already try two candidates, the audience-bound
    digest and then the legacy unbound one;
  - API keys (`hmac_api_key.py:63-70`), including the revocation-states store keyed by digest;
  - challenges (`challenge_store.py:95`), resets (`password_reset.py:272`) and invites
    (`password_provisioning.py:223`).
- Where a row is already in hand, `verify_token` recomputes and compares with
  `hmac.compare_digest` (`_hmac_token.py:76-85`, `api_key.py:91-98`). The recovery-code scan
  compares every entry before reading its state (`adapters/recovery_codes.py:150-163`).
- The query DSL has `$in` (`contracts/querying/expressions.py:29`).

**Rate limits** already exist:
- RFC 0095's per-source caps;
- the MFA ticket's lockout, required unless `acknowledge_no_lockout` (`adapters/mfa.py:212-216`);
- TOTP's refusal to wire without a lockout or a keyring unless acknowledged (`totp.py:49-53`).

**HS256.**
- `Hs256Signer(secret)` requires 32 bytes and has no `kid` (`signing.py:86-106`).
- `AuthnKernelConfig.access_token_secret` builds one when no signer is given (`configs.py:46-52`,
  `:198-201`).
- The verification algorithm is pinned per verifier (`access_token.py:356`), so a header cannot
  turn an asymmetric key into an HMAC secret.
- `jwks_document` publishes nothing for a symmetric signer (`signing.py:154-162`).

**Passwords.**
- Argon2id through argon2-cffi's `PasswordHasher`: `time_cost=2`, `memory_cost=102_400` KiB,
  `parallelism=8`, hash 32 bytes, salt 16 bytes (`password.py:15-22`).
- A bounded pool of `hashing_concurrency=4` keeps peak hashing memory at about 400 MiB
  (`:24-32`).
- A login rehashes a stored hash whose parameters are out of date (`argon2_password.py:110-125`),
  so a cost change migrates on use.
- argon2-cffi 25.1.0 ships a benchmark (`python -m argon2 -t … -m … -p …`) and the
  `argon2.profiles` presets. Both were checked in the locked environment.

**Protocol-fixed.**
- PKCE builds S256 only, with a 48-byte verifier (`oauth/pkce.py:29-35`, `oauth/authorize.py:192`).
- TOTP is RFC 6238 with SHA-1 by default, for authenticator-app compatibility (`totp.py:21-43`).
  Its secrets are sealed by the keyring unless `TotpConfig.acknowledge_plaintext` is set
  (`totp.py:49-50`).
- The Telegram widget HMAC is the provider's.

### The package's claims, checked

| Claim (F3 §2; shared model §3) | Verdict |
| --- | --- |
| "`_hmac_token.py` has min 16 random bytes and HMAC-SHA256" | Correct. **But every default is already 32**: the floor gates only explicit configs. |
| "Version pepper/digest algorithm, distinct purposes and bounded overlap" | Not versioned. Each purpose has its own pepper, but nothing refuses two equal peppers. `StateMacKeys` is the in-tree precedent. |
| "Constant-time comparison and rate limits" | **Already shipped.** `compare_digest` everywhere a digest is compared; RFC 0095, the MFA lockout and TOTP's lockout refusal. |
| "Existing HS256 can remain strong with high-entropy secret in one trust domain" | Correct; the secret floor is already 32 bytes. **Gap:** an HS256 secret cannot overlap during rotation (§2). |
| "Passwords: Argon2id costs calibrated to service and memory" | Argon2id with fixed defaults and rehash on login. No calibration guidance, and no construction checks. |
| "Human recovery codes/TOTP have usability/online guessing limits … one-use and rate limits, secure seed storage" | Already holds: codes are single-use and lockout-bounded; TOTP secrets are sealed by the keyring unless `acknowledge_plaintext` is set. |
| "OAuth PKCE S256 and provider-specific HMAC protocols remain standardized" | Correct; nothing here changes them. |

## 4. Goals / Non-goals

**Goals**

- An HS256 secret rotates with an overlap of one access-token lifetime, and without one when it
  is exposed.
- Every pepper rotates without orphaning live credentials. The overlap is bounded, and what remains
  under an old pepper can be counted.
- Legacy tokens, keys and codes keep verifying until they expire or are reissued. No stored digest
  is rewritten, and no client-visible format changes.
- Strict presets refuse short bearer secrets, unnamed active peppers, secrets shared across
  purposes, and kid-less HMAC issuers, through RFC 0100's evidence.
- An impossible password cost fails at boot, and the docs show how to pick costs for the host.

**Non-goals**

- **Not a token format change.** Tokens, API keys and codes look exactly as they do now. The
  version lives in the stored digest, not in what a client holds.
- **Not a new MAC algorithm by default.** HMAC-SHA256 with a key of at least 32 bytes is the shared
  model's normal MAC target. HS512 and HMAC-SHA512 digests are demand-gated (§5.4).
- **Not asymmetric access tokens.** Those are RFC 0109's (ML-DSA) and the shipped
  `LocalAsymmetricSigner`. This RFC says when to prefer them (§5.5).
- **Not a slow hash for recovery codes.** §8 says why.

## 5. Design

### 5.1 The floor (P3, default in row 1)

- **Strict presets refuse less than 32 bytes.** A preset whose requirements include the
  bearer-secret purpose (RFC 0100) refuses a configured `length` under 32 for refresh, invite,
  reset, challenge and API-key tokens, and for RFC 0058's session id once it exists. The refusal is
  a `fail` finding naming the config, never a value.
- **The default floor.** `MIN_TOKEN_BYTES` stays 16 until the release decision in row 1.
- **The floor gates minting, never verification.** `verify_token` does not look at a token's
  length, and a digest hides it. A token minted at 16 bytes before a floor change verifies until it
  expires. An API key minted short stays valid until it is revoked or reissued.
- **The limitation is honest.** A strict preset's evidence covers new tokens only. It records "the
  lengths of tokens already issued are unknown" in `CryptoEvidence.limitations`, rather than
  claiming coverage it cannot see.
- **Recovery codes are not bearer secrets for this rule.** They are human-entered, 50 bits by
  design. Their evidence is `not_applicable` to the floor, with the limitation "online guesses
  bounded by the MFA lockout and RFC 0095; offline guessing needs the pepper and the stored
  digests together".

### 5.2 Versioned peppers (P2)

Two proposed value objects, defined in `_hmac_token.py` and exported from `forze_identity.authn`
and its `services` package, as `StateMacKeys` is:

```python
@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Pepper:
    secret: bytes = attrs.field(repr=False, validator=attrs.validators.min_len(MIN_SECRET_BYTES))
    id: str | None = None
    """``[a-z0-9][a-z0-9-]{0,15}``; ``None`` is the legacy pepper, whose digests stay bare hex."""

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class PepperRing:
    active: Pepper
    previous: tuple[Pepper, ...] = attrs.field(default=(), converter=tuple)
    """At most two. Ids are unique and at most one pepper is unnamed. No secret repeats, except
    that the unnamed pepper may share its secret with one named pepper, so naming today's secret
    (strict presets require a named active pepper) needs no new secret and no reissue."""
```

**Configuration.**
- Every `*_pepper` field of `AuthnKernelConfig` accepts `bytes | PepperRing`. A bare `bytes` is
  converted to `PepperRing(active=Pepper(secret=b))`, so every deployment today keeps its exact
  digests with no change.
- `HmacTokenService`, `ApiKeyService` and `RecoveryCodeService` hold a ring.
- The state-MAC reuse check (`configs.py:139-166`) compares against every member of every ring.

**The stored digest.**
- A named pepper's digest is stored as `f"{id}:{hex}"`. The unnamed pepper's is the bare 64-hex
  value, byte-identical to today.
- The tag is applied once, to the value stored. Refresh tokens' derived keys (the context key and
  the audience-bound key) are derived from the chosen pepper's secret as today, and the inner
  values stay raw bytes.
- A colon never occurs in hex, so the two forms cannot collide.

**Writing** always uses `active`.

**Finding by digest** computes the candidate digests under `active`, then each `previous`, in that
order:
- **Sessions:** two per pepper, as `_find_session` already tries two. That is at most six
  candidates with two previous peppers.
- **API keys:** one per pepper, through the account query or the revocation-states store, both
  keyed by digest.
- **Challenges, resets and invites:** one per pepper.

The lookup runs one query with `$in` where the port runs a query, and one read per candidate where
it reads by key. Implementation chooses per call site (row 7). A miss costs at most three digests
and three reads per kind, and six for sessions. Per-source limits (RFC 0095) already bound a
guessing flood.

**Comparing** a token against a stored digest picks the pepper by the digest's tag:
- an untagged digest uses the unnamed pepper if one is configured, and fails otherwise;
- a tag no configured pepper carries fails;
- the comparison stays `hmac.compare_digest`.

The recovery-code scan computes the digest under each entry's tagged pepper and still compares
every entry before reading its state.

**The overlap is bounded by removal.** A previous pepper is removed once nothing it protects is
still wanted:

| Kind | What retires the old digests | Safe to remove the previous pepper |
| --- | --- | --- |
| refresh | expiry; a refresh re-mints its successor under `active` | `RefreshTokenConfig.expires_in` after the switch (7 days by default) |
| invite, reset | expiry | their `expires_in` (7 days, 1 hour) |
| challenge | expiry | the longest configured challenge lifetime (minutes) |
| API key | revocation, expiry (none by default), or reissue | after every key under it is reissued, or is meant to stop working |
| recovery codes | regeneration | after every set under it is regenerated, or is meant to stop working |

**What is left can be counted.** Live rows whose digest carries a given tag can be counted with an
ordinary query over the store, which the docs give. That count is the evidence that a previous
pepper is safe to remove. For the unnamed legacy pepper, the count is the rows with no colon in the
digest. Forze ships no scanner; RFC 0099's census reports configuration, not data.

**Stable keys for the challenge pepper's other uses.** Two values must not move when challenge
digests rotate: a new principal's WebAuthn user handle, and a hinted login's decoy ids (keyed by
the login). `AuthnKernelConfig` gains `webauthn_handle_key: bytes | None = None`, named apart from
WebAuthn's own `prf` extension.
- `None` keys both from the challenge ring's active secret, which is today's behaviour while
  nothing rotates.
- A deployment rotating its challenge pepper with `login_hints` on first sets `webauthn_handle_key` to
  the current challenge secret, then rotates the ring. With `login_hints` on, a challenge ring
  that has a previous pepper and no `webauthn_handle_key` is refused at wiring, so the decoys can
  never move silently.
- Existing passkeys keep their stored handle either way (`adapters/webauthn.py:292-299`).

**Exposure, honestly.**
- Tokens and keys of 32 random bytes cannot be recovered from their digests even with the pepper,
  so rotating after a pepper leak restores separation for everything minted afterwards.
- Recovery codes are 50 bits. With the pepper and the stored digests together, they can be guessed
  offline, and rotating cannot re-protect a set already copied. Following the shared model's
  invariant 10, an exposed recovery pepper means regenerating every set, not only rotating.

### 5.3 HS256 rotation (P1)

```python
@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Hs256Signer:
    secret: bytes = attrs.field(repr=False, validator=attrs.validators.min_len(MIN_SECRET_BYTES))
    kid: str | None = None
    """Written to the token header and used to select this secret on verify. ``None`` keeps
    today's kid-less tokens."""
```

**Routing in `AccessTokenService`:**
- A token with a `kid` selects the verifier carrying it, as today.
- A kid-less token selects the one kid-less verifier among the issuing signer and
  `additional_verifiers`; with none, the issuing signer, as today.
- Two verifiers sharing a `kid`, the issuing signer included, are refused at construction with
  `configuration`, for the same reason: today the first one registered wins
  (`access_token.py:226-227`), so a token could reach the wrong secret during an overlap.
- Two kid-less verifiers are refused at construction with `configuration`, because which secret
  verifies would be ambiguous. Today such a configuration leaves the second one silently
  unreachable, so refusing it surfaces an overlap that never worked.
- The algorithm stays pinned per verifier, so the routing change opens no confusion between HMAC
  and public keys.

**A planned rotation** (no exposure):
1. Issue under `Hs256Signer(secret=new, kid="h2")`, and keep `Hs256Signer(secret=old)`, kid-less,
   in `access_token_verifiers`.
2. Legacy kid-less tokens verify under the old secret; new tokens carry `kid: "h2"`.
3. After `AccessTokenConfig.expires_in` plus the leeway (15 minutes and 10 seconds by default),
   drop the old signer.
4. The next rotation is kid to kid: `kid="h3"` issues, `kid="h2"` verifies.

**An exposed secret** gets no overlap. Anyone holding it can mint tokens, so the old signer is
removed in the same deploy. Every access token under it is refused, and clients refresh: refresh
tokens hang off their own pepper and are unaffected.

`access_token_secret` stays as the kid-less shortcut. A deployment that wants a `kid` passes
`access_token_signer=Hs256Signer(...)`. Strict presets require a `kid` on an HMAC issuer, because
an unnamed key has no key identity (RFC 0100's `KeyIdentity`).

### 5.4 HS512, only where a requirement asks (demand-gated)

HMAC-SHA256 under a 32-byte key is the shared model's normal MAC target. HMAC-SHA512 is its
high-assurance row "where protocol permits". Nothing in forze needs it today, so no `Hs512Signer`
and no HMAC-SHA512 pepper ships.

When a deployment's policy requires it:
- **The signer** would be `Hs512Signer(secret, kid)` with a 64-byte secret floor. RFC 7518 §3.2
  requires a key at least as long as the hash output.
- **The digest** would be a pepper whose descriptor names HMAC-SHA512. The tag is the hook: a new
  algorithm is a new id, never a reinterpretation of an old one.

### 5.5 Shared keys and separate roles

An HMAC secret is shared: every holder can issue tokens as well as verify them (F3 §2). Where the
issuer and a verifier are different services, the secret makes each verifier an issuer. Such
deployments use an asymmetric signer:
- the shipped `LocalAsymmetricSigner`;
- ML-DSA for machine clients (RFC 0109);
- a KMS-held key through RFC 0107's signing port.

Forze cannot see who holds a secret, so this is doctrine, stated in the docs and in the evidence
limitation "every holder of the secret can issue". It is not a wiring check. `jwks_document` already
publishes nothing for an HMAC signer (`signing.py:154-162`), so the secret never leaves through
forze's own JWKS route.

### 5.6 Passwords (P1)

- **Construction checks.** `PasswordConfig.__attrs_post_init__` refuses non-integer or
  non-positive costs, a `memory_cost` below Argon2's minimum of `8 × parallelism` KiB, and a
  `hash_length` or `salt_length` under 16 (forze's own floor; the defaults are 32 and 16). Each is a `configuration` error, so a bad value fails at
  boot and not at the first login. The defaults are unchanged.
- **Calibration, without a helper.** argon2-cffi already benchmarks exact parameters on the host
  (`python -m argon2 -t 2 -m 102400 -p 8`). The docs show it with forze's defaults and the
  memory-budget formula `hashing_concurrency × memory_cost`, and they explain that raising costs
  migrates stored hashes on the next login (`_maybe_rehash`). A runtime calibration function is
  added when an app needs to calibrate at boot (row 11).
- **No post-quantum change.** Argon2id is a password hash, and no KEM has anything to do with it.

### 5.7 What stays fixed

- **Protocol-fixed digests:** PKCE S256, TOTP's RFC 6238 hashes (SHA-1 by default, for
  authenticator apps), and the Telegram widget HMAC. They are standardized by their protocols and
  are not changed here.
- **Already shipped:** `StateMacKeys`' rotation, constant-time comparison, and the rate limits.

### 5.8 Evidence (P3)

The authn deps module reports RFC 0100 `CryptoEvidence` for its secrets. The module already
contributes posture findings (`posture_findings`, `module.py:545`).

| Component | Purpose | Reported | Strict-preset requirement (proposed; RFC 0100 owns the presets) |
| --- | --- | --- | --- |
| `authn.{refresh,invite,reset,challenge}_token`, `authn.api_key` | `bearer_secret` | configured `length` | at least 32 |
| the same, and `authn.recovery_codes` | `mac` | active pepper id or "unnamed", previous ids, `hmac-sha256` | active pepper named; no secret shared with another purpose |
| `authn.recovery_codes` | `bearer_secret` | 50 bits, human-entered | `not_applicable`, with limitation |
| `authn.access_token.issue` (HMAC) | `mac` | `jws/hs256`, whether a `kid` is set | `kid` set; limitation "every holder can issue" |
| `authn.password` | `password_hash` | `argon2id` t/m/p | the preset's own thresholds |

Secrets shared across purposes become a strict-preset `fail` (any two peppers, or a pepper and an
HS256 secret). The default behaviour is unchanged: refusing reuse outright would break deployments
that feed one secret to every field, and that is part of row 1's release decision.

### Alternatives considered

- **The pepper id inside the token**, such as a prefix on every new token. One digest per lookup
  instead of three. It changes what clients hold and what API-key prefixes parse
  (`api_key.py:17-28`), and it still needs the stored tag to count what remains. A stored tag alone
  changes nothing a client sees.
- **Untagged digests, trying every pepper.** No format change at all. Nothing can ever say which
  rows still depend on an old pepper, so the overlap could never be bounded by evidence. Rejected:
  the bound is the point.
- **Re-digesting on use**, as passwords rehash on login. That works for credentials looked up by
  something else. An API key's digest is its lookup key and its revocation-state key
  (`revocation_states.py`), so rewriting it moves the key's identity in two stores at once. Refresh
  tokens get the same effect for free by rotating. Demand-gated for API keys (§8).
- **One master secret with per-purpose peppers derived by HKDF.** One secret to rotate instead of
  six. It changes every existing digest, so it needs this RFC's versioning anyway, and it couples
  the purposes the reset/invite split keeps apart on purpose.
- **Reusing `StateMacKeys` as the ring.** It has no ids, and its accept-under-any rule needs the
  MAC in hand. Digest lookups need to know which key to compute before the row is found.
- **Raising the default floor to 32 in P1.** It is the shared model's target, but it is the second
  breaking change to the same field in two releases. It is left to row 1.

## 6. Tests

- **HS256 rotation** (`tests/unit/test_forze_authn/test_signers.py`, `test_access_token_verify_cache.py`):
  - a kid-less token verifies under a kid-less previous signer while a kid'd signer issues;
  - a token with the new `kid` verifies;
  - after the old signer is dropped, the kid-less token is refused with `invalid_access_token`;
  - two kid-less verifiers are refused at construction;
  - a kid'd HS256 token presented to an RS256 verifier with the same `kid` value is refused (the
    algorithm stays pinned);
  - the verify cache misses across the switch.
- **Peppers, one module per kind** (`tests/unit/test_forze_identity/authn/test_pepper_rings.py`):
  - a bare `bytes` produces today's digests byte-for-byte, pinned against fixed vectors captured
    from the current code;
  - a ring writes `<id>:<hex>`;
  - a lookup finds a row under active, under each previous, and under the unnamed legacy pepper;
  - a removed pepper's rows are not found;
  - an unknown tag and an untagged digest with no unnamed pepper both fail comparison;
  - refresh audience-bound and context-segment digests round-trip per pepper;
  - the recovery-code scan matches under mixed tags and still compares every entry;
  - API-key lookup through the revocation-states store;
  - three previous peppers, duplicate ids, two unnamed peppers and a repeated secret are refused.
- **Stable WebAuthn keys:** with `webauthn_handle_key` set to the old challenge secret, a hinted
  login's decoys and a new principal's user handle are identical before and after a ring rotation;
  with `login_hints` on, a ring with a previous pepper and no key is refused at wiring.
- **Floor and evidence (P3):**
  - a strict preset refuses `length=16`, an unnamed active pepper, a shared secret and a kid-less
    HMAC issuer, each as a finding naming keys only;
  - the default refuses none of them;
  - `test_token_length_floor.py` keeps asserting 16 until row 1 is decided.
- **Passwords** (`test_authn_crypto_services.py`): each impossible cost refused at construction;
  defaults accepted; a cost change rehashes on the next login (existing test, extended).
- **Downgrade** (F4 gate): a digest re-tagged with another configured id, or between a tag and
  the bare form, does not verify when the two peppers hold distinct secrets. The tag selects the
  key, and a wrong key gives a different HMAC. `PepperRing` lets the unnamed pepper share its
  secret with one named pepper. For that pair, a digest moved between the bare and the tagged
  form verifies, because one secret computed both, and a second test asserts it.
- **Tenant and purpose** (F4 gate): one secret fed to the refresh and invite peppers is a
  strict-preset `fail` naming both keys and no value, and is accepted by default (row 1).

Not tested: brute-force cost against recovery codes. It is arithmetic, stated in the docs.

## 7. Docs

- [`integrations/authn.md`](../pages/docs/integrations/authn.md):
  - **HS256:** the rotation procedure, planned and exposed; the kid-less routing rule.
  - **Peppers:** the rotation procedure with the per-kind table from §5.2; the counting query; what
    an exposed recovery pepper requires.
  - **WebAuthn:** `webauthn_handle_key`.
  - **Passwords:** `python -m argon2` with forze's defaults and the memory budget.
  - **Doctrine:** use an asymmetric signer when another service verifies.
- [`reference/errors.md`](../pages/docs/reference/errors.md): the new construction refusals, if
  they carry codes.
- [`recipes/password-reset.md`](../pages/docs/recipes/password-reset.md) and
  [`recipes/provision-identity-postgres.md`](../pages/docs/recipes/provision-identity-postgres.md):
  digest columns hold the tagged form, so a length constraint on them must allow up to 81
  characters for HMAC-SHA256 (16-character id, colon, 64 hex).
- **Wording that must hold:** a 128-bit token is not "broken". The 32-byte floor is the shared
  model's profile target, not a claim that 16 bytes are guessable online.
- `CHANGELOG.md` per phase. The floor, if raised, under **Changed** with **Breaking**.

## 8. Out of scope

- **The secrets rotator's `minted_bytes` floor** (`forze_kits/integrations/secrets/rotator.py:199`,
  16, default 32). Its secrets are credentials for external backends, whose own policy sets their
  strength. RFC 0099's census records the floor.
- **Re-digesting API keys and recovery codes on use.** §5.2's alternatives say why. It is added if
  a deployment cannot reissue keys before retiring a pepper.
- **A slow hash (Argon2id) for recovery codes.** A login scans ten entries, so ten Argon2 runs per
  attempt, against a threat the pepper already covers while it stays secret. §5.2 states the
  exposure case.
- **TOTP algorithm defaults.** Fixed by authenticator-app compatibility (RFC 6238 SHA-1). A
  deployment can already choose SHA-256 or SHA-512 for new credentials (`TotpConfig.algorithm`).
- **Cursor-token keys.** RFC 0115.
- **HS512 and HMAC-SHA512 digests.** Demand-gated (§5.4).

## 9. Risks

- **A tagged digest in a column with a length limit.** An app-provisioned schema with
  `varchar(64)` would refuse the tagged form on the first write after a ring is configured. Bare
  `bytes` configs never produce it. The docs name the maximum (81 characters for HMAC-SHA256), and
  the recipe columns are `text`.
- **A previous pepper removed too early** orphans live credentials of that kind. The table in §5.2,
  the counting query and the docs mitigate it. For API keys and recovery codes, removal is final by
  nature and the docs say so.
- **Read as "rotate peppers routinely".** Rotation of a pepper protecting 32-byte tokens buys
  little except after an exposure. The docs frame it as the ability to respond, not a schedule.
- **Lookup cost during an overlap.** Up to three reads per kind on a miss (six candidates for
  sessions). It is bounded by the two-previous cap and by per-source limits. A sustained guessing
  flood during an overlap costs at most three times the reads it does today.
- **The kid-less refusal breaks a dead configuration.** A deployment listing a second kid-less
  verifier today fails at boot after P1. Intended: that overlap never worked, and the error says
  how to fix it.

## 10. Unresolved questions

- **The default floor, and refusal of shared secrets by default** (row 1). A maintainers' release
  decision: the 16-byte floor shipped as a breaking change in 0.26.0.
- **`$in` or a loop per call site** (row 7). Implementation settles it per port.
- **Whether a runtime calibration helper is ever needed** (row 11). Settled by demand.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `OPEN` | Whether `MIN_TOKEN_BYTES` moves from 16 to 32 by default, and whether secrets shared across purposes are refused by default. Options: raise in one breaking release; warn for one release, then raise; or keep 16 and enforce 32 only under strict presets. The 16-byte floor itself shipped as a breaking change in 0.26.0, and every default is already 32. A maintainers' release decision (shared model §7: default changes are deliberate releases). This RFC recommends warn-then-raise. |
| 2 | `ASSUMED` | Strict presets (RFC 0100) refuse, as findings naming keys only: a configured `length` under 32 for refresh, invite, reset, challenge and API-key tokens (and RFC 0058's session id); an unnamed active pepper; any secret shared between two purposes; and an HMAC issuer without a `kid`. **Amended by row 23.** |
| 3 | `ASSUMED` | The floor gates minting only. Verification never checks a token's length, so tokens minted under an older floor verify until they expire or are revoked. A strict preset's evidence records that the lengths of issued tokens are unknown. **Amended by row 25.** |
| 4 | `ASSUMED` | Recovery codes stay 50-bit and HMAC-peppered, `not_applicable` to the bearer floor. Their protection is single use, the MFA lockout, RFC 0095 and the pepper's secrecy. An exposed recovery pepper means regenerating every set, not only rotating. **Amended by row 24.** |
| 5 | `LOCKED` | The unnamed legacy pepper's digests stay byte-identical to today, bare 64-hex, and a bare `bytes` config produces nothing else. Stored digests cannot be recomputed without the plaintext tokens, so changing them orphans every live credential. |
| 6 | `LOCKED` | A named pepper's stored digest is `<id>:<hex>`, with `id` matching `[a-z0-9][a-z0-9-]{0,15}`. The tag is applied once, to the stored value, and derivations use raw bytes. This is a persisted format that can never be migrated without the tokens. A new MAC algorithm is a new id, never a reinterpretation. |
| 7 | `ASSUMED` | `PepperRing(active, previous)` with at most two previous peppers, unique ids, at most one unnamed, and no repeated secret except the unnamed pepper's under one name. Writes use `active`. Lookups try the candidates active-first: two per pepper for sessions, one otherwise, by `$in` or one read each, chosen per call site. Comparison picks the pepper by tag. Every `*_pepper` field accepts `bytes \| PepperRing`. **Amended by rows 18 and 19.** |
| 8 | `ASSUMED` | The overlap is bounded by removing the previous pepper. The safe time is the kind's lifetime after the switch for expiring kinds, and after reissue or regeneration for API keys and recovery codes. Tags make the remaining rows countable by an ordinary query, and forze ships no data scanner. **Amended by rows 21 and 22.** |
| 9 | `ASSUMED` | `AuthnKernelConfig.webauthn_handle_key: bytes \| None = None` keys new WebAuthn user handles and hinted-login decoys; the name stays clear of WebAuthn's `prf` extension. `None` uses the challenge ring's active secret, today's behaviour. Setting it to the old challenge secret before rotating keeps decoys and handles stable, and with `login_hints` on, a ring with a previous pepper and no key is refused at wiring. **Amended by row 20.** |
| 10 | `ASSUMED` | `Hs256Signer(secret, kid=None)`. A kid-less token routes to the one kid-less verifier if configured, otherwise to the issuing signer; two kid-less verifiers are refused at construction. The algorithm stays pinned per verifier. Planned rotation overlaps by `expires_in` plus the leeway; an exposed secret is removed with no overlap. **Amended by rows 15 and 17.** |
| 11 | `ASSUMED` | No calibration helper ships. argon2-cffi's `python -m argon2` benchmarks exact parameters on the host, and the docs show it with forze's defaults and the memory budget. `PasswordConfig` gains construction checks (positive integer costs, memory at least `8 × parallelism` KiB, hash and salt at least 16 bytes) and keeps its defaults. A runtime helper is added on demand. **Amended by row 16.** |
| 12 | `ASSUMED` | HS512 and HMAC-SHA512 digests are demand-gated. When required: `Hs512Signer` with a 64-byte floor (RFC 7518 §3.2), and a pepper descriptor naming the algorithm under a new id. HMAC-SHA256 with a 32-byte key stays the default MAC. |
| 13 | `ASSUMED` | Role separation is doctrine and evidence, not a wiring check. An HMAC secret makes every holder an issuer, so where issuer and verifier differ, use an asymmetric signer (`LocalAsymmetricSigner`, RFC 0109's ML-DSA, or RFC 0107's KMS-held keys). Forze cannot see who holds a secret. |
| 14 | `ASSUMED` | PKCE S256, TOTP's RFC 6238 hashes, the Telegram widget HMAC and `StateMacKeys` are unchanged. Protocol-fixed digests are not forze's to change. |
| 15 | `ASSUMED` | **An `Hs256Signer` `kid` is `None` or a non-empty string; any other value raises `configuration` at construction.** Forze writes the header itself and PyJWT refuses a non-string `kid` on every read, so such a signer would issue tokens nothing verifies. Amends row 10. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-750 (Unit 70). |
| 16 | `ASSUMED` | **Stored password hashes migrate to new costs at login only with `AuthnDepsModule(password_rehash_on_login=True)`, which defaults to `False`.** New costs apply to new hashes; stored ones keep theirs and still verify. The docs and the `PasswordConfig` docstring say so. Amends row 11, and §5.6's "raising costs migrates stored hashes on the next login". Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-752 (Unit 70). |
| 17 | `ASSUMED` | **On a fleet, a planned HS256 rotation starts by adding the new signer to `access_token_verifiers` on every process while the old signer still issues; only then does the new signer issue.** A process still on the old configuration refuses the new `kid` as an unknown key until it is replaced. Amends row 10. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-755 (Unit 70). |
| 18 | `ASSUMED` | **Sessions try, per pepper and active first, the audience-bound digest, and the unbound digest under the unnamed pepper only.** Only rows stored before digests bound the audience carry an unbound digest, and those predate named peppers. A ring of one unnamed and two named peppers gives four candidates, a fully named ring three, and a bare pepper the two it tried before. Amends row 7. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-770 (Unit 71). |
| 19 | `ASSUMED` | **The lookup shape is fixed per call site.** API-key accounts, invites, resets and challenges run one query: equality for one candidate, `$in` for more. Sessions and API-key states make one read per candidate. Amends row 7. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-771 (Unit 71). |
| 20 | `ASSUMED` | **`webauthn_handle_key`, once set, stays configured for good, and it joins the state-MAC reuse check.** The wiring refusal (`webauthn_handle_key_missing`) sees a ring with a previous pepper; it cannot see a key removed later, which moves handles and decoys as surely, so the docs say to keep it. Amends row 9. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-777 (Unit 71). |
| 21 | `ASSUMED` | **On a fleet, a new pepper joins `previous` on every process before it becomes active.** A process still on the old configuration cannot find a row written under the new pepper. The ring rules allow the staged ring: an unnamed active pepper with a named previous one. Amends row 8. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-778 (Unit 71). |
| 22 | `ASSUMED` | **For refresh tokens, the previous pepper is safe to remove after `expires_in` plus the session purge's `retention`, not after `expires_in` alone.** Reuse detection reads rotated and expired session rows until the purge deletes them, and a row is found only under a pepper in the ring. So the documented count of sessions under a pepper counts every row under its tag, live or not. Amends row 8. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-779 and D-781 (Unit 71). |
| 23 | `ASSUMED` | **Until RFC 0100 lets a record state a property absent, a configured length under 32 bytes reads `unknown` (`no_suite`) under a `key_256` requirement, not `fail`.** A bearer record carries `key_256` from 32 bytes and no property below. Enforce mode refuses that `unknown` as it refuses a `fail`, and the finding names the requirement and the component, never the length. Amends row 2, and §5.1's `fail`. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-930 (Unit 77). |
| 24 | `ASSUMED` | **Recovery codes report one `mac` record, for their pepper, and no `bearer_secret` record, so a bearer requirement never judges them.** That is how row 4's `not_applicable` reads under RFC 0100's `assess`, which gives `not_applicable` only where no record matches. Their limitation is documented on the authn page, not carried, which keeps to RFC 0100's `LOCKED` row 37; no lock is flipped. Amends row 4, and §5.8's `bearer_secret` row for recovery codes. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-931 (Unit 77). |
| 25 | `ASSUMED` | **A bearer record is `configured` evidence, which covers tokens minted under the current configuration; no limitation is recorded for tokens already issued.** Any limitation caps every finding at `unknown` under RFC 0100's `LOCKED` row 37, which this row keeps, so the floor could never pass. The authn page says a token keeps the length it was minted with until it expires or is revoked. Amends row 3. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-932 (Unit 77). |
| 26 | `ASSUMED` | **A pepper record carries whether the active pepper is named and how many previous peppers the ring keeps, never an id.** Its `parameters` are `algorithm` (`hmac-sha256`), `active_pepper` (`named` or `unnamed`) and `previous_peppers` (a count). A pepper id is a key id, and RFC 0100 row 23 keeps key ids out of evidence. Amends §5.8's table, which reports pepper ids. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-933 (Unit 77). |
| 27 | `ASSUMED` | **A route whose API-key or password verifier is overridden, a route whose token verifier is overridden (under `mac`), and an HMAC issuer that is not `Hs256Signer` report their purpose as `unobservable`, unless the freeze polls their own evidence.** The records are `authn.api_key:<route>` (`bearer_secret`), `authn.password:<route>` (`password_hash`) and `authn.access_token.verify:<route>` (`mac`, since the module cannot tell what the override checks), and each reads `unknown` under every requirement it matches. An override counts as reporting only when the registry's own predicate, `_declares`, says the freeze polls it. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-936, D-940 and D-943 (Unit 77). |
| 28 | `ASSUMED` | **Secrets are compared across purposes only: each pepper of every ring with the other rings' peppers and with each HS256 secret the access-token service holds, the issuer's and those in `access_token_verifiers`.** A ring's own peppers, `webauthn_handle_key` and the revocation-state MAC keys are not compared; `AuthnKernelConfig` already refuses to share the last. A record's `shared_with` names the other components, never a value. Nothing is refused by default, so row 1 stays `OPEN`. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-937 (Unit 77). |
| 29 | `ASSUMED` | **The module's evidence records are carried by a provider in the `Deps` it builds, so a requirement reads the same over the module and over its `Deps`.** The provider is the module's own, under a private dep key (`authn_crypto_evidence`), registered once under the first route; the module itself reports nothing, so no record appears twice. Amends §5.8, where the module reports. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-941 (Unit 77). |
| 30 | `ASSUMED` | **Each HMAC signer in `access_token_verifiers` gets one `authn.access_token.verify` record under `mac`, with the issuer's facts.** An `Hs256Signer` gets the issuer's facts (`jws/hs256`, `kid`, `shared_with`, `key_256`); any other HMAC signer carries `unobservable`, and an asymmetric one reports nothing, as an asymmetric issuer does. A secret held by both the issuer and a verifier is not reuse: `shared_with` leaves out the access token's own signers. Amends §5.8's table, which reports the issuer only. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-942 (Unit 77). |

## 12. Phasing

- **P1, execution-ready, one PR:**
  - §5.3 (`Hs256Signer.kid`, the routing rule, the kid-less refusal);
  - §5.6 (`PasswordConfig` checks and the calibration docs);
  - their tests and the authn docs sections.

  No dependency on any other RFC.
- **P2, one PR after P1:** §5.2 in full (`Pepper`, `PepperRing`, tagged digests, candidate lookups
  in every adapter, `webauthn_handle_key`), the pepper tests and the rotation docs. It also gives RFC
  0058's session id, when built, a versioned pepper from day one.
- **P3, after RFC 0100:** §5.1's strict-preset floor and §5.8's evidence.
- **Release decision (row 1):** the default floor, and default refusal of shared secrets. Either
  can ride any release after P1.
- **Demand-gated:** HS512 and HMAC-SHA512 digests, API-key and recovery-code re-digest on use, and
  a runtime calibration helper.
