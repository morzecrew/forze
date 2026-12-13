# RFC 0109 — Post-quantum tokens in the identity plane

- **Status:** 🚧 In progress — P1 shipped in part (#1115): §5.7's strict-preset requirement and
  OIDC classification moved to P3, and the JWKS fetch's TLS context waits for RFC 0111
  (EXECUTION-LOG D-870, D-871). P2 shipped (#1144, #1150): `MlDsaSigner` and its verify path,
  §5.5's runbook, and one authn module per audience (row 23). P3 is gated on RFCs 0100 and 0108.
  The browser path is gated on RFC 0058, which is not scheduled (row 13).
- **Scope:** First-party access tokens signed with ML-DSA (RFC 9964 JOSE), and what has to be
  true of the identity plane before one is issued. Three phases here, and a fourth that waits on
  RFC 0058:
  - **P1, hardening that needs no new primitive:**
    - one strict parse in front of every access-token verification: a size cap, canonical
      segments, a header allowlist and no duplicate JSON members;
    - a cookie guard in `AuthnCookieCarrier`;
    - passkey size bounds, an `alg` field on the passkey DTO, and tests for the ML-DSA passkeys
      that already work opt-in;
    - an endpoint host allowlist and a key-set refresh bound on OIDC discovery and JWKS.
  - **P2:** `MlDsaSigner`, a `SignerPort` over `cryptography`, plus a small in-house verification
    path inside `AccessTokenService`. It covers RFC 9964 compact JWS only, for machine clients,
    published as AKP keys beside the classical ones.
  - **P3:** cache keys, evidence and policy wired to RFCs 0100 and 0108.
  - **P4:** browsers move to RFC 0058's opaque sessions once they exist.

  First-party browsers never receive an ML-DSA access token. Their post-quantum path is RFC 0058's
  opaque session. One additive core change: `WebAuthnCredentialInfo` gains a defaulted `alg`.
  `forze_identity` and `forze_fastapi.security` are touched; `forze_kits` gains one DTO field.

  Out of scope: HS256 rotation and token secrets (RFC 0110), general signing ports and KMS-held
  signing keys (RFC 0107), the `cryptography` floor and runtime self-test (RFC 0101), TLS (RFCs
  0111 and 0112), and building opaque sessions (RFC 0058).
- **Related:**
  - [`access_token.py`](../src/forze_identity/authn/services/access_token.py): `_IMMUTABLE_KEY`
    :32, `AccessTokenConfig` :74, `issue_token` :244, `_verifier_for` :307, `_decode` :326,
    `_check_times` :443;
  - [`signing.py`](../src/forze_identity/authn/services/signing.py): `SignerPort` :29,
    `Hs256Signer` :86, `LocalAsymmetricSigner` :114, `jwks_document` :154;
  - [`configs.py`](../src/forze_identity/authn/execution/deps/configs.py): `AuthnKernelConfig`
    :38, `build_authn_shared_services` :195;
  - [`forze_jwt_token.py`](../src/forze_identity/authn/verifiers/forze_jwt_token.py)
    (`ForzeJwtTokenVerifier` :32); [`jwks.py`](../src/forze_fastapi/routes/jwks.py)
    (`attach_jwks_route` :21); [`cookies.py`](../src/forze_fastapi/security/cookies.py)
    (`AuthnCookieCarrier` :43, `apply` :109);
  - WebAuthn: [`services/webauthn.py`](../src/forze_identity/authn/services/webauthn.py)
    (`algorithms` :182); [`adapters/webauthn.py`](../src/forze_identity/authn/adapters/webauthn.py)
    (`check_algorithms` :101, registration :668, `_check_signature` :864);
    [`dto.py`](../src/forze_kits/aggregates/authn/dto.py) (`AuthnWebAuthnCredentialDTO` :513);
  - OIDC: [`discovery.py`](../src/forze_identity/oidc/discovery.py);
    [`keys.py`](../src/forze_identity/oidc/keys.py) (`JwksKeyProvider` :53);
    [`verifier.py`](../src/forze_identity/oidc/verifier.py) (`OidcTokenVerifier` :31);
  - MCP: [`forze_mcp/auth.py`](../src/forze_mcp/auth.py) (`ForzeApiKeyVerifier` :69);
  - RFCs: [0058](0058-opaque-server-side-sessions.md), [0069](0069-session-revocation-fast-path.md),
    [0086](0086-second-factors-step-up-multi-factor-login-totp-and-passkeys.md),
    [0094](0094-several-webauthn-relying-parties.md), [0096](0096-edge-guard.md),
    [0009](0009-external-identity-authz-integration.md),
    [0098](0098-cryptographic-resilience-program.md),
    [0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md),
    [0101](0101-native-ml-kem-and-ml-dsa-primitives-and-the-cryptography-floor.md),
    [0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md),
    [0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md),
    [0110](0110-token-secrets-an-entropy-floor-versioned-peppers-and-hs256-rotation.md),
    [0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md),
    [0112](0112-post-quantum-key-exchange-evidence-per-transport-leg.md);
  - standards: [RFC 9964](https://www.rfc-editor.org/rfc/rfc9964.html) (ML-DSA in JOSE and COSE,
    Standards Track, May 2026); FIPS 204 (final, 2024).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F3 §2
  and document F4 (F-08), adopted with RFCs 0098–0116.

---

## 1. Summary

A forze access token can be signed with ML-DSA-44, ML-DSA-65 or ML-DSA-87, in the exact RFC 9964
JOSE form. The signer is a new `SignerPort`. Verification takes a short in-house path over
`cryptography`, because no released PyJWT knows the algorithm. The suite is always the one the
configured verifier carries, never the token header's.

Before any of that ships, every access token, classical or not, goes through one strict parse.
The parse refuses an oversized token, a non-canonical segment, an unexpected header member or a
duplicate JSON member, before any hash, key lookup or signature check.

An ML-DSA-65 access token with forze's full claim set measures 4,878 bytes, so it cannot ride a
browser cookie. ML-DSA tokens therefore go to machine clients in an `Authorization` header.
Browsers keep a classical token, which strict presets record as legacy, until RFC 0058's opaque
session exists. Their post-quantum path is that session, which carries no signature at all. The
cookie carrier refuses an ML-DSA token and an oversized cookie loudly, rather than letting the
browser carry or drop it.

ML-DSA passkeys already work when an app lists them. This RFC adds the size bounds, the tests and
a per-credential algorithm field, and leaves the defaults alone.

## 2. Motivation

- **Signatures made today are forged later, not decrypted later.** The shared model separates
  harvest-now-decrypt-later, a confidentiality threat, from authentication. A classical access
  token lives for 15 minutes (`AccessTokenConfig.expires_in`, `access_token.py:86`). A forger needs
  a capable machine at the time of forging. What a deployment needs now is a tested migration path
  that verifiers already understand when it is turned on. A rushed cutover is the failure mode the
  package warns against (F4 "safe release plan").
- **No released library verifies the algorithm.** PyJWT 2.15.0 (locked) and 2.15.1 (latest) refuse
  `ML-DSA-65` on sign and on verify, and cannot parse an AKP JWK. Upstream PR #1256 and issue #1277
  are open. The module-level `jwt.register_algorithm` mutates the process-global `PyJWS` that
  `OidcTokenVerifier` and any app code share. A private `PyJWS()` instance takes a registration of
  its own, and checks signatures only (§3, Alternatives).
- **The size breaks the browser path.** Measured with `cryptography` 50.0.2 and forze's full claim
  set (`sub`, `tid`, `sid`, `fam`, `pep`, `amr`, `auth_time`), compact tokens come to:

  | Suite | Token bytes | Fits a 4 KB cookie |
  | --- | --- | --- |
  | ES256 | ≈ 530 | yes |
  | ML-DSA-44 | 3,693 | barely, below the package's normal target |
  | ML-DSA-65 | 4,878 | no |
  | ML-DSA-87 | 6,636 | no |

  `AuthnCookieCarrier` writes the access token into a cookie with no size check
  (`cookies.py:116-125`). A browser drops an oversized cookie without telling the server, so every
  later request is anonymous and nothing logs why.
- **Verification has no size bound.** Nothing in `forze_identity`, `forze_fastapi`, `forze_mcp` or
  `forze_socketio` caps a token's length; RFC 0096's edge guard caps bodies only
  (`edge.py:282-290`). The verify path hashes the whole token before anything else
  (`access_token.py:339`). A post-quantum token is several times longer than a classical one, so
  the cap becomes worth stating.

## 3. Current state

**Issuance.** `issue_token` writes `{"alg": signer.algorithm, "typ": "JWT"}`, plus `kid` when the
signer has one. It serializes header and payload with orjson, signs
`base64url(header) "." base64url(payload)` through `SignerPort.sign`, and appends the base64url
signature (`access_token.py:292-303`). The JWS is assembled by forze, not PyJWT, so a new algorithm
needs only a signer.

**Verification.** `_decode` (`access_token.py:326-381`):

1. reads `kid` with `jwt.get_unverified_header` (:342);
2. selects a verifier: no `kid` means the issuing signer, and an unknown `kid` is refused as
   `invalid_access_token` (`_verifier_for`, :307-322);
3. calls PyJWT's module-level `jwt.decode` with `algorithms=[verifier.algorithm]`, the configured
   issuer and audience, and `exp`, `iat`, `sub`, `iss`, `aud` required (:353-367);
4. re-checks the time claims on forze's bound clock, refusing NaN and infinity (`_check_times`,
   :443-462).

`verify_token` maps every failure to one of two codes, `access_token_expired` or
`invalid_access_token` (:412-437).

**What already holds:**
- The header cannot choose the algorithm; the allowlist is exactly the verifier's.
- PyJWT 2.15 cannot verify `none` at all (probed).
- An unknown `kid` is refused, and PyJWT refuses any `crit` extension other than `b64`.
- Each verifier holds one algorithm and its own key, so no JWK picks the algorithm on the
  first-party path.
- Two neutral facts: there is no token size limit, and PyJWT parses header and payload with
  `json.loads`, so a duplicate member resolves last-wins and nothing detects it.

**The verification cache.**
- **Key:** SHA-256 of the token (:339).
- **Entry:** the deadline, the `kid`, the inputs `(key, algorithm, issuer, audience)` and the
  frozen claims (:28-30, :345, :379). A hit needs equal inputs and an unexpired deadline,
  re-checked after `await verification_key()` (:348).
- **Bounds:** TTL 30 s by default with a hard 5-minute maximum (:25, :89, :105-111); 1,024 entries,
  least recently used first (:96, :402-408).
- **What it never does:** store a failure, skip the time checks on a hit (:369), or skip the
  session and revocation checks that follow on every request (`forze_jwt_token.py:81-105`).
- **Eligibility:** `_IMMUTABLE_KEY` lists `str`, `bytes` and the RSA, EC, Ed25519, Ed448 and DSA
  public-key classes (:32-40). It gates cache eligibility, not acceptance (:373-379): a key of any
  other type verifies, uncached.
- **Probe on the locked `cryptography` 50.0.2:** `MLDSA65PublicKey` compares equal by value, refuses
  attribute assignment, and is unhashable like `Ed25519PublicKey`. So it meets the allowlist's
  condition.

**Signers.**
- `SignerPort` (`signing.py:29-60`) is JWS-specific: `algorithm`, `kid`, `sign(signing_input)`,
  `verification_key()`, `public_jwk()`.
- `Hs256Signer` (:86-106) always has `kid=None`.
- `LocalAsymmetricSigner` (:114-148) covers RS256–512, ES256–512 and EdDSA through PyJWT's
  algorithm classes.
- `jwks_document` (:154-162) publishes every asymmetric signer's JWK. `attach_jwks_route` serves the
  document with `Cache-Control: public, max-age=300` (`jwks.py:21-46`).
- `VaultTransitSigner` supports RS256, ES256 and EdDSA only (`jwt_signer.py:44`).
- Wiring: `AuthnKernelConfig.access_token_signer` and `access_token_verifiers`
  (`configs.py:54-64`); one `AccessTokenService` per authn module (`configs.py:195-211`).

**Who verifies a forze access token.**
- `ForzeJwtTokenVerifier` wraps the module's `AccessTokenService` (`forze_jwt_token.py:32-86`). The
  orchestrator calls it from `authenticate_with_token`
  (`src/forze/application/integrations/authn/orchestrator.py:492-502`).
- The HTTP ingresses (cookie and header) and both realtime resolvers (`forze_fastapi/realtime/auth.py`,
  `forze_socketio/auth.py`) authenticate through the authn route. One service therefore gates them
  all.
- `forze_mcp` verifies API-key bearers only (`ForzeApiKeyVerifier`, `forze_mcp/auth.py:69-140`). It
  holds no JWS verifier today.
- Outside forze, relying parties read the JWKS document.

**Library facts, verified 2026-12-05:**
- **PyJWT 2.15.x:** supports no ML-DSA algorithm and no AKP key type; PR #1256 adds both and is
  open. `jwt.register_algorithm` is `_jws_global_obj.register_algorithm`, process-global. Each
  `PyJWT()` keeps a private `_jws` with no public way to inject one. A separately built `PyJWS()`
  keeps its own algorithm table, so its `register_algorithm` changes that instance only
  (`jwt/api_jws.py:62`); it checks segments and the signature, and leaves claims to the caller.
- **Probe:** a `PyJWKSet` mixing an AKP key with an RSA key loads and skips the AKP key. A set of
  AKP keys only is refused ("did not contain any usable keys").
- **`cryptography` 50.0.2 (locked):**
  - signs and verifies ML-DSA on the PyPI wheels, as every release from 48.0.0 does;
  - `sign`/`verify` take an optional context of at most 255 bytes, and `context=None` is the empty
    context RFC 9964 §5 requires;
  - signatures are 2,420, 3,309 and 4,627 bytes for ML-DSA-44, -65 and -87;
  - private keys serialize seed-only (32 bytes raw, 54-byte PKCS#8);
  - there is no HashML-DSA.
- **The core floor** is `cryptography>=44.0.1` (`pyproject.toml:35`), below what ML-DSA needs. RFC
  0101 owns raising it.

**Browsers.**
- `AuthnCookieCarrier` puts the access JWT and the opaque refresh token in `HttpOnly` cookies,
  `Secure` by default (`cookies.py:86`, `:109-137`).
- The refresh token already is opaque server-side state: 32 random bytes, a peppered digest on the
  session row, and revocation.
- Revocation of access tokens within their lifetime shipped as RFC 0069.
- Opaque access sessions are RFC 0058: "📝 Draft (not scheduled)" (`rfcs/INDEX.md:81`). The RFC
  itself reads "design-locked, not scheduled … No change to the JWT path"
  ([0058](0058-opaque-server-side-sessions.md) :3). No opaque-session code exists.

**Passkeys.**
- **Defaults:** `WebAuthnConfig.algorithms = (-7, -8, -257)`, that is ES256, EdDSA and RS256
  (`services/webauthn.py:182-183`). Any non-empty tuple of ints is accepted (:234-238).
- **At wiring**, `check_algorithms` refuses only ids that `CoseKey.supported_algorithms()` lacks
  (`adapters/webauthn.py:101-113`). fido2 2.2.1 adds COSE −48/−49/−50 (ML-DSA-44/65/87) whenever
  the `cryptography` backend reports `mldsa_supported()`. On the locked pair it returns
  `[-7, -8, -35, -36, -37, -257, -47, -48, -49, -50]`.
- **The flows:** registration requires the key's algorithm to be configured (`:668`); login
  checks the stored `alg` against the parsed key and verifies (`:864-881`).
- **Storage:** `public_key: str` and `alg: int`, with no length cap (`domain/models/webauthn.py:31-35`).
  The Postgres recipe uses `text` (`provision-identity-postgres.md:233`). The credential id is
  capped at 1,023 bytes (`services/webauthn.py:25`).
- **Not exposed:** `AuthnWebAuthnCredentialDTO` carries no algorithm (`dto.py:513-544`), and
  neither does core's `WebAuthnCredentialInfo` it is built from
  (`contracts/authn/value_objects/webauthn.py:54-82`), which the adapter's `credential_info` fills
  (`adapters/webauthn_credentials.py:77-89`).
- No doc or test names an ML-DSA passkey.

**OIDC.**
- Discovery requires an exact issuer match, follows no redirects, and reads no algorithms from
  the document (`discovery.py:150-157`).
- `OidcTokenVerifier.algorithms` is caller-supplied, `("RS256",)` by default (`verifier.py:50`).
- `JwksKeyProvider` fetches through PyJWT's `PyJWKClient`, synchronous urllib run in a thread
  (`keys.py:53-113`). Its `cache_ttl` defaults to 300 s, with a 1 s floor (`keys.py:66`, `:77-82`).
- The remote-verdict caches are capped at 5 minutes (`oidc/_cache.py:18`).

### The package's claims, checked

| Claim (F3 §2, F4 F-08) | Verdict |
| --- | --- |
| "Verify installed PyJWT supports these identifiers" | It does not, in 2.15.0 or 2.15.1. Upstream support is an open PR. |
| "Reject `none`, unexpected alg, key type mismatch, unknown kid, … unknown critical headers" | Already holds. **Missing:** duplicate-member detection and a size cap. |
| Cache "keyed by token hash and verifier inputs"; "immutable key-type allowlist is classical" | Correct. The allowlist gates caching only, and ML-DSA keys meet its condition. |
| "Use RFC 0058 opaque sessions for first-party browser applications" | **Wrong premise.** RFC 0058 is an unscheduled Draft with no code, so it must be built first. |
| "Keep opaque server-side tokens with 32 random bytes, digest storage, revocation" | Already true of the refresh token. RFC 0058's session id would follow the same rules (RFC 0110 owns the floor). |
| "Upgrade every verifier (HTTP, realtime, MCP, SDKs)" | HTTP and realtime share one `AccessTokenService` per authn route. MCP verifies API keys only. Forze ships no SDK. The verifiers outside forze are JWKS consumers. |
| "Audit … fido2 parser support for COSE PQ algorithms" | **Already shipped, opt-in.** ML-DSA passkeys verify today when an app lists −48/−49/−50. What remains is defaults, bounds, tests and reporting. |
| "Opaque introspection over verified transport is alternative" | Exists: the RFC 7662 verifier (`oidc/introspection.py`). |
| PyJWT `PyJWKSet` and AKP | The upstream census records the refusal. A mixed set skips the AKP key instead (probed), and the migration order relies on that (§5.5). |

## 4. Goals / Non-goals

**Goals**

- A first-party access token can be signed and verified with ML-DSA-44/65/87 in exact RFC 9964
  form. Its signature is checked by an independent implementation in the tests.
- The suite always comes from configuration. A token header can neither choose it, nor reach the
  ML-DSA path for a classical key or the reverse.
- Every access token is size-capped and strictly parsed before any hash, lookup or signature check.
- An ML-DSA access token never rides a browser cookie. An oversized cookie fails loudly.
- Relying parties see the new key before any token needs it. Classical-only JWKS consumers keep
  working through the overlap.
- ML-DSA passkeys are bounded, tested and visible per credential, without changing the defaults.
- The OIDC plane meets stated transport and endpoint requirements. External IdPs report their
  actual algorithm, classified legacy or `unknown`.

**Non-goals**

- **Not a JOSE library.** Only compact JWS, verified by forze's own access-token service. No JWE,
  no JWS JSON serialization, no general `jwt.decode` replacement.
- **Not ML-DSA for external IdP tokens.** An IdP's algorithm is the IdP's (§5.7).
- **Not opaque sessions.** RFC 0058 builds them. This RFC only refuses to put ML-DSA in a cookie and
  sequences the browser path behind it.
- **Not HS256 rotation or token entropy.** That is RFC 0110.
- **Not KMS-held signing keys.** A KMS-backed ML-DSA `SignerPort` is an adapter over RFC 0107's
  signing port (§8).
- **Not an authorization change.** `authz` stays domain semantics (§5.9).

## 5. Design

### 5.1 One strict parse in front of every verification (P1)

`_decode` gains a pre-parse that runs on a cache miss, for every suite, before
`get_unverified_header`, `jwt.decode` or the ML-DSA path. The size check runs on every call, hits
included, before the SHA-256.

```python
@attrs.define(slots=True, kw_only=True, frozen=True)
class AccessTokenConfig:
    ...
    max_token_bytes: int = 8192
    """Longest token accepted, in bytes, checked before anything else. Fits ML-DSA-87 (6,636 B
    with the full claim set). A deployment issuing a classical suite can lower it."""
```

The steps, in order. Each failure raises `jwt.InvalidTokenError`, so `verify_token` keeps
answering `invalid_access_token` with one message:

1. **Size:** `len(token) <= max_token_bytes`, and ASCII only.
2. **Segments:** exactly three, each non-empty, each canonical unpadded base64url (re-encoding the
   decoded bytes gives the input back).
3. **Header:** a JSON object with no duplicate member (`object_pairs_hook` refusing a repeated
   key). Its members are a subset of `{"alg", "typ", "kid"}`, the only three `issue_token` writes.
   `crit`, `jku`, `jwk`, `x5u`, `x5c`, `b64` and anything else are refused, so no header can point
   key selection at a URL. `alg` is a string, `typ` if present equals `JWT` (case-insensitive), and
   `kid` if present is a string.
4. **Verifier:** `_verifier_for(kid)`, unchanged here (RFC 0110 refines the kid-less case), then
   `header["alg"] == verifier.algorithm`.
5. **Payload:** a JSON object with no duplicate member. Classical tokens parse it here and again in
   PyJWT. The ML-DSA path parses it here only, after the signature (§5.2).

Steps 1–4 replace `jwt.get_unverified_header`. Tokens forze issued pass unchanged, because their
headers are exactly these members and orjson writes no duplicates. The parse is cheap next to the
signature check it guards. `tests/perf` measures it (§6).

### 5.2 The ML-DSA signer and verification path (P2)

**Signer.** A proposed `SignerPort` in `signing.py`:

```python
from forze.base.crypto.mldsa import MlDsaSigningKey   # RFC 0101 §5.2

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class MlDsaSigner:
    """ML-DSA JWS signer (RFC 9964), in-process key."""

    signing_key: MlDsaSigningKey = attrs.field(repr=False)
    kid: str                                     # required: no kid-less ML-DSA key

    @property
    def algorithm(self) -> str: ...              # "ML-DSA-44|65|87", from signing_key.parameter_set only

    async def sign(self, signing_input: bytes) -> bytes:
        return self.signing_key.sign(signing_input)          # empty context: RFC 9964 §5

    async def verification_key(self) -> MLDSA65PublicKey: ...  # or 44/87: a pyca key, not 0101's MlDsaVerifyingKey (below)

    async def public_jwk(self) -> dict[str, Any]:
        # {"kty": "AKP", "alg": ..., "pub": b64url(public_bytes_raw()), "use": "sig", "kid": ...}
        ...
```

- **Construction** refuses a blank `kid` and anything but an [RFC 0101](0101-native-ml-kem-and-ml-dsa-primitives-and-the-cryptography-floor.md) `MlDsaSigningKey`.
  It needs no probe of its own: `MlDsaSigningKey.generate` and `from_seed` already call
  `ensure_native` and check the seed's length, so a backend without working ML-DSA (a distro build
  on OpenSSL below 3.5 imports the module and fails only on use) is refused there, as
  `configuration`/`core.crypto.native_unsupported`, with the same length checks and refusal as
  every other ML-DSA consumer.
- **Keys** are built by the app with `MlDsaSigningKey.from_seed` from the 32-byte seed, which is
  also what the 54-byte seed-only PKCS#8 holds. Never `priv` in any JWK.
- **The verification key** is a pyca public key, rebuilt once at construction from
  `signing_key.verifying_key().public_bytes()` (for ML-DSA-65, `MLDSA65PublicKey.from_public_bytes`),
  so RFC 0101's surface stays as it is. pyca's ML-DSA public keys compare by value (§3), so the
  rebuilt key is cache-eligible under §5.3 exactly as a loaded one is (row 7).
- **Signing** takes the exact ASCII signing input `issue_token` already builds: no prehash, no
  external mu, no forze context string. RFC 9964 excludes HashML-DSA, and a context breaks every
  other verifier.

**Verifier.** `_decode` dispatches on the selected verifier's configured algorithm. It never
dispatches on the header, which §5.1 step 4 already forced to match.

```python
if verifier.algorithm in ML_DSA_ALGORITHMS:          # frozenset of the three names
    res = _verify_ml_dsa(parsed, key=key, algorithm=verifier.algorithm,
                         issuer=self.config.issuer, audience=self.config.audience)
else:
    res = jwt.decode(...)                            # unchanged classical path
_check_times(res, ...)                               # shared
```

`_verify_ml_dsa` takes §5.1's parsed segments and:

1. refuses a key whose class does not match `algorithm`;
2. refuses a signature whose length is not the suite's fixed length (2,420, 3,309 or 4,627 bytes),
   before verifying;
3. verifies over the exact signing-input bytes with no context;
4. then parses the payload (§5.1 step 5) and checks the claims PyJWT checks today, with the same
   options: `exp`, `iat`, `sub`, `iss` and `aud` required, `iss` equal to the issuer, `aud` equal
   to or containing the audience.

Each failure is an `InvalidTokenError` subclass, so the two public codes stay as they are. Verify
runs on the event loop as ES256 verification does today. Off-loading waits for a measurement that
asks for it (§6, row 11).

**Why in-house, and how small.** About a hundred lines: the parse (shared with §5.1), a length
check, one `verify` call and the claim checks. PyJWT takes the algorithm only through a global
registration, a private attribute, or a private `PyJWS` instance that still leaves the claims to
forze (§3, Alternatives). Waiting for a PyJWT release is the alternative (row 2).
If one ships RFC 9964 before P2 starts and passes the same interop and negative tests, P2 uses it
through the module-level `jwt.decode` and drops `_verify_ml_dsa`. `SignerPort` and `_decode` are
the seam, so nothing outside the service changes either way.

### 5.3 The verification cache (P2, P3)

- **P2:** `_IMMUTABLE_KEY` gains the three ML-DSA public-key classes, which meet its condition
  (§3, probed). It drops `dsa.DSAPublicKey`, which no JWS algorithm uses.
- **P3:** the cache inputs become
  `(kid, suite, key, issuer, audience, floor_revision)`.
  - The `kid` and key equality together stand for the key's identity and immutable version. A
    rotation that keeps a `kid` but changes the key still misses.
  - `suite` is the verifier's algorithm.
  - `floor_revision` is the process's floor revision (RFC 0108 §5.5), not the epoch a policy
    declares in code. It rises on every observed raise and every new withdrawal, so a withdrawal
    that leaves the epoch unchanged still misses. It is read when the verification begins, when a
    floor is wired, and is a constant otherwise.
  - A hit needs every component equal, so a raised floor, a withdrawal or a key change takes
    effect on the next request, not after the TTL.
  - On a miss, when a floor is wired, the verifier's suite must be in the effective `verify` set
    (RFC 0108 §5.1), so a token under a suite withdrawn from `verify` is refused as
    `invalid_access_token` from the next request.
- **What stays:** failures are never cached, time claims are checked on every hit, and session and
  revocation checks run after every hit.

### 5.4 Where an ML-DSA token may travel (P1 guard, P4 browser path)

- **Machine clients get ML-DSA, in a header.** An authn route whose clients send
  `Authorization: Bearer` can issue ML-DSA tokens once P2 ships. Server and proxy header limits are
  deployment facts. `max_token_bytes` is forze's cap, and the docs give the measured sizes so an
  operator can check their proxy (§7). RFC 0111's edge cap on credential headers must admit
  `max_token_bytes` plus the scheme.
- **Browsers never get one in a cookie, and never get a token split across cookies.** At 4,878
  bytes (ML-DSA-65) the token does not fit. Splitting moves the failure into reassembly code and
  multiplies the cookie budget a request spends. ML-DSA-44 fits with about 400 bytes to spare. That
  is too little for claim growth, and it sits below the package's normal target.
- **The browser's post-quantum path is RFC 0058.** An opaque session id is a random bearer secret
  resolved server-side. It carries no signature, so no signature can be forged. Its protection
  against a future quantum adversary is its entropy (RFC 0110's 32-byte floor) and its transport
  (RFC 0112). Until RFC 0058 ships, browsers keep a classical access token, recorded legacy under
  strict presets (§5.6). When RFC 0058 is scheduled is a maintainers' decision (row 13).
- **The cookie guard (P1).** `AuthnCookieCarrier.apply` checks `len(name) + len(value)` against
  `MAX_COOKIE_BYTES = 4096` for each cookie it sets. Past that it raises `configuration`, code
  `authn_cookie_too_large`, naming the cookie and never its value. The failure is loud and on the
  first login, instead of a silently dropped cookie and anonymous requests after it.
  - It is a runtime check because `forze_fastapi` cannot import `forze_identity` (the "Nothing
    imports forze_identity" contract in `pyproject.toml`), so the carrier never sees the signer.
  - The guard holds for every suite. Today's classical tokens sit far below it.
- **The suite guard (P1).** An ML-DSA-44 token (3,693 bytes) passes the size guard, so size alone
  does not hold row 8. Before it sets the access cookie, `apply` reads the token's JOSE header
  when the value is a three-segment compact JWS, and refuses an `alg` in the ML-DSA family
  whatever the size: `configuration`, code `authn_cookie_suite_refused`, naming the cookie and
  never its value. A three-segment value whose header it cannot read is refused the same way.
  Reading the header takes only base64url and JSON, so the import contract holds. A value that is not a compact JWS, such as RFC 0058's opaque session id, carries no
  header and is judged by size alone.
- **One module issues one suite.** One authn module has one `AccessTokenService` (§3). How a
  deployment issues ML-DSA to machine clients and a classical suite to browsers from one app (one
  authn module per audience, or a per-route signer) is settled in P2 (row 14).

### 5.5 Publishing keys, and the order of the migration (P2)

`jwks_document` needs no change: `MlDsaSigner.public_jwk()` returns an AKP JWK, and the document
lists every asymmetric signer it is given. The order is fixed by what verifiers can read:

1. **Check consumers, then publish.** Before the AKP key is published, the operator lists every
   JWKS consumer and checks that each loads a mixed set. PyJWT consumers skip the AKP entry (§3,
   probed) and keep verifying. A consumer that refuses the whole set is upgraded first, or the AKP
   key is published at a second path, through a second `attach_jwks_route`, while the existing
   path stays classical-only until no such consumer reads it. Then add the `MlDsaSigner` to
   `access_token_verifiers` (verify-only overlap) and to the JWKS provider while the classical
   signer still issues. Classical keys stay in the document. A JWKS holding AKP keys only would
   make every PyJWT consumer fail to load it, so the document never drops its last classical key
   while such consumers remain.
2. **Upgrade every verifier.** Inside forze that is one `AccessTokenService` per authn route, which
   HTTP and both realtime transports share. MCP takes API keys and has nothing to upgrade. Outside
   forze, every JWKS consumer must verify RFC 9964 before step 3. Forze cannot see them, so the
   operator's runbook lists them (§7).
3. **Issue.** Make the `MlDsaSigner` the `access_token_signer` and keep the classical signer in
   `access_token_verifiers` for at least `expires_in` plus the leeway (15 minutes and 10 seconds by
   default). Precondition: RFC 0110 P1, and a classical issuer that carries a `kid` (HS256 gains
   one there). A kid-less token routes to the issuing signer (`access_token.py:314-315`), so without
   them the switch refuses every live kid-less classical token; RFC 0110's kid-less verifier serves
   those issued before the `kid` was set.
4. **Retire.** Drop the classical verifier, then its JWK. Under a strict preset, RFC 0108's epoch
   floor keeps a rollback from re-admitting the classical suite.

### 5.6 Evidence and policy (P3)

The authn deps module already contributes posture findings (`module.py:545-565`). It also reports
RFC 0100 `CryptoEvidence` for its token paths, and checks RFC 0100's `CryptoPolicy` at wiring:

| Component | Purpose | Configured suite (proposed ids; RFC 0100 owns naming) |
| --- | --- | --- |
| `authn.access_token.issue` | `signature` (asymmetric) or `mac` (HS256) | `jws/ml-dsa-65`, `jws/es256`, `jws/hs256`, … |
| `authn.access_token.verify:<kid>` | as above, one row per verifier | as above |
| `authn.webauthn.<rp_id>` | `signature` | `cose/es256`, `cose/ml-dsa-65`, … one per configured algorithm |
| `oidc.<issuer>` | `signature` | the verifier's configured algorithms |

- **Wiring:** the issuing suite must be in the policy's `issue` set and every verifier's in its
  `verify` set, or wiring refuses with RFC 0100's `core.crypto.policy_denied`.
- **Classification.** "Legacy" below means a suite listed in the requirement's `legacy_suites`:
  RFC 0100 reports it `pass`/`legacy_until` before `legacy_allowed_until` and `fail`/`legacy_expired`
  on and after it. It is not a fifth status. Per issuer:
  - an HS256 issuer is a symmetric MAC within one trust domain, which RFC 0110 governs;
  - an RS/ES/EdDSA issuer is classical public-key, so legacy;
  - an ML-DSA issuer can `pass`;
  - a browser route on a classical suite is legacy with the limitation "browser path awaits opaque
    sessions";
  - an external IdP is legacy or `unknown` (§5.7).
- **Configured, not negotiated.** The evidence records what is configured. Nothing here observes
  what a remote verifier actually accepts, and the limitation says so.

### 5.7 External IdPs, discovery and JWKS (P1 requirements)

An external IdP's signature algorithm is fixed by the IdP and cannot be set locally.

- **Classification.** `OidcTokenVerifier` reports its configured algorithm list. A classical
  algorithm is legacy. An IdP whose capability cannot be read is `unknown`, which a strict preset
  refuses for a required path. An IdP issuing RFC 9964 tokens cannot be verified until PyJWT
  supports them. P2's verify path is first-party only: it stays inside `AccessTokenService` and
  reads no JWKS, and that is recorded as a limitation, not hidden.
- **Requirements on the OIDC plane:**
  - Key selection comes from a trusted issuer's configured key source, never from a URL in a token
    header (§5.1 refuses `jku`/`x5u` on the first-party path).
  - Algorithms come from configuration, never from a JWK or a discovery document. This already
    holds (`discovery.py:156-157`).
  - **Endpoint allowlist:** `OidcIdpPreset` gains an optional `allowed_endpoint_hosts`. When set,
    the host of every endpoint the preset uses, discovered or configured, must be in it. A strict
    preset requires it set, and reports `unknown` otherwise. The default stays open, because IdPs
    commonly serve keys from another host than the issuer.
  - **Cache bound:** `JwksKeyProvider.cache_ttl`, the key set's refresh bound, is capped at 5
    minutes, as `AccessTokenConfig` and `TokenCache` already are. A key absent from the most
    recently fetched key set stops verifying within that bound. The bound covers every key cache
    on the path: the provider's per-key cache is bounded by the same TTL, or off.
  - **Transport policy:** the JWKS fetch accepts the TLS context RFC 0111's transport policy
    supplies, so that leg carries evidence like every other.
- **Introspection over verified transport** (RFC 7662) stays the alternative where an IdP's
  trust boundary meets the policy. Nothing changes there.

### 5.8 Passkeys (P1)

ML-DSA passkeys are already shipped as an opt-in (§3). What remains:

- **Defaults unchanged.** `(-7, -8, -257)` stays. Adding −49 would make `check_algorithms` refuse
  wiring on any backend without ML-DSA. That is a boot failure with no config change, for apps that
  never asked. Whether a later release adds ML-DSA to the defaults, and in which position, is an
  open question (row 9): authenticators take the first listed algorithm they support, so position
  decides adoption.
- **Size bounds.**
  - The stored COSE public key is capped at `MAX_PUBLIC_KEY_BYTES = 4096` decoded bytes at
    registration. That fits ML-DSA-87's 2,592-byte key plus its CBOR framing, and refuses anything
    larger as the uniform registration failure.
  - The docs state the request-body size a passkey route needs for ML-DSA-87 (key and signature
    together), so an RFC 0096 `body_limits` entry does not refuse it.
- **Assurance per credential.** Core's `WebAuthnCredentialInfo` gains `alg: int | None = None`, a
  defaulted field, so other implementers of the contract keep building it. The adapter's
  `credential_info` fills it with the COSE id already stored on the row, and
  `AuthnWebAuthnCredentialDTO` gains the same field. The docs map each id to its family (classical,
  ML-DSA). Counts across a user base are the app's query over its own store.
- **Migration is enrolment, not conversion.** A user registers an ML-DSA passkey beside the old
  one; the existing flows allow up to `max_credentials`. The user proves it by logging in with it,
  then revokes the old one; revoking a passkey already needs a recent factor check
  ([`authn.md`](../pages/docs/integrations/authn.md) :696). Registering an algorithm says nothing about which browsers and
  authenticators implement it. The docs say so, and forze invents no private passkey protocol.

### 5.9 What stays

- **`authz` stays domain semantics.** A signed grant is at most authenticity evidence, never a
  permission by itself. Principal epochs (RFC 0069) and delegation (the `act` chain,
  `orchestrator.py:526-572`) keep governing access whatever suite signed the token.
- **Realtime connections are bounded by their credential.** The WebSocket route checks the
  credential's `expires_at` at least every 30 seconds and re-verifies each `realtime.reauth` frame
  through the same `AccessTokenService` (`ws.py:11`, `:131-133`). Socket.IO disconnects expired
  connections through an opt-in lifecycle step (`connection_lifecycle.py:55-59`). So once a
  suite's verifier is dropped, a connection admitted under it lasts at most one access-token
  lifetime, and a reauth under it is refused. Closing live connections the moment the floor
  changes belongs to RFC 0108, which owns the epoch and the floor revision.
- **The token's claims, codes and lifetimes do not change.**

### Alternatives considered

- **`jwt.register_algorithm` with an `MLDSAAlgorithm` subclass.** About twenty lines. It mutates
  PyJWT's process-global registry, so every `jwt.decode` in the process accepts the new names:
  `OidcTokenVerifier`, `nonce.py`, and the app's own code. It also breaks when PyJWT ships its own
  class under the same names. Refused (row 1).
- **Reaching into `PyJWT()._jws`.** A private attribute: one PyJWT release away from an outage.
- **A private `PyJWS()` instance with an `MLDSAAlgorithm` registered on it.** No global state: the
  registration stays on that instance (`api_jws.py:62`), and it raises once PyJWT ships the names,
  which fails loudly. But `PyJWS` checks only segments and the signature, so forze still checks the
  claims, and it still writes the `Algorithm` subclass (key preparation, sign, verify, JWK), whose
  verify is the one call `_verify_ml_dsa` makes. It saves the length check and little else, and
  adds a second parse after §5.1's. The close second (row 2).
- **A second JOSE library.** None was verified for RFC 9964 in the upstream census, and adding a
  dependency for one algorithm family costs more than the hundred lines it replaces.
- **ML-DSA-44 in cookies.** It fits today with about 400 bytes to spare. One more claim or a longer
  `kid` breaks every browser session at once, and it is below the package's normal target.
- **Splitting the token across cookies.** Rejected in the package itself as a first-line answer:
  reassembly code on the trust path, and a per-request cookie budget the edge does not control.
- **An opaque reference token resolved through introspection for browsers.** That is RFC 0058's
  session with a network hop added.

## 6. Tests

Mapped to the package's F4 gate names where one applies.

- **Parsing/fuzz** (`tests/unit/test_forze_authn/test_access_token_strict_parse.py`):
  - each §5.1 step's refusal, with the identical code: oversize, non-ASCII, two or four segments, a
    padded or non-canonical segment, a duplicate member in the header and in the payload, `crit`,
    `jku`, `jwk`, an unknown member, a non-string `kid`, and `typ` other than `JWT`;
  - a forze-issued token of each classical suite passes unchanged;
  - property-based segment mutation never raises anything but `InvalidTokenError`.
- **Downgrade** (same file and `test_signers.py`):
  - header `alg` swapped between ML-DSA and a classical name under each verifier;
  - an ML-DSA token presented to a classical-only service, and the reverse;
  - a token whose signature has the wrong length for its suite;
  - signature stripping and `alg: none`;
  - a classical token signed by a retired key after its verifier is dropped;
  - each refused with the same message.
- **ML-DSA interop (P2,** `test_mldsa_jws.py`**):**
  - forze-signed ML-DSA-44/65/87 tokens verify with an independent implementation (PyCryptodome
    ≥4.1, as a test-only dependency) over the exact signing input with an empty context;
  - tokens it signs verify in forze;
  - a signature made with a non-empty context is refused;
  - the AKP JWK round-trips, and `pub` is the raw public key;
  - if PyJWT ships RFC 9964 before P2, its implementation is a third leg.
- **Primitive KAT** stays with RFC 0101. This RFC consumes its self-test, and a backend without
  ML-DSA is refused when the signer's `MlDsaSigningKey` is built (tested with the self-test patched to report none).
- **Cache** (`test_access_token_verify_cache.py`):
  - an ML-DSA key is cached and a changed key under the same `kid` misses;
  - a raise, and a withdrawal at an unchanged epoch, each miss, and a token under a suite
    withdrawn from `verify` is then refused (P3);
  - time claims and session checks still run on a hit.
- **JWKS** (`tests/unit/test_forze_fastapi/test_jwks_route.py`):
  - the document carries AKP beside RSA;
  - PyJWT 2.15's `PyJWKSet` loads the mixed set and verifies a classical token from it;
  - a document that would drop its last classical key during an overlap is a test-asserted
    documentation example, not a runtime refusal.
- **Browser and gateway:**
  - `AuthnCookieCarrier.apply` refuses a 4,097-byte name-plus-value with `authn_cookie_too_large`
    and accepts 4,096;
  - ML-DSA-44 and ML-DSA-65 tokens through the carrier are each refused with
    `authn_cookie_suite_refused`, the ML-DSA-44 one below the size limit, and a classical token
    passes;
  - an integration test sends an ML-DSA-87 bearer token through the FastAPI stack under uvicorn,
    and asserts the server's header limit admits it;
  - proxies are deployment facts, recorded in the docs, not tested.
- **Old-token expiry** (F4 F-08 exit gate): a classical token issued before the issuer switch
  verifies through the overlap and is refused once its verifier is dropped.
- **Passkeys** (`tests/unit/test_forze_identity/authn/test_webauthn_adapter.py`):
  - registration and login with a software ML-DSA-65 authenticator (fido2's COSE −49), skipped with
    a reason when the backend lacks ML-DSA;
  - a COSE key over `MAX_PUBLIC_KEY_BYTES` refused;
  - `WebAuthnCredentialInfo` and the DTO carry `alg`;
  - defaults unchanged.
- **OIDC** (`tests/unit/test_forze_oidc/`):
  - `cache_ttl` above 5 minutes refused;
  - a key that verified a token, then left the served JWKS, is refused within `cache_ttl` of the
    change, on a fake clock;
  - a discovered endpoint outside `allowed_endpoint_hosts` refused;
  - evidence classifies an RS256 verifier as legacy.
- **Load** (`tests/perf/test_forze_identity/test_access_token_perf.py`):
  - issue and verify for ES256 and ML-DSA-65;
  - a flood of invalid ML-DSA signatures;
  - a cache-hit verify;
  - recorded as p50/p95/p99 against the merge base, with no budget set before the baseline exists.

Not tested: what browsers do with a cookie at the limit (the carrier's refusal is ours, the
browser's drop is not), and remote JWKS consumers.

## 7. Docs

- [`integrations/authn.md`](../pages/docs/integrations/authn.md):
  - `MlDsaSigner`, and that it is for machine clients;
  - the measured size table;
  - `max_token_bytes`;
  - the four-step migration of §5.5 as a runbook, with the lines "list every relying party that
    reads your JWKS, and check that each loads a mixed set, before step 1" and "each must verify
    RFC 9964 before step 3";
  - the cookie guards and their codes;
  - the passkey algorithm table, the ML-DSA opt-in with the body-size note, and the sentence
    "registering an algorithm does not mean authenticators implement it".
- [`recipes/external-bootstrap-forze-jwt.md`](../pages/docs/recipes/external-bootstrap-forze-jwt.md):
  external verifiers and AKP; classical keys stay published through the overlap.
- [`integrations/oidc.md`](../pages/docs/integrations/oidc.md):
  - an IdP's algorithm is the IdP's;
  - the legacy/`unknown` classification;
  - `allowed_endpoint_hosts` and the TTL cap.
- [`reference/errors.md`](../pages/docs/reference/errors.md): `authn_cookie_too_large` and
  `authn_cookie_suite_refused`.
- [`reference/fastapi-routes.md`](../pages/docs/reference/fastapi-routes.md): the JWKS route lists
  AKP keys.
- [`identity-tenancy-enc/identity.md`](../pages/docs/identity-tenancy-enc/identity.md): one
  paragraph on browsers versus machine clients and RFC 0058.
- **Wording that must hold:** "ML-DSA" never appears beside "quantum-proof" or "unbreakable".
  "Implements FIPS 204" never means validated. The browser paragraph states plainly that browsers
  stay on classical tokens until opaque sessions exist.
- `CHANGELOG.md` per phase.

## 8. Out of scope

- **A KMS-held ML-DSA signing key.** AWS KMS and GCP Cloud KMS sign ML-DSA through forze's locked
  SDKs (the upstream census, §9). That signer is a `SignerPort` over RFC 0107's signing port and
  lands after it. Whether AWS's `RAW` mode signs with the empty context RFC 9964 requires is
  unverified (upstream U4), so that adapter waits for an interop test. Vault Transit ML-DSA is
  Enterprise-only, and key creation must bypass hvac. RFC 0107's problem.
- **Verifying an external IdP's RFC 9964 tokens.** That waits for PyJWT, or for a demand that
  justifies extending `_verify_ml_dsa` to JWKS-sourced keys.
- **A strict JWK parser and per-endpoint token caps on the OIDC path** (F3 §2). IdP key sets are
  parsed by PyJWT's `PyJWKClient` from the configured issuer's key source, and RFC 0111's
  credential-header cap bounds every inbound token, an IdP's included. §5.1's parse is for the
  tokens forze issues. Added when an IdP key set or token shape asks for it.
- **JWK thumbprint `kid`s for AKP keys.** The `kid` stays operator-supplied. A thumbprint needs
  RFC 9964's member definition checked against an interop test first. It is added when a relying
  party asks.
- **Signed portable grants, signed messages and webhooks.** RFCs 0107 and 0114, and demand-gated
  there.
- **A guard against revoking the last phishing-resistant factor.** Revocation already needs a
  recent factor check. A rule keeping one passkey or TOTP credential alive belongs to RFC 0086's
  factor policy, and is added when a deployment asks.
- **HS512 and HS256 rotation.** RFC 0110.
- **Credential header caps at the edge.** RFC 0111 proposes one (`max_credential_bytes`, its row
  19). It must admit `max_token_bytes` plus the `Bearer ` scheme. The sizes measured here are the
  input to that row. The ASGI server and the proxy keep their own limits.
- **Off-loading verification to a thread pool.** Only if the §6 benchmark shows ML-DSA verify
  blocking the loop measurably.

## 9. Risks

- **Read as "forze is post-quantum".** Only machine-client access tokens are, and only when an
  operator switches the signer. Browsers stay classical until RFC 0058. Mitigation: the legacy
  evidence row and the docs paragraph. The CHANGELOG entry names the scope.
- **An in-house verifier is security code forze now owns.** Mitigation:
  - it is small and parses before it verifies;
  - the suite is pinned by configuration;
  - it is interop-tested against an independent implementation, and fuzzed;
  - row 2 replaces it with PyJWT's when one ships and passes the same tests.
- **A JWKS consumer that is not PyJWT** may handle an unknown `kty` differently: refusing the whole
  set instead of skipping the key. Mitigation: the runbook's step 1 checks each consumer before
  the AKP key is published, and while a consumer that refuses a mixed set remains, the AKP key
  is published at a second path and the existing one stays classical-only.
- **Tokens forze did not issue stop verifying.** Row 5's parse is exact to what `issue_token`
  writes. Another holder of a shared HS256 secret (RFC 0110 §5.5) may mint tokens with other header
  members (`cty`, `x5t`, `crit`) or a padded segment; those are refused after P1. Mitigation: the
  CHANGELOG names the change, and a deployment with such a minter moves it to forze's issuer or to
  an asymmetric signer.
- **`max_token_bytes` too small for a custom deployment.** It is configurable. The refusal is
  `invalid_access_token`, which hides the cause from the client and logs it server-side.
- **The cookie guard turns a silent failure into a 500.** Intended: the failure lands on the first
  login, in testing, not as anonymous requests in production.
- **Backend drift.** A deployment's runtime image may ship a `cryptography` built against an
  OpenSSL without ML-DSA. Mitigation: refusal at construction through RFC 0101's self-test, never
  at first sign.

## 10. Unresolved questions

- **When RFC 0058 is scheduled** (row 13): a maintainers' decision. This RFC supplies a reason
  (browsers' post-quantum path), not a named deployment, which RFC 0058's status asks for.
- **ML-DSA passkeys in the defaults** (row 9): settled by RFC 0101's floor and by evidence that
  mainstream authenticators offer −49.
- **One app, two suites** (row 14): settled in P2 by whether two authn modules with distinct routes
  merge in one registry, or whether a per-route signer is smaller.
- **PyJWT's timing** (row 2): settled by PyJWT's release status when P2 is picked up.
- **Implementation is free to settle:** the exact `_verify_ml_dsa` error subclasses, whether the
  duplicate-member hook is shared with RFC 0113's manifest parser, and the perf test's sizes.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | No process-global PyJWT registration (`jwt.register_algorithm`) and no private PyJWT attribute (`PyJWT()._jws`). A global registration changes what every `jwt.decode` in the process accepts, `OidcTokenVerifier`'s and the app's included, and collides with PyJWT's own class when it ships. |
| 2 | `ASSUMED` | ML-DSA verification is an in-house path over `cryptography` inside `AccessTokenService` (`_verify_ml_dsa`), about a hundred lines, compact JWS only. If a PyJWT release supports RFC 9964 before P2 starts, needs no global registration and passes the same interop and negative tests, P2 uses it through the module-level `jwt.decode` instead. A private `PyJWS()` instance with a registered `MLDSAAlgorithm` (per instance, no global state) is the close alternative; it saves little, because forze would still check the claims and write the algorithm class. `SignerPort` and `_decode` are the seam, so any of these is internal. |
| 3 | `LOCKED` | The suite comes from configuration: the verifier selected by `kid` fixes the algorithm, and the header's `alg` must equal it. The dispatch to the ML-DSA path is on the verifier's configured algorithm, never the header's. Reversing this reopens algorithm confusion for every suite. |
| 4 | `LOCKED` | RFC 9964 exactly: an empty context; the exact ASCII signing input; no prehash, no external mu and no forze context; AKP JWKs with `pub` the raw public key; `priv` never published. External verifiers interoperate only with the standard form, so a departure breaks every relying party. |
| 5 | `ASSUMED` | Every access token, every suite, passes one strict parse before any hash, lookup or signature: `max_token_bytes` (default 8,192), three canonical base64url segments, no duplicate JSON members, header members a subset of `alg`/`typ`/`kid`, and `typ` equal to `JWT` when present. Forze-issued tokens already satisfy it, so legacy tokens pass; a token another holder of a shared HS256 secret minted may not (§9). **Amended by rows 19 and 20.** |
| 6 | `ASSUMED` | `MlDsaSigner(signing_key, kid)` takes RFC 0101's `MlDsaSigningKey`: the algorithm is derived from its parameter set, and `kid` is required. A backend without working ML-DSA is refused when the key is built, by 0101's `ensure_native`, so length checks and the refusal are 0101's for every consumer. Keys are built from the seed. Local keys only; a KMS-held signer is an RFC 0107 adapter. |
| 7 | `ASSUMED` | The verify cache admits the ML-DSA public-key classes, which compare by value and are immutable on `cryptography` 50.0.2 (probed), and drops `dsa.DSAPublicKey`. In P3 its inputs become `(kid, suite, key, issuer, audience, floor_revision)`, with RFC 0108's floor revision when wired, which rises on every raise and every new withdrawal; a miss checks the verifier's suite against the effective `verify` set. Failures stay uncached; time, session and revocation checks run on every hit. |
| 8 | `LOCKED` | An ML-DSA access token never rides a browser cookie, and no token is split across cookies. The browser's post-quantum path is RFC 0058's opaque session; until it ships, browsers keep a classical token, recorded legacy under strict presets. Grounded in a measurement: an ML-DSA-65 token is 4,878 bytes against a 4 KB cookie. Locked because the carrier guard, the machine-client scope of P2 and RFC 0058's sequencing all rest on it. |
| 9 | `OPEN` | Whether a later release adds ML-DSA (COSE −49) to `WebAuthnConfig.algorithms`' defaults, and in which position. Authenticators pick the first listed algorithm they support. Settled by RFC 0101's floor (so `check_algorithms` cannot refuse a default on a supported install) and by evidence of authenticator support. Until then the defaults stay `(-7, -8, -257)`. |
| 10 | `ASSUMED` | Passkey bounds and reporting: the stored COSE key is capped at 4,096 decoded bytes at registration; core's `WebAuthnCredentialInfo` gains a defaulted `alg: int \| None`, filled by the adapter, and `AuthnWebAuthnCredentialDTO` carries it; the docs state the request-body size ML-DSA-87 passkeys need. Migration is enrolment beside the old passkey, proof by login, then revocation. |
| 11 | `ASSUMED` | Verification runs on the event loop, as ES256 does today. Off-loading is added only when the §6 benchmark shows ML-DSA verify blocking the loop measurably. |
| 12 | `ASSUMED` | Migration order: check that every JWKS consumer loads a mixed set, and while one does not, keep its path classical-only and publish the AKP key at a second path; then publish the AKP key beside the classical keys; upgrade every verifier (one service per authn route in forze, plus each external JWKS consumer); issue, only once RFC 0110 P1 has shipped and the classical issuer carries a `kid`, since a kid-less token otherwise routes to the new issuer and is refused; retire after `expires_in` plus the leeway. The JWKS document keeps a classical key while classical-only consumers remain, because PyJWT refuses an AKP-only set and skips AKP in a mixed one (probed). **Amended by row 27.** |
| 13 | `OPEN` | When RFC 0058 is scheduled. This RFC gives it a reason (the browser's post-quantum path) but not the named deployment its status line asks for. A maintainers' decision; the browser phase (P4) waits on it. |
| 14 | `OPEN` | How one app issues ML-DSA to machine clients and a classical suite to browsers: one authn module per audience, or a per-route signer on one module. Settled in P2 by whether two authn modules with distinct routes merge in one registry. **Settled by row 23.** |
| 15 | `ASSUMED` | `AuthnCookieCarrier.apply` refuses a cookie whose name plus value exceeds 4,096 bytes, with `configuration`, code `authn_cookie_too_large`, naming the cookie and never its value. It also refuses an access token whose compact-JWS header names an ML-DSA `alg`, whatever its size, with code `authn_cookie_suite_refused`, because ML-DSA-44 fits under the size limit. Both are runtime checks because `forze_fastapi` may not import `forze_identity`. **Amended by row 21.** |
| 16 | `ASSUMED` | OIDC requirements: `JwksKeyProvider.cache_ttl` is capped at 5 minutes, and a key absent from the most recently fetched set stops verifying within it, so the provider's per-key cache is bounded by the same TTL, or off; `OidcIdpPreset.allowed_endpoint_hosts` is optional, covers every endpoint the preset uses, and is required under strict presets (otherwise `unknown`); algorithms are never read from a JWK or a document; the JWKS fetch takes RFC 0111's TLS context. **Amended by row 22.** |
| 17 | `ASSUMED` | Evidence (P3): the authn module reports RFC 0100 `CryptoEvidence` per issuing signer, per verifier, per passkey algorithm set and per OIDC verifier. The issue and verify suites are checked against the policy at wiring (`core.crypto.policy_denied`). HS256 is classified as a symmetric MAC in one trust domain (RFC 0110), classical public-key suites as legacy, and external IdPs as legacy or `unknown`. The evidence records configuration, not what remote verifiers accept. |
| 18 | `ASSUMED` | `authz` is untouched. Signed grants are at most authenticity evidence, and principal epochs and delegation keep governing access whatever suite signed the token. |
| 19 | `ASSUMED` | **The strict JSON read also refuses `NaN`, `Infinity`, a number that overflows to infinity, a BOM and invalid UTF-8.** Row 5 names duplicate members only. Amends row 5. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-862 and D-878 (Unit 74). |
| 20 | `ASSUMED` | **The size and ASCII check runs before any hash; the strict parse runs on a cache miss, before any key lookup or signature check.** This is §5.1's order; row 5 put the whole parse before any hash. Amends row 5. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-876 (Unit 74). |
| 21 | `ASSUMED` | **A three-segment access cookie whose header cannot be read, or whose `alg` is not a string, is refused as `authn_cookie_suite_refused`.** Amends row 15. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-864 (Unit 74). |
| 22 | `ASSUMED` | **`allowed_endpoint_hosts` matches host names without case or port.** It checks the configured JWKS URI and every metadata endpoint; the issuer's host is not checked. Amends row 16. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-869 (Unit 74). |
| 23 | `ASSUMED` | **One app issues ML-DSA to machine clients and a classical suite to browsers with one authn module per audience, each with its own route and signer, merged in one registry.** A route verifies only its module's signers unless its module lists the other's in `access_token_verifiers`; one JWKS document serves both. No per-route signer. Two modules share one source limit when given the same `ConfigurableSourceLimit`; each building its own from a `SourceLimitConfig` conflicts when the registry is built. Settles row 14. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1450 and D-1600 (Units 88 and 91). |
| 24 | `ASSUMED` | **`_verify_ml_dsa` verifies through RFC 0101's `MlDsaVerifyingKey`, built per verification over the verifier's pyca key, so the class and length checks and the empty context are 0101's; a `CoreException` from it becomes `jwt.InvalidSignatureError`.** Amends §5.2 steps 1 to 3. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1452 (Unit 88). |
| 25 | `ASSUMED` | **The ML-DSA path judges claims as `jwt.decode` does under the classical options, pinned by a parity test: a `null` required claim is missing, `sub` and `jti` are strings, `aud` is the audience or a list of strings holding it, and the payload is read only once the signature holds.** Amends §5.2 step 4. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1453 (Unit 88). |
| 26 | `ASSUMED` | **The PyCryptodome interop leg is a module that skips unless PyCryptodome's ML-DSA imports, run weekly and on demand by the crypto-interop workflow with `pycryptodome>=4.7`; it is not a test-only dependency.** Amends §6 ML-DSA interop. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1454 (Unit 88). |
| 27 | `ASSUMED` | **Issue once RFC 0110 P1 has shipped.** The ML-DSA signer always carries a `kid`, so a classical issuer without one stays the one kid-less verifier through the overlap and need not gain a `kid` first. Amends row 12 and §5.5 step 3. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1456 (Unit 88). |
| 28 | `ASSUMED` | **Forze's issuer refuses to issue a token over `max_token_bytes`, as a `configuration` error, so a cap too small for the signature suite fails at the first login.** Verify still refuses such a token as `invalid_access_token`. Amends §9. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1457 (Unit 88). |

## 12. Phasing

- **P1, execution-ready, one PR:**
  - §5.1 (strict parse and `max_token_bytes`);
  - §5.4's cookie guards, size and suite;
  - §5.7's OIDC requirements;
  - §5.8 (passkey bounds, the DTO field and ML-DSA passkey tests);
  - the parsing, downgrade, cookie, passkey and OIDC tests, and the docs for these.

  P1 needs no post-quantum primitive beyond the opt-in fido2 path that already ships.
- **P2, after RFC 0101 raises the `cryptography` floor and ships its self-test, and after RFC 0110
  P1** (a classical issuer must carry a `kid`, and kid-less tokens need a kid-less verifier, before
  §5.5's switch):
  - §5.2 (`MlDsaSigner`, `_verify_ml_dsa`) and §5.3's allowlist change;
  - §5.5's runbook;
  - interop, JWKS and old-token-expiry tests, and the perf baseline.

  This differs from F4's ordering, which puts F-08 after F-07: the local signer needs no general
  signing port. Only a KMS-held signer waits for RFC 0107.
- **P3, after RFCs 0100 and 0108:** §5.3's floor revision and miss-path policy check, §5.6's
  evidence and policy checks.
- **P4, after RFC 0058 ships (row 13):** browsers move to opaque sessions. This RFC adds nothing
  there beyond the legacy row disappearing for routes that switch.
- **Demand-gated:** a KMS-held ML-DSA signer (after RFC 0107), ML-DSA passkeys in the defaults
  (row 9), external RFC 9964 IdP tokens, AKP thumbprint `kid`s and off-loaded verification.
