# Unit 88 · RFC 0109 P2 — the ML-DSA signer, its verify path and the migration runbook (#1144)

Branch `feature/rfc0109-p2`, from `main` at `902889855`. This is §12's P2, one PR:

- §5.2: `MlDsaSigner` (`signing.py`) over RFC 0101's `MlDsaSigningKey`, whose API is unchanged,
  and `_verify_ml_dsa` (`access_token.py`), which `_decode` takes when the selected verifier's
  algorithm is an ML-DSA one;
- §5.3's P2 half: `_IMMUTABLE_KEY` gains `MLDSA44PublicKey`, `MLDSA65PublicKey` and
  `MLDSA87PublicKey`;
- §5.5's runbook, in `authn.md`, and the rest of §7's P2 docs;
- §6's interop, JWKS, cache, gateway and old-token-expiry tests, and the perf baseline;
- row 14, settled by building the answer (D-1450).

Nothing from P3 or P4 is built, nor any demand-gated item: no floor revision in the cache inputs,
no miss-path policy check, no §5.6 evidence or policy, no strict-preset requirement or OIDC
classification (D-870), no KMS signer, no ML-DSA passkey default, no external RFC 9964 IdP
tokens, no AKP thumbprint `kid`s, no off-loaded verification. RFC 0107's types are not used.
`MlDsaSigner` reports no crypto evidence: `AuthnDepsModule`'s signer records cover HMAC signers
only (`configs.py::signer_record`), as for `LocalAsymmetricSigner`, until row 17's P3 records.

Unit 74's deferrals that P2 closes: D-872's uvicorn test now sends a signed ML-DSA-87 token, which
the app verifies (`test_a_signed_ml_dsa_87_token_reaches_the_app_and_verifies`, h11 and
httptools); D-873's docs are written; D-874's measurement now has `tests/perf` benchmarks. D-871
was closed by RFC 0111 P1 (Unit 76), whose transport floor admits each JWKS leg.

Row 11 holds on a measurement. Each path was timed by driving `AccessTokenService`'s coroutines
directly (no event loop), median of 15 per-round medians, cache off for a miss, on Python 3.14.8
and `cryptography` 50.0.2. Four interleaved runs, `main` (`902889855`) then the branch, one
process each; ranges are over the four runs, p95 and p99 from the first branch run:

| Path | `main` | branch | branch p95 | branch p99 |
|---|---|---|---|---|
| verify, miss, HS256 | 63.97–65.26 µs | 63.89–65.58 µs | 75.4 µs | 87.5 µs |
| verify, miss, ES256 | 125.28–127.14 µs | 124.49–128.16 µs | 142.7 µs | 161.9 µs |
| verify, miss, EdDSA | 137.13–139.06 µs | 135.21–148.32 µs | 146.6 µs | 160.2 µs |
| verify, hit, HS256 | 5.04–5.14 µs | 4.94–5.08 µs | 5.2 µs | 6.0 µs |
| verify, hit, ES256 | 7.70–7.88 µs | 7.87–8.45 µs | 9.9 µs | 17.2 µs |
| issue, HS256 | 11.38–11.62 µs | 11.40–11.73 µs | 12.4 µs | 17.2 µs |
| issue, ES256 | 39.00–39.94 µs | 39.14–40.07 µs | 43.9 µs | 53.6 µs |
| verify, miss, ML-DSA-65 | — | 171.06–177.85 µs | 186.8 µs | 201.1 µs |
| verify, miss, ML-DSA-87 | — | 250.43–260.01 µs | 275.3 µs | 293.4 µs |
| verify, hit, ML-DSA-65 | — | 7.26–7.66 µs | 7.6 µs | 9.2 µs |
| verify, hit, ML-DSA-87 | — | 8.25–9.16 µs | 8.5 µs | 10.0 µs |
| issue, ML-DSA-65 | — | 596.18–619.23 µs | 1,792 µs | 2,830 µs |
| issue, ML-DSA-87 | — | 704.16–718.34 µs | 1,970 µs | 2,731 µs |

The classical paths show no change beyond the spread between runs of one tree. An ML-DSA-65
verify costs about 1.4 times an ES256 one and an ML-DSA-87 verify about twice; both stay on the
event loop. Of a 171 µs ML-DSA-65 miss, pyca's verify is 137 µs (ES256's 53 µs), and building
RFC 0101's `MlDsaVerifyingKey` per call 0.85 µs (D-1452). Issuing is dominated by the hedged
signature (pyca: 588 µs for ML-DSA-65, 687 µs for ML-DSA-87), whose rejection loop gives the long
tail. Through the `tests/perf` benchmark, whose async fixture adds about 50 µs a call (an HS256
verify there is 117 µs against 64 µs driven directly), a flood of invalid ML-DSA-65 signatures
costs 229 µs a token (p99 316 µs) against 176 µs (p99 263 µs) for ES256
(`test_invalid_signature_benchmark`); nothing about a refusal is cached.

Twenty deliberate breaks were each applied and reverted, and the ML-DSA, cache, strict-parse,
signer, JWKS, cookie and two-suite tests run against each: the alg check removed; verifying under
a context; reading the payload before the signature; `iat` not required; `iss`, the `aud` shape,
its members, its containment, `sub` and `jti` each unchecked; the ML-DSA keys dropped from
`_IMMUTABLE_KEY`; the signing input cut to the header; the signature taken from the payload
segment; the signer signing under a context; the JWK's `pub` truncated; its `alg` dropped; the
`kid` and the signing key each unchecked; the algorithm lowercased; dispatch on the header's `alg`.
Nineteen fail a test. Dispatch on the header's `alg` passes them all, and is equivalent: the
header's `alg` has already been checked equal to the verifier's. It stays on the verifier's, as
row 3 has it.

**Drift count: 0.** There are eight entries, D-1450 to D-1457: seven `spec-gap` and one
`discovery`. No `LOCKED` row is departed from.

## D-1450 — Row 14: one authn module per audience

- **Touches:** row 14 (`OPEN`): "one authn module per audience, or a per-route signer on one
  module. Settled in P2 by whether two authn modules with distinct routes merge in one registry";
  §5.4 "One module issues one suite".
- **Found:** they merge. Two `AuthnDepsModule`s, one for a `machine` route signing with
  ML-DSA-65 and one for a `browser` route signing with ES256, each with its own kernel, join one
  `DepsRegistry` beside the documents, counter, transaction manager and keyring they share:
  - each route logs in through `build_authn_registry` and gets its own suite's token, and refuses
    the other route's token;
  - a route accepts both once its module lists the other signer in `access_token_verifiers`;
  - one `jwks_document(es256, ml_dsa)` serves both, `EC` and `AKP`;
  - they merge with the same route features on both: lockout, events, allow-all, second factors,
    passkeys.

  The one exception is D-1451.
- **Built:** no source change; the answer is the composition the modules already allow. A
  per-route signer would change every consumer of `shared.access_svc`, so it is not built. The
  docs give the two-module shape under "One app, two suites" in `authn.md`, and `identity.md`
  points to it.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_one_app_two_suites.py`, nine cases.
- **Class:** `spec-gap`: settled by the build the RFC scheduled.
- **Proposed row (settles row 14):** `ASSUMED` — "One app issues ML-DSA to machine clients and a
  classical suite to browsers with one authn module per audience, each with its own route and
  signer, merged in one registry. A route verifies only its module's signers unless its module
  lists the other's in `access_token_verifiers`; one JWKS document serves both. No per-route
  signer. Only one of the modules may set `source_limit` (D-1451)."

## D-1451 — Two authn modules cannot both set `source_limit`

- **Touches:** row 14; D-1450.
- **Found:** `AuthnDepsModule` registers the application's `SourceLimitDepKey` as a plain
  dependency when `source_limit` is set, and two plain registrations of one key always conflict
  (`store.py::_reject_plain_conflicts`). Two modules that both set it fail when the registry is
  built: "Conflicting plain dependencies: authn_source_limit". With one setting it, they merge,
  and the other module's routes have no limit per source; lockout still applies.
- **Built:** nothing in `src/`. The test pins both outcomes, and the "One app, two suites" docs
  say only one module can set it.
- **Evidence:** `test_one_app_two_suites.py::test_only_one_module_sets_a_source_limit`.
- **Belongs:** a source limit keyed per route, or registered once by the application for every
  route. Either changes `AuthnDepsModule`, outside this RFC.
- **Class:** `discovery`: only wiring two modules side by side showed it.
- **Proposed row:** none beyond D-1450's, which states the limit.

## D-1452 — `_verify_ml_dsa` verifies through RFC 0101's `MlDsaVerifyingKey`

- **Touches:** §5.2's verifier, steps 1 to 3 ("refuses a key whose class does not match
  `algorithm`"; "refuses a signature whose length is not the suite's fixed length"; "verifies
  over the exact signing-input bytes with no context"), its sketch
  (`verifier.algorithm in ML_DSA_ALGORITHMS`, `_verify_ml_dsa(parsed, …, algorithm=…)`); row 6
  ("length checks and the refusal are 0101's for every consumer").
- **Built:**
  - `_parse` keeps the decoded signature segment (`_Parsed.signature`).
  - `_verify_ml_dsa(token, parsed, *, key, parameter_set, issuer, audience)` wraps the
    verifier's pyca key in `MlDsaVerifyingKey(parameter_set, key=key)` and calls `verify`. The
    wrapper's constructor checks the key's class (step 1), and `verify` checks the length
    before the backend sees it (step 2) and uses the empty context (step 3). Any
    `CoreException` from either becomes `jwt.InvalidSignatureError`, so the two public codes
    stay. The signing input is the token up to its last `.`, as ASCII bytes.
  - The dispatch table is `ML_DSA_PARAMETER_SETS` (`signing.py`), from JWS name to parameter
    set, which both the dispatch and `MlDsaSigner.algorithm` read; it plays the sketch's
    `ML_DSA_ALGORITHMS`.
  - The signer's `verification_key()` is the pyca key §5.2 names, rebuilt once at construction
    through an attrs factory, so the cache compares it by value.
- **Evidence:** `test_mldsa_jws.py::TestTheVerifyPath` (`::test_a_signature_of_the_wrong_length_is_refused`,
  `::test_a_verifier_holding_a_key_of_another_parameter_set_refuses`,
  `::test_a_signature_made_with_a_context_is_refused`); the perf header (0.85 µs for the wrapper).
- **Class:** `spec-gap`: §5.2 describes the checks as `_verify_ml_dsa`'s own, while row 6 puts
  them in RFC 0101.
- **Proposed row:** "`_verify_ml_dsa` verifies through RFC 0101's `MlDsaVerifyingKey`, built per
  verification over the verifier's pyca key, so the class and length checks and the empty
  context are 0101's; a `CoreException` from it becomes `jwt.InvalidSignatureError`. Amends §5.2
  steps 1 to 3."

## D-1453 — The ML-DSA claim checks are PyJWT's, as PyJWT applies them

- **Touches:** §5.2 step 4 ("checks the claims PyJWT checks today, with the same options: `exp`,
  `iat`, `sub`, `iss` and `aud` required, `iss` equal to the issuer, `aud` equal to or containing
  the audience").
- **Found:** with those options, PyJWT 2.15 checks more than the list: a required claim that is
  `null` is missing; `sub` and any `jti` must be strings; `aud` must be a string or a list of
  strings.
- **Built:** `_verify_ml_dsa` reads the payload only after the signature verifies, strictly
  (`_json_object`), then: a required claim absent or `null` raises
  `jwt.MissingRequiredClaimError`; an `iss` other than the issuer, an `aud` that is not the
  audience or a list of strings holding it, a `sub` that is not a string, or a `jti` that is not
  a string raises `jwt.InvalidTokenError`. The times stay with `_check_times`, shared by both
  paths. `_REQUIRED_CLAIMS` holds the five names for both, `jwt.decode`'s `require` included.
- **Evidence:** `test_mldsa_jws.py::TestTheVerifyPath::test_the_claims_are_judged_as_jwt_decode_judges_them`,
  34 claim sets, each judged the same as an HS256 token through `jwt.decode`;
  `::test_the_payload_is_read_only_once_the_signature_holds`.
- **Class:** `spec-gap`.
- **Proposed row:** "The ML-DSA path judges claims as `jwt.decode` does under the classical
  options, pinned by a parity test: a `null` required claim is missing, `sub` and `jti` are
  strings, `aud` is the audience or a list of strings holding it, and the payload is read only
  once the signature holds. Amends §5.2 step 4."

## D-1454 — The PyCryptodome leg runs in the crypto-interop workflow

- **Touches:** §6 ML-DSA interop ("PyCryptodome ≥4.1, as a test-only dependency", in
  `test_mldsa_jws.py`).
- **Built:**
  - `tests/unit/test_forze_authn/test_mldsa_jws_interop.py`, apart from `test_mldsa_jws.py`, skips
    unless `Crypto.PublicKey.MLDSA` imports, as RFC 0101's module does (D-809). For ML-DSA-44,
    65 and 87: a forze token verifies in PyCryptodome from the JWK's `pub`, and fails there under
    a context; the JWK's `pub` is PyCryptodome's public key from the same seed; a PyCryptodome
    token verifies in forze; a PyCryptodome signature made with a context is refused.
  - `.github/workflows/crypto-interop.yml` runs it beside RFC 0101's module, with
    `pycryptodome>=4.7` installed over the locked environment.
  - No test-only dependency: the lock's PyCryptodome is 3.23.0 through minio, which has no
    ML-DSA, and D-809 kept it out of the lock.
  - PyJWT 2.15.1, the latest release (the lock has 2.15.0), has no ML-DSA, so there is no third
    leg and row 2's in-house path stays.
- **Evidence:** 12 passed with PyCryptodome 4.7.0 installed (30 with RFC 0101's module); a skip
  with the locked 3.23.0.
- **Class:** `spec-gap`: the lock's PyCryptodome was knowable.
- **Proposed row:** "The PyCryptodome interop leg is a module that skips unless PyCryptodome's
  ML-DSA imports, run weekly and on demand by the crypto-interop workflow with
  `pycryptodome>=4.7`; it is not a test-only dependency. Amends §6 ML-DSA interop."

## D-1455 — The tests and the benchmark sit where the house puts them

- **Touches:** §6 Downgrade ("same file and `test_signers.py`"), Old-token expiry, Load
  (`tests/perf/test_forze_identity/test_access_token_perf.py`).
- **Built:**
  - The ML-DSA downgrade cases (header `alg` swapped to each other name, ML-DSA tokens to a
    classical service and back, wrong lengths, stripped signatures) are in `test_mldsa_jws.py`
    with the rest of the ML-DSA path.
  - Old-token expiry is `test_mldsa_jws.py::TestTheMigration`, run for an HS256 issuer without a
    `kid` and an ES256 issuer with one, through `build_authn_shared_services`: the old token
    verifies through publish and overlap, is refused once its verifier is dropped, and expires
    at `expires_in` plus the leeway even inside the overlap.
  - The benchmark is `tests/perf/test_forze_access_token_perf.py`: `tests/perf` keeps in-process
    benchmarks flat and gives a directory only to container-backed suites. It times issue (HS256,
    ES256, ML-DSA-65, ML-DSA-87), a cache-off verify and a cache hit (both `perf_gate`), and a
    flood of invalid ES256 and ML-DSA-65 signatures, each with p50, p95 and p99 in `extra_info`.
    The gate compares against the merge base from the next PR on; this one is head-only.
- **Evidence:** the files named.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-1456 — A classical issuer without a `kid` moves without gaining one

- **Touches:** row 12 ("issue, only once RFC 0110 P1 has shipped and the classical issuer
  carries a `kid`"); §5.5 step 3 ("Precondition: RFC 0110 P1, and a classical issuer that carries
  a `kid`").
- **Found:** RFC 0110 P1 is enough. A token without a `kid` verifies under the one signer
  without a `kid`, issuing or verifying (Unit 70's rule). `MlDsaSigner` always has a `kid`, so
  during the overlap the old kid-less signer in `access_token_verifiers` is that one signer, and
  serves every token it issued.
- **Built:** the runbook says a classical signer without a `kid` keeps verifying the tokens it
  issued without one, and does not ask for a `kid` first. `TestTheMigration`'s HS256 case runs
  the whole migration with a kid-less issuer.
- **Evidence:** `test_mldsa_jws.py::TestTheMigration::test_a_token_issued_before_the_switch_verifies_until_its_verifier_is_dropped[hs256-without-kid]`.
- **Class:** `spec-gap`: §5.5 already names RFC 0110's kid-less verifier, and the ML-DSA
  signer's required `kid` makes the old issuer that verifier.
- **Proposed row:** "Issue once RFC 0110 P1 has shipped. The ML-DSA signer always carries a
  `kid`, so a classical issuer without one stays the one kid-less verifier through the overlap
  and need not gain a `kid` first. Amends row 12 and §5.5 step 3."

## D-1457 — The issuer refuses a token over `max_token_bytes`

- **Touches:** §9 "`max_token_bytes` too small for a custom deployment" ("The refusal is
  `invalid_access_token`"); row 5 (the cap).
- **Found:** in review. Under `max_token_bytes=2048`, `MlDsaSigner` issues ML-DSA-44 tokens of
  about 3,690 bytes, and verify refuses every one as `invalid_access_token`. An ML-DSA signature
  alone outgrows a small cap, so the misconfiguration shows only as every request failing.
- **Built:** `issue_token` raises `configuration` ("The issued access token is longer than
  max_token_bytes …") for a token over the cap, as the cookie carrier refuses an oversized token
  at issue. Verify is unchanged. The check covers every signer; it is one length comparison.
- **Evidence:** `test_mldsa_jws.py::TestTheSigner::test_a_token_over_the_size_cap_is_refused_when_issued`,
  red before the check.
- **Class:** `spec-gap`: §9 sized the refusal for tokens minted outside forze; forze's own
  issuer can refuse first.
- **Proposed row:** "Forze's issuer refuses to issue a token over `max_token_bytes`, as a
  `configuration` error, so a cap too small for the signature suite fails at the first login.
  Verify still refuses such a token as `invalid_access_token`. Amends §9."

## Close-out: `LOCKED` rows

- **Row 1, honored.** No `jwt.register_algorithm`, no `PyJWS` instance and no private PyJWT
  attribute: `git diff origin/main -- src | grep -E "register_algorithm|_jws|PyJWS"` prints
  nothing. The classical path still calls the module-level `jwt.decode`.
- **Row 3, honored.** `_decode` dispatches on `ML_DSA_PARAMETER_SETS.get(verifier.algorithm)`,
  after the check that the header's `alg` equals the verifier's.
  `test_mldsa_jws.py::TestTheVerifyPath::test_a_header_alg_other_than_the_verifiers_is_refused`
  swaps it to ML-DSA-44, ML-DSA-87, ES256, HS256, EdDSA and `none`;
  `::test_an_ml_dsa_token_is_refused_by_a_classical_service_and_the_reverse`.
- **Row 4, honored.** Empty context on both sides, the exact ASCII signing input, no prehash or
  mu, an `AKP` JWK of `kty`, `alg`, `pub` (the raw public key), `use` and `kid`, never `priv`:
  `TestTheSigner::test_the_signature_is_over_the_signing_input_with_the_empty_context`,
  `::test_the_jwk_is_akp_with_the_raw_public_key_and_no_private_part`, and the PyCryptodome
  module (D-1454).
- **Row 8, honored.** `test_cookie_carrier_guards.py::test_a_token_ml_dsa_signer_issued_is_refused`
  sends ML-DSA-44 and ML-DSA-65 tokens from the real signer through the carrier:
  `authn_cookie_suite_refused`. The docs scope `MlDsaSigner` to clients sending
  `Authorization: Bearer`, and say browsers keep classical tokens until opaque sessions exist.

**Rows followed as written:**

- row 2: the in-house path, PyJWT having no ML-DSA (D-1454);
- row 6: `MlDsaSigner(signing_key, kid)`, the algorithm from the parameter set, `kid` required, a
  backend without ML-DSA refused when the key is built (`::test_a_backend_without_ml_dsa_builds_no_key_to_sign_with`);
- row 7's P2 half: the ML-DSA classes are cacheable, a hit still expires, and a changed key under
  one `kid` misses (`test_access_token_verify_cache.py::test_an_ml_dsa_hit_still_expires`,
  `::test_a_changed_ml_dsa_key_under_the_same_kid_misses_and_refuses`). `dsa.DSAPublicKey` was
  already gone before this unit;
- row 11: on the event loop, on the measurement above;
- row 12: the order, with D-1456's precondition.

## Self-audit findings (2026-12-08)

A pass over the whole branch after the entries above. It found seven defects, all fixed on the
branch.

- **The signer set its public key through `object.__setattr__`,** which the frozen-bypass gate
  bans in `src/`. It is an attrs factory now (`_ml_dsa_public_key`), which also does the
  signing-key check; the break that drops that check still fails
  `::test_anything_but_a_typed_signing_key_is_refused`.
- **The public-key table had no type,** so mypy refused `from_public_bytes` on it.
- **The uvicorn test called `httpx.get` inside a coroutine,** blocking the loop it ran on. It
  uses `httpx.AsyncClient`.
- **§6 asked that time claims still run on a hit, and no ML-DSA test showed it.**
  `test_an_ml_dsa_hit_still_expires` does.
- **The docs said ML-DSA signing costs fifteen times an ES256 signature.** The measurement is of
  issuing a token: fifteen times for ML-DSA-65, eighteen for ML-DSA-87. The page now says so.
- **The docs said a second `source_limit` is refused when the registry is built.** It is refused
  when the registry is frozen.
- **Two docs sentences read two ways:** the second JWKS path in `fastapi-routes.md`, and "then" in
  `identity.md`'s browser paragraph.

Patch coverage of the new source lines is 59 of 59 (`access_token.py` 28, `signing.py` 31) over
the authn, JWKS, cookie and two-suite tests. The unit suite gives 29,767 passed and 43 skipped;
the uvicorn integration module, 6 passed; `just quality`, green; the docs build, no issues.

Still open:

- **A custom signer with an ML-DSA algorithm and a key that is not pyca's refuses every token**
  as `invalid_access_token`, not at boot. A classical custom signer with a wrong key fails the
  same way.
- **The two paths read the payload in different orders.** The classical path reads it strictly
  before `jwt.decode` checks the signature, as P1 built it; the ML-DSA path reads it after.

## Close-out: drift total

**Drift count: 0.** Eight entries, D-1450 to D-1457: seven `spec-gap` and one `discovery`.

## Close-out: accepted rows

The maintainer accepted the rows proposed by Unit 88 on 2026-12-10, except D-1457's. They are
RFC 0109 rows 23 to 27, for D-1450, D-1452, D-1453, D-1454 and D-1456. Row 23 settles row 14,
with the last sentence of D-1450's row as Unit 91's D-1600 amends it; row 27 amends row 12.
D-1457 is not accepted and stays proposed, so it has no row. D-1451 and D-1455 proposed no row.

## Close-out: D-1457 accepted

Later on 2026-12-10 the maintainer accepted D-1457 too, which the close-out above leaves
proposed. It is RFC 0109 row 28.

---
