# Unit 74 · RFC 0109 P1 — strict token parse, cookie guards, passkey bounds, OIDC bounds (#1115)

Branch `feat/strict-token-parse`, PR #1115. §12's P1: §5.1 (one strict parse and
`max_token_bytes`), §5.4's two cookie guards, §5.7's endpoint host allowlist and key-set refresh
bound, §5.8 (the passkey key bound, `alg` on the core value object and the DTO, ML-DSA passkey
tests), their tests and docs. P2's `MlDsaSigner`, runbook, interop, JWKS and perf baseline, P3's
evidence and strict presets, and P4 are not built. The `OPEN` rows are decided below or left
with the phase that owns them: row 9 keeps the passkey defaults (D-866), and rows 13 and 14 are
outside P1. No `LOCKED` row was departed from.

**Drift count: 1.** Twenty-one entries, D-860 to D-880: seventeen `spec-gap`, three `discovery` and
one `drift`; D-876 to D-880 came from reviews of the PR. The drift is D-876: the token is hashed
before the strict parse, as §5.1 orders, where row 5's wording puts the parse first.
The ones that change what P1 promises are D-862 (the payload parse also refuses `NaN`,
`Infinity` and a BOM, which PyJWT reads; invalid UTF-8 it already refused, D-877), D-878 (a
number that overflows to infinity), D-864 (the cookie carrier also refuses
an access token whose header cannot be read) and D-868 (`cache_ttl` over 5 minutes now fails at
construction, a break §9 does not name, so that commit is `💥 …!`). D-870 and D-871 leave two
§5.7 requirements with the phases and RFCs that own them.

Thirty-eight deliberate breaks, one per check, each applied and checked to have applied, run
against the tests for that check, then restored from the commit. Thirty-four failed a test at
once. Four survived, and each was refused later by a different step, so the test could not see
which step refused it:

- an empty segment allowed through the parse was refused by the JSON read or the signature
  check. The test now also asserts that no verification key is looked up. That also showed the
  `length-one-mod-four` case added one character, which still decodes, so it now adds two;
- a non-string `kid` let through was refused by PyJWT, for `null` and integers. A list or
  object `kid` now raises `TypeError` from the verifier lookup, and those cases are now tested;
- a `cache_ttl` under one second had never been tested. That check is not new, but its line
  changed, and a test is now added;
- `len(segments) < 3` in place of `!= 3` is equivalent. The three-name unpack refuses a fourth
  segment in the same step, before any key lookup, with the same error. The test that asserts no
  key is looked up passes under both.

Three of the four now fail a test; the fourth is equivalent, as above. Patch coverage was measured
over the unit suites for authn, identity, OIDC, FastAPI and kits, plus the FastAPI and passkey
integration tests. Every added `src` line is covered once
`test_an_endpoint_the_document_leaves_out_is_not_checked` is added; that test also kills the break
of its branch. A self-audit over the branch found one defect: with
`allowed_endpoint_hosts` set, an unparseable endpoint raised `ValueError`, not `configuration`.
It is fixed, red first, in `5e921e7a5`.

## D-860 — A changed algorithm is refused before `jwt.decode`

- **Touches:** §5.1 step 4 (`header["alg"] == verifier.algorithm`); row 3 (`LOCKED`), followed.
- **Built:** the header's `alg` is compared with the selected verifier's configured algorithm
  before `jwt.decode` runs, as `jwt.InvalidAlgorithmError`. The verify-cache test
  `test_a_changed_algorithm_misses` counted two decodes. It now counts one: the second token is
  refused by the comparison, and the refusal still proves the cache missed.
- **Evidence:** `tests/unit/test_forze_authn/test_access_token_verify_cache.py::test_a_changed_algorithm_misses`.
  Breaking the comparison (`if False:`) fails it. The swaps in
  `test_access_token_strict_parse.py::TestDowngrade` sign with the PEM as an HMAC key.
- **Class:** `spec-gap`. §5.1 did not say that the step changes how many times PyJWT runs.
- **Proposed row:** none.

## D-861 — `max_token_bytes` is checked at construction

- **Touches:** §5.1 (`max_token_bytes: int = 8192`); row 5 (`ASSUMED`).
- **Built:** `AccessTokenConfig.__attrs_post_init__` refuses a `max_token_bytes` that is not an
  `int`, is a `bool`, or is under 1, with `configuration` and no code. Sibling fields are checked
  the same way.
- **Evidence:** `test_access_token_strict_parse.py::TestMaxTokenBytes`. Removing the `bool` test
  fails it, and so does `< 0` in place of `< 1`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-862 — The JSON read refuses `NaN`, `Infinity`, a BOM and invalid UTF-8

- **Touches:** §5.1 steps 3 and 5 ("a JSON object with no duplicate member"); row 5.
- **Built:** the header and the payload are read with `object_pairs_hook` refusing a repeated
  member and `parse_constant` refusing `NaN`, `Infinity` and `-Infinity`. Python's `json` accepts
  all three, and PyJWT uses it. Each segment is decoded as strict UTF-8, so a BOM or invalid bytes
  are refused. A nesting depth that raises `RecursionError` is also refused, though the 8,192-byte
  cap keeps it out of reach on 3.14: depth 100,000 overflows and depth 6,000 does not. So a
  payload PyJWT would accept, such as one with a custom claim of `NaN`, is refused before PyJWT
  reads it.
- **Evidence:** `test_access_token_strict_parse.py::TestTheParseRefuses::test_a_number_json_does_not_have`,
  `test_a_segment_that_is_not_a_json_object`. Dropping `parse_constant` fails the first.
- **Class:** `spec-gap`. Row 5 lists duplicates only.
- **Proposed row:** 5 amendment `ASSUMED`: the strict JSON read also refuses `NaN`, `Infinity`,
  a BOM and invalid UTF-8.

## D-863 — PyJWT already refused part of what the parse refuses

- **Touches:** §5.1 steps 2 and 3; §6 Parsing ("each §5.1 step's refusal").
- **Built:** the parse decodes segments with forze's own `b64url_decode`, the canonical decoder
  passkeys already use, and reads the header itself, so it does not depend on what PyJWT
  happens to refuse. The strict-parse file was run against the base `access_token.py`. 55 cases
  passed there, because PyJWT 2.15 already refuses them while it loads the token, before any key
  is looked up:
  - nine of the eleven malformed segment shapes, and non-zero trailing bits (its segment
    decoder checks that re-encoding gives back the input);
  - a non-string `alg` or `kid`;
  - `crit`;
  - a header or payload that is not a JSON object, or not UTF-8;
  - the non-ASCII cases written with `é` and `\u200b`.

  The cases that fail on the base are the new behaviour: the size cap and its default, refusal
  before hashing, an empty signature or payload, repeated members, every forbidden header member
  but `crit`, `typ`, a BOM, `NaN` and `Infinity`, the property tests, `max_token_bytes`, and the
  one message for an unknown key (D-875). The cases that pass on the base are kept as pins on the
  parse.
- **Evidence:** the run above, with the base file swapped in and then restored from the commit.
  `TestMutatedTokens` builds its strategies with `st.lists(...).map("".join)` over a character
  set that includes surrogates, because `st.text` alone drew no surrogate in 400 examples.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-864 — The cookie carrier refuses an access token whose header cannot be read

- **Touches:** row 15 (`ASSUMED`: refuses "an access token whose compact-JWS header names an
  ML-DSA `alg`"); §5.4.
- **Built:** a value of three dot-separated segments is read as a compact JWS. If its header
  does not decode, is not a JSON object, or has an `alg` that is not a string, the value is
  refused with `authn_cookie_suite_refused`, like an ML-DSA one: nothing shows it to be
  classical. A value of any other shape, such as an opaque id, is judged by size alone. The
  refresh cookie is never read as a token. Both checks run before either `set_cookie`, the suite
  check before the size check.
- **Evidence:** `tests/unit/test_forze_fastapi/test_cookie_carrier_guards.py::TestAccessCookieSuite`.
  Breaking the string check fails `..._whose_header_cannot_be_read_is_refused[no-alg]`. Making an
  unreadable header pass fails `[not-json]`.
- **Class:** `spec-gap`. Row 15 did not say what to do with a header that cannot be read.
- **Proposed row:** 15 amendment `ASSUMED`: a three-segment access cookie whose header cannot be
  read, or whose `alg` is not a string, is refused as `authn_cookie_suite_refused`.

## D-865 — The passkey bound is checked on the CBOR bytes stored

- **Touches:** row 10 (`ASSUMED`: "capped at 4,096 decoded bytes at registration").
- **Built:** `_attest` encodes the parsed COSE key once with fido2's `cbor.encode`, refuses it
  past `MAX_PUBLIC_KEY_BYTES` (4,096) as step `public_key` with the uniform
  `webauthn_registration_failed`, and stores those same bytes. The bound applies only at
  registration; a stored key is not re-checked at login. An ML-DSA-87 key measures about 2,600.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_webauthn_adapter.py::TestPasskeyAlgorithms`.
  4,097 bytes are refused (red on the base) and 4,096 are stored and log in. `>=` in place of `>`
  fails the second.
- **Class:** `spec-gap`. Row 10 did not say which encoding was measured.
- **Proposed row:** none.

## D-866 — Row 9: the passkey defaults stay `(-7, -8, -257)`

- **Touches:** row 9 (`OPEN`).
- **Built:** no default changes. ML-DSA passkeys are opted into by listing -48, -49 or -50, and
  `check_algorithms` refuses them at wiring on a `cryptography` without ML-DSA. The docs carry
  the algorithm table, the opt-in, the body sizes, and the sentence "Registering an algorithm
  does not mean authenticators implement it".
- **Evidence:** `TestPasskeyAlgorithms::test_the_default_algorithms_are_unchanged`, and the
  ML-DSA-44, -65 and -87 registration and login cases. They are skipped with a reason where fido2
  lists no ML-DSA.
- **Class:** `spec-gap`. P1 needs the row only to keep the default.
- **Proposed row:** none. The row stays `OPEN` until RFC 0101's floor lands.

## D-867 — `SoftwareAuthenticator` makes ML-DSA credentials and takes extra COSE members

- **Touches:** §6 Passkeys ("a software ML-DSA-65 authenticator (fido2's COSE −49)").
- **Built:** the test authenticator shipped in `forze_identity.authn.testing` made only P-256
  keys. It now makes ML-DSA-44, -65 or -87 keys for `algorithm` -48, -49 or -50 (an AKP COSE key
  with the raw public key; pure ML-DSA signing with the empty context), and P-256 keys
  otherwise, as before. A new `cose_key` knob merges extra members into each COSE key, so the
  size bound can be reached without a new key type. `mldsa` is imported lazily, so a release
  without it still builds P-256 credentials. The census gains rows for `_new_key`, `_cose_key`
  and `_sign`.
- **Evidence:** the ML-DSA registration and login cases above. With ML-DSA-65 swapped for
  ML-DSA-44 under -49, they fail. With a corrupted signature, a login is refused at step
  `signature`.
- **Class:** `spec-gap`. §6 assumed the authenticator existed.
- **Proposed row:** none.

## D-868 — A `cache_ttl` over five minutes now fails at construction

- **Touches:** row 16 (`ASSUMED`); §5.7 cache bound; §9 Risks.
- **Built:** `JwksKeyProvider.cache_ttl` must lie between 1 second and `MAX_CACHE_TTL`
  (5 minutes), the bound the introspection and whoami caches keep, or it raises `configuration`.
  The default is 5 minutes. The per-key cache was already off. §9 lists the breaks P1 brings and
  does not name this one, so the commit is `💥 feat(identity)!:` with a `BREAKING CHANGE:` footer,
  and the `Changed` entry says **Breaking** and what to lower.
- **Evidence:** `tests/unit/test_forze_oidc/test_oidc_keys.py::TestJwksCacheBound`. A key removed
  from the JWKS is refused within `cache_ttl` at 60 and 300 seconds on a fake clock, and is still
  served one second before. Dropping the upper bound fails the test, and so does dropping the
  lower one.
- **Class:** `spec-gap`. §9 names the strict parse as P1's break, not this one.
- **Proposed row:** none. The changelog carries the break.

## D-869 — What `allowed_endpoint_hosts` compares, and what it leaves out

- **Touches:** row 16 ("covers every endpoint the preset uses"); §5.7 endpoint allowlist.
- **Built:** the configured `jwks_uri` and every endpoint in `metadata` (`jwks_uri`,
  `introspection_endpoint`, `token_endpoint`, `userinfo_endpoint`) are each checked against the
  set. Matching ignores case and port, and a subdomain counts as another host. An endpoint the
  document leaves out is skipped. An endpoint that does not parse raises `configuration` naming
  its field. A bare string is refused, since it would be read as a set of characters. An empty
  set allows no host, so any preset with it fails to build. The issuer's own host is not
  checked: it identifies the issuer, and discovery fetches from it before the preset exists. No
  URL is echoed in an error. `from_issuer` passes the set through.
- **Evidence:** `test_oidc_preset.py::TestAllowedEndpointHosts`;
  `test_oidc_discovery.py::test_a_discovered_endpoint_outside_allowed_endpoint_hosts_is_refused`
  (all four fields), `test_a_configured_jwks_uri_is_checked_beside_the_metadata`,
  `test_an_endpoint_that_does_not_parse_is_refused_as_configuration`,
  `test_an_endpoint_the_document_leaves_out_is_not_checked`. These breaks each fail a test:
  netloc in place of hostname, a suffix match, no lowercasing, no check on the metadata, no check
  on the configured URI, no refusal of a string, no skip of an absent endpoint.
- **Class:** `spec-gap`.
- **Proposed row:** 16 amendment `ASSUMED`: host names are matched without case or port; the
  configured JWKS URI and every metadata endpoint are checked; the issuer's host is not.

## D-870 — The strict-preset requirement and the OIDC classification stay with P3

- **Touches:** §5.7 ("A strict preset requires it set, and reports `unknown` otherwise";
  "`OidcTokenVerifier` reports its configured algorithm list"); §6 OIDC ("evidence classifies an
  RS256 verifier as legacy"); §7 (`oidc.md`: the legacy/`unknown` classification); rows 16 and 17.
- **Built:** nothing. Strict presets and the evidence rows belong to P3, after RFCs 0100 and
  0108 (§12). `oidc.md` says that an IdP chooses its own algorithm, and leaves out the
  classification until it exists.
- **Evidence:** §12 P3; row 17 ("Evidence (P3)").
- **Class:** `spec-gap`. §12's P1 line says "§5.7's OIDC requirements" without excluding these.
- **Proposed row:** none.

## D-871 — The JWKS fetch's TLS context waits for RFC 0111

- **Touches:** §5.7 transport policy; row 16 ("the JWKS fetch takes RFC 0111's TLS context").
- **Built:** nothing. RFC 0111 is `📝 Draft`, so there is no transport policy to take a context
  from. The fetch is unchanged.
- **Evidence:** `rfcs/INDEX.md`, the 0111 row.
- **Class:** `spec-gap`. P1 lists the requirement, but it depends on an RFC that has not shipped.
- **Proposed row:** none. It ships with RFC 0111 or with P2, whichever comes first.

## D-872 — The uvicorn header test sends a bearer of the token's size, not a signed token

- **Touches:** §6 Browser and gateway ("sends an ML-DSA-87 bearer token through the FastAPI stack
  under uvicorn").
- **Built:** P1 has no ML-DSA signer. The test sends `Bearer` and 6,630 characters (a measured
  ML-DSA-87 token), and then 8,192 (the default cap), through the edge guard and the logging
  middleware, under h11 and under httptools, and asserts the app reads the whole header. A probe
  showed both admit 70,000 bytes. The authn page notes that nginx's default
  `large_client_header_buffers 4 8k` refuses a header line over 8 KB. The thread and startup loop
  are shared with the edge-guard test through `tests/support/uvicorn_serving.py`.
- **Evidence:** `tests/integration/test_forze_fastapi/test_bearer_header_size_uvicorn.py`, four
  cases.
- **Class:** `discovery`. Only building P1 without the signer made this visible.
- **Proposed row:** none. P2 can swap in a signed token.

## D-873 — The machine-client docs wait for the signer

- **Touches:** §7 (`identity.md`'s paragraph on browsers versus machine clients;
  `external-bootstrap-forze-jwt.md`; `fastapi-routes.md`'s AKP keys; `MlDsaSigner` and the runbook
  in `authn.md`).
- **Built:** each describes P2's signer or JWKS, so none is written. P1's docs: in `authn.md`,
  the strict-parse rules, the size table, `max_token_bytes` and the proxy note, the cookie
  guards, and the passkey algorithm table with the opt-in and body sizes; in `oidc.md`,
  `allowed_endpoint_hosts`, the TTL bound and the IdP's algorithm; the cookie paragraph in
  `fastapi-routes.md`; the codes table in `errors.md`. The `authn.md` cookie note says browsers
  stay on classical tokens.
- **Evidence:** `git diff origin/main -- pages/`.
- **Class:** `spec-gap`. §7 lists docs for every phase together.
- **Proposed row:** none.

## D-874 — The parse cost was measured once, not in `tests/perf`

- **Touches:** §5.1 ("`tests/perf` measures it (§6)"); §6 Load (P2's perf baseline, §12).
- **Built:** no perf test. A one-off measurement on this machine gave about 9.5 µs per parse: 7%
  of an ES256 verify and 12% of an HS256 one. A cache hit runs only the size check of the parse. The perf
  baseline is in P2's list in §12, so the benchmark goes there.
- **Evidence:** the measurement was a scratch script, not committed. Token sizes from the same
  run, with the full claim set: HS256 498, ES256 541, EdDSA 541, RS256 797, RS512 (4096-bit)
  1,138, ML-DSA-44 3,687, ML-DSA-65 4,872, ML-DSA-87 6,630.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-875 — An unknown `kid` gets the one message, and counts as a failed verify

- **Touches:** §6 Downgrade ("each refused with the same message"); §5.1 step 4
  (`_verifier_for(kid)`, "unchanged here").
- **Built:** `_verifier_for` raised `exc.authentication("Unknown signing key",
  code="invalid_access_token")` directly. Its code was the same, but its summary differed, and it
  bypassed the `jwt.InvalidTokenError` handler, so it was not counted in `SigningStats`' failed
  verifies. It now raises `jwt.InvalidTokenError`, so an unknown key is refused with the message
  every invalid token gets and is counted like them. The code is unchanged.
- **Evidence:** `test_access_token_strict_parse.py::TestDowngrade::test_an_ml_dsa_header_is_refused_under_an_ml_dsa_kid_the_service_lacks`
  and `test_a_token_of_a_retired_key_is_refused_once_its_verifier_is_dropped`, both red on the
  base on the summary.
- **Class:** `spec-gap`. §5.1 calls step 4 unchanged, and §6 asks for one message.
- **Proposed row:** none.

## D-876 — The token is hashed before the strict parse, as §5.1 orders, not as row 5 says

- **Touches:** row 5 and §4's goal ("strictly parsed before any hash, lookup or signature
  check"), against §5.1 ("a pre-parse that runs on a cache miss ... The size check runs on every
  call, hits included, before the SHA-256").
- **Built:** §5.1's order. `_decode` runs the size and ASCII check on every call, then the SHA-256
  that keys the verify cache, then on a miss or a stale entry the strict parse, before any key
  lookup or signature check. A hit was parsed when it was cached, so it is not parsed again. Row 5
  read literally would parse before the SHA-256 on every call; the RFC's two statements cannot
  both hold, and the bound that matters, no hash over an oversized or non-ASCII token, is the
  check that runs first.
- **Evidence:** `access_token.py` `_decode` (`_check_size`, then the digest, then `_parse` on a
  miss); `test_access_token_strict_parse.py::test_a_refused_size_or_character_is_never_hashed`.
  Raised by a review of the PR.
- **Class:** `drift` from row 5's wording, toward §5.1.
- **Proposed row:** 5 amendment `ASSUMED`: the size and ASCII check runs before any hash; the
  strict parse runs on a cache miss, before any key lookup or signature check.

## D-877 — Correction to the close-out: PyJWT already refused invalid UTF-8

- **Touches:** the close-out's "D-862 (the payload parse also refuses `NaN`, `Infinity`, a BOM
  and invalid UTF-8, which PyJWT reads)". D-862 itself is not edited.
- **Built:** no code change. D-863's run against the base file shows PyJWT already refused a
  header or payload that is not UTF-8, so that refusal is a pin, not new behaviour. The new ones
  in D-862 are `NaN`, `Infinity` and a BOM. The close-out now says so.
- **Evidence:** D-863's list of cases that pass on the base. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none; D-862's amendment stays accurate about what the parse refuses.

## D-878 — The parse refuses a number that overflows to infinity

- **Touches:** D-862; row 5.
- **Built:** `json` turns a valid literal such as `1e999` into `inf`, and `parse_constant` never
  sees it. The parse now reads floats through a callback that refuses a non-finite result, in the
  header and the payload, nested or not. Finite numbers are unchanged. So a token another holder
  of a shared secret minted with such a claim is refused, like one with `NaN`.
- **Evidence:** `test_access_token_strict_parse.py::TestTheParseRefuses::test_a_number_that_overflows_to_infinity`
  (three cases), red before the change, and `test_a_finite_fraction_still_passes`. Raised by a
  review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** 5 amendment `ASSUMED`, extending D-862's: the strict JSON read also refuses a
  number that overflows to infinity.

## D-879 — The endpoint host check reads the port too

- **Touches:** §5.7's endpoint host allowlist ("an unparseable endpoint raises `configuration`").
- **Built:** `urlsplit` parses a port only when it is read, so an endpoint in directly built
  `OidcProviderMetadata` with a malformed port (`bad`, or out of range) passed the host check. The
  check now reads `port` beside `hostname`, so such an endpoint raises `configuration`, named by its
  field. A configured `jwks_uri` with one was already refused by the HTTPS check.
- **Evidence:** `test_oidc_discovery.py::test_an_endpoint_with_a_malformed_port_is_refused_as_configuration`
  (`bad`, `99999`), red before the change. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-880 — Correction to D-876: an entry that goes stale during the key lookup is parsed after it

- **Touches:** D-876's "on a miss or a stale entry the strict parse, before any key lookup or
  signature check". D-876 is not edited.
- **Built:** no code change. Only a miss is parsed before the key lookup. A hit is re-checked
  after `verification_key()`: if its deadline passed while that awaited, or its inputs (key,
  algorithm, issuer, audience) no longer match, the token is parsed then, after the lookup and
  before the signature check. That token was parsed when its entry was cached. So the strict parse
  precedes the signature check on every path, and the key lookup on a miss.
- **Evidence:** `_decode`'s `parsed = parsed or _parse(token)` on the stale branch. Raised by a
  review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none; D-876's amendment should read "before any signature check, and before
  the key lookup on a miss".

## Close-out: `LOCKED` rows

- **Row 1, followed.** No `jwt.register_algorithm` and no private PyJWT attribute: the parse
  uses `json` and forze's `b64url_decode`, and the verify path still calls the module-level
  `jwt.decode`. `git diff origin/main -- src | grep -n "register_algorithm\|_jws"` prints
  nothing.
- **Row 3, followed.** The verifier is chosen by `kid` through `_verifier_for`, and the header's
  `alg` must equal its configured algorithm (D-860). `jwt.decode` is still given only
  `[verifier.algorithm]`. `TestDowngrade` swaps the alg in both directions.
- **Row 4, not touched.** P1 signs nothing with ML-DSA. The test authenticator signs pure ML-DSA
  with the empty context, which is the WebAuthn form, not JOSE.
- **Row 8, followed.** `AuthnCookieCarrier` refuses an ML-DSA access token at any size; the
  ML-DSA-44 case fits under the size limit and is still refused. No token is split across
  cookies.

`LOCKED`-row departures: 0. The drift count above, 1, counts the `ASSUMED` row 5 (D-876).

---
