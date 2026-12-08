# RFC 0115 — Cursor token keys by HKDF

- **Status:** 🚧 In progress — P1 shipped (#1140): both keys derived by HKDF, the version
  markers, and `accept_v1` on by default. P2 (`accept_v1` off by default) follows in the next
  minor, and P3 (the v1 branch removed) in the release after.
- **Scope:** A versioned v2 cursor-token encoding.
  - **Keys.** Both the signer's MAC key and the cipher's AEAD key are derived from the one
    configured secret by HKDF-SHA256, with separate labels.
  - **Marker.** A version marker sits outside the payload, so decode picks the scheme without
    trying keys.
  - **Overlap.** v1 tokens stay readable for one overlap release.

  Not covered: a cursor TTL (row 6), secret-rotation overlap (row 7), PKCE S256 and hash ids
  (untouched), and any KMS backing for cursors (the docs' static-secret stance stands).
- **Related:** [`cursor_token.py`](../src/forze/application/contracts/querying/pagination/cursor_token.py)
  (`CursorTokenSigner` :60, HMAC under the raw secret :76, `_ENC_PREFIX` :88, AAD :93,
  `_CURSOR_KEY_INFO` :96, `CursorTokenCipher` :104, key derivation :126-133, `CursorBinding`
  :178, `encode_keyset_v1` :866, `decode_keyset_v1` :936, version check :998);
  [`deterministic.py`](../src/forze/application/integrations/crypto/deterministic.py) (the
  HKDF precedent: `_HKDF_SALT` :69, derivation :129-133);
  [`runtime.py`](../src/forze/application/execution/runtime.py) (`cursor_token_signer` :260,
  `cursor_token_cipher` :273); [`pkce.py`](../src/forze_identity/oauth/pkce.py) (:17-34);
  [cursor tokens docs](../pages/docs/identity-tenancy-enc/cursor-tokens.md);
  [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
  (`CryptoPurpose`, `CryptoEvidence`); [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document
  F1 §"Entropy, hashes, local key custody" (the cursor-token sentences) and document F4 §F-13 ("cursor HKDF
  v2"), adopted with RFCs 0098–0116.

---

## 1. Summary

Cursor tokens get a v2 encoding. The secret an app already configures becomes the input to
HKDF-SHA256, which derives a separate key for each use: one for the signer's MAC, one for the
cipher's AEAD, and the AEAD key bound to its algorithm. The token carries its version before
the payload:

```text
signed v1      <b64url payload>.<b64url hmac>            HMAC key = secret
signed v2    2.<b64url payload>.<b64url hmac>            HMAC key = HKDF(secret, "…|mac|hmac-sha256")
sealed v1     ~<b64url nonce‖ct>                         AEAD key = SHA-256(secret ‖ label)
sealed v2   ~2.<b64url nonce‖ct>                         AEAD key = HKDF(secret, "…|aead|<algorithm>")
```

Nothing changes in configuration. `CursorTokenSigner(secret=...)` and
`CursorTokenCipher(secret=...)` mint v2 from the release that ships this. They accept v1
while `accept_v1` is on, which is the default for that release and off in the next.

## 2. Motivation

- **The construction is ad hoc.** The cipher's key is `SHA-256(secret ‖ b"forze.cursor.token.aead-key")`
  (`cursor_token.py:126-133`). That is a sound one-way derivation for a high-entropy secret. It
  is still not a standard KDF, and it is not the one the rest of forze uses: the deterministic
  field cipher derives with HKDF-SHA256 under a fixed salt (`deterministic.py:26, 69, 129-133`).
- **The signer has no derivation.** It uses the raw secret as its HMAC key (:76). An app that
  hands both classes one secret, which is the easy thing to do since both take "a `secret` of
  at least 32 bytes" (docs :34), gets keys that are related by construction. A configured cipher
  supersedes the signer, so only one of the two keys is used per decode, but the configuration
  still holds both. The package asks to "separate cursor MAC and AEAD keys".
- **No version outside the payload.** The scheme can only be told by the leading `~`. A future
  change of derivation or algorithm has nowhere to say so except inside the ciphertext, and
  reading it would mean trying keys. A marker before the payload removes the guessing.

The call-site census rates the present derivation "ad hoc, sound classically". This RFC tidies
the derivation. It does not repair a weakness, and its priority reflects that.

## 3. Current state

- **The two classes.** `CursorTokenSigner` (HMAC-SHA256, :60-82) and `CursorTokenCipher` (AEAD,
  default AES-256-GCM, :104-170) each take a `secret` of at least 32 bytes.
- **Configuration.** They are installed process-wide through `ExecutionRuntime`
  (`runtime.py:260, 273`) or `configure_cursor_signer` and `configure_cursor_cipher`
  (`cursor_token.py:383`, `:482`). A cipher supersedes a signer.
- **The payload.** `encode_keyset_v1` (:866-915) writes base64url JSON
  `{"v":1,"k","d","n","x"}`, plus the binding digest `"b"` under protection. It returns
  `~` + seal, `payload.sig`, or the bare payload.
- **Decode.** `decode_keyset_v1` (:936-) is a hard cutover: under a cipher only a `~` token
  is accepted, under a signer only a signed one (:965-978). It rejects any payload version
  but 1 (:998) and ignores payload keys it does not know. Every failure is the uniform
  `core.validation` "Invalid cursor token", HTTP 422.
- **Already shipped.** The package also asks to "consider … replay context". That has shipped:
  `CursorBinding` (:178-215) binds a token to (spec, tenant, filter), and the binding is
  authenticated under either protection (0.5.0, CHANGELOG :2008).
- **Untouched by any of this.** PKCE S256 (`pkce.py:17-34`) and every non-secret hash id.
- **The token's alphabet.** A base64url-encoded JSON object always begins `eyJ`. The base64url
  alphabet contains neither `~` nor `.`.

## 4. Goals / Non-goals

**Goals**

- One configured secret, independent keys per use, all from HKDF-SHA256 with fixed labels.
- The scheme is decided by a marker read before any key is used. No trial verification.
- v1 tokens in flight keep working through one overlap release, then stop.
- No configuration change for apps, and no new dependency.

**Non-goals**

- **Not a KMS-backed cursor key.** The docs' reasoning stands: a cursor is short-lived query
  state, not data at rest (`cursor-tokens.md:34-39`).
- **Not a TTL** (row 6), and **not secret-rotation overlap** (row 7).
- **Not a post-quantum change.** HMAC-SHA256 and AES-256-GCM keyed from a 256-bit secret are
  outside what this program migrates. [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
  records them as symmetric uses.

## 5. Design

```python
_CURSOR_V2_SALT = b"forze.cursor.v2"                  # fixed, non-secret, like deterministic.py's
_CURSOR_V2_AAD = b"forze.cursor.token.v2"

def _derive(secret: bytes, label: bytes) -> bytes:
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=_CURSOR_V2_SALT,
                info=b"forze.cursor.v2|" + label).derive(secret)

# CursorTokenSigner:  mac_key  = _derive(secret, b"mac|hmac-sha256")
# CursorTokenCipher:  aead_key = _derive(secret, b"aead|" + aead.algorithm.encode())
```

- **Derivation.**
  - Both keys are derived once, at construction, and held `repr=False`, like today's `_key`.
  - The public methods keep their signatures and switch to the derived keys:
    `CursorTokenSigner.sign`/`verify` (:73, :79) MAC under the v2 key, and
    `CursorTokenCipher.seal`/`open` (:136, :146) seal under it. The raw-secret and SHA-256 keys
    survive only behind `accept_v1`, inside decode.
  - **A break for direct callers.** The overlap lives in decode, which reads the marker. `seal`,
    `open`, `sign` and `verify` see a bare body or payload with no marker, so they could tell v1
    from v2 only by trying keys. They move to v2 at once: a v1 body passed to `open`, or a v1
    signature to `verify`, fails even while `accept_v1` is on. forze calls them only from the
    token codec (`cursor_token.py:909`, `:915`, `:970`, `:975`), so only an app that calls them
    directly is affected, and the CHANGELOG lists it as a breaking change.
  - The AEAD label carries `Aead.algorithm`. A deployment that switches AES-256-GCM to
    ChaCha20-Poly1305 under one secret therefore gets a different key, not the same key under
    another algorithm.
- **Encoding.**
  - *Sealed v2* is `~2.` + base64url(nonce ‖ ciphertext‖tag), sealed under `_CURSOR_V2_AAD`.
  - *Signed v2* is `2.` + payload + `.` + HMAC. The HMAC covers `2.` + payload, so the marker
    is authenticated.
  - The payload JSON stays `{"v":1,…}`. The keyset fields have not changed, and the version
    the marker carries is the token's. So `encode_keyset_v1` and `decode_keyset_v1` keep their
    names: the `v1` names the keyset payload, and `encode_keyset_v1` emits a v2 token.
- **Decode reads the marker, then uses exactly one key.**
  - Under a cipher: `~2.` opens with the v2 key and AAD. A bare `~` opens with the v1 key,
    only while `accept_v1` is on. Anything else is refused.
  - Under a signer: `2.` verifies with the derived MAC key. A token beginning `eyJ` verifies
    with the raw secret, only while `accept_v1` is on.
  - *Why the markers are unambiguous.* A v1 sealed body is pure base64url and can never hold
    the `.` at its third position. A v1 signed payload always begins `eyJ`.
  - *Stripping the marker gains nothing.* A v2 token without its marker is read as v1 and
    fails under the v1 key.
- **The overlap switch.** `accept_v1: bool` on both classes: default `True` in the release that
  introduces v2, `False` in the next minor, and the v1 branch removed in the release after.
- **Rolling deploys.** An instance still on the old release cannot read a v2 token. While old
  and new instances both serve, a client whose requests reach both can get a 422 after each
  restart of pagination, again and again, until the last old instance stops. The failures end
  with the deploy. Enabling protection or rotating the secret on a rolling fleet has the same
  window, and the docs accept that blast radius (`cursor-tokens.md:116-127`).
- **Errors.** No new codes (row 8).
- **Evidence.** The cipher and signer report their version, algorithm and `accept_v1` to
  [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md)'s inventory, with no secret
  material.

### Alternatives considered

- **Version only inside the payload (`"v": 2`).** The scheme must be known before the payload
  can be read, so decode would have to try both keys. The marker exists to avoid that.
- **A `write_version` knob, so new instances keep minting v1 until the fleet is upgraded.**
  It removes the rolling-deploy 422s, for a cost of one more setting on query state the docs
  already treat as disposable. Revisit if a deployment reports them as a problem.
- **HKDF with an empty salt.** The precedent in `deterministic.py` uses a fixed, non-secret
  salt for stronger extraction. This RFC follows it.
- **Keep the v1 key for the cipher and only derive the MAC key.** That would leave two
  derivation styles in one module, and the cipher's key without an algorithm label.

## 6. Tests

`tests/unit/test_forze/application/contracts/query/pagination/test_cursor_token.py`, extended:

- **Round trip.** Sealed and signed v2, with and without a `CursorBinding`.
- **Downgrade** (F4 gate). Refused: a v2 token with its marker stripped; a v1 token under
  `accept_v1=False`; a sealed token at a signer and a signed one at a cipher; a marker over a
  v1 body.
- **Key separation.** The MAC key, the AEAD key and the raw secret are pairwise different.
  Two AEADs under one secret give different keys. A pinned vector for each derivation, so the
  labels cannot drift unnoticed.
- **Parsing / fuzz** (F4 gate). A Hypothesis leg feeds arbitrary strings, including `~2.`,
  `2.` and `eyJ` prefixes with junk. Decode only ever raises `core.validation`, never another
  exception.
- **Overlap.** A v1 token minted by the previous release opens under `accept_v1=True`. The
  same token is refused once the switch is off. A v1 body passed straight to `open`, and a v1
  signature straight to `verify`, fail under `accept_v1=True`, which pins the documented break.

## 7. Docs

- [`cursor-tokens.md`](../pages/docs/identity-tenancy-enc/cursor-tokens.md): :34-39 becomes
  HKDF with separate MAC and AEAD keys; the hard-cutover section (:116-127) gains the overlap
  release and the rolling-deploy note.
- The `CursorTokenSigner` and `CursorTokenCipher` docstrings are rewritten for v2 (derivation,
  markers, nonce source). CHANGELOG: the overlap schedule, one line per release.

## 8. Out of scope

- PKCE S256, OAuth state and hash ids used as identifiers: protocol- or compatibility-fixed.
- The `CursorBinding` digest (plain SHA-256 inside an authenticated payload) and the keyset
  payload fields.

## 9. Risks

- **A rolling deploy can show a client repeated 422s.** Each pagination restart can land on an
  old instance again until the deploy ends. Accepted for the deploy window: the documented blast
  radius of any cursor-key change. Row 5 records the alternative.
- **An app pins v1 tokens in tests or fixtures.** They stop decoding once the overlap ends.
  Mitigation: the CHANGELOG notice and the overlap release itself.
- **An app calls `open` or `verify` directly.** It gets no overlap: a v1 body or signature fails at
  once (row 9). Accepted, since forze itself never does and an overlap there would need trial
  keys. Mitigation: the CHANGELOG lists it as a breaking change.
- **Labels drift in a later refactor.** Every existing cursor would silently fail. Mitigation:
  the pinned derivation vectors in §6.

## 10. Unresolved questions

None blocking. Rows 6 and 7 are demand-gated by design, not open.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | v2 derives both keys from the configured secret with HKDF-SHA256, under the fixed salt `forze.cursor.v2` and the info labels `forze.cursor.v2\|mac\|hmac-sha256` and `forze.cursor.v2\|aead\|<algorithm>`. Changing a label or the salt after release invalidates every v2 token in flight, so they are frozen with pinned vectors. |
| 2 | `ASSUMED` | The version marker sits outside the payload, as `~2.` for sealed and `2.` for signed, and decode chooses exactly one key from it. Both are unambiguous against v1 because a v1 sealed body is pure base64url and a v1 signed payload begins `eyJ`. |
| 3 | `ASSUMED` | The signed v2 HMAC covers the marker together with the payload, so the version cannot be altered without failing verification. |
| 4 | `ASSUMED` | v1 stays readable through `accept_v1`: default on in the introducing release, off in the next minor, removed after. The overlap is short because cursors are ephemeral query state. **Amended by row 12.** |
| 5 | `ASSUMED` | No `write_version` knob. A rolling deploy may show a client a 422 after each pagination restart until the last old instance stops, the window the docs already accept for enabling protection or rotating the secret. Revisit on a report that it matters. |
| 6 | `ASSUMED` | No cursor TTL in this RFC. A token is already bound to its query by `CursorBinding`, and a TTL adds a clock dependency to stateless pagination for no reported need. If wanted later, an authenticated issued-at field can be added compatibly, because decode ignores payload keys it does not know. Demand-gated. |
| 7 | `ASSUMED` | No `previous_secret` overlap for rotating the cursor secret. The docs define rotation as a hard cutover, where a cursor minted before it fails its next use with a 422, which suits query state. Demand-gated. |
| 8 | `ASSUMED` | No new error codes. Every refusal remains the uniform `core.validation` "Invalid cursor token", so a failure discloses nothing about which check failed. |
| 9 | `ASSUMED` | The overlap covers tokens, through `decode_keyset_v1`, and not the public `seal`/`open`/`sign`/`verify` methods. Those see no marker, so they switch to the v2 keys at once, and a v1 body or signature passed to them directly fails even under `accept_v1`. Recorded as a breaking change in the CHANGELOG. An overlap there would need trial keys, which row 2 rules out, and forze calls them only from the codec. |
| 10 | `ASSUMED` | **The cursor signer and cipher report through their own `crypto_evidence()`, one record each with no secret material.** They are installed on `ExecutionRuntime` or a context, not in the deps registry, so neither the freeze nor `forze crypto inventory` collects the records until a channel from the runtime to the inventory exists. Amends §5 "Evidence" and §12's last sentence. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1200 (Unit 83). |
| 11 | `ASSUMED` | **A cursor signer reports one `mac` record, `cursor_token_signer`, and a cipher one `aead_storage` record, `cursor_token_cipher`, each `configured`.** Neither names a suite; each carries the parameters `version`, `algorithm` and `accept_v1` (`on` or `off`). Amends §5 "Evidence". Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1201 (Unit 83). |
| 12 | `ASSUMED` | **`accept_v1` is a `bool`, refused otherwise, and part of a signer's or cipher's equality, so runtime scopes that differ only in it are ambiguous.** The v1 key keeps its `hash-as-kdf` census finding until P3. Amends row 4 and §7. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1203 (Unit 83). |

## 12. Phasing

- **P1, one PR.** The v2 derivation, markers, `accept_v1` defaulting on, tests and docs.
- **P2, next minor.** `accept_v1` defaults off.
- **P3, the release after.** The v1 branch is removed.

Independent of every other RFC in the program. [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md)'s
inventory picks up the version once both exist.
