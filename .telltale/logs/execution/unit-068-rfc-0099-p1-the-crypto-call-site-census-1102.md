# Unit 68 · RFC 0099 P1 — the crypto call-site census (#1102)

Branch `feat/crypto-census`, PR #1102. This unit covers §12's P1:

- the census file (§5.1) and its gate (§5.2);
- the classification (§5.3, §5.4);
- the encryption-matrix columns (§5.5);
- the gate's tests (§6).

Nothing from P2 or P3 was built: no `forze crypto` group, no inventory, no CBOM and no
`CRYPTO_METRIC_LABELS`. Row 12 is P2's `OPEN` row, so it is not settled here. No `LOCKED` row was
departed from.

**Drift count: 3.** Fourteen entries, D-650 to D-663: ten `spec-gap`, three `drift` and one
`discovery`.

The three drifts are deliberate and do not change what the census can find:

- D-650: a trigger is any reference outside an annotation, not only a call or an attribute
  access. Exception classes count, so ten functions become sites only through the exceptions
  they catch.
- D-653: `algorithm` is required on every row, not only on security rows.
- D-662: the gate's fixtures are synthetic trees written to `tmp_path`, not fixture files under
  `tests/unit/`.

The `discovery` is §5.2's Socket.IO sentence. #1092 changed that code on the day the RFC was
verified (D-663).

The census has 174 rows across 85 files; the fact file had 145. Row by row:

- **One row per function.** The fact file counted logical constructions. Here a signer's sign,
  verify, JWK export and key load are separate rows, which takes `signature` from 7 to 31.
- **Ten rows found only through an exception** (D-650).
- **Ten provider-shape rows.**
- **Code added since the fact file:**
  - Kafka's TLS context;
  - the Inngest UUIDv5;
  - the routing fingerprints in Firestore, BigQuery and GCS;
  - the spec-inventory and operation-registry fingerprints;
  - idempotency's argument hash;
  - the snapshot fingerprint;
  - the tenancy fingerprints.

115 rows are security rows (the fact file had 76). 46 rows are protocol-fixed, 42 of them security
rows (the fact file had 37). 26 rows carry a finding.

**Deliberate breaks: 27.** In the final run, each one made a test fail.

- **23 hand mutants of the guard.** Each one disables one branch: a trigger kind, the from-import
  alias, skipping annotations, the Protocol exclusion, the same-module seam, the mock gate, stale,
  drifted, unclassified, a duplicate row, or one check of the malformed schema. The first sweep
  left three survivors: the `protocol_fixed` check, an unknown finding code and a duplicate row.
  Tests were added for all three, and the second sweep killed all 23.
- **One unclassified site planted in the real tree.** It was an untracked
  `src/forze/_c99_planted.py`, and it was removed afterwards.
- **Three edits to the real census:**
  - a dropped row;
  - a primitive changed to `hashlib.md5`;
  - a renamed function.

  Together these reported one stale row, one drifted row and two unclassified sites.

A coverage run measured branch coverage of the guard and of the shared walker at 100%.

## D-650 — A trigger is any reference outside an annotation

- **Touches:** row 5 (`ASSUMED`): triggers; §5.2 ("any call or attribute access that resolves
  to ...").
- **Built:**
  - Any `Name` or `Attribute` that resolves to a trigger counts, unless it sits in an annotation:
    an argument annotation, a return annotation, or the annotation of an annotated assignment.
  - A bare name from `from hmac import new` counts. So does `except InvalidTag:`, and so does a
    class passed as a value.
  - The walker resolves the longest attribute chain and stops there, so `jwt.exceptions.X` is one
    primitive, not three.
- **Evidence:**
  - Ten census rows hold only exception classes. `_KeyedCipher.open`, `SqliteCounter._open` and
    `_SqliteGateway._open` reach crypto through an object held in an attribute (a bound cipher,
    the keyring), and catching `InvalidTag` is the only trace the AST can see. The others are
    `PasswordService.verify_password_sync`, `AccessTokenService.verify_token`, `_check_times`,
    `PasswordService.password_needs_rehash`, `PrivateKeyJwtAuth.__attrs_post_init__`,
    `JwksKeyProvider.get_signing_key` and `_JwksClient.fetch_data`.
  - `test_crypto_census_guard.py::test_guard_resolves_scopes_seams_and_skips_annotations` pins
    the annotation skip. With argument annotations counted, two tests fail.
- **Class:** `drift`. §5.2 defines a trigger as a call or an attribute access, and the gate
  counts any reference. Every call and attribute access is still a trigger, so the change only
  widens the set.
- **Proposed row:** 5 amendment `ASSUMED`: a trigger is any reference outside a type annotation
  that resolves to a trigger name. Exception classes and bare from-imported names count.

## D-651 — How a site key is spelled

- **Touches:** row 4 (`ASSUMED`): `(path, enclosing qualname)`; §5.1's example comment.
- **Built:**
  - Module level is `<module>` (three rows).
  - A nested function is dotted, without `<locals>`. Two rows are nested this way:
    `SecretRotator._rotate._create` and
    `StructuredSecretRoutedTenantClientBase.ensure_access_fingerprint._fingerprint`.
  - A class body counts as the class, and so do its bases, its decorators and an attrs factory
    lambda.
- **Evidence:** `test_guard_resolves_scopes_seams_and_skips_annotations` (an attrs factory lands
  on `Cipher`; a nested call lands on `Cipher.seal.nonce`).
- **Class:** `spec-gap`. The RFC names a qualname but does not say how module level or a nested
  function is spelled.
- **Proposed row:** 4 amendment `ASSUMED`: module level is `<module>`, nested functions are
  dotted without `<locals>`, and a class's bases, decorators and attrs factories belong to the
  class.

## D-652 — A Protocol is not a provider, and a seam binds where it is defined

- **Touches:** row 5 (`ASSUMED`): provider classes by method shape, and forze's seams.
- **Built:**
  - A class with `Protocol` among its bases is skipped by the method-shape check. Otherwise
    every port declaration (`KeyManagementPort`, `SignerPort`) would become a provider row.
  - A seam called inside the module that defines it binds by its bare name. As a result,
    `secure_token_urlsafe` is a row, because it calls `secure_random_bytes`.
  - A seam counts only when its name resolves into `forze*`, a relative import or the same
    module. Another package's function with the same name does not count.
- **Evidence:** `test_guard_finds_a_provider_class_by_method_shape_alone` (a `Protocol` with both
  methods is not a site). With the exclusion removed, or with the same-module binding dropped,
  that test or the census test fails.
- **Class:** `spec-gap`.
- **Proposed row:** 5 amendment `ASSUMED`: a `Protocol` declaring a provider shape is a contract,
  not a provider. A seam binds where it is imported from forze or defined.

## D-653 — Every row names its algorithm

- **Touches:** row 3 (`ASSUMED`): malformed; §5.2 ("a missing `strength` or `algorithm` on a
  security purpose").
- **Built:** `algorithm` is required and must be non-empty on every row, fingerprint and pseudonym
  rows included. Strength follows §5.1 as written: required on security rows, and `"n/a"` on the
  others.
- **Evidence:** the blank-`algorithm` case of `test_guard_flags_every_other_malformed_row` (a
  fingerprint row with no algorithm is malformed).
- **Class:** `drift`. §5.2 requires the algorithm on security purposes only. The reason for
  requiring it everywhere: an incident query ("where is SHA-1?") must find fingerprint rows too.
- **Proposed row:** 3 amendment `ASSUMED`: `algorithm` is required on every row.

## D-654 — Three more ways a row is malformed

- **Touches:** row 3 (`ASSUMED`); §5.2's malformed list.
- **Built:** a row is also malformed when:
  - its `protocol` is set while `protocol_fixed` is false;
  - a second row has the same `(path, function)`;
  - it carries a key the schema does not name;
  - a field has the wrong type, or it lists no primitives.

  Each failure names the path, the function, the primitives and the file.
- **Evidence:** `test_guard_flags_every_other_malformed_row` (nine cases),
  `test_guard_flags_a_missing_field_and_a_second_row`. These were added after the first mutant
  sweep showed that the `protocol_fixed`, finding-code and duplicate-row checks could be removed
  with no test failing.
- **Class:** `spec-gap`.
- **Proposed row:** 3 amendment `ASSUMED`: the conditions above are malformed.

## D-655 — A function with two purposes takes the one the RFC names

- **Touches:** row 7 (`ASSUMED`): token-hash cache keys are `commitment` with
  `verification-substitute`.
- **Built:** `AccessTokenService._decode` keys its cache by `SHA-256(token)` and also runs
  `jwt.decode`. It is one site, so it has one row: `commitment` + `verification-substitute`, as
  row 7 names it. Its note records that a cache hit stands in for the signature check.
- **Evidence:** the `AccessTokenService._decode` row in `tests/unit/crypto_census.toml`.
- **Class:** `spec-gap`. A site is a function (§5.1), and the RFC does not say which purpose a
  function serving two purposes takes.
- **Proposed row:** new `ASSUMED`: a function serving two purposes takes the purpose a row of
  this RFC names for it, or else its security-relevant one. The other purpose goes in `note`.

## D-656 — WebSocket framing is `transport`

- **Touches:** row 6 (`ASSUMED`): the purposes.
- **Built:** `forze_load`'s RFC 6455 client handles three things: the frame mask, the
  `Sec-WebSocket-Key` nonce, and the SHA-1 `Sec-WebSocket-Accept` check. They are
  `WebSocket._send`, `ws_connect` and `accept_for`. All three are `transport`, protocol-fixed
  under `RFC 6455`. None of the five non-security classes fits, and neither does any other
  `CryptoPurpose`.
- **Evidence:** the three rows. `protocol = "RFC 6455"` exempts them from preset hash targets
  (row 7).
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: the handshake and framing of a protocol forze speaks as a
  client are `transport`, protocol-fixed.

## D-657 — Minted key material takes the purpose of the key

- **Touches:** row 6 (`ASSUMED`): a nonce is classified under the purpose it serves; §5.1.
- **Built:** a site that draws random bytes as a key takes the purpose that key serves:
  - `PassphraseKeyFile.create` and `add_key` mint master keys, so they are `key_wrap`;
  - `SealedFile._probe` mints the SQLite file key, so it is `deterministic`.

  The fact file's "random secret or key material" bucket is gone, like its nonce bucket.
- **Evidence:** those rows.
- **Class:** `spec-gap`. §5.1 rules on nonces, IVs, salts and challenges, but not on key material.
- **Proposed row:** 6 amendment `ASSUMED`: minted key material is classified under the purpose of
  the key.

## D-658 — `unused-seam` sits on the provider row

- **Touches:** §5.4's `unused-seam` (Vault `transit_rewrap`).
- **Built:** `transit_rewrap` makes an HTTP call and contains no trigger, so it has no row of its
  own. The finding is recorded on the `VaultTransitKeyManagement` provider-shape row, and the note
  names the method.
- **Evidence:** that row.
- **Class:** `spec-gap`. §5.4 names a finding for a site the gate cannot see.
- **Proposed row:** new `ASSUMED`: a finding on code with no trigger attaches to the nearest row
  that covers it, usually the provider-shape row, and the note names the code.

## D-659 — Lockout keys: pseudonym over an identifier, fingerprint over a digest

- **Touches:** row 7 (`ASSUMED`): "Pseudonyms are `pseudonym`".
- **Built:**
  - A lockout or audit key hashed from a raw login, email or IP is `pseudonym`.
  - A pair or backstop key built over digests that already exist is `fingerprint`.

  There are five `pseudonym` rows.
- **Evidence:** `login_digest`, `principal_digest`, `credential_digest`, `webauthn_lockout_key`
  and `SourceLimiter.source` are `pseudonym`. `pair_lockout_key` and `backstop_lockout_key` are
  `fingerprint`.
- **Class:** `spec-gap`.
- **Proposed row:** 7 amendment `ASSUMED`: a digest of a guessable identifier is `pseudonym`, and
  a digest over digests is `fingerprint`.

## D-660 — The matrix's cells cite a construction, not a census row

- **Touches:** row 10 (`ASSUMED`); §5.5 ("each cell is verified against the census row it
  cites").
- **Built:**
  - Each **Primitive and strength** cell links to a row of a new **Constructions** table: envelope
    AEAD, chunked envelope AEAD, field SIV, SQLite refs, cursor cipher, key wrap. Each
    construction was checked against its census rows (`AesGcmAead.*`, `ChaCha20Poly1305Aead.*`,
    `DeterministicFieldCipher.*`, `id_ref` / `ref_id` / `token_ref`, `CursorTokenCipher`,
    `LocalKeyManagement.*`) and against the source.
  - The page names no census row, because the docs skill keeps test files off reader pages. The
    census section names the file once, as its subject.
  - Chunked AEAD and `ArchiveSealer` have no rows of their own: they reach crypto through the
    `Aead` and `KeyManagementPort` seams. Their cells were checked against the primitive rows and
    the module docstrings.
- **Evidence:** the page; `zensical build` renders `#constructions` with 30 links to it.
- **Class:** `spec-gap`. "the census row it cites" assumes the page can carry a citation, and a
  reader page cannot.
- **Proposed row:** 10 amendment `ASSUMED`: a cell cites a construction on the page, and the
  construction is verified against census rows that the PR lists.

## D-661 — The sealed-by-default table gets the columns too

- **Touches:** row 10 (`ASSUMED`); §5.5 (the field-level and whole-payload tables only).
- **Built:**
  - The **Sealed by default** table also gains Purpose, Primitive and strength, and Evidence.
    Evidence is `configured` throughout.
  - Reconciling the page against the census added three surfaces:
    - **Portable archives:** one data key per archive, wrapped by the KMS, with `FZEc` chunks.
    - **Cursor tokens:** AES-256-GCM under a SHA-256-derived key from a static secret.
    - **`PassphraseKeyFile`:** Argon2id and AES-256-GCM, added in the KMS notes.
  - The intro's "every ciphertext is an `EncryptedEnvelope`" now names searchable fields and
    cursor tokens as the exceptions.
  - A bullet places storage server-side encryption as the backend's own work.
- **Evidence:** the page. The SIV, cursor and key-file figures were read from `deterministic.py`
  (`_DERIVED_KEY_BYTES = 64`, `_MIN_ROOT_BYTES = 32`), `cursor_token.py` and `key_file.py`
  (`memory_kib = 256 * 1024`).
- **Class:** `spec-gap`. The sealed-by-default table was on the page when §5.5 was written, and
  §5.5 does not mention it.
- **Proposed row:** 10 amendment `ASSUMED`: every table of encrypted surfaces carries the three
  columns.

## D-662 — Fixtures are synthetic trees in `tmp_path`

- **Touches:** §6 ("Fixture files under `tests/unit/` exercise each failure mode").
- **Built:**
  - Each test writes a small `src/` tree into `tmp_path` and runs the same `scan_sites` and
    `census_problems` the real test runs. This is how `test_determinism_guard.py` drives its
    guard.
  - No fixture file is checked in. A checked-in fixture under `tests/unit/` would be Python that
    collection and other guards would walk.
  - The planted-site run used an untracked file in the real `src/`, which was removed afterwards.
- **Evidence:** twelve fixture tests (twenty cases after parametrization) cover every failure
  mode §6 lists: the `import hashlib as h` alias, the `from hmac import new` alias, a stale row,
  drifted primitives, an unknown purpose, a security row without strength, a provider found by
  shape, and the mock gate. They assert the documented messages.
- **Class:** `drift`. §6 names fixture files, and the gate's fixtures are generated.
- **Proposed row:** none. §6's list of cases holds; only their form differs.

## D-663 — The Socket.IO credential key goes through `secret_dedup_fingerprint`

- **Touches:** §5.2 ("The Socket.IO credential key reaches SHA-256 only through
  `stable_payload_fingerprint`"); §5.3; row 7 (`ASSUMED`).
- **Built:** `_credential_key` calls `secret_dedup_fingerprint` (scrypt, 64-byte output). The
  change came in #1092, which merged on 2026-12-05, the day the RFC was verified. The row is
  `commitment` + `verification-substitute`, as row 7 says.
- **Evidence:** the `_credential_key` row; `src/forze_socketio/connection.py` imports
  `secret_dedup_fingerprint`.
- **Class:** `discovery`. The code moved on the day the RFC's facts were taken.
- **Proposed row:** none. Row 7's classification holds, and only §5.2's sentence is stale.

## Fact-file rows that became deployment facts

| Fact-file rows | What | Where it went |
|---|---|---|
| 110 | Vault Transit key type, chosen when the key is provisioned | Deployment fact; no census row |
| 143, 144 | S3 SSE-S3 / SSE-KMS (`S3StorageConfig.sse`), GCS CMEK (`GCSStorageConfig.kms_key_name`) | Deployment fact; the matrix's server-side encryption bullet, which says it does not count toward `required_encryption` |
| 4, 6, 7, 38, 134, 138, 139 | Entropy, jitter, seeded `random` | The determinism guard, not the census |
| 16, 17, 35–37, 43, 62, 78, 83, 88, 133, 145 | base64 and other encodings | No crypto, no row |
| 51 | TOTP secrets sealed by the keyring | The matrix's sealed-by-default TOTP row |
| 55 | Asymmetric signing | The `LocalAsymmetricSigner` provider-shape row and `_asymmetric_algorithm` |
| 82 | `import jwt` availability probe | An import alone; no row |
| 101, 103–106 | KMS adapters | Provider-shape rows, `no-provider-context` where it applies |
| 107 | Vault Transit signing | The provider row and `VaultClient._transit_sign_sync` |
| 109 | Vault `transit_rewrap` | `unused-seam` on the Vault provider row (D-658) |
| 85 (`verify_file`) | Portability file check | The `file_sha256` row |
| 120 | The open paths | The `_open` rows (D-650) |

## Close-out: `LOCKED` rows

- **Row 1, honored.**
  - The census is `tests/unit/crypto_census.toml`. It is checked in and test-side.
  - The wheel's `packages` list in `pyproject.toml` names only `src/` packages, so the census
    never reaches an installed environment. The sdist includes `tests/`, as it did before.
  - Nothing in `src/` reads the census.
  - No inventory exists yet; P2 builds it from composition alone.
- **Row 2, not reached and not departed from.**
  - P1 builds no inventory, no CBOM and no crypto metric label.
  - The census rows describe code, never a deployment: no row holds a secret, a key id, a
    ciphertext or a tenant id. Every value is a path, a qualname, a primitive name or a
    hand-written classification.

---
