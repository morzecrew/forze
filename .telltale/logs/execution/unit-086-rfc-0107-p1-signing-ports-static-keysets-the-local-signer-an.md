# Unit 86 · RFC 0107 P1 — signing ports, static keysets, the local signer and FZKF v2 (#1145)

Branch `feature/rfc0107-p1`, from `main` at `902889855`, after RFC 0101 P1's ML-DSA wrappers and
RFC 0100 P1's catalogue. This is §12's P1, one PR:

- the framing and the length table in base: `signed_message`, `local_key_id` and
  `public_key_from_spki` (`forze/base/crypto/signatures.py`), and the three `fzsig1/` suites in
  RFC 0100's catalogue (D-1350);
- the contracts of §5.2 to §5.5 (`forze/application/contracts/crypto/signing.py`): `Signature`,
  `VerificationKey`, `ExternalMu`, `mu_for`, `MuHasher`, `KeysetEntry`, `SignatureRequirement`,
  `SignaturePolicy`, a static `Keyset`, and the three ports;
- `SignatureVerifier`, `sign_payload` and `PyCaVerifier` for ML-DSA-65, ML-DSA-87 and Ed25519
  (`forze/application/integrations/crypto/signing.py`);
- `LocalSigner` (`forze_kms/local/adapters/signer.py`) and the FZKF version 2 key file,
  `PrivateKeyFile` (`forze_kms/local/key_file.py`), on row 11's settlement (D-1354);
- the error codes (D-1358); the unit, policy, framing, tenant, downgrade, time, load and custody
  tests of §6; the perf benchmark; the signing page, the error rows, a KMS pointer and the
  CHANGELOG.

Nothing from P2, P3 or P4 is built: no signed keyset record, `TrustRoot`, `keyset_rollback`,
`keyset_expired`, floor store or pinned older keyset; no cloud signer; no SLH-DSA, signed message
or cross-language form; no synthetic signer. No dep key (row 18). Nothing in the identity plane
changes: `SignerPort`, the JWS signers and `authn.md` are untouched, and no JOSE signer is built.

The RFC 0101 wrappers are used as they ship: `MlDsaSigningKey.from_seed`, `sign`, `sign_mu`,
`verifying_key`, `MlDsaVerifyingKey.from_public_bytes`, `verify` and `mu_hasher`. Their API is
unchanged and nothing is added to it; `src/forze/base/crypto/mldsa.py` has no diff.

Signing and verification are new paths, so there is no `main` to compare against; this is the
baseline §5.7 sets `max_concurrent` from. Measured in process on an Intel i7-11700KF, Python 3.14.8,
`cryptography` 50.0.2 on OpenSSL 4.0.3, no executor bound (`run_cpu` runs inline), a framed 1 KiB
payload, 3,000 calls each after 50 warm-up calls:

| Suite | Operation | p50 | p95 | p99 |
|---|---|---|---|---|
| ML-DSA-65 | native `sign` | 592.7 µs | 1,743.9 µs | 2,657.9 µs |
| ML-DSA-65 | `LocalSigner.sign` | 584.7 µs | 1,803.4 µs | 2,663.9 µs |
| ML-DSA-65 | native `verify`, key loaded | 135.7 µs | 144.7 µs | 157.3 µs |
| ML-DSA-65 | `PyCaVerifier.verify` | 146.9 µs | 164.6 µs | 177.6 µs |
| ML-DSA-65 | `SignatureVerifier.verify`, one signature | 157.4 µs | 178.9 µs | 195.1 µs |
| ML-DSA-87 | native `sign` | 681.5 µs | 1,815.3 µs | 2,694.7 µs |
| ML-DSA-87 | `LocalSigner.sign` | 696.1 µs | 1,864.8 µs | 2,776.3 µs |
| ML-DSA-87 | native `verify`, key loaded | 218.9 µs | 240.1 µs | 255.9 µs |
| ML-DSA-87 | `PyCaVerifier.verify` | 237.0 µs | 260.6 µs | 277.4 µs |
| ML-DSA-87 | `SignatureVerifier.verify`, one signature | 234.9 µs | 259.2 µs | 278.0 µs |
| Ed25519 | native `sign` | 26.2 µs | 28.4 µs | 36.0 µs |
| Ed25519 | `LocalSigner.sign` | 30.5 µs | 35.4 µs | 44.1 µs |
| Ed25519 | native `verify`, key loaded | 78.9 µs | 85.4 µs | 93.8 µs |
| Ed25519 | `PyCaVerifier.verify` | 81.9 µs | 90.5 µs | 97.6 µs |
| Ed25519 | `SignatureVerifier.verify`, one signature | 86.9 µs | 97.2 µs | 107.4 µs |

`PyCaVerifier.verify` loads the public key from raw bytes on every call; the load costs 7.2 µs
(ML-DSA-65), 9.1 µs (ML-DSA-87) and 0.9 µs (Ed25519) at p50, 4 to 8 % of a verification, so no
key cache is built. The framing, resolution and policy add under 10 µs. ML-DSA signing's tail is
the rejection loop inside the primitive: the native call shows it as much as `LocalSigner` does.
`tests/perf/test_forze_signing_perf.py` (`just perf`) holds the three benchmarks per suite; its
means on the same machine agree (verify 0.20, 0.29 and 0.13 ms; sign 0.80, 0.96 and 0.07 ms,
pytest-benchmark's overhead included).

Twenty-nine deliberate breaks were each applied and reverted, and the signing, key-file and
framing tests run against each: each claim check off; the count bound off; a requirement met at
least once instead of exactly once; the policy counting the signatures' own suites; distinct
custody off; the suite check off; the length check off; a revoked entry verifying; the verifier
skipping the framing; the verifier's semaphore off; an empty set passing; a suite no verifier
supports passing resolution; one key twice passing; a verifier's other errors read as bad
signatures; `sign_payload` signing with an inactive key, skipping the fresh check, and never using
mu; the framing without its length byte; the key id without its separator; a policy allowing one
family twice; `issues_at` ignoring the status; `lock()` keeping the seed; `LocalSigner.sign`
without its semaphore, and reading the key before taking it; `unlocked` keeping a seed on
failure; one version twice merged; the purpose check off; v2 written under version byte 1.

The first pass caught twenty-four of twenty-eight. Two needed a test, and one a change:

- the count bound was backed only by the distinct-key check, so nothing tried an extra signature
  from a listed key of a family the policy does not require
  (`::test_an_extra_signature_from_a_listed_key_of_another_family_is_refused`);
- the suite check was backed by `PyCaVerifier`'s own. With a verifier that checks nothing, an
  Ed25519 signature relabelled as ML-DSA met an `ml-dsa` requirement, since the policy counted
  the signature's suite. The policy now counts the entries' suites, and
  `::test_a_relabelled_suite_never_reaches_a_verifier` sends a relabelled signature, across
  families and within one, to a verifier that accepts everything.

Three breaks survive as equivalent mutants. "At least once" equals "exactly once" when the set is
no larger than the policy; one key twice already meets a family twice, since a key has one suite;
and the signatures' suites equal the entries' once the suite check has passed. The new modules
are at 99.6 % line coverage under their tests. The one uncovered line,
`signing_key_from_seed`'s refusal of a signature suite with no local signer, is unreachable while
the catalogue's three signature suites are all handled; it guards the SLH-DSA entries of P4.

**Drift count: 0.** Twelve entries, D-1350 to D-1361: ten `spec-gap` and two `discovery`. No
`LOCKED` row is departed from.

## D-1350 — Three signature suites join the catalogue

- **Touches:** §5.2; row 7 (`ASSUMED`); RFC 0100's catalogue, which is append-only; D-802's
  proposed row.
- **Built:**
  - **The entries.** `fzsig1/ml-dsa-65` (code 13), `fzsig1/ml-dsa-87` (14) and `fzsig1/ed25519`
    (15), purpose `signature`, `encoding="fzsig1"`, `framing="detached"`,
    `transcript="domain+payload"`, `key_role="signing_keypair"`, `reader_generation=1`.
  - **Parameters.** `public_key` and `signature` are §5.2's lengths, the length table the verifier
    and `VerificationKey` check against; `seed` is 32, what the key file stores; `context` is 0,
    row 2's empty context.
  - **Properties.** All three are `publicly_verifiable`; the ML-DSA pair is `pq_signature`, and
    ML-DSA-87 also `nist_category_5`. Ed25519 carries no PQ property, so it never satisfies a
    requirement asking for one. None is in `REVIEW_REQUIRED`.
  - **No SLH-DSA entry.** §5.2's two SLH-DSA suites have no implementation until P4 (row 21). A
    catalogued suite nothing can sign or verify would pass a `SignatureRequirement` and fail only
    at verification, so they are left out; `SignatureFamily` keeps `slh-dsa` so a requirement
    can name the family once a suite exists.
  - **D-802's row.** `test_signatures.py::test_the_catalogue_sizes_equal_the_ml_dsa_table`
    compares the ML-DSA entries' lengths with `mldsa._SIZES`, as D-802's proposed row asks.
- **Evidence:** `src/forze/base/crypto/suites.py` (`_fzsig1`); the appended snapshot in
  `tests/unit/test_forze/base/crypto/test_suites.py`.
- **Class:** `spec-gap` (§5.2 names the suites and lengths, not the descriptor fields).
- **Proposed row:** "The `fzsig1/` suites are codes 13 to 15, purpose `signature`, framing
  `detached`, transcript `domain+payload`, key role `signing_keypair`, with `public_key`,
  `signature`, `seed` and `context` parameters. SLH-DSA suites are catalogued with their
  implementation in P4. Amends §5.2 and row 7."

## D-1351 — Codes 13 to 15 may meet another branch's suites

- **Touches:** RFC 0100's append-only code rule; the parallel release-B phases.
- **Built:** The next free codes on `main` at `902889855`. Another release-B phase that adds a
  suite takes the same codes from the same `main`. `test_codes_are_unique_and_zero_is_reserved`
  and the snapshot test fail on the merged tree when that happens, so the collision cannot ship
  silently. Until a release cuts, no code is pinned by a released snapshot.
- **Evidence:** `tests/unit/test_forze/base/crypto/test_suites.py`.
- **Class:** `discovery` (parallel branches, invisible from the RFC).
- **Proposed row:** none. The branch that merges second renumbers its entries.

## D-1352 — The drafted names ship, from their modules, without §1's shortcuts

- **Touches:** row 25 (`OPEN`); §1's example; §5.3's `ExternalMu` sketch; §5.5's `Keyset` sketch;
  D-810.
- **Built:**
  - **The names.** `DigitalSigningPort`, `ExternalMuSigningPort`, `DigitalVerificationPort`,
    `Signature`, `VerificationKey`, `ExternalMu`, `mu_for`, `MuHasher`, `KeysetEntry`,
    `SignatureRequirement`, `SignaturePolicy`, `Keyset`, `SignatureVerifier`, `sign_payload`,
    `PyCaVerifier`, `LocalSigner` and the `fzsig1/` prefix keep the RFC's names. None clashes with
    an existing name.
  - **Alongside them.** `SignatureFamily`, `KeyStatus` and `signature_suite` (contracts);
    `signed_message`, `local_key_id`, `public_key_from_spki`, `SIGNED_MESSAGE_MAGIC` and
    `MAX_DOMAIN_SIZE` (base); `PrivateKeyFile`, `PrivateKeyEntry` and `signing_key_from_seed`
    (`forze_kms.local`).
  - **No re-export.** As D-810 did for the wrappers, nothing is re-exported from
    `forze.base.crypto`, `forze.application.contracts.crypto` or
    `forze.application.integrations.crypto`; callers import from the `signing` and `signatures`
    modules. `forze_kms.local` exports `LocalSigner`, `PrivateKeyFile` and `PrivateKeyEntry`,
    as it exports `PassphraseKeyFile`.
  - **§1's shortcuts are not built.** `Keyset.static`, `SignaturePolicy.one` and
    `KeysetEntry.from_spki` appear only in §1's example. A keyset is built with `Keyset(...)`
    (`epoch` defaults to 0, the static value), a policy from its requirements, and an SPKI
    through `VerificationKey.from_spki` (D-1353). `LocalSigner.unlocked` takes `version=`, not
    `key_id=`: the key id is the content address, the version the name an operator gives the
    entry (D-1355).
  - **`ExternalMu`.** As §5.3 sketches it, `@attrs.define(frozen=True, slots=True, init=False)`,
    plus an `__init__` that raises `TypeError`: with `init=False` alone, `ExternalMu()` builds an
    instance with no value. The builders call `__new__` and `__attrs_init__`.
- **Evidence:** `src/forze/application/contracts/crypto/__init__.py`, `.../integrations/crypto/__init__.py`
  and `src/forze/base/crypto/__init__.py` are unchanged;
  `test_signing_contracts.py::TestExternalMu::test_it_has_no_public_constructor`.
- **Class:** `spec-gap` (an `OPEN` row decided for P1).
- **Proposed row:** none. Row 25 stays `OPEN` for P1 review.

## D-1353 — `VerificationKey` takes the raw key; SPKI goes through `from_spki`

- **Touches:** §5.5, "raw encoding as the suite defines; SPKI accepted at construction".
- **Built:**
  - The constructor takes the raw public key and refuses a length other than the suite's with
    `validation`/`core.crypto.key_invalid`.
  - `VerificationKey.from_spki(spki, *, key, suite)` reads an SPKI with
    `public_key_from_spki`: input capped at the raw size plus 64 bytes, parsed by pyca, and refused
    unless the key's type is the suite's.
  - Accepting both forms in the constructor needs the field to read the suite: an attrs converter
    with `takes_self`, which mypy's attrs plugin refuses ("Unsupported converter"), or rewriting
    the frozen field in `__attrs_post_init__` through `object.__setattr__`, which the
    `no-frozen-setattr-bypass` hook refuses in `src/`.
- **Evidence:** `test_signing_contracts.py::TestVerificationKey`;
  `test_signatures.py` (the SPKI cases).
- **Class:** `discovery` (the tooling limits showed only when the field was written).
- **Proposed row:** "`VerificationKey` takes the raw public key; `VerificationKey.from_spki`
  takes an SPKI. Amends §5.5."

## D-1354 — Row 11 is settled: the local signing-key file is FZKF version 2

- **Touches:** row 11 (`OPEN`); §5.8; RFC 0101 row 7.
- **Built:**
  - **The settlement.** The maintainer settled row 11 on 2026-12-08 for FZKF version 2. Encrypted
    PKCS#8 is not built.
  - **One implementation.** `PrivateKeyFile` sits beside `PassphraseKeyFile` in
    `forze_kms/local/key_file.py` and shares its code: `_open` (size cap, fixed header fields,
    the Argon2id floor and ceiling through `_check_params`, AES-256-GCM with the header as AAD),
    `_seal` (fresh salt and nonce, the plaintext overwritten after sealing, the size cap), `_read`
    (the unsafe-file refusal) and `_land` (atomic `0600` replacement, never overwriting on
    create). The KEK is `PassphraseKeyFile._kek`, so both versions derive alike.
  - **v1 unchanged.** `PassphraseKeyFile` keeps its API, its errors and its bytes; its `unlock`
    and `_write` now call `_open` and `_seal`. A v1 reader refuses a v2 file by its version byte
    (`unlock_failed`), and a v2 reader a v1 file.
  - **The census follows the code.** The `PassphraseKeyFile._write` and `PassphraseKeyFile.unlock`
    rows of `crypto_census.toml` move to `_open` and `_seal`.
- **Evidence:** `test_key_file.py` passes unchanged; `test_signer.py::TestPrivateKeyFile`.
- **Class:** `spec-gap` (an `OPEN` row, settled by the maintainer).
- **Proposed row:** "Settled by the maintainer on 2026-12-08: FZKF v2. The local signing-key file
  is `magic "FZKF" | version 2 | purpose | kdf | params | salt | nonce | AES-256-GCM(entries)`,
  with v1's Argon2id floor, the header as AAD and seeds only, separate from the master-key file.
  The purpose byte is a closed `CryptoPurpose` value admitting `signature` and `kem`, and a reader
  refuses a file whose purpose differs from the port it is loaded into. It is `PrivateKeyFile` in
  `forze_kms.local`, on `PassphraseKeyFile`'s code. Closes row 11."

## D-1355 — What a v2 entry holds, and what its version names

- **Touches:** §5.8's layout ("each entry `suite | key id | version | private key`"); rows 6, 8
  and 12.
- **Built:**
  - **Header.** `">4sBBBIII16s12s"`: magic, version 2, purpose, KDF 1 (Argon2id), `t`, `p`,
    `m`, salt, nonce. Purpose codes are `1` for `signature` and `2` for `kem`, a closed map; any
    other byte fails the open as `unlock_failed`.
  - **Entries.** Each is four `u8 length | bytes` fields: suite, key id, version, seed. The seed is
    the suite's `seed` parameter, 32 bytes for all three suites.
    A field running past the plaintext, a count of fields that is not a multiple of four, a
    field that is not UTF-8 or one version twice fails the open as `unlock_failed`.
  - **Key id.** Row 6's content address, `local_key_id(suite, public_key)`, stored so the file can
    be listed without deriving keys. `LocalSigner` recomputes it from the seed and refuses a
    mismatch with `core.crypto.key_invalid`.
  - **Version.** The operator's label for the entry, 1 to 255 UTF-8 bytes and unique in a file:
    the immutable key version of row 8, which `LocalSigner.unlocked(..., version=...)` pins. The
    signer's identity is `("local", key id, version)`.
  - **Purpose before the KDF.** `unlock` reads the purpose byte before deriving: a known other
    purpose raises `configuration`/`core.crypto.key_file_purpose_mismatch` at once, and a
    `LocalSigner.unlocked` on a non-`signature` file raises it without reading. Swapping the byte
    on disk fails the open, since the header is AAD.
  - **No KEM entry is written.** The format admits `kem` files and opens them, but
    `signing_key_from_seed` knows only the signature suites, so `PrivateKeyFile(purpose=kem)`
    cannot add a key in P1. RFC 0106 adds its 64-byte ML-KEM seeds.
  - **Removing the last key is allowed.** `PassphraseKeyFile.remove_key` refuses it
    (`master_key_last`) because envelopes become unreadable. A signing-key file with no key loses
    nothing that verification needs: the public keys live in keysets.
- **Evidence:** `test_signer.py::TestPrivateKeyFile::test_a_file_of_another_purpose_is_refused`,
  `::test_the_purpose_cannot_be_swapped_without_failing_the_open`,
  `::test_versions_are_unique_and_removable`, `::test_one_version_twice_fails_the_open`,
  `::test_a_malformed_entry_list_fails_the_open`.
- **Class:** `spec-gap`.
- **Proposed row:** "A v2 entry is `u8 len | suite`, `u8 len | key id`, `u8 len | version`,
  `u8 len | seed`; the key id is row 6's content address and the version an operator label
  unique in the file, which a signer pins. Purpose codes: 1 `signature`, 2 `kem`. A signing-key
  file may be emptied. Amends §5.8."

## D-1356 — The error codes P1 adds, and those it does not raise

- **Touches:** §5.12; row 23 (`ASSUMED`); §5.3 ("refused with `configuration`").
- **Built:**
  - **`core.crypto.signature_invalid`** (`authentication`), every verification failure,
    under one summary and no details; the reason is logged at `info` on `forze.crypto.signing`.
  - **New codes** where §5.12 names a kind or nothing:
    - `core.crypto.signature_domain_invalid` (`configuration`): an empty, over-255 or non-ASCII
      domain;
    - `core.crypto.signer_refused` (`configuration`): §5.3's refused signer, and every other
      `sign_payload` refusal (no signers, a key not `active` now, a fresh signature that does not
      verify); `LocalSigner.sign_mu` for Ed25519;
    - `core.crypto.key_file_purpose_mismatch` (`configuration`), `core.crypto.private_key_exists`
      (`conflict`) and `core.crypto.private_key_unknown` (`not_found`) for the key file.
  - **Declarations.** A malformed `VerificationKey`, `KeysetEntry`, `SignatureRequirement`,
    `SignaturePolicy` or `Keyset` raises RFC 0100's `core.crypto.policy_declaration`
    (`configuration`); a public key of the wrong length `core.crypto.key_invalid`.
  - **Not raised.** `unknown_suite`: an uncatalogued suite in a declaration is a malformed
    declaration, and in a signature it resolves to no entry, `signature_invalid`.
    `policy_denied`: P1 consults no `CryptoPolicy`, since no dep key carries signers or verifiers
    to one (row 18). `keyset_rollback` and `keyset_expired`: P2's records.
- **Evidence:** `pages/docs/reference/errors.md`; `test_signature_verifier.py::_refused` pins
  the uniform answer.
- **Class:** `spec-gap`.
- **Proposed row:** "P1's codes: `signature_invalid` for every verification failure;
  `signature_domain_invalid`, `signer_refused` and `key_file_purpose_mismatch` (`configuration`),
  `private_key_exists` (`conflict`), `private_key_unknown` (`not_found`); declarations raise
  `policy_declaration`. `unknown_suite` and `policy_denied` arrive with a policy check, and the
  keyset codes with P2. Amends row 23 and §5.12."

## D-1357 — The verifier checks the policy before any native call

- **Touches:** §5.5's steps (1 bounds, 2 resolve, 3 verify, 4 policy); §5.7; rows 5 and 10.
- **Built:** `SignatureVerifier.verify` checks, in order: the claims; the count against the
  requirements; each signature's resolution, suite, length, status and verifier support; distinct
  keys; distinct custody; each requirement met exactly once, counted by the entries' suites. Only then does it frame the message
  and run the native verifications, one at a time under the semaphore. Every failure is the same
  `signature_invalid`, so the order is invisible to a caller, and a set the policy fails costs no
  native call. §5.5 marks only step 1 as first; read as conditions, steps 2 to 4 all hold.
- **Evidence:** `test_signature_verifier.py::TestBounds::test_a_wrong_length_never_reaches_a_verifier`;
  `TestLoad`.
- **Class:** `spec-gap`.
- **Proposed row:** "The verifier checks claims, bounds, resolution and the policy before any
  native verification. Amends §5.5."

## D-1358 — No encoded-length check: P1 has no encoded form

- **Touches:** §5.2 ("unpadded base64url in JSON"); §5.7 and row 10 ("checked before base64
  decoding, using the encoded length"); §6 "Parsing/fuzz".
- **Built:** `Signature.value` is `bytes`, and P1 has no JSON or base64 codec for a signature or
  a set. Lengths are checked on the bytes before any native call, and a set's size against the
  policy first. Keyset records, with duplicate members and unknown fields, are P2's. The
  encoded-length check and the fuzz cases land with the first codec, which a consumer (RFC 0113)
  brings.
- **Evidence:** `src/forze/application/integrations/crypto/signing.py::_entry_for`.
- **Class:** `spec-gap`.
- **Proposed row:** none. §5.7 applies as written when a codec exists.

## D-1359 — `sign_payload` checks each signature, not the set's policy

- **Touches:** row 9 (`ASSUMED`); §5.3, "Sign then verify".
- **Built:**
  - Before signing, a signer's key must be in the keyset, of the signer's suite, and `active`
    inside its window by `utcnow()`, read once per call.
  - After signing, the returned signature must name the signer's provider, key id, version and
    suite, and verify through the verifier's own resolution (`_entry_for`) and `PyCaVerifier`.
    The name check is a second line: a signature naming another key would fail to verify anyway.
  - It does not check that the signer list meets the keyset's policy. Row 9 asks for each fresh
    signature to verify; whether the set as a whole passes is the verifier's answer, and a caller
    that wants it before storing calls `SignatureVerifier.verify` on the result.
- **Evidence:** `test_signature_verifier.py::TestSignPayload`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-1360 — The local signer's lock fence is the dropped key, not a generation counter

- **Touches:** §5.8 ("`lock()` bumps the signer's generation"); RFC 0102 §5.4; row 12.
- **Built:**
  - `lock()` is synchronous: it drops the native key and overwrites the seed `bytearray`. A sign
    takes the key under the semaphore, then hands it to `run_cpu`; a sign that takes the
    semaphore after `lock()` finds none and raises `core.crypto.locked`. A sign already holding the
    key completes for its caller.
  - A `LocalSigner` is never unlocked again: `LocalSigner.unlocked` builds a new one. With no
    re-unlock, a generation adds nothing to the dropped reference, so none is kept.
  - One class implements both ports. Ed25519 has no external mu, so `sign_mu` on an Ed25519
    signer raises `signer_refused`; `max_message_bytes` is `None` for every suite, so
    `sign_payload` never calls it.
  - `unlocked` overwrites the seeds of every entry it does not keep, and the kept seed when the
    signer cannot be built.
- **Evidence:** `test_signer.py::TestLocalSigner::test_a_sign_started_after_lock_never_sees_the_key`,
  `::test_a_locked_signer_raises_locked_and_drops_its_seed`,
  `::test_lock_plugs_into_the_master_key_lock`, `::test_unlocked_overwrites_every_seed_it_does_not_keep`,
  `::test_at_most_max_concurrent_signs_run_at_once`.
- **Class:** `spec-gap`.
- **Proposed row:** "A `LocalSigner` is never unlocked again: `lock()` drops its key for good and
  unlocking builds a new signer, so the fence is the dropped reference. Amends §5.8."

## D-1361 — The local signer reports evidence; nothing collects it, and no keyset reports any

- **Touches:** §5.5 "Custody in evidence"; row 12 (`custody="software"`); row 18; RFC 0100 row 56.
- **Built:**
  - `LocalSigner.crypto_evidence()` returns one record: component `signer.local`, purpose
    `signature`, implementation `forze_kms.local`, the configured suite, custody `software`.
  - Nothing collects it. The freeze polls deps modules and registered providers, and a signer is
    passed as an argument, with no dep key (row 18).
  - No keyset evidence: §5.5's combined record for a keyset needs a component that holds one in
    the registry, which arrives with the dep key.
- **Evidence:** `test_signer.py::TestLocalSigner::test_it_reports_software_custody`.
- **Class:** `spec-gap`.
- **Proposed row:** none. The dep key that row 18 defers brings collection and keyset evidence.

## Close-out: `LOCKED` rows

- **Row 1, held.** The three ports are protocols in `forze.application.contracts.crypto.signing`,
  which imports base, `attrs` and its own package's `KeyIdentity` only, never identity, JOSE or a cloud SDK; `KeyManagementPort`
  is unchanged. The import-linter contracts pass.
- **Row 2, held.** No port, function or class takes a context. Every native call is pure mode
  with the empty context: `MlDsaSigningKey.sign` and `MlDsaVerifyingKey.verify` with their
  default context, `mu_for` over the empty context
  (`test_signing_contracts.py::test_mu_for_is_the_fips_204_computation_with_the_empty_context`).
  `signed_message` writes `"FZSG" | 0x01 | u8 len | domain | payload`, and both `sign_payload` and
  `SignatureVerifier.verify` build it themselves (`test_signatures.py`, `TestFraming`).
- **Row 4, held.** The verifier takes keys and policy only from its keyset. The signature's
  provider, key id and version select an entry and nothing else; its suite must equal the entry's.
  A claimed trust domain other than the keyset's, or a claimed epoch above its epoch, is refused;
  any other claim is ignored, so a lower claimed epoch selects nothing and a revoked key stays
  refused (`TestTenantAndClaims`). No older keyset is consulted: P1 has none.
- **Row 5, held.** A policy is an AND of requirements with distinct families; each requirement
  is met by exactly one signature; keys are distinct; a set with more signatures than
  requirements, or any unresolved signature, fails. No any-of across families can be built
  (`TestPolicy` in both test files).
- **Row 15, not reached.** P1 has no records, and the keyset is deployment configuration.

**`OPEN` rows:** row 11 is settled (D-1354) and row 25 decided for P1 review (D-1352). Rows 20,
21 and 26 belong to later phases or to deployments, and P1 builds nothing that answers them: no
cross-language form, no SLH-DSA provider, no root keyset.

## Close-out: drift total

**Drift count: 0.** Twelve entries, D-1350 to D-1361: ten `spec-gap` and two `discovery`. No
`LOCKED` row is departed from.

## Close-out: accepted rows

The maintainer accepted every row proposed by Unit 86 on 2026-12-10. They are RFC 0107 rows 27
to 33, for D-1350, D-1353 to D-1357 and D-1360. Row 29 records the maintainer's 2026-12-08
settlement of row 11 (D-1354); row 27 amends row 7, and row 31 row 23. D-1351, D-1352, D-1358,
D-1359 and D-1361 proposed no row.

---
