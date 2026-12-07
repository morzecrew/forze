# RFC 0099 — Crypto call-site census and inventory export

- **Status:** 🚧 In progress — P1 shipped (#1102). **P2 shipped 2026-12-06** (#1122):
  `forze crypto inventory --json` over what the deps registry's freeze keeps, and
  `CRYPTO_METRIC_LABELS` with its test. Its decisions are D-1000 to D-1028 in
  [`EXECUTION-LOG.md`](EXECUTION-LOG.md) (Unit 79). P3 (a CycloneDX CBOM and
  `forze crypto doctor`) remains, demand-gated.
- **Scope:** Two inventories, kept apart on purpose.
  - **The source census** classifies every direct crypto call site in `src/` by purpose,
    algorithm, strength and whether a protocol fixes it. It lives in a checked-in file that a
    `just quality` gate keeps exact: a new unclassified site fails, and so does a stale row.
  - **The deployment inventory** is derived from a composed application (its frozen deps registry,
    its spec registry and RFC 0100's evidence) and exported as JSON, then as a CBOM. It never
    carries a secret, key id or ciphertext, or a tenant id that forze holds. A static route name
    goes out as the application wrote it (§5.6).

  The RFC also adds purpose, strength and evidence columns to the encryption matrix. It fixes a
  bounded label vocabulary for crypto metrics. It records the outcome of the package's hash
  review: which digests are commitments, which are fingerprints, and why `hashlib` is not wrapped.
  New code is a test-side gate, a `forze crypto` command group in `forze_cli`, and one
  core constant. No contract changes; no runtime behaviour changes.
- **Related:**
  - [`test_determinism_guard.py`](../tests/unit/test_determinism_guard.py), the AST gate this
    one copies (`_ALLOWLIST` :44, `_BANNED_ATTRS` :77, `_iter_source_files` :145, `_violations_in`
    :156, `test_no_raw_entropy_outside_seam` :213);
  - [`encryption-matrix.md`](../pages/docs/reference/encryption-matrix.md), the page gaining
    columns;
  - the spec inventory, [`contracts/inventory`](../src/forze/application/contracts/inventory/registry.py)
    (`stable_payload_fingerprint(entry_shape(entry))` :268, encryption field sets :276);
  - [`app.py`](../src/forze_cli/app.py) (:65-69, the Typer groups) and
    [`schema.py`](../src/forze_cli/schema.py) (exit codes :54-59);
  - [`observability.py`](../src/forze/application/execution/observability.py) (`instrument_crypto`
    :549);
  - [`fingerprint.py`](../src/forze/base/primitives/fingerprint.py);
  - [RFC 0098](0098-cryptographic-resilience-program.md), the program (gate G0, rows 1 and 9);
  - [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md),
    which owns `CryptoPurpose`, `CryptoEvidence` and `CryptoFinding`;
  - [RFC 0080](0080-shipped-schema-migrations-for-forze-owned-tables.md), the CLI convention for
    `--deps`/`--specs` and exit codes.
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F4
  §F-01 and §F-14 (the inventory, CBOM and doctor part), document F1 §"Inventory and incident
  support" and §"Entropy, hashes, local key custody" (the paragraph on not wrapping `hashlib` and
  the fingerprint, preview and portability digest review), and the shared model §2 invariant 9 (no
  secrets in inventories), adopted with RFCs 0098–0116.

---

## 1. Summary

P1 checks in `tests/unit/crypto_census.toml`, one row per logical crypto call site in `src/`, and
`tests/unit/test_crypto_census_guard.py`, an AST gate with the determinism guard's shape. The
gate fails on any site the census does not classify, and on any row whose site is gone. The
encryption matrix gains three columns: purpose, primitive and strength, and evidence.

P2 adds `forze crypto inventory --deps MODULE:ATTR [--specs MODULE:ATTR] --json`. It reads a
composed application, never the source. It reports what that deployment actually uses: suites,
providers, purposes, surfaces, evidence status and RFC 0100 findings. Its output schema is an
allowlist with no field for a secret, a key id, ciphertext or a tenant id that forze holds. Route
names go out as the application wrote them.

P3 exports the same records as a CycloneDX CBOM. It adds `forze crypto doctor`, which runs RFC
0100's checks and the self-tests of RFCs 0101 and 0112 against a composition and exits with a
CI-readable code.

The census answers "what does forze's code do?". The inventory answers "what does this deployment
do?". The package wants both. Merging them would make the deployment report depend on forze's
source tree, or ship the source census inside the wheel.

## 2. Motivation

- **No classified inventory exists.** The encryption matrix lists surfaces, coverage, reach,
  associated data and fail-closed codes. It names no primitive, strength, call site or purpose
  (sections at :14, :55, :78, :85). `forze.application.contracts.inventory` is a *spec*
  inventory ("what an application binds"), not a crypto one.
- **An incident starts with a query forze cannot answer.** "Which code uses SHA-256 as a KDF?"
  or "which deployments sign with RS256?" means reading 104 files today. The incident playbook
  in [RFC 0098](0098-cryptographic-resilience-program.md) §5.9 starts with exactly that query.
- **Purpose is invisible in the code.** The same `hashlib.sha256` call is a cache key in one
  place, a pseudonym in another, and a commitment that stands in for signature verification in a
  third. Only a person reading each site can tell them apart, so the classification has to be
  written down once and kept current.
- **Drift is the real risk.** A census written once goes stale with the next PR. The determinism
  guard proves that the AST-gate pattern keeps a census exact at the cost of one test file.

## 3. Current state

Verified on 2026-12-05.

- **The census exists as a fact file, not in the repository.** A manual pass over `src/` found
  145 logical sites:

  | Purpose | Sites | Purpose | Sites |
  | --- | --- | --- | --- |
  | Non-security fingerprint | 40 | Commitment | 8 |
  | Other (identifiers, simulation, test doubles) | 29 | Nonce, IV, salt, challenge | 8 |
  | Random secret or key material | 15 | Signature | 7 |
  | MAC | 12 | KDF | 5 |
  | KMS key wrap | 12 | AEAD | 3 |
  | Deterministic encryption (SIV) | 2 | Password hash | 2 |
  | TLS context | 2 | | |

  That is 76 security-relevant sites. A protocol fixes 37 of them, and they must not change.
  Confidence is high for 141 sites and medium for 4. By package: `forze_identity` 45, core 37,
  `forze_kms` 13, `forze_kits` 8, `forze_mock` 8, `forze_vault` 6, `forze_postgres` 6, and 1–4
  each in eleven more. No PQ primitive appears anywhere, and no SHA-384 or SHA-512 commitment.
  Most network TLS is set through driver options; two sites build an `ssl` context, the two TLS
  context rows above
  ([`client.py`](../src/forze_sandbox/container/kernel/client.py) :343,
  [`routed_client.py`](../src/forze_duckdb/kernel/client/routed_client.py) :422). Driver TLS
  options are a separate census
  ([RFC 0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md)).
- **The entropy half is already gated.** The determinism guard resolves `import x as y` and
  `from x import y` per file, walks calls, and fails on raw entropy or clocks outside an
  allowlisted seam. A crypto-purpose gate fits the same AST shape.
- **The runtime records one algorithm label.** That is `Aead.algorithm`
  ([`aead.py`](../src/forze/base/crypto/aead.py) :38), checked on read by `ensure_algorithm`
  ([`envelope.py`](../src/forze/base/crypto/envelope.py) :157). Crypto metrics are labelled only
  by keyring label (`instrument_crypto`, `observability.py` :549). `CryptoKeyringStats` counts
  cache state, not purpose.
- **The CLI has no crypto command.** Its groups are `ops`, `dst`, `mock`, `load` and `schema`
  (`app.py` :65-69). Commands name user objects with a `module:attr` string. `forze schema`
  already takes `--deps` and `--specs` and exits 0, 1, 2, 10, 11, 75 or 78 (`schema.py` :54-59).
- **Layering limits what the CLI may import.** `forze_cli` may import integration packages
  (`pyproject.toml` :1165), but nothing may import `forze_identity` (:1124-1128), and only
  `forze_fastapi` may import `forze_kits` (:1117-1121). The inventory therefore reads identity and
  kit evidence through core protocols on the composed objects, never by importing those
  packages.

**What the package got right, and one refinement.**

- **"Do not wrap all hashlib calls"** holds: cache keys, deduplication, advisory locks, HLC,
  UUIDv5, schema hashes and fixtures are compatibility-sensitive. The census classifies them,
  and nothing wraps them.
- **"`fingerprint.py` documents minimal-cost scrypt secret-dedup tags"** is confirmed:
  `secret_dedup_fingerprint` (:148) uses scrypt with N=2 and stays in memory.
- **"Review `preview/binding.py`"** is done here, in §5.9. It is staleness detection, not an
  adversarial proof, so no change is needed.
- **"Review portability content digests"** is done here, in §5.9. There are two digests with
  opposite answers; the package treated them as one.

## 4. Goals / Non-goals

**Goals**

- Every direct crypto call site in `src/` classified, with the classification enforced in both
  directions by `just quality`.
- An inventory a deployment can run against its own composition and hand to an auditor, with no
  secret material in it, ever.
- The encryption matrix answers "which primitive, what strength, what evidence" for every
  encrypted surface.
- Weak-but-sound sites recorded as classification findings with an owner, not left as folklore.

**Non-goals**

- **Changing any primitive.** Findings route to their owning RFC (§5.4). This RFC changes no
  runtime behaviour.
- **Wrapping `hashlib`, or a runtime crypto registry.** See §5.9 and "Alternatives considered".
- **Transport census.** Driver TLS options are [RFC 0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md)'s,
  and negotiated groups are [RFC 0112](0112-post-quantum-key-exchange-evidence-per-transport-leg.md)'s.
  The census covers the `ssl` module only.
- **Defining purposes or evidence.** RFC 0100 owns `CryptoPurpose`, `CryptoEvidence` and
  `CryptoFinding`; this RFC uses them.
- **`crypto migration plan` / `verify`.** The package lists them beside the inventory. They are
  [RFC 0105](0105-crypto-migration-plan-execute-verify.md)'s, served through `forze ops`, not
  the `crypto` group.

## 5. Design

### 5.1 The census file (P1)

`tests/unit/crypto_census.toml`, one table per logical site. A logical site is a function, and a
function that calls `hashlib.sha256` three times is one row.

```toml
[[site]]
path = "src/forze/application/contracts/querying/pagination/cursor_token.py"
function = "CursorTokenCipher"          # enclosing qualname; a class body or attrs factory counts as the class
primitives = ["hashlib.sha256"]         # every trigger the gate finds in this function, exactly
purpose = "kdf"                         # an RFC 0100 CryptoPurpose, or a non-security class (below)
algorithm = "SHA-256(secret || label)"
strength = "256-bit key from a >=32-byte secret"
protocol_fixed = false                  # true when an external protocol fixes the construction
protocol = ""                           # e.g. "RFC 6238", required when protocol_fixed
findings = ["hash-as-kdf"]              # codes from §5.4; empty when sound
owner = "RFC 0115"                      # who changes it if it changes: an RFC, or the package
note = "Key derived once per cipher; the signer uses the raw secret."
```

- **`purpose`** takes one of RFC 0100's eleven `CryptoPurpose` values, or one of five
  non-security classes:
  - `fingerprint`: a stable digest with no security role;
  - `pseudonym`: an unkeyed digest of guessable input, used for privacy, never as proof;
  - `identifier`: a name-based id, such as UUIDv5;
  - `simulation`: randomness in `forze_dst`, `forze_load` or `forze_mock` for scenarios;
  - `test_double`: a stand-in that provides no protection by design.
- **Nonces, IVs, salts and challenges are classified under the purpose they serve:** an AEAD
  nonce is `aead_storage`, a WebAuthn challenge is `signature`. The fact file's separate nonce
  bucket was a reading aid.
- **`strength` records the key size or security level the site actually uses**, as read from
  the code, not the nominal name of the algorithm. It is required for every security purpose and
  is `"n/a"` otherwise.
- **The census is not shipped in the wheel.** It describes forze's source, and a deployment's
  report must come from its composition (§5.5).
- **A row records the code at the commit that lands it.** A census pass that finds a security
  weakness reports it under [`SECURITY.md`](../SECURITY.md), and the row lands with the fix, so
  the checked-in census never describes an unfixed weakness.

### 5.2 The gate (P1)

`tests/unit/test_crypto_census_guard.py`, run by `just quality` as a "Crypto census" line beside
"Determinism", and by `just test tests/unit`.

- **The walk.** It walks `src/**/*.py` with the determinism guard's file iterator and import
  resolver, moved into `tests/support/source_scan.py` so both guards import one copy.
- **Triggers.** A trigger is any call or attribute access that resolves to one of:
  - the stdlib modules `hashlib`, `hmac` and `ssl`, plus `secrets.compare_digest`, `uuid.uuid3`
    and `uuid.uuid5`;
  - the third-party modules `cryptography.*`, `jwt.*`, `argon2.*` and `fido2.*`;
  - forze's own seams: `secure_random_bytes`, `secure_token_urlsafe`, `stable_fingerprint`,
    `stable_payload_fingerprint`, `secret_dedup_fingerprint` and
    `connection_string_fingerprint`. These are generic, so their callers decide the purpose. The
    Socket.IO credential key reaches SHA-256 only through `stable_payload_fingerprint`.
  - **Provider classes:** a class that defines both `generate_data_key` and `unwrap_data_key`,
    the `KeyManagementPort` shape, or both `sign` and `verification_key`, the identity plane's
    `SignerPort` shape. This catches remote providers, whose cryptography runs in a cloud SDK the
    AST cannot see. [RFC 0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md)'s
    ports join this list when they exist.

  Helpers whose purpose is fixed and documented as non-security, such as
  `build_routing_fingerprint` and `advisory_lock_key`, are classified once where they are
  defined, not at each of their callers.
- **The site key** is `(path, enclosing qualname)`, with the set of primitives found there. It
  never uses a line number, so an unrelated edit does not churn the census.
- **Failures, all named with path, function, primitive and the file to edit:**
  - a site with no row (**unclassified**);
  - a row with no site (**stale**);
  - a row whose `primitives` differ from what the walk found (**drifted**);
  - an unknown `purpose`, a missing `strength` or `algorithm` on a security purpose, an unknown
    finding code, or `protocol_fixed` without `protocol` (**malformed**).
- **P1 needs no RFC 0100 code.** The gate holds the eleven purpose names as strings until
  `CryptoPurpose` exists, then imports it.
- **Reconciling with the fact file.** P1 starts from the 145-row fact file. A fact-file row with
  no trigger becomes a deployment fact, not a census row: S3 and GCS server-side-encryption
  configuration, for example, is visible only in composition (§5.5). The PR that lands P1 lists
  each such row and where it went.

### 5.3 Classification rules

- **Token-hash cache keys are commitments, not cache keys.** `access_token.py` :339 and
  `oidc/_cache.py` :75 key a verification cache by `SHA-256(token)`. The Socket.IO credential
  key (`connection.py` :242) shares a resolved identity under a digest of the credential. In all
  three, a hit stands in for verifying the token, so collision resistance is load-bearing. They
  are `commitment`, with the finding `verification-substitute`. SHA-256 is adequate.
  The classification exists so that a later "cache-key cleanup" cannot weaken them unnoticed.
- **Pseudonyms are not commitments.** `login_digest`
  ([`events.py`](../src/forze/application/contracts/authn/events.py) :136, documented as
  unpeppered by design) and the source-IP digest
  ([`source_limit.py`](../src/forze/application/integrations/authn/source_limit.py) :229,
  documented as enumerable) are `pseudonym`.
- **Protocol-fixed rows keep their protocol's algorithm.** These are the 37 rows such as PKCE
  S256, WebAuthn rpIdHash, TOTP, SCRAM, CSP hashes, the S3 ETag convention and RFC 6455. A
  preset that asks for SHA-384 commitments never applies to them. They carry `protocol_fixed =
  true`, and RFC 0100's findings skip them.
- **Commitments stay SHA-256 unless a site gives a reason.** The package's portfolio targets
  SHA-384/512 for commitments. A move happens site by site, in the RFC that owns the site, with
  the collision-versus-preimage argument written down. The census records the status quo.

### 5.4 Classification findings

These are recorded findings with an owner, not vulnerabilities. A row may carry several codes.

| Code | Meaning | Sites today | Owner |
| --- | --- | --- | --- |
| `hash-as-kdf` | A key derived with SHA-256 or HMAC instead of HKDF | Cursor cipher, `cursor_token.py` :126-133; HMAC-subkey derivations in the refresh-token and revocation-state code | [0115](0115-cursor-token-keys-by-hkdf.md), [0110](0110-token-secrets-an-entropy-floor-versioned-peppers-and-hs256-rotation.md) |
| `short-floor` | A configurable floor below 32 bytes, where every default is 32 | `MIN_TOKEN_BYTES` ([`_hmac_token.py`](../src/forze_identity/authn/services/_hmac_token.py) :18); the rotator ([`rotator.py`](../src/forze_kits/integrations/secrets/rotator.py) :199) | 0110 |
| `aes-128-siv` | AES-SIV with a 32-byte key, which is AES-128-SIV, while other SIV sites use AES-256-SIV | [`sealed.py`](../src/forze_sqlite/kernel/sealed.py) :101 | [RFC 0092](0092-sealed-sqlite-documents-and-counters.md); a 256-bit preset in 0100 flags it |
| `secret-input-fast-hash` | Secret material reaches a cheap one-way function whose output stays in process memory | `secret_dedup_fingerprint`, scrypt N=2 by design (`fingerprint.py` :148) | `forze` core |
| `guessable-digest` | An unkeyed digest of low-entropy input, used as an id | `content_secret_version` ([`versioning.py`](../src/forze/application/contracts/secrets/versioning.py) :87, :95) | `forze` core; re-check on any new export |
| `verification-substitute` | A cache hit stands in for verification | §5.3 | [0109](0109-post-quantum-tokens-in-the-identity-plane.md) (cache inputs) |
| `unauthenticated-digest` | A digest inside a record that carries no signature | Portability file SHA-256 digests | [0113](0113-signed-portability-manifests.md) |
| `not-a-commitment` | An additive digest documented as no integrity check; never to be promoted | Portability `content_digest` (`format.py` :226-230) | none |
| `no-provider-context` | A KMS adapter that sends no provider-side encryption context | AWS, GCP, YC and Vault clients | [0104](0104-envelope-v2-an-authenticated-header-and-dispatch-by-suite.md) P3 |
| `unused-seam` | A crypto API with no caller in `src/` | Vault `transit_rewrap` (`client.py` :741) | [0105](0105-crypto-migration-plan-execute-verify.md) |
| `test-double` | Provides no protection by design, documented test-only | `MockKeyManagement` (`forze_mock/adapters/crypto.py` :37) | 0100's synthetic evidence |

One standing check sits outside this RFC: `content_secret_version` is re-checked whenever a new
path exports a version for a human-chosen secret. No current path exports a low-entropy digest.

### 5.5 Encryption matrix columns (P1)

The field-level table (:29) and the whole-payload table (:57) each gain three columns.

- **Purpose:** the `CryptoPurpose` of the surface's protection, for example `aead_storage` or
  `deterministic`.
- **Primitive and strength:** the construction and the key size the code uses, for example
  "AES-256-GCM under a KMS-wrapped DEK" or "AES-256-SIV, HKDF-SHA256 subkeys". Each cell is
  verified against the census row it cites.
- **Evidence:** the strongest evidence level forze can produce for the surface: "configured"
  everywhere until RFC 0100 lands, then RFC 0100's levels.

P1 also reconciles the page's surface list against the census, so a surface that encrypts but has
no row gains one. A drift check between the page and the census is demand-gated; it waits for the
page to go stale once.

### 5.6 `forze crypto inventory` (P2)

A new `crypto` Typer group in `src/forze_cli/crypto.py`, added beside `schema`. It holds this
RFC's `inventory` and `doctor` and RFC 0108's `epoch`, nothing else. RFC 0105 serves its
migration commands through `forze ops`, since its driver lives in `forze_kits`.

```text
forze crypto inventory --deps MODULE:ATTR [--specs MODULE:ATTR] [--retention FILE] --json
```

- **`--deps`** names a `DepsRegistry` or a `FrozenDepsRegistry`. The command freezes it if
  needed and walks `store.providers()` (`(DepKey, route, provider)` triples), exactly as posture
  polling does
  ([`execution/deps/registry.py`](../src/forze/application/execution/deps/registry.py)
  :153-155).
- **`--specs`** names a `SpecRegistry` or a `FrozenSpecRegistry`, as in RFC 0080. It adds each
  route's encrypted, searchable and record-bound field sets, which the spec inventory already
  fingerprints.
- **Sources, all from composition:**
  1. RFC 0100's `CryptoEvidence` for each provider that exposes it, read through the core
     protocol RFC 0100 defines, so identity and kit providers report without being imported;
  2. the spec-inventory encryption field sets;
  3. the frozen registry's `crypto_assessment` (RFC 0100 §5.6): its `CryptoFinding`s, and the
     `posture_findings` RFC 0100 escalates with `source="crypto"`;
  4. provider configuration that RFC 0100 evidence surfaces, such as S3 or GCS server-side
     encryption or a KMS backend's namespace;
  5. RFC 0105's per-surface migration evidence: the observed suite histogram and its
     `expires_at`, with no key ids. It arrives as `CryptoEvidence` like any other;
  6. an operator-supplied retention file (`--retention`), merged by surface name. Forze does not
     model retention (row 12), but it validates the file: a JSON object from surface name to a
     duration (`^[1-9][0-9]{0,3}(d|w|m|y)$`) or `"indefinite"`. A key the inventory does not
     list, or any other value, refuses the export with exit 2. The error names a listed surface,
     reports an unlisted key only by its position in the file, and never echoes a value, so free
     text reaches neither the output nor the error;
  7. declared exceptions: RFC 0100's per-suite legacy allowances (`legacy_suites`,
     `legacy_allowed_until`), RFC 0103's `LegacyPlaintext` entries (`source`, `until`), and
     posture `Exempt`s whose target is a crypto finding
     ([`posture.py`](../src/forze/application/execution/posture.py) :228). An exception
     appears as its kind, target and expiry; its owner and reason are free text and stay in the
     declaration.

  **Nothing is imported to get evidence.** `forze_cli` may not import `forze_kits` (only
  `forze_fastapi` may, `pyproject.toml` :1117-1121) or `forze_identity`. Every source above is
  read from objects already in the loaded composition, through protocols defined in core. That
  covers kit-built providers and RFC 0105's migration evidence too. Evidence that only kit code
  outside the composition could produce shows as `unknown`, never as an import added to the CLI.
- **No I/O beyond loading.** The inventory makes no network call and opens no connection.
  Probing is `doctor`'s job (§5.8).

**Output: an allowlist, not a redaction.** Each record is built from typed fields. There is no
free-text field, and no field that could carry a raw value:

```json
{
  "format": "forze.crypto.inventory/v1",
  "forze_version": "0.27.0",
  "records": [
    {
      "surface": "document:orders",          // static route name as written; dynamic tenant routes appear as "dynamic", never resolved
      "purpose": "aead_storage",
      "suite": "fzev1/aes-256-gcm",          // RFC 0100 suite id, or "unknown"
      "provider_namespace": "aws-kms",       // never a key id, ARN or alias
      "key_count": 1,                        // distinct immutable key versions in policy, a count only
      "evidence": "configured",              // RFC 0100 level, or "unknown"
      "observed_suites": {"fzev1/aes-256-gcm": 41200, "fzev2/aes-256-gcm": 0},  // RFC 0105 histogram, counts only, or null
      "evidence_expires_at": "2026-12-12T00:00:00Z",                        // or null
      "findings": [{"requirement": "aead_storage", "status": "unknown", "reason": "level_insufficient"}],  // RFC 0100 CryptoFinding fields
      "retention": "7y"                      // from --retention, or null
    }
  ]
}
```

- **Refusals.** A value that RFC 0100 marks as a key id, tenant id, secret or ciphertext has no
  field to go into. The serializer also refuses any string that matches the envelope prefixes
  (`FZEv`, `FZEc`, `__fz_enc__`), as a second line of defence.
- **Route names are the application's text.** A static route name is exported as written. The
  inventory never resolves a tenant, so no tenant id that forze holds reaches the output. It
  cannot tell a tenant id that the application wrote into a route name, though. The reference
  page says route names are exported verbatim. A composition that names static routes after
  tenants renames them before it exports, or does not export.
- **Exit codes** follow `schema.py`: 0 printed, 2 usage, 78 cannot load `--deps`/`--specs`, 1
  internal. The inventory does not judge: findings are data in its output, never its exit code.
  `doctor` judges.

**Metric label vocabulary.** Crypto metrics may carry only these label keys: `purpose`,
`suite`, `provider_namespace`, `operation` (issue, read, verify, recovery), `outcome`, and `plane`
(RFC 0103's closed set of source kinds: `fields`, `storage`, `outbox`, `queue`, `stream`, `pubsub`,
`cache`, `idempotency`, `snapshot`, `durable`, `rotating_credential`, `temporal`). Each key is
emitted as the attribute `forze.crypto.<key>`, the namespace `forze.crypto.path` already uses, so
RFC 0103's counters carry `forze.crypto.plane`; the test strips that prefix before it compares. P2 adds
the set as a core constant, `CRYPTO_METRIC_LABELS`, in `contracts/crypto`. A unit test asserts
that every instrument a crypto module registers stays within it. `instrument_crypto`'s existing
`forze.keyring` and `forze.crypto.path` attributes (`observability.py` :587, :610-614) are
grandfathered by name in the test, since renaming them would break dashboards; new instruments
use the set. Tenant ids, key ids and route names never become labels. The counters themselves belong to their RFCs:

- cache age and revocation, in [RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md);
- legacy reads and rejects, in [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md);
- downgrade and negotiation, in RFC 0112.

### 5.7 CycloneDX CBOM (P3)

`forze crypto inventory --cbom` renders the same records as a CycloneDX document, using its
cryptographic-asset component model. The CycloneDX version is pinned when P3 is built, after
checking the then-current specification; no version is named here because none was verified for
this RFC. The CBOM has the inventory's allowlist and no extra field. P3 is built when a
deployment's audit or procurement process asks for a CBOM. Until then, the JSON is the
interchange.

### 5.8 `forze crypto doctor` (P3)

```text
forze crypto doctor --deps MODULE:ATTR [--specs MODULE:ATTR] [--probe] [--json]
```

- It runs RFC 0100's wiring and startup checks against the composition. It also runs RFC 0101's
  operation-probing self-test, so a backend without working ML-KEM shows as `fail`, never as a
  successful import.
- With `--probe`, it runs RFC 0112's per-leg transport probes. A probe never sends a credential
  or application data. Without `--probe`, `doctor` opens no connection.
- It prints each `CryptoFinding` (`requirement`, `status`, `reason`, `component`) and no score.
- **Exit codes:**
  - 0: every required finding is `pass` or `not_applicable`;
  - 10: at least one `unknown` and no `fail`;
  - 11: at least one `fail`;
  - 75: a probe could not connect;
  - 78: configuration could not load;
  - 2 and 1: usage and internal, as in `schema.py`.

  A CI job can therefore tell "needs evidence" from "violates policy".

### 5.9 The hash review

The package asked for three reviews. Here are the outcomes.

- **Do not wrap `hashlib`.** A wrapper would touch 40 fingerprint sites whose outputs are
  persisted or compared across processes: routing fingerprints, advisory-lock keys, spec-registry
  fingerprints, preview fingerprints and UUIDv5 ids. Any change to them is a compatibility event,
  for no security gain. The census already makes each one visible. `fingerprint.py`'s scrypt
  dedup tags stay internal, are never exposed as password hashes, and are classified
  `secret-input-fast-hash`. The package's "keyed process-local tags if guessable inputs cross
  boundaries" needs nothing today: the only callers key in-memory client pools, so no tag is
  persisted, exported or sent. A use that crosses a boundary needs a tag keyed by a
  process-local key, and the census row records that condition.
- **`preview/binding.py` needs no change.**
  - The fingerprint is `"sha256-c1:" + SHA-256(canonical JSON)`
    ([`binding.py`](../src/forze_kits/domain/preview/binding.py) :38, :125). It is already
    versioned by its prefix.
  - It detects that the model changed between preview and commit, under the caller's own
    authorization. It is not offered as proof against an adversary who can choose both models.
  - It is classified `fingerprint`. A future use as an adversarial proof would need a new prefix
    and a new review, and the census row records that condition.
- **Portability digests come in two kinds, with opposite answers.**
  - **Per-file SHA-256 digests** are commitments that sit in a manifest carrying no signature.
    The manifest says so itself
    ([`manifest.py`](../src/forze_kits/integrations/portability/manifest.py) :65). They are
    classified `commitment` with `unauthenticated-digest`. Signing the manifest is
    [RFC 0113](0113-signed-portability-manifests.md)'s.
  - **The additive `content_digest`** (`format.py` :226-230) sums SHA-256 values mod 2^256. It is
    documented as "not an integrity check" and is not collision-resistant against an adversary.
    It stays `fingerprint` with `not-a-commitment`, and nothing may promote it to a commitment.

### Alternatives considered

- **A runtime registry: decorate or wrap every primitive and record calls as they happen.** It
  would see only executed paths, would cost a hot-path indirection, and would change no
  classification: purpose still needs a person. The gate gets full coverage at build time for
  free.
- **Line numbers as site keys.** They are exact but churn on every unrelated edit, and the
  determinism guard avoids them for the same reason. Qualnames move only when the code that owns
  the site moves.
- **Shipping the census in the wheel, so the inventory can quote it.** That ties a deployment
  report to forze's source layout and duplicates what composition knows better. The package says
  inventory is "derived from composition"; this RFC keeps that line.
- **The census as a docs page only.** Nothing would keep it exact. The matrix gets the
  user-facing summary, and the census stays where a gate can check it.

## 6. Tests

Mapped to [RFC 0098](0098-cryptographic-resilience-program.md) §6 gate names where one applies.

- **The census gate itself (P1).** Fixture files under `tests/unit/` exercise each failure
  mode: an unclassified call through `import hashlib as h`, a `from hmac import new` alias, a
  stale row, drifted primitives, an unknown purpose, a security row without strength, and a
  provider class found only by its method shape. Each must fail with the documented message.
  Run the real census once green, then once with a planted unclassified site, so the gate is seen
  to fail. A guard that cannot fail is the trap the determinism-guard history warns about.
- **Mock gate.** `test_double` rows are allowed only under `src/forze_mock/`. A row with that
  purpose elsewhere fails.
- **Inventory secrecy (P2), the invariant 9 test.** A composition is built whose KMS key id,
  tenant id, deterministic root, pepper and one sealed value are distinctive planted strings. The
  JSON output and the CBOM (P3) are searched for each of them, raw and in base64 and hex. Any hit
  fails. A retention file carrying a planted string as a value, or as a key the inventory does
  not list, exits 2, and the planted string appears in neither the output nor the error.
- **Inventory content (P2).**
  - A mock composition with document, search and object surfaces yields one record per surface,
    with the expected purpose and suite.
  - A tenant-resolver route appears as `dynamic`.
  - A provider without RFC 0100 evidence yields `unknown`, never a guessed suite.
  - RFC 0105's migration evidence appears as `observed_suites` counts and `evidence_expires_at`,
    and the secrecy test's planted key id is absent from it.
- **Layering.** Import-linter already forbids `forze_cli` from importing `forze_identity` or
  `forze_kits`. A test composes identity providers and checks that their evidence appears, which
  proves the protocol path works without an import.
- **Metric labels (P2).** Every crypto instrument's attribute keys are a subset of
  `CRYPTO_METRIC_LABELS`.
- **Doctor (P3).** Exit codes 0, 10 and 11 are reached from compositions built to produce pass,
  `unknown` and `fail`. With `--probe` off, a socket-level guard asserts that no connection
  opens.

## 7. Docs

- `pages/docs/reference/encryption-matrix.md` gains the purpose, primitive-and-strength and
  evidence columns, and a short paragraph on the census and how to read a row's classification
  `findings` codes from §5.4 (P1).
- `pages/docs/reference/crypto-cli.md`, a new reference page, documents `forze crypto inventory`
  and its output schema field by field (P2), including how to read a record's `findings`: RFC
  0100 `CryptoFinding` entries (`requirement`, `status`, `reason`), never error codes. Then
  `--cbom` and `doctor` (P3), with the exit-code table. It says plainly that the inventory reflects one composition, not every deployment,
  that static route names are exported as written, and that `unknown` means no evidence, not a
  pass.
- `pages/docs/running-in-prod/observability.md` documents the label vocabulary (P2).
- `CONTRIBUTING.md` gets one line on the test layout: a new crypto call needs a census row, and
  the gate names the file.

## 8. Out of scope

- **Classifying third-party code.** The census covers `src/`. What pyca, PyJWT or a cloud SDK
  does internally is evidence for RFC 0101 and RFC 0100, not a census row.
- **A drift check between the matrix and the census.** Demand-gated; built when the page first
  goes stale.
- **`crypto migration plan` and `verify`.** These are [RFC 0105](0105-crypto-migration-plan-execute-verify.md)'s, through `forze ops`.
- **A provider-latency metric.** F1 lists it among the bounded labels. No RFC in the set adds
  one: the keyring counts KMS calls (`CryptoKeyringStats`) and does not time them. An RFC that
  adds a latency instrument uses `CRYPTO_METRIC_LABELS`.
- **`crypto epoch`.** This is [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md)'s.
- **A live inventory endpoint.** The package asks for an export. An HTTP route serving the
  inventory would need its own authorization story, and nobody has asked for one.

## 9. Risks

- **The census becomes a rubber stamp.** A contributor may add a row with a lazy purpose to turn
  the gate green. Mitigations: a security purpose needs `algorithm` and `strength`, a finding code
  must come from the table, and the row is reviewed with the PR. The gate guarantees visibility,
  not judgement.
- **Trigger gaps.** A primitive reached through an unlisted module, or through `getattr`, escapes
  the walk. The provider-shape triggers cover remote crypto. Anything else that appears goes into
  the trigger list in the same PR. The gate's fixture tests pin the list.
- **Inventory read as a compliance attestation.** It reports one composition's configuration
  and evidence. The docs page says so, and `unknown` is never rendered as `pass`.
- **A secret leaking through a field added later.** The schema is an allowlist, and the secrecy
  test plants values. A new field needs a test change, so it gets seen.

## 10. Unresolved questions

- **Where declared retention lives** (row 12): an operator file merged at export, as in P2, or a
  field on RFC 0100's `CryptoRequirement`. RFC 0100 settles it. P2 ships the file, which works
  either way.
- **The exact purpose spellings.** RFC 0100 owns them and has proposed them (its §5.2); the
  forms above are 0100's. A rename at 0100's P1 review (its row 32) is one commit here.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | The source census and the deployment inventory are separate artifacts. The census is checked in, test-side and never shipped in the wheel. The inventory is derived from a composed application alone. Locked because P2, P3, RFC 0105's plan and RFC 0108's records read composition. Merging the two would make every deployment report depend on forze's source tree. |
| 2 | `LOCKED` | The inventory, the CBOM and the crypto metric labels never carry a secret, key id or ciphertext, or a tenant id that forze holds or resolves. They are enforced by an allowlist schema with no free-text field, plus a planted-value test (invariant 9, RFC 0098 row 9). A static route name is the application's own text and is exported as written; forze cannot tell a tenant id inside one, and the docs say so (§5.6). Locked because consumers will pipe the output into tickets and dashboards. |
| 3 | `ASSUMED` | The census gate copies the determinism guard's shape (an AST walk with import resolution) and fails in both directions: unclassified, stale, drifted and malformed. It runs as its own `just quality` line. The shared walker moves to `tests/support/source_scan.py`. **Amended by rows 19 and 20.** |
| 4 | `ASSUMED` | A site is keyed by `(path, enclosing qualname)` with its set of primitives, never by line number. **Amended by row 17.** |
| 5 | `ASSUMED` | Triggers are the stdlib and third-party crypto modules of §5.2, forze's generic entropy and fingerprint seams, and provider classes recognised by the `KeyManagementPort` or `SignerPort` method shape. Purpose-fixed non-security helpers are classified once at definition. **Amended by rows 16 and 18.** |
| 6 | `ASSUMED` | `purpose` takes RFC 0100's `CryptoPurpose` values plus five non-security classes: `fingerprint`, `pseudonym`, `identifier`, `simulation` and `test_double`. A nonce is classified under the purpose it serves. `strength` records the key size the site actually uses. **Amended by row 23.** |
| 7 | `ASSUMED` | Token-hash cache keys (access token, OIDC introspection, Socket.IO credential) are `commitment` with `verification-substitute`. Pseudonyms are `pseudonym`. Protocol-fixed rows carry their protocol and are exempt from preset hash targets. **Amended by row 25.** |
| 8 | `ASSUMED` | Weak-but-sound sites are classification findings with an owner (§5.4), not vulnerabilities. This RFC changes none of them. A census row records the code at the commit that lands it, so a weakness found by the census lands with its fix (§5.1). |
| 9 | `ASSUMED` | `hashlib` is not wrapped. `preview/binding.py` is a versioned fingerprint and needs no change. Portability per-file digests are unauthenticated commitments owned by RFC 0113, and the additive content digest stays a fingerprint that must never be promoted. |
| 10 | `ASSUMED` | The encryption matrix gains purpose, primitive-and-strength and evidence columns, written by hand in P1 and verified against census rows. A drift check is demand-gated. **Amended by rows 26 and 27.** |
| 11 | `ASSUMED` | `forze crypto` is one Typer group in `forze_cli`, holding this RFC's `inventory` and `doctor` and RFC 0108's `epoch`. RFC 0105's migration commands go through `forze ops`, since `forze_cli` cannot import the `forze_kits` driver. `inventory` takes `--deps` and `--specs` as `forze schema` does, makes no network call, and exits with `schema.py`'s codes. Findings are data in its output, never its exit status. It reads every source, RFC 0105's suite histogram included, from the loaded composition through core protocols, and never imports `forze_kits` or `forze_identity`. **Amended by row 29.** |
| 12 | `OPEN` | Where declared retention lives: an operator file merged at export (P2's default), or a field on RFC 0100's `CryptoRequirement`. Settled by RFC 0100. **Settled by row 35.** |
| 13 | `ASSUMED` | Crypto metric labels are limited to `purpose`, `suite`, `provider_namespace`, `operation`, `outcome` and RFC 0103's closed `plane`, held in one core constant and checked by a unit test. Counters belong to their owning RFCs. |
| 14 | `ASSUMED` | The CBOM is a rendering of the inventory's records with no extra field. Its CycloneDX version is pinned when built, and it is built on a deployment's request. |
| 15 | `ASSUMED` | `doctor` judges where `inventory` does not: exit 0 for pass, 10 for unknown, 11 for fail. It opens connections only with `--probe`, and a probe never sends a credential. |
| 16 | `ASSUMED` | **A trigger is any reference outside a type annotation that resolves to a trigger name.** Exception classes, such as `except InvalidTag:`, and bare from-imported names count; an argument, return or assignment annotation does not. Amends row 5 and §5.2's "any call or attribute access". Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-650 (Unit 68). |
| 17 | `ASSUMED` | **A site key spells module level as `<module>` and a nested function dotted, without `<locals>`.** A class's bases, decorators and attrs factories belong to the class. Amends row 4. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-651 (Unit 68). |
| 18 | `ASSUMED` | **A `Protocol` declaring a provider shape is a contract, not a provider.** A seam binds where it is imported from forze or defined: inside its defining module it binds by its bare name, and another package's function of the same name is not a trigger. Amends row 5. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-652 (Unit 68). |
| 19 | `ASSUMED` | **`algorithm` is required on every row, fingerprint and pseudonym rows included.** An incident query such as "where is SHA-1?" must find every row. `strength` stays required on security rows only, and is `"n/a"` on the others. Amends row 3 and §5.2's malformed list. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-653 (Unit 68). |
| 20 | `ASSUMED` | **A row is also malformed when it sets `protocol` while `protocol_fixed` is false, repeats another row's `(path, function)`, carries a key the schema does not name, has a field of the wrong type, or lists no primitives.** Each failure names the path, the function, the primitives and the file. Amends row 3 and §5.2's malformed list. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-654 (Unit 68). |
| 21 | `ASSUMED` | **A function serving two purposes takes the purpose a row of this RFC names for it, or else its security-relevant one.** The other purpose goes in `note`. `AccessTokenService._decode` keys its cache by `SHA-256(token)` and runs `jwt.decode`, and is one row, `commitment` with `verification-substitute`, as row 7 names it. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-655 (Unit 68). |
| 22 | `ASSUMED` | **The handshake and framing of a protocol forze speaks as a client are `transport`, protocol-fixed.** `forze_load`'s RFC 6455 client (the frame mask, the `Sec-WebSocket-Key` nonce and the SHA-1 `Sec-WebSocket-Accept` check) is three such rows under `protocol = "RFC 6455"`. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-656 (Unit 68). |
| 23 | `ASSUMED` | **Minted key material is classified under the purpose of the key.** `PassphraseKeyFile.create` and `add_key` mint master keys and are `key_wrap`; `SealedFile._probe` mints the SQLite file key and is `deterministic`. Amends row 6. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-657 (Unit 68). |
| 24 | `ASSUMED` | **A finding on code with no trigger attaches to the nearest row that covers it, usually the provider-shape row, and the note names the code.** Vault `transit_rewrap`'s `unused-seam` sits on the `VaultTransitKeyManagement` row. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-658 (Unit 68). |
| 25 | `ASSUMED` | **A digest of a guessable identifier is `pseudonym`, and a digest over digests is `fingerprint`.** A lockout or audit key hashed from a raw login, email or IP is a pseudonym; a pair or backstop lockout key built over existing digests is a fingerprint. Amends row 7. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-659 (Unit 68). |
| 26 | `ASSUMED` | **A matrix cell cites a construction on the page, and the construction is verified against census rows that the PR lists.** A reader page names no census row, so §5.5's "the census row it cites" cannot hold. Amends row 10. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-660 (Unit 68). |
| 27 | `ASSUMED` | **Every table of encrypted surfaces carries the three columns, the sealed-by-default table included.** §5.5 names the field-level and whole-payload tables only. Amends row 10. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-661 (Unit 68). |
| 28 | `ASSUMED` | **An inventory record is one reported `(component, purpose)` or one sealed field set of a catalogued spec; identical records collapse.** A component record's `surface` is the evidence's `component`, such as `crypto.kms`; a spec record's is the spec's label, such as `document:orders`. Row 32 adds a whole-payload record per spec on the planes it names. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1000 (Unit 79). |
| 29 | `ASSUMED` | **The inventory reads `crypto_assessment` and the crypto `posture_findings` of the frozen registry, and calls no reporter itself.** Polling the providers again could disagree with what the freeze judged. A `FrozenDepsRegistry` built by hand carries no assessment and exits 78. Amends row 11. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1001 (Unit 79). |
| 30 | `ASSUMED` | **A record carries `limitations`, `synthetic`, `leakage`, `fields` and `record_bound` besides the JSON's ten fields.** `fields` and `record_bound` are `null` on a component record, and `synthetic` and `limitations` are `null` on a record with no evidence. Each holds a closed code, a bool or a field name, so row 2 holds. Amends §5.6's record. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1003 and D-1023 (Unit 79). |
| 31 | `ASSUMED` | **A sealed field set reports through its sealer's record only where the registry serves its spec.** An `encrypted` set copies the keyring's whole-value record and a `searchable` set the deterministic cipher's. A spec is served where a port of its plane resolves under its name; on the search plane only a port of the spec's own type counts, so a result-snapshot store alone serves none. Anywhere else, or with no sealer record, the set reads `unknown`. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1004, D-1017 and D-1027 (Unit 79). |
| 32 | `ASSUMED` | **A catalogued spec on the `document`, `counter`, `storage`, `outbox`, `queue`, `stream`, `pubsub` or `idempotency` plane gets a whole-payload `aead_storage` record that reads `unknown` until its backend reports evidence.** Whether such a surface is sealed is set in its backend's configuration, which neither the spec nor any evidence carries. A document that seals fields keeps those records beside it. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1005 and D-1014 (Unit 79). |
| 33 | `ASSUMED` | **The inventory lists `Exempt`s once it can read the posture, through a flag of its own or through `doctor` (P3).** Until then its declared exceptions are legacy allowances only: each requirement with `legacy_suites`, as kind, target and expiry. `Exempt`s live on `ProductionPosture`, and the registry `--deps` names does not hold it. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1007 (Unit 79). |
| 34 | `ASSUMED` | **`dynamic` appears when a reporter states that a component's route is resolved per tenant.** Until then no record reads `dynamic`: a surface comes from a spec's name or an evidence record's component, both static, and the inventory resolves no tenant. §6's tenant-resolver case waits for such a reporter. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1008 (Unit 79). |
| 35 | `ASSUMED` | **Declared retention is an operator file merged at export (`--retention`); a field on `CryptoRequirement` is not added.** RFC 0100, which was to settle row 12, added no retention field. Settles row 12. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1010 (Unit 79). |

## 12. Phasing

- **P1, one PR, no dependency:**
  - `crypto_census.toml`, reconciled from the 145-row fact file;
  - `test_crypto_census_guard.py`, its fixtures and the shared walker;
  - the `just quality` line;
  - the encryption-matrix columns and surface reconciliation;
  - the `CONTRIBUTING.md` line.

  Every row records the code at the commit that lands P1 (§5.1).
- **P2, after RFC 0100's evidence types:**
  - `forze crypto inventory --json`;
  - `CRYPTO_METRIC_LABELS` and its test;
  - the secrecy and layering tests;
  - the CLI reference page.
- **P3, demand-gated, each on its own:**
  - `--cbom`, when a deployment asks for a CBOM;
  - `doctor`, after RFC 0101's self-test. Its `--probe` waits for RFC 0112's probes.
