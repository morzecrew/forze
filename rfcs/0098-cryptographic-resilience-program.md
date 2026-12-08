# RFC 0098 — Cryptographic resilience program

- **Status:** 🚧 In progress — a program, not a design fork. It ships no code. Its phases
  close when the RFC phases they name land, and decision rows 1–10 are the shared invariants that
  RFCs 0099–0116 cite by number. Of release A (§5.6), RFC 0099 P1–P2, 0100 P1, 0101 P1,
  0102 P1–P2, 0104 P1, 0105 P1, 0110 P1–P2, 0111 P1, 0112 P1 and 0115 P1 shipped, and 0116 P0's
  docs rows are in place. 0109 P1 and 0110 P3 shipped in part (EXECUTION-LOG D-870, D-871 and
  D-934), so Phase A (§12) stays open until they land. RFC 0115 P2 follows in the next minor,
  and P3 in the release after it.
- **Scope:** How forze moves from "every primitive is classical and nothing records which one is
  where" to purpose-scoped crypto policy, verified evidence and post-quantum options, without a
  big-bang rewrite. This RFC owns:
  - the threat model;
  - the ten shared invariants (§11 rows 1–10);
  - the purpose portfolio, adapted to what forze and its dependencies can do today;
  - a dated standards ledger;
  - the map of RFCs 0099–0116, with their dependencies;
  - the compatible-first release plan A–D, mapped onto RFC phases;
  - the cross-deployment gates G0–G6;
  - the operator runbook outline;
  - the incident capabilities forze must make possible;
  - the performance baseline rules;
  - the open questions the package hands to maintainers.

  It designs no type, port or wire format: each lives in its own RFC, and the shared vocabulary
  lives in [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md).
  No contract changes.
- **Related:**
  - [RFC 0027](0027-documentation-completeness-program.md), the corpus precedent for a program RFC;
  - [RFC 0061](0061-production-posture.md), the posture every finding in this program reports
    through;
  - [RFC 0091](0091-startup-schema-checks-by-default.md), whose `startup_expectations` seam the
    startup checks reuse;
  - [`posture.py`](../src/forze/application/execution/posture.py) (`WiringFinding` :47,
    `LifecycleContributor` :87, `ProductionPosture` :267);
  - [`module.py`](../src/forze/application/execution/crypto/module.py) (`CryptoDepsModule`);
  - [`test_determinism_guard.py`](../tests/unit/test_determinism_guard.py), the existing entropy
    gate;
  - RFCs 0099–0116, mapped in §5.5.
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document
  shared model §1–§7, the package README, and document F4 §"Implementation order / safe release
  plan", §"Operator runbook", §"Review decisions and blockers" and its performance-baseline
  paragraph, adopted with RFCs 0098–0116.

---

## 1. Summary

Forze's 145 direct crypto call sites are all classical, and nothing in the repository records
which purpose each one serves. Forze has no crypto policy that can be checked at wiring, and no
evidence model that tells "configured" apart from "verified". This program sequences eighteen
RFCs that close those gaps in the order the package asks for: inventory first, then shared types
and evidence, then hardening that changes no stored byte, then new readers, then new writers, and
retirement last.

The program does three things that no single RFC can:

- **It fixes the invariants.** Rows 1–10 are the package's ten common invariants, restated in
  forze terms. A sibling RFC cites "RFC 0098 row 5" instead of re-deriving downgrade rules.
- **It keeps claims honest.** §5.3 and §5.4 record what forze, pyca, the runtimes and the cloud
  providers actually support, as verified on 2026-12-05. A draft stays a draft, and nothing here
  is called quantum-proof or FIPS validated.
- **It orders the work.** The release plan, the gates and the RFC map say what lands before what.
  It also says which promises wait for an external review or a runtime that does not exist yet.

## 2. Motivation

- **Long-lived data meets a fixed deadline.** NIST IR 8547 is final (document history
  "10/27/26 IR 8547 (Final)"). Quantum-vulnerable signatures and key establishment are deprecated
  after 2030 and disallowed after 2035. Federal high-impact systems must move key establishment
  by 2030-12-31 and signatures by 2031-12-31. Data that forze seals today sits in backups,
  portability archives and audit trails for years. Recorded TLS sessions whose key exchange was
  classical stay decryptable by whoever records them once a capable machine exists. The package's
  advice holds: plan from actual retention and migration time, not from 2035.
- **Forze cannot answer the first incident question.** "Where do we use X, under which key, for
  what?" has no answer today short of reading the source. The encryption matrix
  ([`encryption-matrix.md`](../pages/docs/reference/encryption-matrix.md)) lists surfaces and
  fail-closed codes; it names no primitive, strength or purpose.
- **Policy cannot be stated, so it cannot be enforced.** `WiringFinding` is a binary refusal
  `{source, target, rule}` ([`posture.py`](../src/forze/application/execution/posture.py) :47).
  A deployment that wants "post-quantum signatures on this boundary" has nothing to declare and
  nothing to check against.
- **Assumptions moved once already this year.** On 2026-11-30 a quantum algorithm against
  structured lattices was reported. The Cryptography Incident Review Group
  ([CIRG statement 1](https://cirg.org/statements/1/), 2026-11-30) assesses it as asymptotic and
  not a practical threat: it "falls far short of compromising the current NIST standards". CIRG
  still recommends the highest security level each application can support, hybrids across
  different mathematical foundations, and crypto-agility. The NCSC
  ([statement, 2026-12-01](https://www.ncsc.gov.uk/news/ncsc-statement-on-recent-post-quantum-cryptography-research))
  says the work is no threat to ML-KEM or ML-DSA, and that its advice is unchanged, with a focus
  on 2031 for migrating high-priority systems. Neither statement calls for emergency migration.
  Both call for being able to migrate, which forze cannot do today without editing call sites.
- **The package is too big for one design.** Its fourteen backlog items mix low-risk hardening,
  new protocols and rollout. Folding them into one RFC would bury three review-gated wire formats
  under a work plan. Splitting them leaves the shared rules, sequencing and incident capabilities
  without an owner. This RFC is that owner.

## 3. Current state

Verified on 2026-12-05 against this branch, which is `main` plus RFC files only.

### 3.1 Primitives and call sites

- **145 logical crypto call sites, all classical.** The census behind
  [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md) counts:
  - 76 security-relevant sites;
  - 40 non-security fingerprints;
  - 29 other sites (encodings, simulation, test doubles).

  Thirty-seven sites are fixed by an external protocol and must not change: TOTP, JWS/JWK,
  WebAuthn/COSE, PKCE S256, SCRAM, CSP, S3/GCS SSE and others.
- **The algorithms in use:**
  - AES-GCM, ChaCha20-Poly1305 and AES-SIV;
  - HMAC-SHA256;
  - HKDF-SHA256 and SHA-256 used as a KDF;
  - Argon2id, plus PBKDF2 inside SCRAM;
  - RSA PKCS#1 v1.5, ECDSA P-256/384/521 and Ed25519/Ed448, through PyJWT, fido2 or Vault;
  - SHA-256 for every commitment.

  There is **no post-quantum primitive anywhere in `src/`**, and no SHA-384 or SHA-512 commitment.
- **Entropy is already gated.** `tests/unit/test_determinism_guard.py` fails the build on
  `secrets.token_*`, `os.urandom`, `random.*`, `uuid4`/`uuid1` or a clock outside the allowlisted
  seam (`_ALLOWLIST` :44, `_BANNED_ATTRS` :77, `test_no_raw_entropy_outside_seam` :213). The
  CSPRNG seam is `SecretEntropy`, and a seeded source cannot be bound there at the type level
  ([`entropy_source.py`](../src/forze/base/primitives/entropy_source.py) :180-204, :251-260).
  The entropy half of an inventory therefore exists. The purpose half does not.

### 3.2 Libraries and runtimes

- **cryptography:** the lock is 50.0.2 ([`uv.lock`](../uv.lock) :991-992); the declared floor is
  `cryptography>=44.0.1` ([`pyproject.toml`](../pyproject.toml) :35). On the PyPI wheels:
  - ML-KEM and ML-DSA work from 48.0.0;
  - typed external mu (`sign_mu`/`verify_mu`) arrives in 49.0.0;
  - `MLDSAMuHasher` arrives in 50.0.0.

  The locked version already provides ML-KEM-768/1024 and ML-DSA-44/65/87; the floor does not.
  pyca has no SLH-DSA module and no HashML-DSA. Its HPKE exposes draft-codepoint PQ suites as
  stable API. Raising the floor is [RFC 0101](0101-native-ml-kem-and-ml-dsa-primitives-and-the-cryptography-floor.md)'s.
- **fido2 caps cryptography:** fido2 2.2.1 declares `cryptography<52`, so installing the
  `webauthn` extra pins core's open range (comment at `pyproject.toml` :170-172).
- **PyJWT** 2.15.x supports no ML-DSA and no AKP key type; upstream PR #1256 is open.
- **Python and OpenSSL:** CI already runs 3.13, 3.14 and 3.15
  ([`ci.yml`](../.github/workflows/ci.yml) :293). Only 3.15 has `SSLContext.set_groups()` and
  `SSLSocket.group()`. A runtime with OpenSSL ≥3.5 negotiates X25519MLKEM768 opportunistically
  and falls back to classical silently. uv's 3.13.5 build links OpenSSL 3.0.16 and gets no PQ
  group at all.

### 3.3 Policy and evidence machinery

- **The posture machinery is the seam to extend.** `WiringFinding`, `PostureAware.posture_findings()`
  (:72), `LifecycleContributor.lifecycle_steps`/`startup_expectations` (:87-122, added for
  RFC 0091), `Exempt` (:228) and `ProductionPosture` (:267) already turn findings into warnings
  without a posture and refusals under one, with an unset environment treated as production.
  `DepsRegistry.freeze()` polls modules and providers for findings
  ([`registry.py`](../src/forze/application/execution/deps/registry.py) :154-155, :343-417).
- **No crypto evidence or status model exists.** Encryption *coverage* is declared per document
  route (`required_encryption`, for example the Firestore factory
  [`document.py`](../src/forze_firestore/execution/deps/factories/document.py) :59). *Reach* is
  `CryptoDepsModule.required_reach` (`module.py` :78). Both are validated in
  `contracts/crypto/wiring.py`. Neither says which algorithm, under which custody, or whether
  anything was verified.
- **TLS is off by default in settings.** Every settings-level TLS flag defaults off, for example
  `forze_redis` [`settings.py`](../src/forze_redis/settings.py) :54. Classical
  transport policy is [RFC 0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md)'s.

### 3.4 Already shipped, so not re-proposed

| Package item | What exists | Evidence |
| --- | --- | --- |
| Keyring DEK cache TTL | Opt-in `dek_ttl_seconds`, default `None`, forwarded to the keyring and checked on encrypt and decrypt hits | `module.py` :50-54 → [`keyring.py`](../src/forze/application/integrations/crypto/keyring.py) :329; CHANGELOG 0.5.0 :2264 |
| Unique DEK per stream | `encrypt_stream` draws a fresh DEK and never caches it | `keyring.py` :554-556; CHANGELOG :2016 |
| Searchable rotation | Both index variants are queried during root rotation | `search_variants`, `deterministic_previous_root`; CHANGELOG :2402 |
| Cursor replay context | `CursorBinding(spec_name, tenant_id, filter_fingerprint)` is embedded and re-checked | CHANGELOG :2008 |
| Lock purges keys | `LockableKeyManagementPort.on_lock` → `Keyring.purge()` | CHANGELOG 0.26.0 :85 |
| ML-DSA passkeys | fido2 2.2.1 verifies COSE −48/−49/−50 on cryptography ≥48, and forze's allowlist accepts them by configuration; the default is `(-7, -8, -257)` | [`webauthn.py`](../src/forze_identity/authn/services/webauthn.py) :182 |
| Python 3.13–3.15 legs | Already in the CI matrix | `ci.yml` :293 |

### 3.5 Where the package is wrong or out of date

- **"No cache TTL" is wrong.** See §3.4.
- **"Use RFC 0058 opaque sessions" assumes a session mode that does not exist.**
  [RFC 0058](0058-opaque-server-side-sessions.md) is an unscheduled Draft. Browsers get a JWT
  access cookie and an opaque refresh cookie today. [RFC 0109](0109-post-quantum-tokens-in-the-identity-plane.md)
  gates its browser path on RFC 0058 being built.
- **"Retain the established webhook HMAC":** forze has no webhook HMAC of its own. Outbound
  webhooks go through a port that does no signing.
- **"No `redis://` downgrade, no cleartext fallback"** is a requirement, not today: every
  settings-level TLS toggle defaults to off (§3.3).
- **"PyCA 51.0.0"** is superseded: 51.0.1 (2026-12-03) fixes two Fernet regressions in 51.0.0.
- **"Candidate floor ≥48"** covers ML-KEM and ML-DSA only. The package's own external-mu operation
  needs ≥49, and the incremental hasher needs ≥50.
- **The baseline moved.** The package read commits `4a1da17` and `744b0a5`. Since then three
  crypto-relevant changes shipped, each a surface every RFC here must cover:
  - sealed SQLite documents and counters (#1067), which seal through the keyring and key their ids
    with AES-SIV ([`sealed.py`](../src/forze_sqlite/kernel/sealed.py) :101);
  - `LifecycleContributor` in `posture.py` (#1068);
  - localfs object storage (#1082).

  Two changes add outbound client sites, which belong to [RFC 0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md)'s
  census: the rerank HTTP port (#1069) and S3 clients named per storage with runtime credentials
  (#1070).
- **The NCSC link is dead.** The package's `…_0.pdf` URL returns 404. The statement is at the
  URL in §2, or as the same PDF without `_0`.
- **The Reuters citation is not an assessment.** The cited Reuters piece is an exclusive about a
  planned announcement. It says Reuters could not determine the exact nature of the issue, and it
  carries no technical assessment. Only CIRG and NCSC assess the result.

## 4. Goals / Non-goals

**Goals**

- One place that states the invariants, the sequencing and the cross-RFC capabilities, so that
  RFCs 0099–0116 stay small and consistent.
- Every claim about a standard, library, runtime or provider dated and verified, with drafts
  called drafts.
- A compatible-first rollout. No stored byte changes before readers for the new bytes have
  shipped, and no default changes silently.
- An incident playbook that forze can execute: find the affected sites, freeze issuance, refuse
  rollback and track migration.
- Performance claims measured before they are made.

**Non-goals**

- **Designing any type, port or format here.** Each has an owning RFC (§5.5). This RFC links and
  does not restate.
- **Changes in other repositories.** The deployment's runtime images and the release and
  distribution tooling are coordination dependencies (§5.7), never work in this repository.
- **FIPS validation.** Implementing a FIPS algorithm is not a validated module. A validated
  deployment is a separate deliverable (row 22).
- **Custom cryptographic arithmetic, or a custom SLH-DSA.** Row 3, and package 00 §7.
- **Replacing hashes wholesale.** Cache keys, deduplication, advisory locks, UUIDv5 and schema
  hashes are compatibility-sensitive. [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md)
  classifies them, and a change goes site by site.
- **A "quantum-safe" badge or score.** Findings are a conjunction of requirements
  ([RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)).
  The package itself names recovery time and the share of unclassified crypto as the meaningful
  metrics.

## 5. Design

### 5.1 Threat model

**What the program protects.**

- The confidentiality of data forze seals today, against an adversary who records ciphertext,
  wrapped keys and TLS traffic now and gains a cryptographically relevant quantum computer later.
- The authenticity of future operations: tokens, signed manifests, audit checkpoints and keysets.
- All of the above against classical attackers now.
- Faster remediation when cryptanalysis, AI-assisted or not, invalidates an assumption.

**Threats in scope:**

- passive recording of TLS and of wrapped keys;
- active impersonation;
- compromised release mirrors;
- malicious or compromised brokers and storage;
- tenant confusion;
- replay and rollback, of data and of policy;
- weak recovery paths;
- compromised signing or encryption keys;
- native-library bugs, RNG failure and resource exhaustion on malformed input;
- a malicious or buggy dependency.

**Two compromises, two different answers.**

- **Application-process compromise** usually yields plaintext and every key the process holds or
  can unwrap. No envelope format, signature suite or KEM changes that. What forze can do is limit
  blast radius: per-tenant keys, revocation that takes effect, and policy that a compromised
  process cannot lower for its successors ([RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md)).
- **Infrastructure compromise** of a database, object store, broker, cache or network path is
  where application-level cryptography helps. This is most of what the program builds:
  authenticated envelopes, strict acceptance, signed artifacts and verified transport.

**What post-quantum primitives do not stop:** supply-chain compromise, malicious endpoint
software, phishing, credential theft, and inference from access patterns. Deterministic and
searchable encryption leak equality by design. [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
records that as a property a policy can refuse, not as a defect to fix.

### 5.2 The invariants in forze terms

The ten invariants are §11 rows 1–10, numbered as in package 00 §2. This table names only where
each one binds.

| Row | Invariant, short | Binds in forze | Owning RFCs |
| --- | --- | --- | --- |
| 1 | Purpose-specific; no universal strength; no `pq=true` | `CryptoPurpose` is closed; presets are bundles, not levels | 0100, 0099 |
| 2 | Selection from trusted policy and key metadata; unknown ids fail; immutable suite ids | Envelope dispatch by suite id; verifiers take keys only from their own keyset | 0100, 0104, 0107 |
| 3 | Mature native implementations; no plugins or monkey-patching | pyca first; any second native library is an optional extra; no attacker-named dispatch | 0101, 0107 |
| 4 | Reviewed hybrid combiners; OR is not hybrid; AND needs separate custody | Recipient encryption is review-gated; `SignaturePolicy` ANDs families | 0106, 0107 |
| 5 | Policy on issue and acceptance everywhere; no weaker retry; unknown format is not plaintext | Strict acceptance at every decoder; migration as an explicit mode | 0103, 0104, 0105 |
| 6 | Key identity fully scoped; authorize before key operations and cache lookups | `KeyIdentity`; cache keyed by resolved identity | 0100, 0102 |
| 7 | Freshness and anti-rollback independent of signatures; monotonic security epoch | The security floor; keyset epochs | 0108, 0107 |
| 8 | Configured ≠ supported ≠ negotiated ≠ verified; `unknown` is not `pass`; no FIPS claim | `CryptoEvidence`/`CryptoFinding`; strict presets refuse `unknown` | 0100, 0112 |
| 9 | Recovery testable; legacy paths recorded with expiry and owner; no secrets in inventories | Census and inventory schema; recovery drills | 0099, 0105, 0108 |
| 10 | Compromise invalidates old protection; re-wrap is not recovery | Migration re-encrypts under fresh DEKs; no blind re-signing | 0105, 0107, 0113 |

### 5.3 Purpose portfolio, adapted to forze

The package's portfolio (00 §3) states targets. This table adds what forze has today, where that
changes, and the constraint that bounds the promise, as verified on 2026-12-05.

| Purpose | Package target (normal / high) | Forze today | Changes in | Verified constraint |
| --- | --- | --- | --- | --- |
| Storage and payload AEAD | AES-256-GCM / plus usage budgets, GCM-SIV where justified | AES-256-GCM default (`CryptoDepsModule.aead`, `module.py` :44); ChaCha20-Poly1305 optional | 0102 budgets; 0104 suite dispatch | A 128-bit tag is not a blanket 256-bit guarantee. `AESGCMSIV` works on pyca 50.0.2, but no suite exists (0104, demand-gated) |
| DEK wrap | Symmetric KMS / HSM with domain separation | Local HKDF + AES-256-GCM, AWS, GCP, YC and Vault Transit | 0104 P3 provider context | No reason to replace with a KEM; the package agrees |
| Public-key confidentiality | ML-KEM-768 in a reviewed scheme / ML-KEM-1024 | None | 0106, review-gated | PQ HPKE and X-Wing are drafts. pyca ships draft codepoints. GCP KEMs are SOFTWARE-only with local encapsulation. AWS `Encapsulate` needs botocore ≥1.43.119, which forze's aioboto3 chain cannot reach |
| TLS key establishment | X25519MLKEM768 / SecP384r1MLKEM1024 | Driver options; whatever the runtime negotiates | 0111 classical; 0112 PQ evidence | Enforcement and observation only on Python 3.15. SecP384r1MLKEM1024 is RFC 10024 "Recommended: N" and not in OpenSSL 3.5's default list, so a preset that requires it fails against default peers |
| Public signatures | ML-DSA-65 / ML-DSA-87 | JWS RS/ES/EdDSA only | 0107 ports; 0109 tokens | No released PyJWT supports ML-DSA or AKP. RFC 9964 requires the empty context. With forze's claim set, a compact JWT measures 4,878 B under ML-DSA-65 and 6,636 B under ML-DSA-87, both over a 4 KB cookie |
| Diverse root signing | ML-DSA + SLH-DSA / ML-DSA-87 + SLH-DSA-SHA2-256s, separate custody | None | 0107 P4 | pyca has no SLH-DSA. 256s exists in PyCryptodome ≥4.6 (a 4.x line started 2026-10-14) and Vault Enterprise, whose key creation hvac 2.4.0 refuses client-side. GCP offers 128s only; AWS none (row 23) |
| MAC | HMAC-SHA256 / HMAC-SHA512 where the protocol permits | HMAC-SHA256 | 0110 peppers and rotation | Protocol-fixed MACs stay |
| KDF | HKDF-SHA256/384 / SHA512 | HKDF-SHA256; SHA-256-as-KDF in the cursor cipher and HMAC-subkey derivations | 0115 cursor; 0110 | Explicit context and framing |
| Security commitments | SHA-384/512 / SHA-512, SHA3-512 | SHA-256 everywhere | 0099 classifies; per-site change only with a reason | PKCE S256, WebAuthn rpIdHash and CSP hashes are protocol-fixed |
| Password hashing | Argon2id / calibrated Argon2id with rate limits | Argon2id; SCRAM (PBKDF2) for tenant DB roles | — | SCRAM is protocol-fixed |
| Random bearer secrets | ≥32 random bytes, OS CSPRNG | ≥32 B by default everywhere; some floors accept 16 B | 0110 | DST entropy cannot reach the secret seam (§3.1) |

The profiles `COMPATIBLE`, `PQ_STANDARD`, `PQ_HIGH` and `PQ_DIVERSE` are [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)'s
presets: bundles of independent requirements, not a total order. NIST security categories are not
literal quantum bit strengths. HQC was selected in March 2025, but its FIPS is "under
development" (the FIPS 207 IPD page returns 404), so no preset names it. A classical component in
a hybrid does not hedge a future lattice failure against a quantum adversary; an independent PQ
KEM family is the eventual goal, and no preset mandates one that does not exist yet.

### 5.4 Standards ledger

Statuses as verified on 2026-12-05. RFCs that depend on a draft re-verify it before the phase that
needs it (row 15).

| Source | Status | Forze relies on it for |
| --- | --- | --- |
| FIPS 203 (ML-KEM), 204 (ML-DSA), 205 (SLH-DSA) | Final, 2024-08-13. Errata planning notes on 203 (2025-11-17) and 204 (2026-07-31) | Primitive parameters; KATs check the errata (0101) |
| SP 800-227 | Final, September 2025 | KEM usage and composition (0106) |
| SP 800-230 | Initial public draft, 2026-04-13 | Nothing until final |
| NIST IR 8547 | Final, 2026-10-27 | Deadlines in §2 |
| HQC FIPS | Under development; no draft published | Monitored, not used |
| RFC 10024 | Standards Track, August 2026. X25519MLKEM768 Recommended Y; SecP256r1MLKEM768 and SecP384r1MLKEM1024 Recommended N | TLS groups (0112) |
| draft-ietf-tls-mlkem | Draft rev 11, in the RFC Editor queue | Pure ML-KEM groups: not relied on |
| RFC 9964 | Standards Track, May 2026. ML-DSA in JOSE/COSE, AKP keys, ctx MUST be empty | Tokens and passkeys (0109) |
| RFC 9881 / RFC 9935 | Standards Track, October 2025 / March 2026 | ML-DSA / ML-KEM X.509 identifiers |
| RFC 9180 | Informational (IRTF); its successor is in the RFC Editor queue | HPKE base (0106) |
| draft-ietf-hpke-pq | Draft rev 05, working-group document | PQ HPKE: draft, review-gated (0106) |
| draft-connolly-cfrg-xwing-kem | Draft rev 11, Independent Submission | X-Wing: draft |
| draft-irtf-cfrg-hybrid-kems | Draft rev 12 | Combiner guidance: draft |
| age | 1.3.0 (2025-12-27) adds hybrid ML-KEM-768 + X25519 recipients; 1.4.0 (2026-12-01) defaults to PQ keys | Interop reference, not a dependency |
| SOPS | Hybrid age since 3.12.0; 3.12.2 bug fixes; latest 3.13.3 | Deployment tooling, not forze |
| NIST ACVP-Server | Active repository | KAT vectors (0101) |
| Python 3.15 / OpenSSL ≥3.5 | `set_groups()`/`.group()` on 3.15 only; OpenSSL 3.5 negotiates hybrid groups by default and falls back silently | 0112's evidence limits |
| RFC 8452 (AES-GCM-SIV), RFC 5297 (AES-SIV), RFC 5869 (HKDF) | Not re-verified here. pyca's AES-SIV and HKDF are already in use; `AESGCMSIV` works on pyca 50.0.2 | pyca's implementations only; a GCM-SIV suite is demand-gated (0104) |
| RFC 8785 (JCS), RFC 9052 (COSE) | Not verified; not relied on | Nothing. The package's rule, one exact serialization profile per signed format, holds without them: 0107 row 17 and 0113 row 2 sign the exact bytes stored, and 0114 fixes a typed leaf encoding. COSE reaches forze only through fido2 (0109) |
| Go 1.27 | Not checked; outside forze's runtime | Nothing |

### 5.5 The RFC map

| RFC | Role | Package items | Depends on | Release |
| --- | --- | --- | --- | --- |
| [0099](0099-crypto-call-site-census-and-inventory-export.md) | Call-site census gate; purpose, strength and evidence in the encryption matrix; `forze crypto inventory`; CBOM; `doctor` | F-01; F-14 (inventory, CBOM, doctor) | P1 none; P2 0100 evidence; P3 `doctor` 0101's self-test, `--probe` 0112's probes | A (G0); P3 demand-gated |
| [0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md) | Shared vocabulary and catalogue, the TLS groups included; requirements, evidence and findings; the runtime evidence ledger; presets; `required_crypto` in the posture; the deterministic-field leakage property | F-02; F-13 (leakage part) | none. P1 (with the ledger, which 0112 P1 writes) precedes the first phase of each RFC that uses its types; 0100 §12 lists the phases that start earlier | P1 A; P2 (strict presets) B |
| [0101](0101-native-ml-kem-and-ml-dsa-primitives-and-the-cryptography-floor.md) | cryptography floor; native ML-KEM/ML-DSA wrappers; operation-probing self-test; SLH-DSA evaluation | F-03 | 0100 suite ids | A, opt-in |
| [0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md) | Keyring cache identity (P1 adds the `suite` key 0104 P1 needs), budgets, generations, `revoke()`, fork | F-04 | none for P1–P2 | A |
| [0103](0103-strict-ciphertext-acceptance-across-every-decoder.md) | Strict ciphertext acceptance at every decoder | F-05 | 0102 for the Temporal mode; 0100 for evidence only | B, opt-in |
| [0104](0104-envelope-v2-an-authenticated-header-and-dispatch-by-suite.md) | Suite dispatch; envelope v2 with an authenticated header | F-09 | P1 0100 descriptors and 0102 P1 (its `suite` cache key); P2 (v2 readers) 0102 and 0103 | P1 A; v2 reader B; v2 issue C; review-gated |
| [0105](0105-crypto-migration-plan-execute-verify.md) | Migration plan, execute and verify; retirement and quarantine | F-10 | P1 0104 P1; P2 0099 for inventory evidence; P3 (the write gate, rollback floor) 0104 P2 and 0108 | P1 A; P2–P3 C (G4); retirement D (G6) |
| [0106](0106-public-key-recipient-encryption.md) | Public-key recipient encryption | F-11 | P1 0100 P1, 0101's floor and self-test (no ML-KEM wrapper: 0106 calls pyca's HPKE directly) and 0104 v2's container; P2 custody through 0107's key file; an external review | P1 demand-gated; production review-gated |
| [0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md) | Signing and verification ports; keysets and keyset epochs | F-07 | 0101 | B (G3) |
| [0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md) | The security epoch: an anti-rollback floor; signed emergency policy | Invariant 7; F-14 recovery drill | P1 0100; P3 0107 | B; floor raised at D (G5, G6) |
| [0109](0109-post-quantum-tokens-in-the-identity-plane.md) | ML-DSA access tokens and identity hardening | F-08 (JWT, sessions) | P1 none; P2 0101 and 0110 P1 (a classical issuer carries a `kid` before the switch); P3 0100, 0108; browser path RFC 0058 | P1 A; P2 B; P3 B |
| [0110](0110-token-secrets-an-entropy-floor-versioned-peppers-and-hs256-rotation.md) | Token entropy floor, versioned peppers, HS256 rotation | F-08 (token entropy) | P1–P2 none; P3 0100 | A |
| [0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md) | Classical TLS on every outbound leg, in the posture | F-06 (classical) | none | P1 A; P2–P4 B |
| [0112](0112-post-quantum-key-exchange-evidence-per-transport-leg.md) | PQ key-exchange evidence per transport leg | F-06 (PQ) | 0111 P1; 0100 P1 (the TLS groups and the ledger); G1 runtimes | P1 A, report mode; P2 B, canary |
| [0113](0113-signed-portability-manifests.md) | Signed portability manifests | F-12 (archive) | 0107 P1; P3 (recipients) 0106 | C |
| [0114](0114-audit-checkpoints-merkle-batches-with-external-anchors.md) | Audit checkpoints with external anchors | F-12 (audit) | 0107 P1 (P2 if the audit keyset rotates); RFC 0060's tamper-evidence phase | Demand-gated; review-gated |
| [0115](0115-cursor-token-keys-by-hkdf.md) | Cursor token keys by HKDF | F-13 (cursor) | none | A |
| [0116](0116-encrypted-values-in-external-caches.md) | Encrypted values in external caches | F-13 (cache) | 0103 (soft); P0 docs now | P0 now; P1 demand-gated, opt-in |

**Where the set departs from the package's backlog.**

- **F-06 splits** into classical TLS (0111) and PQ evidence (0112). Classical verification is
  needed now and has no runtime gate; PQ evidence is runtime-gated. The package has F-06 depend
  on F-02. Here only 0112 depends on 0100: 0111 reports through `WiringFinding` and stands
  alone.
- **F-08 splits** into tokens (0109) and token entropy (0110). The entropy work needs no new
  primitive.
- **F-12 splits** into archives (0113) and audit (0114). They have different consumers, and
  0114 designs RFC 0060's demand-gated tamper-evidence phase. The package's F-12 also depends on
  F-11 for recipient-encrypted archives; here, that stays 0106's, so 0113's P1 depends on 0107
  alone and only its recipient phase (P3) waits for 0106.
- **F-13 splits** into cursor keys (0115), external caches (0116) and a leakage property in 0100.
- **Invariant 7 becomes its own RFC** (0108). The package placed it inside F1's inventory
  paragraph and F-14's "security policy recovery drill".
- **Orderings that differ from F4.**
  - 0102 and 0103 P1 do not wait for 0100: cache identity needs no suite vocabulary, and
    strict acceptance reports through `WiringFinding`.
  - F4 puts F-08 after F-07. 0109 P2 needs 0101 and 0110 P1, not 0107: it issues ML-DSA tokens
    with a local signer, and only a KMS-held token signer waits for 0107.
  - 0116 P1 can ship before 0103 under its default `tolerate`, and its docs fix (P0) ships now.

### 5.6 Release plan

The package's releases A–D, mapped onto RFC phases. A release is a set of capabilities, not a
date; no date is promised. Each default change is its own changelog entry, marked breaking where
it is breaking.

- **Release A, compatible.** Nothing a deployment stores changes, and every default stays.
  - New types, the census and the inventory: 0099 P1–P2, and 0100 P1: the vocabulary, the
    catalogue with the TLS groups, `COMPATIBLE` and the runtime evidence ledger.
  - Native providers, opt-in: 0101.
  - Key-cache controls and token-entropy classification: 0102 P1–P2, 0110.
  - Suite dispatch with no byte change: 0104 P1, which warns at wiring for a custom `Aead`;
    resumable re-encryption sweeps over the existing helpers: 0105 P1.
  - Strict token parsing and the cookie size guard: 0109 P1.
  - Cursor-token keys by HKDF, still reading v1 tokens by default: 0115 P1. Its `seal`, `open`,
    `sign` and `verify` take the new keys at once, a breaking change recorded as one (0115
    row 9).
  - Transport evidence in report mode: 0112 P1, writing to 0100 P1's ledger.
  - New posture findings (0100, 0111 P1), report-first. 0111 ships `enforce=False`, so its findings
    warn and refuse nothing. A finding that refuses boot under a `ProductionPosture` by default is
    a breaking change for posture users and is recorded as one. The precedent is the authn
    eligibility finding (CHANGELOG :231).
- **Release B, new readers and strict opt-in.**
  - v2 envelope readers (0104 P2, after its review). 0104 P2 also refuses a custom `Aead` at
    wiring, a breaking change recorded as one after release A's warning.
  - Strict acceptance, opt-in (0103).
  - Signing ports and published public keys (0107); ML-DSA tokens behind configuration (0109 P2);
    a token verify cache keyed by the floor revision, and token policy checks (0109 P3).
  - The declared and persisted security floor (0108 P1–P2).
  - A proven mixed-version fleet, with backups readable by both versions.
  - Classical TLS findings for brokers, storage, analytics, search, workflow and inbound legs
    (0111 P2–P4), still report-first.
  - A transport canary on capable runtimes (0112 P2).
  - The strict presets (0100 P2), which 0112's strict canary names.
- **Release C, new defaults for new deployments.**
  - A new default only after conformance.
  - New writes only for migrated scope (0104 v2 issue, gated by 0105).
  - 0105 P2's behaviour change: a tenant provisioner's `deprovision(allow_deletion=True)` deletes
    only on a passing retirement record, and refuses at construction without a
    `retirement_proof`. Recorded in the changelog as a behaviour change.
  - Signed manifests (0113). Audit checkpoints (0114, also review-gated) and encrypted external
    caches (0116 P1) are demand-gated and join whichever release their first consumer needs.
  - Classical-only exceptions expire, via 0100's `legacy allowed until`.
- **Release D, retirement.**
  - Old writes, then normal reads of old formats, retire (0105).
  - A quarantine path stays: access-controlled, never a normal fallback.
  - The security floor is raised past the retired suites (0108).

Migration capability ships even where a native PQ construction is withheld pending review. 0105
re-encrypts under any suite policy permits, so it is useful for symmetric re-keying on its own.

### 5.7 Cross-deployment gates G0–G6

The package's gates span forze, the deployment's runtime images, and the release and distribution
tooling. Here they are restated as what forze provides at each gate. Forze's CI never depends on
the other two: forze tests post-quantum primitives on its own CI matrix (§3.2). What the parties
share is an evidence schema version and the stable suite ids, never a shared crypto daemon.

| Gate | Exit evidence | Forze provides | Outside forze |
| --- | --- | --- | --- |
| G0 baseline | Source and runtime inventory; exceptions with owners; retention map; current recovery drills | 0099 census and `forze crypto inventory`; 0100 findings | Retention per deployment; drills |
| G1 runtime | Pinned candidate runtimes; per-leg negotiation report; compatible default kept | 0101 self-test and 0112 probes, reporting what they actually see | The deployment's runtime images |
| G2 read support | Old fixtures readable; new readers and key parsers deployed; no write change | 0104 readers and golden fixtures; 0107 verification | Rollout |
| G3 trust bootstrap | PQ public keys provisioned independently; signed release policy; old readers still served | 0107 keysets with out-of-band roots | The release and distribution tooling |
| G4 new writes | Strict writers; recipient and rollback dependencies ready; verified recovery | 0105 plan, execute and verify; 0103 strict mode; 0113 signed manifests, verified against 0107's keysets | Cutover owner |
| G5 enforcement | No unauthorized classical fallback; time-limited exceptions; transport verified | Strict presets refuse `unknown` (0100); 0111/0112 findings; 0108 floor | Exception approvals |
| G6 retirement | Legacy coverage zero or an explicit archive-only exception; revoked keys fenced; restore drills passed | 0105 verify and quarantine; 0102 `revoke()`; 0108 floor raise | Restore drills |

**No circular bootstrap.** A deployment must be able to install a compatible forze release that
can verify the new signatures before any strict policy is enabled. Initial PQ trust roots arrive
by a channel independent of the one they protect: deployment configuration, never a record
fetched from storage (0107 §5.6, 0108).

### 5.8 Operator runbook outline

This becomes a page, `pages/docs/running-in-prod/crypto-strict-mode.md`, when the first strict
capability lands (row 20). Until then it is an outline, not documentation. Two of its tools, the
CBOM and `doctor`, are 0099 P3 and demand-gated, so they may not exist when the page does. Steps 1
and 2 name what stands in for each until it lands.

1. **Inventory.** Run `forze crypto inventory --deps MODULE:ATTR --json` (0099) for every deployed
   composition. Export the sanitized CBOM where an audit asks for one (0099 P3); until it exists,
   the JSON export is the interchange. Record backup and transport retention, the actual
   certificate chains and the KMS endpoints. Assign an owner and an expiry to every exception
   (0100).
2. **Upgrade readers; canary in report mode.** Deploy a reader-compatible forze on the target
   runtime and run `forze crypto doctor --deps MODULE:ATTR` (0099 P3) against it. Until `doctor`
   lands, boot the canary under its policy's `reporting()` form: freeze logs each non-passing
   finding once (0100 §5.6), and the inventory export carries the same findings (0099 §5.6). Add
   verified key directories and keys. Publish the new verification trust root independently (0107).
3. **Prove restore and isolation.** Restore old data and new data. Run the cross-tenant negative
   tests. Where the deployment requires PQ transport, check the actual handshake per leg on a
   runtime that can observe it (Python 3.15, 0112). On 3.13 and 3.14, 0112 records each leg as
   `unknown` with the limitation `unobservable` and refuses strict transport at startup; the
   runbook records that `unknown`, which does not hold back a strict ciphertext capability.
   Upgrade background consumers, the CLI and the rollback image.
4. **Begin new writes.** Enable writes for one migrated scope with a single active issue suite.
   Expire legacy tokens (0109, 0110). Migrate old ciphertext with plan, execute and verify
   (0105), recording legacy sources and expiry.
5. **Enforce.** Turn on strict ingress and egress: `unknown` fails (0100), and strict acceptance
   applies (0103). Monitor rejects and the operational SLO. Never downgrade automatically to make
   health green.
6. **Retire and raise the floor.** Retire legacy readers and keys only after inventory and
   backup-retention proof (0105). Raise the security floor and persist it separately from the
   application version (0108). Run an incident simulation (§5.9) before declaring the move
   complete.

### 5.9 Incident capabilities

Package 00 §6 is a playbook for people. Forze cannot run it, but each step needs something forze
must make possible. This table is the capability list, and each row names the RFC that provides
it. Forze ships no incident orchestrator.

| Playbook step | Forze capability | Where |
| --- | --- | --- |
| Query by algorithm, provider, version, usage, owner and retention | The `forze crypto inventory` JSON export, filterable by suite id (the algorithm and its format version), provider namespace, purpose and surface (usage) and retention, with the forze version per export; the census for source-level questions. Key versions and owners are not in it. Row 9 bars key ids, so a compromised key version is looked up in the KMS. An owner is free text that stays in its declaration (0100's `owner`, 0103's `LegacyPlaintext`) | 0099, 0100 |
| Freeze affected new writes and signs | Withdraw a suite from the `issue` operation in policy. A floor record that withdraws it applies fleet-wide at the next start, or at the next refresh where one is configured | 0100, 0108 |
| Reject untrusted policy changes | Startup refuses a policy below the floor; the floor never lowers automatically; a signed policy record is verified against an out-of-band root | 0108 |
| Invalidate cached keys and sessions | `Keyring.purge()` (shipped); `revoke()` with generation fencing; the principal-epoch session revocation from RFC 0069 | 0102, shipped |
| Classify actual exposure | Inventory records retention and the surfaces each suite protects. What an attacker recorded is outside forze's view | 0099 |
| Publish a signed monotonic emergency policy via an independent root | A signed floor record; the root is deployment configuration and is never replaced through the record | 0108 P3, 0107 |
| Deploy a reviewed alternative and compatible readers | Dispatch by suite id; readers ship before writers | 0104, 0101 |
| Re-encrypt with fresh DEKs; rotate exposed secrets | Migration under fresh DEKs, never a re-wrap of a compromised one (row 10); the secrets rotation contracts; versioned peppers | 0105, 0110 |
| Reissue signatures only from independent trusted records | Re-signing reads from a verified source, never from the artifact under suspicion | 0107, 0113, 0114 |
| Track migration by scope, backups, offline clients, tenant and age | `verify` reports coverage per scope; offline clients are readers no fleet report sees, declared through 0105's `Exempt` path | 0105 |
| Revoke or delete only after retention and recoverability checks; quarantine path | Retirement gate; an access-controlled quarantine reader | 0105 |
| Annual and event-triggered exercises | DST scenarios: provider withdrawal, compromised signing key, missing recovery key, rollback to an old binary (§6) | 0108, 0105, 0107 |

### 5.10 Performance baseline rules

From the F4 performance paragraph, applied to forze's existing perf machinery: the `perf_gate`
marker ([`pyproject.toml`](../pyproject.toml) :306), `just perf-save` / `just perf-check`, and
the interleaved A/B CI gate, which fails a reproducible regression above 15%
([`perf-benchmark-gate.sh`](../.github/scripts/perf-benchmark-gate.sh)).

- **Measure first.** The only crypto benchmark today is
  [`test_forze_decrypt_offload_perf.py`](../tests/perf/test_forze_decrypt_offload_perf.py).
  Before an RFC changes a crypto hot path, its first PR adds the benchmarks for that path, gated
  `perf_gate` where they run in process. The paths named in F4 are:
  - the AES-GCM field path, and 1k and 10k field batches;
  - 1 GiB streaming;
  - cold and warm KMS;
  - key migration;
  - the token verify cache;
  - message size against broker limits;
  - TLS handshake latency and connections per second.
- **Record what was measured.** That means p50/p95/p99, memory, CPU, throughput, KMS request
  count, storage amplification and error rates. Never a speculative number.
- **No material symmetric-only regression without explicit approval.** For `perf_gate`
  benchmarks, the existing A/B gate's threshold is the operational meaning of "material".
- **Budgets before profiles.** A numeric SLO is set from the baseline before a new preset is
  enabled. PQ paths get their own budgets and rate limits. They never borrow the symmetric path's
  budget, and they never slow it down.
- **Vectors, not round trips.** Official vectors and an independent implementation, because a
  round trip passes when both sides share a defect.
- **Review before freeze.** A security review of each wire format and combiner is mandatory
  before production use, and an external review before any high-assurance claim (row 17).

## 6. Tests

This RFC adds no tests. It fixes the gate names that the sibling RFCs map their suites to, from
the F4 test matrix, so the matrix extends existing infrastructure: the conformance manifest,
import-linter, the mock gates and DST.

| F4 gate | Owning RFCs | Existing infrastructure it extends |
| --- | --- | --- |
| Primitive KAT | 0101 | Unit suites; ACVP vectors, errata checked |
| Cross-provider | 0107, 0101 | Scheduled credentialed jobs; a skip is reported, never a pass |
| Parsing/fuzz | 0104, 0107, 0113 | Bounded allocation on every parser |
| Tenant and purpose | 0102, 0100 | Keyring and conformance suites |
| Downgrade | 0103, 0104, 0109 | Every decoder; no fallback on provider timeout |
| DST/lifecycle | 0102, 0105, 0108 | The DST harness ([RFC 0001](0001-dst-production-grade.md)) |
| Transport | 0111, 0112 | Real TLS peers in integration tests |
| Archive and audit | 0113, 0114 | Portability and audit suites |
| Dependency/runtime | 0101 | The 3.13/3.14/3.15 CI matrix; extras resolution |
| Mock gate | 0100 | `test_mock_coverage_guard.py`; a synthetic provider never satisfies a requirement |
| Load | 0107, 0103, 0104 | Floods of invalid signatures, decapsulations and frames |

The incident exercises in §5.9 become DST scenarios in the RFCs that own each capability.
[RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md)'s recovery drill is
the package's "security policy recovery drill" (F-14).

## 7. Docs

- **New, when the first strict capability lands:**
  `pages/docs/running-in-prod/crypto-strict-mode.md`, the runbook of §5.8 (row 20).
- **Changed by sibling RFCs, not here:**
  - `pages/docs/reference/encryption-matrix.md` (0099);
  - `pages/docs/identity-tenancy-enc/encryption.md` (0100, 0103, 0104);
  - `pages/docs/running-in-prod/production-posture.md` (0100, 0111);
  - `pages/docs/reference/errors.md`, for the `core.crypto.*` family.
- **Wording rules for every page in the program.** Never "quantum-proof", "quantum-safe" as a
  badge, or "AI-proof". "Implements ML-DSA (FIPS 204)" never becomes "FIPS validated". A draft is
  called a draft, with its revision.

## 8. Out of scope

- **Edits to other repositories.** Runtime images and release tooling are coordination
  dependencies (§5.7). Nothing in this repository waits for their changes to merge.
- **A crypto daemon or shared service across languages.** The package rejects one; this program
  shares an evidence schema version and suite ids only.
- **Recorded-traffic forensics.** Classifying what an attacker captured is the deployment's job.
  Forze supplies retention and coverage facts (§5.9).
- **Signed messages across trust domains.** Demand-gated in 0107 §5.11.
- **Every primitive in every package.** The package itself rejects that ("no default requirement
  to implement every crypto primitive in every sibling").

## 9. Risks

- **A program RFC read as a commitment to dates.** It lists no date, and §5.6 says so. Releases
  are capability sets.
- **Draft standards moving under a shipped suite.** A suite id is immutable (row 2). If a draft
  changes, the result is a new id, not a reinterpretation. RFCs re-verify their drafts before the
  phase that needs them (row 15).
- **Posture refusals breaking upgrades.** A finding that refuses boot under a posture by default
  is marked breaking, ships report-first where its RFC allows (0111's `enforce=False`), and keeps
  the `Exempt` path for a reasoned exception (§5.6).
- **Evidence that looks stronger than it is.** On Python 3.13 and 3.14 transport evidence can be
  at best "opportunistic, unobservable". 0112 reports `unknown`, and a strict preset refuses it
  (row 8).
- **The split scattering the work.** Eighteen RFCs can drift apart. This RFC's map and rows 1–10
  are the check, and the shared vocabulary has one owner (0100).
- **Overstating the 2026-11-30 result, either way.** §2 cites only what CIRG and NCSC say: no
  practical break, advice unchanged, agility recommended.

## 10. Unresolved questions

The package hands five questions to maintainers (00 §7), and its F4 review names three release
blockers. All are `OPEN` rows 21–28, each naming what would settle it. None blocks release A.
Rows 26–28 block only the promises they name, never symmetric hardening or the inventory, as F4
asks.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | Security is purpose-specific. AEAD, deterministic encryption, key wrap, KEM, signature, MAC, KDF, password hashing, commitments, bearer secrets and transport are distinct capabilities. There is no `encrypt_with_any_algorithm`, no universal numeric strength level, and no global `pq=true`. Locked because RFC 0100's closed `CryptoPurpose` and every RFC that builds on it assume it; reversing it would invalidate the vocabulary. |
| 2 | `LOCKED` | Security-sensitive algorithm selection comes from trusted policy and key metadata, never solely from attacker-controlled headers. Unknown identifiers and unsupported combinations fail. A suite id names immutable wire semantics; a new construction needs a new id. Locked because envelope dispatch (0104) and verification (0107) are built on it. |
| 3 | `LOCKED` | Use mature native implementations; forze owns orchestration, never cryptographic arithmetic. No arbitrary plugin loading, no global monkey-patching. Experimental code is isolated from production policy. A second native library (for example PyCryptodome for SLH-DSA) is an optional extra, never a core dependency. Locked because RFC 0101 (its row 1), RFC 0106 and RFC 0107 build on pyca as the one native provider in core. |
| 4 | `ASSUMED` | A classical/PQ hybrid KEM uses a reviewed combiner or protocol with a documented security claim. Parallel encryption to a classical and a PQ recipient is an OR, not a hybrid, and every independent decryption path must meet confidentiality policy. Multi-family signature assurance means AND across families with separate custody; accepting either signature does not provide it. |
| 5 | `LOCKED` | Policy applies on issue and on acceptance, across every ingress, storage and egress path. Read-old/write-new is a migration mode, never a permanent fallback. Nothing retries with a weaker algorithm after a verification or authentication failure. An unknown format is not plaintext. Locked because 0103, 0104 and 0105 depend on it. |
| 6 | `ASSUMED` | Key identity is scoped by provider namespace, purpose, tenant or trust domain, immutable version, algorithm and key id. Authorization happens before any key operation or cache lookup. Keys are separate per purpose, and a signing key is never a KEM key. RFC 0100 owns the exact shape of `KeyIdentity`. |
| 7 | `LOCKED` | Freshness and anti-rollback are independent of signature validity: a valid old signature proves neither a current release nor a current policy. A monotonic security epoch persists independently of the application version, and an emergency rollback never lowers the floor automatically. Locked because RFC 0108's design and RFC 0107's keyset epochs rest on it. |
| 8 | `LOCKED` | Configured, supported, negotiated and verified are distinct evidence levels. `unknown` is never `pass`, and a strict policy refuses `unknown` on a required path. No forze artifact, doc or finding claims FIPS validation because a FIPS algorithm is implemented. Findings are never aggregated into a score. Locked because every evidence-producing RFC (0100, 0101, 0111, 0112) depends on the distinction. |
| 9 | `ASSUMED` | Recovery and emergency rotation stay testable, offline where possible. Every legacy path is recorded with an expiry and an owner. No irreversible cutover happens without restoration proof. No secret, tenant id, key id or ciphertext appears in an inventory, log, metric label or debug artifact; RFC 0099 enforces this for the inventory over every value forze holds, and exports a static route name as the application wrote it (0099 §5.6). |
| 10 | `ASSUMED` | Key compromise invalidates old protection. Re-wrapping a compromised DEK does not restore secrecy, and re-encryption does not undo prior capture. A signature under a compromised key is not rehabilitated by re-signing it blindly; recovery starts from independent trusted evidence. |
| 11 | `ASSUMED` | This RFC is a program: it ships no code and designs no type. Each design lives in its own RFC (§5.5), and a program phase closes when the RFC phases it names land. |
| 12 | `ASSUMED` | The rollout is compatible-first (§5.6). No stored byte changes before readers for the new bytes have shipped. No default changes silently: each default change is its own changelog entry, marked breaking where it is. |
| 13 | `ASSUMED` | The threat model (§5.1) separates application-process compromise from infrastructure compromise. The program's constructions target the second. For the first it limits blast radius and protects successors' policy, and it never claims more. |
| 14 | `ASSUMED` | Other repositories are coordination dependencies only. Forze's CI never depends on the deployment's runtime images or on the release and distribution tooling. What they share is an evidence schema version and stable suite ids. |
| 15 | `ASSUMED` | Standards and library claims come from the dated ledger (§5.4) and nowhere else. An RFC that depends on a draft re-verifies its status before the phase that needs it, and pins a draft revision only for an explicitly reviewed experiment. |
| 16 | `ASSUMED` | Performance follows §5.10: benchmarks before any crypto hot-path change; the existing `perf_gate` A/B threshold as the meaning of "material regression" on the symmetric path; separate budgets and rate limits for PQ paths. |
| 17 | `ASSUMED` | A security review of each new wire format and combiner is mandatory before the format freezes (0104 v2, 0106, 0113). An independent external review precedes any high-assurance claim. |
| 18 | `ASSUMED` | The portfolio (§5.3) promises only what was verified. There is no SLH-DSA in pyca, and no custom SLH-DSA. AWS ML-KEM is out of reach until forze's SDK chain can call `Encapsulate`. TLS group enforcement and observation exist on Python 3.15 only, so strict transport evidence elsewhere is `unknown`. No preset requires SecP384r1MLKEM1024 while RFC 10024 marks it Recommended N and default peers lack it. |
| 19 | `ASSUMED` | The incident playbook is a capability list (§5.9). Forze ships no incident orchestrator, and each capability is built and tested in its owning RFC. |
| 20 | `ASSUMED` | The operator runbook (§5.8) becomes `running-in-prod/crypto-strict-mode.md` when the first strict capability lands, not before, so the page never documents commands that do not exist. A step whose tool has not landed (0099 P3's CBOM and `doctor`) gives its stand-in from §5.8 instead. |
| 21 | `OPEN` | When, if ever, a default profile changes (00 §7). The package's order is compatible readers first, then secure defaults for new deployments, then explicit opt-in strict enforcement for migrated ones. Settled by release B's conformance results and a release decision recorded in its changelog. |
| 22 | `OPEN` | Retention and regulatory requirements are per deployment, and FIPS validation is a distinct deliverable (00 §7). Open: whether forze documents a validated-module configuration at all. Settled by a deployment that names the requirement; until then, row 8's no-claim rule stands. |
| 23 | `OPEN` | PQ signing custody, and the provider of an independent hash-based root (00 §7): PyCryptodome ≥4.6 in process, Vault Enterprise, or GCP at 128s only. Settled in RFCs 0107 and 0101 by an independent test of the chosen provider and a deployment that needs a diverse root. No custom implementation is written to meet a milestone. |
| 24 | `OPEN` | Whether private formats (envelope v2, signed manifests, keyset records) need cross-language interoperability (00 §7). Settled by a named non-Python consumer. Until then, anything that leaves the process favours a standard (JOSE/COSE, age), and private envelopes stay minimal and versioned. |
| 25 | `OPEN` | Who owns cutover, exception expiry, recovery proof, the policy signing root and break-glass authorization (00 §7). Forze provides the fields: an owner and `legacy allowed until` (0100), and the recovery grant (0108). It cannot name the people. Settled per deployment before any production default changes. |
| 26 | `OPEN` | The high-profile budgets and exact API names (F4 review): design choices, not measurements. Settled by the baseline of §5.10 and by each owning RFC's implementation, logged as departures where they differ. |
| 27 | `OPEN` | TLS visibility through each actual driver (F4 review). A release blocker for 0112's per-leg promises only. Settled by 0112's driver matrix on a 3.15 runtime. |
| 28 | `OPEN` | A standardized or reviewed recipient-encryption construction, and whether pyca's draft-codepoint PQ HPKE suites are acceptable (F4 review). A release blocker for 0106 only. Settled by an external review of the construction, or by draft-ietf-hpke-pq becoming an RFC. |

## 12. Phasing

The program's phases are release gates over sibling RFC phases. Each closes when every listed
RFC phase has landed.

- **Phase A, release A (compatible), startable now, in any order:**
  - 0099 P1 (census and gate);
  - 0102 P1–P2;
  - 0109 P1;
  - 0110 P1–P2;
  - 0111 P1;
  - 0115;
  - 0116 P0 (docs).

  Then:
  - 0100 P1 (vocabulary, catalogue with the TLS groups, `COMPATIBLE`, the evidence ledger);
  - 0099 P2 (inventory);
  - 0101 (floor and opt-in wrappers);
  - 0104 P1, after 0102 P1, then 0105 P1;
  - 0110 P3;
  - 0112 P1 in report mode, after 0111 P1 and 0100 P1.

  Exit: every direct call site classified, and an inventory export that a deployment can run.
- **Phase B, release B:**
  - 0100 P2 (strict presets);
  - 0104 P2 readers, after the review, 0102 and 0103;
  - 0103;
  - 0107 P1;
  - 0108 P1–P2;
  - 0109 P2, after 0101 and 0110 P1;
  - 0109 P3, after 0108 P1–P2: the floor-revision cache key that 0108's refresh relies on to make
    token verify-cache entries miss after a raise or a withdrawal;
  - 0111 P2–P4;
  - 0112 P2 (the strict canary);
  - a mixed-version fleet and backup proof.

  Exit: G2 and G3 evidence for at least one composition.
- **Phase C, release C:**
  - 0105 P2–P3;
  - 0104 v2 issue for migrated scope;
  - 0113;
  - row 21 resolved one way or the other.

  Exit: G4 evidence.
- **Phase D, release D:**
  - 0105's retirement and quarantine;
  - the 0108 floor raise;
  - an incident simulation.

  Exit: G6 evidence.
- **Review-gated, outside the phase order:** 0106 (row 28), 0107 P4's diverse root (row 23) and
  0114 (its construction review).
- **Demand-gated, in their own RFCs:** 0114 and 0116 P1 on their first consumer, AES-GCM-SIV, signed messages across domains, SHA-384
  commitments site by site, and an HQC suite once a FIPS exists.
