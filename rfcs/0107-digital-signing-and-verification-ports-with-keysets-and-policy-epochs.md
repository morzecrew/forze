# RFC 0107 — Digital signing and verification ports with keysets and policy epochs

- **Status:** 🚧 In progress — P1 shipped (#1145): the core ports, static keysets, local
  verification and the local signer on the FZKF v2 key file (row 29). Signed keyset records (P2)
  are gated on their first consumer. Each cloud adapter (P3) is gated on a verification spike
  against its SDK; SLH-DSA in process and signed messages are demand-gated (§12).
- **Scope:** A general, asynchronous digital-signature capability in core contracts, beside and
  independent of the two-method `KeyManagementPort`:
  - **Ports:** `DigitalSigningPort` (sign a message), `ExternalMuSigningPort` (sign an ML-DSA
    external mu, a distinct typed operation) and `DigitalVerificationPort`.
  - **Value objects:** a `Signature` carrying its suite, immutable key id and version, and the
    bytes; a trusted `Keyset` with an epoch and a `SignaturePolicy` that requires one signature
    per named family, ANDed, never any-of.
  - **Signed keyset records** (P2): policy and keys at an epoch, chained by the previous record's
    digest, signed by an independent root provisioned out of band.
  - **Bounds:** exact signature and key lengths per suite, and a CPU concurrency cap on every
    native sign and verify.
  - **Custody and providers:** a local signer whose private key lives in a typed key file beside
    the KMS key file; AWS KMS, GCP Cloud KMS and Vault Transit adapters, each phased behind a
    check of its SDK.

  Every signature uses the empty context; formats forze owns separate their domains inside the
  signed message. The JWS-specific `SignerPort` stays unchanged as the identity plane's adapter,
  and HMAC stays a MAC. New contract names are proposals; no existing contract changes. Not
  covered: JWS and JWK for ML-DSA (RFC 0109), KEM and recipient encryption (RFC 0106), what to sign
  (RFC 0113 archives, RFC 0114 audit checkpoints), key provisioning in a provider, and
  cross-domain message signing beyond a demand-gated sketch (§5.11).
- **Related:**
  - the JWS seam: [`signing.py`](../src/forze_identity/authn/services/signing.py) (`SignerPort`
    :29, `Hs256Signer` :86, `LocalAsymmetricSigner` :114, `jwks_document` :154),
    [`configs.py`](../src/forze_identity/authn/execution/deps/configs.py) (`access_token_signer`
    and `access_token_verifiers` :54–63);
  - [`jwt_signer.py`](../src/forze_vault/adapters/jwt_signer.py) (`VaultTransitSigner` :51,
    `_SUPPORTED_ALGORITHMS` :44) and [`port.py`](../src/forze_vault/kernel/client/port.py)
    (`transit_sign` :97);
  - core crypto contracts: [`ports.py`](../src/forze/application/contracts/crypto/ports.py)
    (`KeyManagementPort` :14, `SyncKeyManagementPort` :79, `LockableKeyManagementPort` :118) and
    [`deps.py`](../src/forze/application/contracts/crypto/deps.py);
  - local custody: [`key_file.py`](../src/forze_kms/local/key_file.py) (`PassphraseKeyFile` :173,
    floor :56, ceiling :60, `_refuse_unsafe` :107, `_land` :423) and
    [`key_management.py`](../src/forze_kms/local/adapters/key_management.py)
    (`LockableKeyManagement` :323, `on_lock` :444);
  - the CPU seam [`cpu.py`](../src/forze/base/primitives/cpu.py) (`run_cpu` :806);
  - the layering contracts in [`pyproject.toml`](../pyproject.toml) (:1042–1166);
  - [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
    (suite ids, `KeyIdentity`, evidence), [RFC 0101](0101-native-ml-kem-and-ml-dsa-primitives-and-the-cryptography-floor.md)
    (native ML-DSA and the floor), [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md)
    (anti-rollback floor), [RFC 0109](0109-post-quantum-tokens-in-the-identity-plane.md) (ML-DSA
    JWS), [RFC 0113](0113-signed-portability-manifests.md),
    [RFC 0114](0114-audit-checkpoints-merkle-batches-with-external-anchors.md);
  - FIPS 204 and FIPS 205 (final, 2024-08-13), RFC 9964 (Standards Track, May 2026).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), documents F4
  §F-07 and the "Cross-provider" gate, F1 "Proposed core contracts" (signing), "Entropy, hashes,
  local key custody" (private-key custody) and "Native providers" (cloud signing bullets), F3 §1
  and the signed-message lines of F3 §3, adopted with RFCs 0098–0116.

---

## 1. Summary

Forze can sign one thing today: a JWT, through a JWS-shaped `SignerPort` in the identity plane.
Archives, audit checkpoints and trust records need detached signatures over bytes forze defines,
and some of them must be post-quantum. This RFC adds that capability to core contracts:

```python
signers = (LocalSigner.unlocked(key_file, passphrase, key_id="archive-2026-12"),)  # fzsig1/ml-dsa-65
keyset = Keyset.static(trust_domain="portability", policy=SignaturePolicy.one("ml-dsa"),
                       entries=(KeysetEntry.from_spki(spki_der, key=..., custody="software"),))

sigs = await sign_payload(signers, keyset=keyset, domain="forze.portability.manifest/v3",
                          payload=manifest_bytes)
await SignatureVerifier(keyset=keyset).verify(domain="forze.portability.manifest/v3",
                                              payload=manifest_bytes, signatures=sigs)
```

A signature names its suite and an immutable key version. The verifier ignores what the
signature claims about trust: the keys and the policy come from its own keyset, provisioned out
of band. A policy of two families requires one valid signature from each, from distinct keys.
Keysets carry an epoch. From P2 they arrive as signed records chained to the previous epoch, and
a root key only changes through deployment configuration. Native operations run off the event
loop under a concurrency cap, and lengths are checked against the suite before any native call.

## 2. Motivation

- **Nothing in core can sign.** A grep of `contracts/crypto` and `base/crypto` for sign, verify or
  signature finds nothing. `forze_kms` has no sign operation. The only signing client call is
  Vault's `transit_sign` ([`port.py`](../src/forze_vault/kernel/client/port.py) :97), reached only
  through the JWT signer.
- **The one signing port is JWS.** `SignerPort.sign` returns "the raw JWS signature for
  `base64url(header).base64url(payload)`", its `algorithm` is a JWS header value, and it publishes
  a JWK ([`signing.py`](../src/forze_identity/authn/services/signing.py) :29–60). It lives in
  `forze_identity`, which nothing may import (`pyproject.toml` :1123–1128), so a core archive or
  audit feature cannot use it, and should not want JOSE framing for its own bytes. Its
  implementations are classical only (§3).
- **Durable artifacts need more than one key's word.** A portability archive or an audit
  checkpoint is verified years later, possibly after a key is compromised or a lattice assumption
  weakens. That calls for signatures from independent families under separate custody, ANDed, and
  for a verifier whose policy cannot be lowered by whoever edits the artifact.
- **The locked dependencies can already do it.** The locked cryptography 50.0.2 signs and
  verifies ML-DSA-44/65/87, has `sign_mu`/`verify_mu` (since 49.0.0) and the incremental
  `MLDSAMuHasher` (since 50.0.0). AWS KMS and GCP Cloud KMS sign ML-DSA, and the locked SDKs reach
  them (see §3).

## 3. Current state

- **`SignerPort`** has `algorithm`, `kid`, `sign(signing_input)`, `verification_key()` and
  `public_jwk()` ([`signing.py`](../src/forze_identity/authn/services/signing.py) :29–60).
  `Hs256Signer` is HMAC-SHA256 under a ≥32-byte secret with `kid=None` (:84–106).
  `LocalAsymmetricSigner` holds an in-process key and signs through PyJWT's algorithm classes
  (:112–148). `jwks_document` builds the JWKS the FastAPI route serves (:154–162). The access-token
  service takes `access_token_signer` and `access_token_verifiers`, the latter selected by token
  `kid` ([`configs.py`](../src/forze_identity/authn/execution/deps/configs.py) :54–63).
- **`VaultTransitSigner`** validates its algorithm at construction, pins signing to the key
  version whose public key it holds, and caches the public key with a TTL or forever when pinned
  ([`jwt_signer.py`](../src/forze_vault/adapters/jwt_signer.py) :94–103; pinning :150–153; the
  cache :67, :108–146). The client
  sends `hash_input` to hvac's `sign_data` and returns the raw signature after stripping
  `vault:vN:` ([`client.py`](../src/forze_vault/kernel/client/client.py) :540–610).
- **`KeyManagementPort` is two methods by design.** Its docstring explains why rotate, list and
  rewrap are absent, and `SyncKeyManagementPort` is "not for a networked key backend"
  ([`ports.py`](../src/forze/application/contracts/crypto/ports.py) :14–111).
  `LockableKeyManagementPort.on_lock` (:118) is how a local backend drops its keys and how the
  keyring purges.
- **Local custody is symmetric only.** `PassphraseKeyFile` (FZKF v1) seals a map of 32-byte master
  keys under Argon2id and AES-256-GCM, with the whole header as associated data, a KDF floor and
  ceiling checked before deriving, a 64 KiB cap, refusal of non-regular, foreign-owned or
  group/other-writable files, and atomic replacement
  ([`key_file.py`](../src/forze_kms/local/key_file.py) :1–21, :43–60, :107–131, :423–463).
- **A CPU seam exists.** `run_cpu` runs a callable on the bound bounded executor, honours the
  invocation deadline and copies context ([`cpu.py`](../src/forze/base/primitives/cpu.py) :806).
  Passwords already hash under a concurrency cap of their own (`PasswordConfig.hashing_concurrency`,
  [`password.py`](../src/forze_identity/authn/services/password.py) :24).
- **Layering.** `forze.application` is layered hooks > execution > integrations > contracts, core
  must not import `forze_kits`, nothing imports `forze_identity`, and integration packages are
  importable only by `forze_cli` (`pyproject.toml` :1047–1166). `VaultTransitSigner` already
  implements `SignerPort` structurally, without importing it.

### The package's claims, checked

| Claim | Verdict |
| --- | --- |
| `SignerPort` is JWS-specific, with HS256 and RSA/EC/EdDSA adapters (F3 §1) | Correct (`signing.py` :29–148). |
| The Vault signer supports only RS256, ES256 and EdDSA (F3 §1) | Correct (`jwt_signer.py` :44, refused at :94–99). |
| A signing API must separate message mode from external mu (F1) | Supported upstream: pyca `sign_mu`/`verify_mu` (≥49.0.0) and `MLDSAMuHasher` (≥50.0.0), AWS `MessageType=EXTERNAL_MU`, GCP `*_EXTERNAL_MU` key algorithms. pyca has no HashML-DSA, and RFC 9964 excludes it. A `sign_mu` signature verifies through ordinary `verify` (probed). |
| "Candidate floor >=48" (F1) | **Partial.** 48 is the minimum for ML-DSA on the wheels; this RFC's external-mu operation needs ≥49 and the incremental hasher ≥50. The lock (50.0.2) meets both; the declared floor (`>=44.0.1`) does not. The floor is RFC 0101's decision. |
| ML-DSA-87 and SLH-DSA-SHA2-256s for diverse roots (00 §3, F3 §1) | **Partial (feasibility).** pyca 50 and 51 have no SLH-DSA. GCP offers SLH-DSA-SHA2-128s only, AWS none. SLH-DSA-SHA2-256s is reachable through Vault Enterprise or PyCryptodome ≥4.6.0 (probed: 29 792-byte signature, 0.27 s to sign, 1.9 ms to verify). |
| AWS: add adapters only after SDK methods and raw versus external-mu modes are verified (F1) | Correct. `ML_DSA_44/65/87`, signing algorithm `ML_DSA_SHAKE_256`, `MessageType` `RAW` (≤4096 B) or `EXTERNAL_MU` (exactly 64 B); the locked botocore 1.40.61 has the key specs and `EXTERNAL_MU`. Whether RAW uses the empty context is undocumented. |
| GCP GA in July 2026 for ML-DSA and SLH-DSA (F1) | Correct (blog of 2026-07-29), with limits: SOFTWARE protection level only, SLH-DSA-SHA2-128s only. The locked google-cloud-kms 3.19.0 exposes every algorithm. |
| Vault Transit: verify edition and key types (F1) | `ml-dsa`, `slh-dsa` (twelve sets including SHA2-256s) and `hybrid` are **Enterprise only**. The locked hvac 2.4.0 refuses those types in `create_key` client-side; `sign_data` does not check the key type. Which Vault release introduced them is unverified. |
| Yandex: "PQ support unknown" (F1) | **Resolved:** none. The latest SDK's KMS protos list no PQ algorithm. |
| Signature sizes 3309, 4627 and 29 792 bytes (F3 §1) | Correct (probed). |
| JOSE/COSE sign exact protocol bytes, with no forze context (F1, F3) | Correct: RFC 9964 §5, "the ctx parameter MUST be the empty string"; fido2 verifies COSE ML-DSA with an empty context. |
| Webhooks: "retain established HMAC" (F3 §3) | **Wrong premise.** Forze signs no webhook. Outbound webhooks go through the `NotificationSenders.send_webhook` port unsigned ([`senders.py`](../src/forze_kits/integrations/notify/senders.py) :32); inbound, only provider protocols exist (the Telegram widget and the Inngest SDK). |
| Cross-domain event or command signing (F3 §3) | Correct that none exists: no signature in the outbox, inbox, queue or stream contracts. |

## 4. Goals / Non-goals

**Goals**

- One asynchronous signing contract and one verification contract in core, usable by any plane,
  with no import of identity, JOSE or a cloud SDK.
- Message mode and external mu as two typed operations. A caller cannot hand a digest of its own
  choosing to a message-mode signer as if it were the message.
- A signature that says which suite and which immutable key version made it, and a verifier that
  takes neither its keys nor its policy from the signature.
- Policies that AND independent families over distinct keys, so stripping one signature or adding
  a weaker one never satisfies them.
- Keysets with epochs that refuse rollback, chained so a verifier can check an old artifact
  against the keyset state at a trusted time, never at the epoch the artifact claims.
- Bounded work: exact lengths before native calls, and a cap on concurrent CPU-heavy operations.
- Local custody that never writes a private key in the clear and never shares a file or a
  passphrase with symmetric master keys by default.
- Cloud adapters only where a provider and the locked SDK actually offer the algorithm.

**Non-goals**

- **Not a JWT change.** `SignerPort`, `Hs256Signer`, `LocalAsymmetricSigner`, `VaultTransitSigner`
  and the JWKS route are unchanged; ML-DSA JWS is RFC 0109's.
- **Not a MAC.** HMAC is a shared-key MAC that any verifier can also forge. It stays on its own
  interfaces; the general port refuses symmetric suites.
- **Not a custom primitive or combiner.** No hybrid suite identifier. A classical-plus-PQ policy is
  an AND of two standard suites.
- **Not key lifecycle in providers.** Creating, rotating and destroying signing keys in AWS, GCP or
  Vault stays the operator's. Forze reads public keys and signs.
- **Not "FIPS validated".** An adapter implements FIPS 204 or FIPS 205. Module validation is a
  property of the provider, reported as its claim, never inferred.

## 5. Design

### 5.1 Where it lives

| Piece | Module (proposed) | Why there |
| --- | --- | --- |
| Signed-message framing, per-suite length table | `forze.base.crypto` (beside `envelope.py`) | Pure wire format; base imports only the native library |
| `Signature`, `ExternalMu`, `VerificationKey`, `KeysetEntry`, `Keyset`, `SignaturePolicy`, the three ports | `forze.application.contracts.crypto.signing` | Contracts import base only; every plane and integration package can depend on them |
| `SignatureVerifier`, `sign_payload`, `PyCaVerifier`, `TrustRoot` (P2) | `forze.application.integrations.crypto.signing` | Enforcement over contracts, beside `Keyring`; pure computation on `cryptography`, a core dependency |
| `LocalSigner`, the signing key file | `forze_kms.local` | Custody of private keys belongs beside the local KMS and its key file |
| `AwsKmsSigner`, `GcpKmsSigner`, `VaultTransitDigitalSigner` (P3) | `forze_kms.aws`, `forze_kms.gcp`, `forze_vault` | Beside each provider's client; they implement core ports and import nothing else |

No dep key in P1. Consumers take signers and a verifier as arguments, as the portability plane
takes an `ArchiveSealer` today. A dep key arrives with the first consumer resolved through the
registry, and with it a `[tool.conformance_manifest.planes.signing]` entry and a row in
`contracts.md`.

The direction holds: `forze_identity` may build a `SignerPort` over a `DigitalSigningPort` (RFC
0109's choice); core never imports identity; `forze_kms` and `forze_vault` implement core ports and
never import `forze_identity` or `forze_kits`.

### 5.2 Suites and the signature

RFC 0100 owns the suite catalogue. This RFC proposes the signature suites forze-owned formats use.
Each id names the whole construction: the primitive and parameter set, pure mode, the empty
context, the framing of §5.4 and raw signature bytes.

| Suite (proposed) | Primitive | Signature | Public key | Providers |
| --- | --- | --- | --- | --- |
| `fzsig1/ml-dsa-65` | FIPS 204 ML-DSA-65 | 3309 B | 1952 B | local (pyca), AWS, GCP, Vault Ent. |
| `fzsig1/ml-dsa-87` | FIPS 204 ML-DSA-87 | 4627 B | 2592 B | local (pyca), AWS, GCP, Vault Ent. |
| `fzsig1/slh-dsa-sha2-128s` | FIPS 205 SLH-DSA-SHA2-128s, pure | 7856 B | 32 B | GCP, Vault Ent., local via PyCryptodome (P4) |
| `fzsig1/slh-dsa-sha2-256s` | FIPS 205 SLH-DSA-SHA2-256s, pure | 29 792 B | 64 B | Vault Ent., local via PyCryptodome (P4) |
| `fzsig1/ed25519` | Ed25519 | 64 B | 32 B | local (pyca); Vault |

Ed25519 is there so a COMPATIBLE policy can sign today, and so a policy can AND a classical
signature with a PQ one. It never satisfies a requirement for a PQ family. NIST categories 3 and 5
are parameter choices, not guarantees against unknown cryptanalysis.

```python
@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class Signature:
    suite: str            # a signature suite id; it fixes encoding and length
    provider: str         # the key's provider namespace (RFC 0100 KeyIdentity.provider)
    key_id: str           # the key's id in that namespace
    key_version: str      # immutable version; never an alias
    value: bytes = attrs.field(repr=False)
```

`provider`, `key_id` and `key_version` name the key's RFC 0100 `KeyIdentity`. They are a lookup
hint into the verifier's keyset and nothing more: they are not signed, and the entry's public key
is what verifies. A keyset refuses at construction two entries with one `(provider, key_id,
key_version)` and two entries with one public key, so a signature resolves to at most one entry
whatever its hint says. A local
key's id is the lowercase hex SHA-256 of `suite ‖ 0x00 ‖ raw public key`, full length, never a
display-length fingerprint. A provider's key id stays its own opaque identifier. Signatures are
stored as bytes where the store allows, and as unpadded base64url in JSON.

### 5.3 The ports: message mode and external mu

```python
class DigitalSigningPort(Protocol):
    @property
    def key(self) -> KeyIdentity: ...                 # RFC 0100; purpose "signature", immutable version
    @property
    def suite(self) -> str: ...
    @property
    def max_message_bytes(self) -> int | None: ...    # None: unbounded; AWS RAW: 4096
    def sign(self, message: bytes) -> Awaitable[Signature]: ...

class ExternalMuSigningPort(DigitalSigningPort, Protocol):
    def sign_mu(self, mu: ExternalMu) -> Awaitable[Signature]: ...

class DigitalVerificationPort(Protocol):
    def supports(self, suite: str) -> bool: ...
    def verify(self, message: bytes, signature: Signature, *, key: VerificationKey) -> Awaitable[None]: ...

@final
@attrs.define(frozen=True, slots=True, init=False)
class ExternalMu:
    value: bytes        # 64 bytes; built only by mu_for(key, message) or MuHasher(key)
```

- **A signer is pinned to one immutable key version.** An adapter may accept an alias in its
  configuration, resolves it once at startup and signs with that version until restart. Rotation
  is a new signer plus a keyset that already lists the new key.
- **External mu is a separate protocol**, as `SyncKeyManagementPort` and
  `LockableKeyManagementPort` are, implemented only by signers whose key can do it. `ExternalMu`
  has no public constructor (`init=False`): `mu_for(key, message)` and the incremental
  `MuHasher(key)` are its only builders. They compute FIPS 204's
  `SHAKE256(SHAKE256(pk, 64) ‖ 0x00 ‖ 0x00 ‖ M, 64)` with the empty context, over pyca's
  `MLDSAMuHasher`. A SHA-256 digest cannot become an `ExternalMu` through the public API. There is
  no `prehashed` flag and no HashML-DSA.
- **What the type guards.** It stops a caller handing a digest to `sign_mu` by mistake, the hole
  the package names. It is not a boundary against code that reaches past the public API, which
  Python cannot stop, or against code that holds a signer, which can already sign any bytes
  through `sign`.
- **`sign_payload` picks the mode.** It frames the payload (§5.4) and calls `sign` when the
  message fits `max_message_bytes`. Otherwise, for an `ExternalMuSigningPort`, it computes mu
  locally from the signer's public key in the keyset and calls `sign_mu`. A signer that can do
  neither is refused with `configuration`. Both modes produce the same signature format, which a
  verifier checks with ordinary `verify`; verification has no mu mode in P1.
- **All signers or none.** `sign_payload(signers, ...)` runs every signer and returns a signature
  set only when all succeed. It never writes a partial set.
- **Sign then verify.** `sign_payload` verifies each fresh signature against the keyset entry for
  its key before returning it. For ML-DSA that costs about one verification; it catches a provider
  answering with a different key, version or algorithm, and a key missing from the keyset. Before
  signing, it refuses a signer whose entry is not `active` or is outside its `not_before` /
  `not_after` window (§5.6, Time).
- **No synchronous port.** Signing is never on a sync fast path. A local signer runs native code
  through `run_cpu` under the cap of §5.7.

### 5.4 Contexts and the signed message

Every signature in every suite uses the **empty** FIPS 204/205 context. There is no context
parameter on any port. RFC 9964 requires the empty context for JOSE and COSE. AWS documents no
context for RAW mode. An empty context everywhere means any conforming implementation can check
any forze signature.

Formats forze owns separate their domains inside the message instead:

```text
message = "FZSG" | 0x01 | u8 len(domain) | domain (ASCII, 1–255 B) | payload
```

`signed_message(domain, payload)` builds it, and `SignatureVerifier.verify` rebuilds it, so a
caller never signs or verifies an unframed payload. Domains are versioned names:
`forze.portability.manifest/v3`, `forze.audit.checkpoint/v1`, `forze.keyset.record/v1`. A
checkpoint signature therefore never verifies as a manifest signature.

Standard protocols keep their own signing input. A JWS signs `base64url(header).base64url(payload)`
exactly, and a COSE structure its `Sig_structure`. Neither is wrapped in this framing, and RFC
0109's JWS signer calls `sign` with the JWS input, not `sign_payload`.

**A signed document is stored as the bytes that were signed.** A verifier checks those bytes and
then parses them. It never re-serializes a parsed object to check a signature, so no canonical
JSON is needed for documents. The parser refuses duplicate members and unknown fields, so two
parsers cannot read different documents out of one set of signed bytes.

### 5.5 Verification: trusted keys, policy, AND

```python
@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class VerificationKey:
    key: KeyIdentity
    suite: str
    public_key: bytes            # raw encoding as the suite defines; SPKI accepted at construction

@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class KeysetEntry:
    key: VerificationKey
    status: Literal["active", "verify_only", "revoked"]
    custody: str                 # "software", "hsm", "remote-software", … (a label, checked for distinctness;
                                 # mapped to RFC 0100's KeyCustody in evidence, below)
    not_before: datetime | None = None
    not_after: datetime | None = None

@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class SignatureRequirement:
    family: Literal["ml-dsa", "slh-dsa", "ed25519"]
    suites: frozenset[str]       # permitted suites within the family

@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class SignaturePolicy:
    requirements: tuple[SignatureRequirement, ...]   # ANDed; non-empty; families distinct
    distinct_custody: bool = False

@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class Keyset:
    trust_domain: str            # "portability", "audit", …
    epoch: int                   # monotonic; a static configuration keyset is epoch 0
    policy: SignaturePolicy
    entries: tuple[KeysetEntry, ...]
```

`SignatureVerifier(keyset, verifiers=(PyCaVerifier(),), max_concurrent=4)` checks a signature set
over `signed_message(domain, payload)`:

1. **Bounds first.** The set holds at most `len(policy.requirements)` signatures. Each `value` has
   exactly its suite's length, decoded only after its encoded length was checked.
2. **Every signature must resolve.** Its `(provider, key_id, key_version)` names an entry in the
   keyset, matched against the entry's `KeyIdentity`. The signature's `suite` equals the entry's,
   so no signature can substitute an algorithm. The entry is not `revoked`, its `not_before` has
   passed by the verifier's clock (an entry past `not_after` verifies as `verify_only`, §5.6), and
   some `DigitalVerificationPort` supports the suite. A signature that does not resolve fails the
   whole set: no unknown or extra signatures.
3. **Every signature must verify.** Natively, off the event loop.
4. **The policy must be met.** Each requirement is met by exactly one signature whose suite is in
   its set. Families are distinct by construction, so two signatures of one family never count
   twice, and keys are distinct. With `distinct_custody`, so are the entries' custody labels.

Any failure raises `core.crypto.signature_invalid` (§5.12). An artifact may *claim* the trust
domain and epoch it was signed under, and the claim is never trusted. The verifier refuses a
different trust domain, and an epoch above its own keyset's, which means its keyset is behind.
Otherwise it ignores the claim: verification uses the verifier's current keyset, a claim never
selects keys or weakens the policy, and a revoked key is refused whatever epoch the artifact
claims. §5.6 says when an older keyset may be used instead.

`KeysetEntry.status`: `active` keys may be used by signers and verify; `verify_only` keys verify
old artifacts after a rotation; `revoked` keys verify nothing, in every later epoch (§5.6). A
signature made under a key later found compromised is not rehabilitated by re-signing it. A
durable artifact keeps its value only through independent evidence of when it existed, such as
RFC 0114's external anchors.

`SignaturePolicy` refuses at construction an empty requirement list, two requirements of one
family, a suite listed under the wrong family, and a symmetric suite. A family exists so that
"ML-DSA-65 or ML-DSA-87" is one requirement, an allowlist, while "ML-DSA and SLH-DSA" is two,
ANDed. An any-of across families cannot be expressed.

**Custody in evidence.** `KeysetEntry.custody` stays a free label for `distinct_custody`. When a
signer or keyset reports [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md) `CryptoEvidence`, the label maps to 0100's
`KeyCustody`: `"software"` → `software`, `"remote-software"` → `remote`, `"hsm"` → `hardware`
(the provider's claim, as 0100 §5.6 requires); a synthetic signer reports `none` with
`synthetic=True`; any other label reports no custody, which reads
`unknown` wherever a minimum is set. A keyset whose policy ANDs families (the root keyset of §5.6)
is reported as one component with the combined `observed_properties` of its entries and the lowest
entry's custody, as 0100 §5.4 prescribes.

### 5.6 Keysets, epochs and signed records (P2)

P1 keysets are static: built from configuration, epoch 0, provisioned with the deployment. P2
adds records for keysets that change over the life of an artifact store, such as an audit log
that outlives its first signing key.

```text
KeysetRecord (JSON, stored as the signed bytes):
  format: "forze.keyset.record/v1"
  trust_domain, epoch (≥ 1), previous: SHA-384 of the previous record's bytes ("" at epoch 1)
  issued_at, expires_at (optional)
  policy, entries   (as §5.5)
signatures: detached, by the trust domain's root keyset under the root policy,
            over signed_message("forze.keyset.record/v1", record bytes)
```

`TrustRoot(root: Keyset, min_epoch)` accepts a record when:

- the root's policy is met;
- the trust domain matches;
- `epoch == current + 1` and `previous` equals the digest of the current record. A jump of more
  than one epoch must present every record in between;
- `issued_at` is later than the current record's and not ahead of the verifier's clock, so no
  record claims a transition time that has not happened yet (Historical verification, below,
  reads it);
- every field is known.

It refuses an epoch at or below its floor (`core.crypto.keyset_rollback`), except at a restart
(below). **Revocation is monotonic:** it also refuses a record that lists a key an accepted
record revoked as anything but `revoked`, so a key once revoked stays refused in every later
epoch.
- **Revoked entries carry forward.** Every record lists every key any earlier record revoked,
  still as `revoked`, and a record that drops one is refused like one that relists it as
  `active`. A verifier that bootstraps at a later record therefore holds every revocation
  without holding the record that made it, and a pinned older keyset or a historical walk is
  read against the current record's revoked set.

**Restart and bootstrap.** A verifier that holds no record yet, after a restart or on first
start, takes a record at exactly its floor epoch as current. Every condition above applies except
those that compare against a held record: the epoch step, the `previous` link, the `issued_at`
order and the revoked-entry checks. The record's own revoked set, which carries every earlier
revocation, becomes the verifier's. The floor still refuses any record below it, so an older
record cannot come back. Later records chain from this one under every rule above.

**Time.** Every check uses the verifier's own clock, never a time an artifact claims.

- `not_before` and `not_after` bound *issuance*. `sign_payload` refuses a signer whose keyset
  entry is not `active` or is outside its window by the local clock (§5.3). At verification, an
  entry before `not_before` verifies nothing, and an entry past `not_after` verifies as
  `verify_only`: an artifact's signing time is its own claim, so an expired key's old signatures
  and a backdated one look alike. Compromise is answered by revocation, not by expiry.
- A record's `expires_at` bounds how long a verifier may use it as its **current keyset**. A *new
  verification* is any verification under the current keyset; past `expires_at` every one is
  refused with `core.crypto.keyset_expired` until the next record is accepted.

**Historical verification.** By default an artifact, however old, verifies under the current
keyset. A rotated key stays listed as `verify_only`, so its artifacts keep verifying. An older
epoch's keys or policy apply only with the keyset state at a trusted time, never at the epoch the
artifact claims:

- an operator pins that older keyset for the verification, as configuration; or
- trusted time evidence, an RFC 0114 anchor receipt or an independent timestamp, shows the
  artifact existed before the next record's `issued_at`. The verifier then walks the root-signed
  chain to the record that was current at that time.

Neither route readmits a key revoked in the current record, which carries every earlier
revocation forward, and `expires_at` does not
apply to a superseded record used this way. Without either route, the artifact verifies under the
current keyset or not at all.

**The root never changes through a record.** A record signed by the root can change the keys and
policy of its trust domain, never the root. A new root is installed through deployment
configuration, out of band. A transition signed only by a root that may be compromised is not
recovery. The root keyset is expected to be offline and diverse, for example ML-DSA-87 AND
SLH-DSA-SHA2-256s under separate custody. Its records are rare, so SLH-DSA's signing cost does not
matter there.

**Where the floor lives.** The highest accepted epoch must survive restarts, or a rollback to an
old record succeeds after one. A deployment with RFC 0108's trusted floor store keeps each trust
domain's keyset epoch there. Until then `min_epoch` is deployment configuration. The keyset epoch
is per trust domain and distinct from RFC 0108's security epoch.

No unbounded fetching: forze never resolves keys from a URL named in an artifact. How records
travel (a file beside an archive, a config bundle, a storage route) is the deployment's choice.
They are verified the same way whatever the transport.

### 5.7 Bounds: sizes and CPU

- **Lengths.** Signature and public-key lengths are exact per suite (§5.2). They are checked before
  base64 decoding, using the encoded length, and before any native call. A set holds at most as
  many signatures as the policy has requirements. Each consumer caps its own payload: RFC 0113 caps
  the manifest, RFC 0114 the checkpoint.
- **CPU.** Every native sign and verify runs through `run_cpu` under an `asyncio.Semaphore` of
  `max_concurrent` (default 4), on the verifier and on the local signer, so a flood of invalid
  signatures holds at most that many workers and waits under the invocation's deadline beyond it.
  SLH-DSA-SHA2-256s takes about 0.27 s to sign in process, which is why it belongs to rare
  artifacts: checkpoints, archives and keyset records, never per row or per token.
- **Remote calls.** Cloud adapters have a bounded timeout, retry transport errors only (a repeated
  sign yields another valid signature), and sit behind the resilience breaker. A breaker or an
  outage fails the sign; it never falls back to another key, another suite or a local signer.

### 5.8 Local custody: the signing key file

`LocalSigner` holds a private key in process, through RFC 0101's native wrappers, and implements
both signing protocols for ML-DSA. A new key comes from
`MLDSA65PrivateKey.from_seed_bytes(secure_random_bytes(32))`, so key generation goes through the
`SecretEntropy` seam the determinism guard watches, not around it. `lock()` is synchronous and
drops the key, so it can be passed to `LockableKeyManagement.on_lock`. A locked signer raises
`core.crypto.locked`, the code an unlock screen already keys on. Fencing reuses
[RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md) §5.4's
generation rule: `lock()` bumps the signer's generation, a sign already running completes for its
caller, and no sign that starts after the bump sees the key.

Private keys are kept in a key file **separate from the KMS master-key file**, so a signing key
and a key-encryption key never share a file or a passphrase by default. The file's format is row
11's open question:

- **A typed FZKF version 2**: `magic "FZKF" | version 2 | purpose | kdf | params | salt |
  nonce | AES-256-GCM(entries)`, each entry `suite | key id | version | private key`. ML-DSA keys
  are stored as their 32-byte seed. It reuses v1's Argon2id floor and ceiling, header-as-AAD, size
  cap, unsafe-file refusal and atomic replacement. A v1 reader refuses version 2 by its version
  byte, which fails closed.
  - `purpose` is a closed RFC 0100 `CryptoPurpose` value. v2 admits `signature` (this RFC's keys)
    and `kem` ([RFC 0106](0106-public-key-recipient-encryption.md)'s recipient keys, stored as
    their 64-byte ML-KEM seed); any other value is refused.
  - A reader refuses a file whose purpose differs from the port it is loaded into, so a KEM key
    never loads into a signer and a signing key never into an opener. The header is AAD, so the
    purpose cannot be swapped without failing the open.
- **Encrypted PKCS#8**, one file per key. Interoperable with other tools, but the locked
  cryptography 50.0.2 writes it as PBES2 with PBKDF2-HMAC-SHA256 and AES-256-CBC (probed
  2026-12-05), so FZKF's Argon2id floor cannot apply.

Either way: no private key in a domain model, a document or a log; `repr=False` on every holder;
and no promise that Python zeroes memory. Seeds held in a `bytearray` are overwritten on lock, but
the expanded key inside the native object is not reachable. A posture that requires remote or
hardware custody refuses a local signer through RFC 0100's evidence, where the signer reports
`custody="software"`.

### 5.9 Provider adapters (P3, one at a time)

Each adapter lands only after a spike against the locked SDK confirms the calls, the modes and the
wire format, and with a scheduled cross-provider leg (§6). Every adapter:

- validates its suite and key type at construction;
- checks that each response names the pinned key version and expected algorithm and has the
  suite's exact length;
- reports its custody honestly to RFC 0100's evidence model;
- reaches its provider over an outbound leg that
  [RFC 0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md)'s transport rule covers,
  like every other KMS leg.

| Provider | Suites | Modes | Notes |
| --- | --- | --- | --- |
| AWS KMS (`forze_kms.aws`) | ml-dsa-65, ml-dsa-87 | `Sign` with `ML_DSA_SHAKE_256`; `RAW` up to 4096 B, else `EXTERNAL_MU` | Locked botocore 1.40.61 has the key specs and `EXTERNAL_MU`. Custody `hsm`; any validation status is reported as the provider's own claim, never inferred by forze. The RAW context must be confirmed empty first (§10). |
| GCP Cloud KMS (`forze_kms.gcp`) | ml-dsa-65, ml-dsa-87, slh-dsa-sha2-128s | `AsymmetricSign`; external mu only on a key created with a `*_EXTERNAL_MU` algorithm | SOFTWARE protection level only, so custody `remote-software`, never `hsm`. |
| Vault Transit (`forze_vault`) | ml-dsa-65, ml-dsa-87, slh-dsa-sha2-128s, slh-dsa-sha2-256s, ed25519 | `sign_data` (hvac does not check the key type) | Enterprise only for the PQ types. Forze creates no PQ key: hvac 2.4.0's `create_key` allowlist excludes them, and provisioning is the operator's. The output format is confirmed in the spike. |
| Yandex Cloud KMS | none | none | No PQ algorithm in the latest SDK. Not built. |

The verifying side never calls a provider. It holds the public key in its keyset, so verification
is local, offline and costs no KMS quota. Adapters live beside the existing symmetric ones. The
two-method `KeyManagementPort` and tenant provisioning are untouched. Listing or rotating
asymmetric keys in a provider is not added (§8).

### 5.10 The JWS seam

`SignerPort` keeps its signature and every implementation. RFC 0109 decides whether its ML-DSA
JWS signer wraps a `DigitalSigningPort` (calling `sign` on the exact JWS input) or calls pyca
directly. This RFC only guarantees that the wrap is possible: `sign(message)` signs exactly the
given bytes with the empty context, and `DigitalSigningPort` carries no JOSE notion. `Hs256Signer`
is not a `DigitalSigningPort`, and the general port refuses symmetric suites, because a MAC proves
only that some holder of the shared key produced the tag.

### 5.11 Signed messages (demand-gated)

A cross-domain event or command can be signed with the same contracts when a deployment needs a
consumer to verify a producer without trusting the broker:

```text
signed_message("forze.message/v1", canonical {message id, topic, tenant, producer,
                                              schema, payload digest (SHA-384), issued_at,
                                              expires_at, sequence})
```

The signature rides in a transport header. The consumer verifies it against the producer's
keyset before decoding, and refuses an expired one. Replay and dedup stay the inbox's job; a
signature does not replace them. A shared HMAC key would let the broker or any consumer mint
messages, so where the deployment needs producers identified independently, only a signature
gives that. Not built until a deployment asks. Webhook signing waits for a peer that verifies a
forze signature; there is no forze webhook HMAC to keep (§3).

### 5.12 Errors

| Code (proposed) | Kind | When |
| --- | --- | --- |
| `core.crypto.signature_invalid` | `authentication` | Any verification failure: unresolved key, suite mismatch, wrong length, bad signature, revoked or not-yet-valid entry, policy unmet. One code at a network boundary; the reason goes to the log and to offline tools. |
| `core.crypto.keyset_rollback` | `precondition` | A keyset record at or below the accepted epoch (except the one at the floor that a verifier holding no record takes as current), a broken `previous` link, or an `issued_at` ahead of the verifier's clock or not after the current record's |
| `core.crypto.keyset_expired` | `precondition` | A record past `expires_at` used for a new verification |
| `core.crypto.unknown_suite`, `core.crypto.policy_denied` | (RFC 0100) | A suite outside the catalogue; a signer or policy the deployment's crypto policy forbids |
| `core.crypto.locked` | `unavailable` (existing) | A locked local signer |

A remote signer that fails raises `infrastructure`. A signer misconfigured against its key raises
`configuration` at construction.

### Alternatives considered

- **Add `sign`/`verify` to `KeyManagementPort`.** One port for the KMS packages. But the port is
  two methods on purpose (`ports.py` :14–72), most backends that implement it cannot sign PQ
  (Yandex, the local KMS today), and the package asks for segregated ports. Every backend would
  grow stubs that raise.
- **Generalize `SignerPort`.** It already abstracts custody. But it is JWS by contract (`algorithm`
  is a header value, `public_jwk` a JOSE object), and it lives where core cannot import it. Moving
  it would drag JOSE into archives and audit.
- **FIPS 204 context strings for domain separation.** Native to the primitive. But JOSE forbids a
  context, AWS documents none, and a signature checkable only by implementations that support
  contexts is a portability loss. The framing in §5.4 separates domains in every implementation.
- **A `prehashed: bool` on `sign`.** Short. It is exactly the hole the package warns about: a
  caller passes a SHA-256 digest as the message. A typed `ExternalMu` built only from the public
  key and the message closes it.
- **COSE_Sign or JWS JSON general serialization** for multi-signature. They are standards, but no
  library in the dependency set produces either with ML-DSA or SLH-DSA (PyJWT has no ML-DSA at
  all; fido2 parses COSE keys, not `COSE_Sign`). A detached signature list over framed bytes is
  what F3 names as the fallback. Interop is row 20.
- **A hybrid suite id** (`ml-dsa-65+ed25519`). One signature object. F3 rules out custom hybrid
  identifiers, and an AND policy over two standard suites gives the same property with nothing to
  specify.
- **Signers that follow an alias.** Rotation without a restart. But a signer could then sign under
  a version that verifiers do not list yet. Pinning matches `VaultTransitSigner`'s rule, which
  signs only with the version whose public key it holds.

## 6. Tests

Mapped to the package's F4 gates where one applies.

- **Primitive KAT** (with RFC 0101): suite-level vectors (framed message, empty context, exact
  lengths) for ML-DSA-65/87 and Ed25519. A `sign_mu` signature verifies through ordinary `verify`.
  `ExternalMu(value=...)` raises, since the type has no public constructor; `mu_for` yields 64
  bytes and equals the FIPS 204 computation.
- **Unit, policy:**
  - one family required and present → verified;
  - two families required, one stripped → refused;
  - two signatures of one family under a two-family policy → refused;
  - an extra signature from an unknown key → refused;
  - suite in the signature differs from the entry's → refused;
  - revoked or out-of-window entry → refused;
  - `distinct_custody` with equal labels → refused;
  - a policy naming one family twice, an empty policy, a symmetric suite → refused at construction.
- **Unit, framing:** a signature for one domain fails as another; a payload verified unframed fails.
- **Tenant and purpose:** the same key id and version under another provider namespace does not
  resolve; a keyset that lists one public key under two entries, or one identity twice, is
  refused at construction; a keyset of another trust domain does not verify the artifact.
- **Downgrade:** stripping the PQ signature, a different claimed trust domain, a claimed epoch
  above the verifier's, and swapping the suite field are each refused. A claimed lower epoch
  selects no older key or policy. A remote sign that times out never falls back.
- **Parsing/fuzz:** keyset records and signature sets with duplicate members, unknown fields,
  oversize or truncated base64, and wrong lengths are refused before any native call or large
  allocation.
- **P2, chain:** epoch rollback, a broken `previous` link, a skipped epoch without its intermediate
  records, a record trying to change the root, a record that readmits a revoked key, a record
  that drops a revoked entry, and an expired record for a new verification are each refused. A
  verifier bootstrapped at epoch 3 refuses a key revoked at epoch 2 under a pinned epoch-1
  keyset. A record whose `issued_at` is ahead of the verifier's clock, or not after its
  predecessor's, is refused. After a restart with the floor at 3, the epoch-3 record is taken as
  current, an epoch-2 record is refused, and an epoch-4 record then chains from it. After
  rotation to epoch 3:
  - an epoch-1 artifact whose key is still `verify_only` verifies under the current keyset;
  - a fresh forgery by a key revoked at epoch 2 that claims epoch 1 is refused, with and without
    a pinned epoch-1 keyset;
  - an artifact that needs epoch 1's policy verifies only with a pinned epoch-1 keyset or an
    anchor receipt dated before epoch 2's `issued_at`, never on its claim alone.
- **Time:** `sign_payload` refuses a key before `not_before` or past `not_after`; an entry past
  `not_after` still verifies an old signature; a record past `expires_at` refuses new
  verifications. Every check reads an injected clock, never a time from the artifact.
- **Load:** a flood of invalid ML-DSA and SLH-DSA signatures never runs more than `max_concurrent`
  native verifications at once, observed with an instrumented executor; the rest wait or hit the
  deadline.
- **Perf** (`-m perf`): local sign and verify per suite, and each adapter's sign latency in its
  scheduled leg, so `max_concurrent` and the remote timeouts are set from measurements.
- **Local custody:**
  - the key file round-trips;
  - a v1 reader refuses v2;
  - an edited header fails like a wrong passphrase;
  - unsafe files are refused;
  - a locked signer raises `core.crypto.locked`, and a sign started after `lock()` never sees the
    key;
  - key generation draws through `secure_random_bytes`, so the determinism guard sees it.
- **Cross-provider** (P3, one leg per adapter): real credentials in isolated scheduled jobs with
  markers like the existing `yc_kms`, skipped unless their variables are set.
  - AWS RAW and `EXTERNAL_MU` signatures, GCP ML-DSA and SLH-DSA-128s, and Vault Enterprise
    signatures are each verified by pyca (by PyCryptodome for SLH-DSA).
  - A mismatched key version or key usage is refused.
  - **A skipped leg is reported as skipped, never as passed.**
- **Layering:** the existing import-linter contracts cover it: core never imports identity, and
  the KMS packages import no sibling.

DST is not involved. ML-DSA signing is hedged and randomized, so tests compare verification
outcomes, never signature bytes.

## 7. Docs

- A new page, `pages/docs/identity-tenancy-enc/signing.md`, covering:
  - the ports, suites and framing;
  - the policy rule, with its rationale in one line: **two families means one signature from each,
    never either**;
  - keysets and epochs, the root-is-out-of-band rule, and why an artifact's claimed epoch
    selects nothing;
  - the honest lines: SLH-DSA is for rare artifacts, a revoked key's signatures are void, and
    "implements FIPS 204" is not "FIPS validated".
- [KMS](../pages/docs/integrations/kms.md): per provider, which suites, which modes, and the
  custody each reports. **GCP PQ keys are software-protected**, and Yandex has no PQ signing.
- [Vault](../pages/docs/integrations/vault.md): PQ Transit keys are Enterprise only, and the
  operator creates them.
- [Authn](../pages/docs/integrations/authn.md): one sentence saying `SignerPort` is unchanged and
  where ML-DSA JWS lives (RFC 0109).
- [Errors](../pages/docs/reference/errors.md): the new codes.
- `CHANGELOG.md` per phase.

## 8. Out of scope

- **Key lifecycle in providers** (create, rotate, list, destroy asymmetric keys). The operator's;
  making every backend implement it is what F1 warns against. Reopened if a deployment needs forze
  to rotate signing keys itself.
- **A mu mode on the verification port** (`verify_mu`). Every forze verifier holds the whole
  message. Added when a streamed artifact too large to hold is verified in process.
- **HashML-DSA and HashSLH-DSA.** Not in pyca, excluded by RFC 9964 for JOSE, and external mu
  covers large messages for ML-DSA.
- **SLH-DSA in process before demand** (P4): PyCryptodome ≥4.6.0 would be a second native library
  on a 4.x line about seven weeks old. It comes in as an optional extra when a deployment needs a
  local SLH-DSA root.
- **Composite certificates and X.509 issuance.** No forze artifact needs a certificate.
- **A mock signer.** The local signer is pure computation. A synthetic signer, marked
  non-production in RFC 0100's evidence, comes with the first DST battery that needs byte-stable
  signatures.

## 9. Risks

- **Read as "signed means trusted".** A signature proves which key signed, not that the content is
  true or the signer authorized. The docs and RFCs 0113 and 0114 keep provenance apart from
  authorization.
- **A static keyset that never rotates.** P1 makes the easy path a configuration keyset at epoch 0.
  Mitigation: `not_after` on entries, and evidence that reports a keyset with no expiry.
- **A floor in configuration is a weak anti-rollback.** Whoever can edit the configuration can
  lower `min_epoch`. Proposed only as the interim until RFC 0108's trusted store exists, and stated
  in the docs.
- **Provider wire surprises.** RAW-mode context, Vault's output encoding and GCP's external-mu key
  shape are unverified (U4). Each adapter's spike settles them before code, and sign-then-verify
  catches a mismatch at runtime.
- **Custody labels are self-declared.** `distinct_custody` checks labels the keyset author wrote. It
  catches a misconfiguration, not a liar with keyset-signing power; the root policy is the control
  there.
- **SLH-DSA cost misjudged.** About 0.27 s per signature in process. The CPU cap keeps it off the
  loop; the docs keep it to rare artifacts.
- **Old artifacts after a policy tightens.** An artifact signed under an earlier, weaker policy
  fails under the current one unless an operator pins the older keyset or an anchor dates it
  (§5.6). That is the price of never trusting an artifact's claimed epoch. The docs say to anchor
  long-lived artifacts or re-create them from source.
- **An expired key still verifies.** Past `not_after` an entry is `verify_only`, so whoever holds
  an expired but unrevoked private key can backdate a signature. Mitigation: revoke a key that
  leaves custody, and use anchors where signing time matters.

## 10. Unresolved questions

- **Does AWS RAW-mode ML-DSA sign with the empty context?** Undocumented (U4). If it does not,
  AWS cannot produce `fzsig1/ml-dsa-*` signatures and its adapter is dropped. Settled by the P3
  spike with real credentials.
- **The key file format** (row 11), settled before P1's local signer: FZKF v2 or encrypted PKCS#8.
- **Whether forze-owned formats need a cross-language serialization** (COSE or JWS JSON) as well
  as the native one (row 20). An open choice in the package itself (00 §7), settled by the first
  consumer that verifies outside Python.
- **Who provides the SLH-DSA root** (row 21): Vault Enterprise, GCP's 128s, or PyCryptodome in
  process. The package leaves the choice to maintainers (00 §7) and warns against writing an SLH
  implementation to meet a milestone.
- **Free for implementation:** `max_concurrent`'s default, the encoded-length table, and whether
  `PyCaVerifier` is one class or one per family.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | Signing is new segregated ports in core contracts (`DigitalSigningPort`, `ExternalMuSigningPort`, `DigitalVerificationPort`), independent of `KeyManagementPort`, which stays two methods. Core contracts import base only and never identity, JOSE or a cloud SDK. Locked because every signed format in RFCs 0113, 0114 and 0109 builds on these contracts and their placement. |
| 2 | `LOCKED` | Every signature uses the empty FIPS 204/205 context and no port takes a context. Formats forze owns separate domains in the message: `"FZSG" \| 0x01 \| u8 len \| domain \| payload`. Standard protocols (JWS, COSE) sign their exact input, unframed. Locked because it is part of every forze signature's wire semantics; changing it invalidates every stored signature's meaning. |
| 3 | `ASSUMED` | External mu is a separate typed operation (`sign_mu(ExternalMu)`) on a separate protocol, and `ExternalMu` has no public constructor: only `mu_for` and `MuHasher` build it, from the public key and the message. No `prehashed` flag, no HashML-DSA. A digest of the caller's choosing never reaches a signer as a message representative through the public API; the type guards against mistakes, not against code that holds a signer and can sign any bytes through `sign`. |
| 4 | `LOCKED` | The verifier takes keys and policy only from its own keyset. A signature's provider, key id and version are a lookup hint, and its suite must equal the entry's. An artifact's claimed trust domain or epoch is never trusted: it can only be refused (another domain, an epoch above the keyset's), never used to select keys or lower the policy, and a revoked key is refused whatever epoch the artifact claims. Verification uses the current keyset; an older epoch's keys or policy apply only under an operator-pinned keyset or with trusted time evidence (§5.6). |
| 5 | `LOCKED` | A policy is an AND of requirements, one per distinct family, each met by exactly one signature from a distinct key. An any-of across families cannot be expressed, and unknown or extra signatures fail the set. Stripping or adding a signature never satisfies a policy that the full set would fail. |
| 6 | `ASSUMED` | `Signature(suite, provider, key_id, key_version, value)`, where the suite fixes encoding and length and the verifier resolves `(provider, key_id, key_version)`. A keyset holds each such triple, and each public key, at most once. A local key's id is the full lowercase hex SHA-256 of `suite ‖ 0x00 ‖ raw public key`; provider ids stay opaque. |
| 7 | `ASSUMED` | Suites (names proposed; RFC 0100's catalogue owns them): `fzsig1/ml-dsa-65` (default), `fzsig1/ml-dsa-87` (high), `fzsig1/slh-dsa-sha2-128s`, `fzsig1/slh-dsa-sha2-256s`, `fzsig1/ed25519` (COMPATIBLE, or a classical AND partner; never satisfies a PQ family). No custom hybrid id. **Amended by row 27.** |
| 8 | `ASSUMED` | A signer is pinned to one immutable key version. An alias in configuration resolves once at startup. Rotation is a new signer and a keyset that already lists the new key. |
| 9 | `ASSUMED` | `sign_payload` frames, picks `sign` or `sign_mu` by `max_message_bytes`, runs every signer, returns all or nothing, and verifies each fresh signature against the keyset before returning it. |
| 10 | `ASSUMED` | Exact signature and key lengths per suite are checked before decoding and before any native call. Every native sign and verify runs through `run_cpu` under a semaphore (`max_concurrent`, default 4). |
| 11 | `OPEN` | The local signing-key file: a typed FZKF version 2 (Argon2id floor, AES-256-GCM, header as AAD, seeds only, separate from the master-key file) or encrypted PKCS#8 (interoperable, but PBKDF2 as the locked library writes it). Leaning FZKF v2 for the shared floor and code. In v2 the header's purpose field is a closed `CryptoPurpose` value admitting `signature` (this RFC's keys) and `kem` (RFC 0106's recipient keys), and a reader refuses a file whose purpose differs from the port it is loaded into. Settled before P1's local signer. **Settled by row 29.** |
| 12 | `ASSUMED` | `LocalSigner` lives in `forze_kms.local`, generates keys from `secure_random_bytes` seeds, has a synchronous `lock()` that plugs into `on_lock`, raises `core.crypto.locked` while locked, and reports `custody="software"`. No private key in any domain model, document or log; no zeroization promise. |
| 13 | `ASSUMED` | Keyset entries are `active`, `verify_only` or `revoked`. A revoked key verifies nothing, its old signatures are not rehabilitated by re-signing, and revocation is monotonic: every record carries every earlier revocation forward, a record that drops one is refused, and no later record, pinned keyset or historical walk readmits it. `not_before` and `not_after` bound issuance; at verification, by the verifier's clock, an entry past `not_after` verifies as `verify_only`. |
| 14 | `ASSUMED` | P2 keyset records: JSON stored as signed bytes, with `trust_domain`, `epoch`, `previous` (SHA-384 of the previous record), `issued_at`, optional `expires_at`, `policy` and `entries`, signed by the trust domain's root under the root policy. Accepted only at `current + 1` with a matching link and an `issued_at` after the current record's and not ahead of the verifier's clock, or, by a verifier holding no record, at exactly its persisted floor; rollback, unknown fields, broken links and a record that readmits a revoked key are refused. `expires_at` bounds a record's use as the current keyset, by the verifier's clock. An older record applies only under an operator-pinned keyset or with trusted time evidence (an RFC 0114 anchor or an independent timestamp) that the artifact predates the next record's `issued_at`. |
| 15 | `LOCKED` | A record never changes the root. A new root is installed out of band, through deployment configuration. A transition signed only by a possibly compromised root is not recovery. |
| 16 | `ASSUMED` | The accepted keyset epoch is persisted in RFC 0108's trusted floor store once it exists, per trust domain. Until then it is `min_epoch` in configuration. The keyset epoch is distinct from RFC 0108's security epoch. |
| 17 | `ASSUMED` | Signed documents are stored and moved as the exact bytes signed. Verifiers check bytes, then parse with duplicate members and unknown fields refused. No canonical JSON for documents. |
| 18 | `ASSUMED` | No dep key in P1. Consumers take signers and verifiers as arguments, like `ArchiveSealer`. The first registry-resolved consumer adds the dep key, its conformance plane and its `contracts.md` row. |
| 19 | `ASSUMED` | Cloud adapters land one at a time after an SDK spike: AWS (ML-DSA, RAW ≤4096 B or `EXTERNAL_MU`), GCP (ML-DSA, SLH-DSA-128s; custody `remote-software`), Vault Enterprise (ML-DSA, SLH-DSA, Ed25519; keys created by the operator). None for Yandex. Each validates the returned version, algorithm and length, never falls back on failure, and verification never calls a provider. |
| 20 | `OPEN` | Whether forze-owned signed formats also need a cross-language serialization (COSE or JWS JSON general). Settled by the first consumer that must verify outside Python; until then the detached list over framed bytes is the only form. |
| 21 | `OPEN` | Which provider supplies SLH-DSA-SHA2-256s for diverse roots: Vault Enterprise, GCP's 128s as a lower-parameter substitute, or PyCryptodome ≥4.6.0 as an optional extra. A maintainer choice in the package; settled by the first deployment that needs a diverse root. No forze SLH implementation in any case. |
| 22 | `ASSUMED` | `SignerPort` and every JWS signer stay unchanged. RFC 0109 may wrap a `DigitalSigningPort` for ML-DSA JWS. `Hs256Signer` is not a digital signer, and the general port refuses symmetric suites. |
| 23 | `ASSUMED` | Errors: `core.crypto.signature_invalid` (`authentication`) for every verification failure at a boundary, with the reason only in logs and offline tools; `core.crypto.keyset_rollback` and `core.crypto.keyset_expired` (`precondition`); RFC 0100's `unknown_suite` and `policy_denied`; the existing `core.crypto.locked`. **Amended by row 31.** |
| 24 | `ASSUMED` | Signed cross-domain messages (§5.11) are demand-gated. When built, they sign a canonical message id, topic, tenant, producer, schema, SHA-384 payload digest, issued, expiry and sequence; replay and dedup stay the inbox's. |
| 25 | `OPEN` | The public names (`DigitalSigningPort`, `ExternalMuSigningPort`, `DigitalVerificationPort`, `Signature`, `Keyset`, `SignaturePolicy`, the `fzsig1/` suite prefix) are proposals; the package leaves public API names to maintainers. Settled at P1's review, before the first release that exports them. |
| 26 | `OPEN` | Who holds each trust domain's root keyset, how it is provisioned out of band, and who may authorize a break-glass root replacement. The package lists the policy signing root and break-glass authorization as maintainer decisions; forze ships the mechanism only. Settled per deployment before P2's records are used in production. |
| 27 | `ASSUMED` | **The `fzsig1/` suites are codes 13 to 15, purpose `signature`, framing `detached`, transcript `domain+payload`, key role `signing_keypair`, with `public_key`, `signature`, `seed` and `context` parameters.** SLH-DSA suites are catalogued with their implementation in P4. Amends §5.2 and row 7. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1350 (Unit 86). |
| 28 | `ASSUMED` | **`VerificationKey` takes the raw public key; `VerificationKey.from_spki` takes an SPKI.** Amends §5.5. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1353 (Unit 86). |
| 29 | `ASSUMED` | **Settled by the maintainer on 2026-12-08: FZKF v2.** The local signing-key file is `magic "FZKF" \| version 2 \| purpose \| kdf \| params \| salt \| nonce \| AES-256-GCM(entries)`, with v1's Argon2id floor, the header as AAD and seeds only, separate from the master-key file. The purpose byte is a closed `CryptoPurpose` value admitting `signature` and `kem`, and a reader refuses a file whose purpose differs from the port it is loaded into. It is `PrivateKeyFile` in `forze_kms.local`, on `PassphraseKeyFile`'s code. Closes row 11. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1354 (Unit 86). |
| 30 | `ASSUMED` | **A v2 entry is `u8 len \| suite`, `u8 len \| key id`, `u8 len \| version`, `u8 len \| seed`; the key id is row 6's content address and the version an operator label unique in the file, which a signer pins.** Purpose codes: 1 `signature`, 2 `kem`. A signing-key file may be emptied. Amends §5.8. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1355 (Unit 86). |
| 31 | `ASSUMED` | **P1's codes: `signature_invalid` for every verification failure; `signature_domain_invalid`, `signer_refused` and `key_file_purpose_mismatch` (`configuration`), `private_key_exists` (`conflict`), `private_key_unknown` (`not_found`); declarations raise `policy_declaration`.** `unknown_suite` and `policy_denied` arrive with a policy check, and the keyset codes with P2. Amends row 23 and §5.12. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1356 (Unit 86). |
| 32 | `ASSUMED` | **The verifier checks claims, bounds, resolution and the policy before any native verification.** Amends §5.5. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1357 (Unit 86). |
| 33 | `ASSUMED` | **A `LocalSigner` is never unlocked again: `lock()` drops its key for good and unlocking builds a new signer, so the fence is the dropped reference.** Amends §5.8. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1360 (Unit 86). |

## 12. Phasing

- **P1 — core and local** (gated on RFC 0101's ML-DSA wrappers and a cryptography floor of at
  least 50):
  - the framing and length table in base;
  - the contracts of §5.2–§5.5 and static keysets;
  - `SignatureVerifier`, `sign_payload` and `PyCaVerifier` for ML-DSA-65/87 and Ed25519;
  - `LocalSigner` and its key file, once row 11 is settled;
  - the error codes, the unit, policy, framing, load and custody tests, and the signing page.

  Its first consumer is RFC 0113.
- **P2 — signed keyset records:** §5.6 and its chain tests. Built with its first consumer, RFC 0114
  or a deployment whose archive keys rotate.
- **P3 — cloud adapters**, each its own PR after its spike, with its scheduled leg: AWS, GCP and
  Vault Enterprise, in whatever order deployments ask.
- **P4 — demand-gated:**
  - SLH-DSA in process through an optional PyCryptodome extra (row 21);
  - signed messages (§5.11);
  - a cross-language serialization (row 20);
  - a synthetic signer for DST.
