# RFC 0100 — Purpose-scoped suites, key identities and crypto assurance in the production posture

- **Status:** 🚧 In progress — P1's vocabulary (#1101), boot-time wiring (#1112) and, after RFC 0102 P1 (#1108), the keyring's evidence shipped; `key_wrap` joins `REPORTED_PURPOSES` when an archive sealer that is not registered is judged too. P2 shipped (#1143): the strict presets `PQ_STANDARD`, `PQ_HIGH` and `PQ_DIVERSE`, and `CryptoPolicy.reporting()`; no default changes.
- **Scope:** The shared crypto vocabulary and the check that reconciles it at wiring: a closed set of purposes; an append-only catalogue of suite descriptors with closed wire codes, compiled into the framework with no registration API; `KeyIdentity`, the resolved name of one key version; requirements, evidence with closed limitation codes, findings and a `CryptoPolicy` with four presets; `required_crypto` on `CryptoDepsModule`, beside `required_reach`; evidence collected when the deps registry freezes and escalated through RFC 0061's posture channel; refusals of test doubles, non-system entropy and unreviewed suites in production; the runtime evidence ledger; the error-code family. Two new modules (`forze/base/crypto/suites.py`, `contracts/crypto/assurance.py`), one value object, two dep keys, one field on `CryptoDepsModule`, one step in `DepsRegistry.freeze`, one defaulted field on `WiringFinding`, and a `crypto_evidence()` method on each key backend. No encrypt or decrypt path or wire format changes in P1, and no existing field or signature: the additions to `WiringFinding` and `CryptoDepsModule` are defaulted. `required_reach` and the per-route `required_encryption` stay untouched. Each consuming RFC (0099, 0101–0116) owns its surface; this one defines names and the reconciliation.
- **Related:** [`posture.py`](../src/forze/application/execution/posture.py) (`WiringFinding` :47, `PostureAware` :72, `LifecycleContributor` :87, `DEFAULT_RULES` :221, `Exempt` :228, `ProductionPosture` :267, `refuse_findings` :411); [`registry.py`](../src/forze/application/execution/deps/registry.py) (`_declares` :91, `_provider_findings` :149, freeze :366–376, :404); [`frozen.py`](../src/forze/application/execution/deps/frozen.py) (:83); [`module.py`](../src/forze/application/execution/crypto/module.py) (`CryptoDepsModule` :35, `required_reach` :78); [`wiring.py`](../src/forze/application/contracts/crypto/wiring.py) (lattices :43, :106); [`deps.py`](../src/forze/application/contracts/crypto/deps.py) (:12–41); [`value_objects.py`](../src/forze/application/contracts/crypto/value_objects.py) (`KeyRef` :12); [`aead.py`](../src/forze/base/crypto/aead.py) (:38); [`envelope.py`](../src/forze/base/crypto/envelope.py) (:157); [`entropy_source.py`](../src/forze/base/primitives/entropy_source.py) (:181–251); [`forze_mock` crypto](../src/forze_mock/adapters/crypto.py) (:37) and [module](../src/forze_mock/execution/module.py) (:580); [RFC 0061](0061-production-posture.md), [RFC 0066](0066-storage-guarantees.md), [RFC 0091](0091-startup-schema-checks-by-default.md), [RFC 0098](0098-cryptographic-resilience-program.md), [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md), [RFC 0101](0101-native-ml-kem-and-ml-dsa-primitives-and-the-cryptography-floor.md), [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), documents F1 §Decision, §Proposed module additions, §Key and suite model, §Assurance model and §Entropy; F2 §Integration-specific decisions ("Deterministic field/search"); F4 F-02 and §Mock gate; shared model invariants 1, 2, 6, 8 and §3, adopted with RFCs 0098–0116.

---

## 1. Summary

Every security-sensitive use of cryptography gets a **purpose**. Every wire construction forze can
produce or accept gets a **suite id** that never changes meaning. Every resolved key gets a
**`KeyIdentity`**. A deployment declares **requirements** per purpose and scope, as a preset or
written out, and components report **evidence**: what they are configured with, what was
negotiated, what was verified.

When the deps registry freezes, at boot, each requirement and matching component yields one
**finding** (`pass`, `fail`, `unknown`, `not_applicable`); the policy is satisfied only when every
finding passes or does not apply, with no score. **Report mode** logs non-passing findings for the
inventory ([RFC 0099](0099-crypto-call-site-census-and-inventory-export.md)); **enforce mode** makes
each a `WiringFinding` the production posture refuses unless an `Exempt` names it. Test doubles,
non-system entropy and unreviewed suites are refused in production with or without a policy.

```python
CryptoDepsModule(
    kms=AwsKmsKeyManagement(client=kms_client),
    directory=TenantTemplateKeyDirectory(template="alias/tenant-{tenant}", default_key_id="alias/app"),
    required_reach="end_to_end",    # unchanged, independent
    required_crypto=PQ_STANDARD,    # new: a bundle of requirements, assessed at wiring
)
```

## 2. Motivation

**The runtime has one algorithm label and compares it as a string.** `Aead.algorithm`
([`aead.py:38`](../src/forze/base/crypto/aead.py)) is a free string, `"AES-256-GCM"` or
`"ChaCha20-Poly1305"` ([`ciphers.py:107, :176`](../src/forze/base/crypto/ciphers.py));
`ensure_algorithm` ([`envelope.py:157`](../src/forze/base/crypto/envelope.py)) compares an envelope's
`alg` with it. Nothing says what a label means (key size, framing, whether the header is
authenticated) or which labels a deployment accepts for which operation, so a post-quantum
migration, a retirement or an emergency withdrawal has nothing to name.

**A production posture has no crypto rules.** `forze_http` ([`module.py:62`](../src/forze_http/execution/deps/module.py))
and the authn eligibility check ([`module.py:545`](../src/forze_identity/authn/execution/deps/module.py))
report through `PostureAware`, and `DEFAULT_RULES` is only the `_dev_only` marker
([`posture.py:221`](../src/forze/application/execution/posture.py)). A crypto policy needs the same
channel.

**Every later RFC needs the same words** (what a reader accepts, a suite code to dispatch on, "issue
this, still read that", key purposes, "negotiated" versus "configured"); invented per RFC, they become
five registries. **The pattern exists**: [RFC 0066](0066-storage-guarantees.md) reconciles a declared
property with an adapter's capability at wiring, refusing rather than downgrading. Here evidence is
the capability half. Unlike 0066, a deployment must *see* its gaps before enforcing (the package's
"canary with report-only policy"), hence report mode.

## 3. Current state

Verified against main `ab7851a93`.

**The posture machinery is generic.** Value-free `WiringFinding`s ([`posture.py:45-68`](../src/forze/application/execution/posture.py))
are collected at freeze from every module and provider declaring `posture_findings()`
([`registry.py:149-156, :366-376`](../src/forze/application/execution/deps/registry.py)), reported by
`check_wiring` ([`wiring.py:198`](../src/forze/application/execution/operations/wiring.py)) and enforced
by `ExecutionRuntime` ([`runtime.py:342-345`](../src/forze/application/execution/runtime.py)); `Exempt`
needs a reason (:226–247). Since the package's baseline, `LifecycleContributor` (:86–122, #1068) also
hands a module the spec registry.

**Two independent lattices, neither about strength.** `EncryptionTier` `none < field < envelope`
([`wiring.py:22, :43`](../src/forze/application/contracts/crypto/wiring.py)) orders "by *how much of a
stored value is protected*, not by cipher strength"; its floor `required_encryption` is a field of each
integration's deps module ([`forze_firestore :115`](../src/forze_firestore/execution/deps/module.py),
[`forze_postgres :244`](../src/forze_postgres/execution/deps/module.py)) applied per document route
([`document.py:59`](../src/forze_firestore/execution/deps/factories/document.py)). `EncryptionReach`
`none < at_rest < end_to_end` (:106) orders who unwraps a payload; `required_reach` is the one floor on
`CryptoDepsModule` ([`module.py:78`](../src/forze/application/execution/crypto/module.py)), which
registers four crypto keys plus two optional ones and implements neither `PostureAware` nor
`LifecycleContributor`. Assurance is a third axis and not a lattice: "post-quantum key establishment"
and "256-bit symmetric key" are not comparable.

**Keys are named by `KeyRef(key_id, version=None)`** ([`value_objects.py:10-26`](../src/forze/application/contracts/crypto/value_objects.py)),
`None` meaning "current". `DataKey.key_version` is `None` on AWS and GCP, whose ciphertext names its
own version ([`aws :71`](../src/forze_kms/aws/adapters/key_management.py)), a version id on Yandex
Cloud and Vault, `"v1"` locally ([`:262`](../src/forze_kms/local/adapters/key_management.py)); no
identity carries a provider namespace, purpose or algorithm. Cloud adapters take a configurable
`dek_bytes` ([`aws :31`](../src/forze_kms/aws/adapters/key_management.py), [`kms.md:418-419`](../pages/docs/integrations/kms.md)).

**The v1 envelope records the AEAD label, key id and version, a nonce and the wrapped DEK**
([`envelope.py:25-116`](../src/forze/base/crypto/envelope.py)). Its header fields are not bound into
the AEAD's associated data; the associated data is the caller's.

**Entropy is split by type.** `SecretEntropy` has one implementation, `SystemSecretEntropy`
([`entropy_source.py:181-205`](../src/forze/base/primitives/entropy_source.py)); the DST runtime seeds
only the replayable seam ([`runtime.py:146-152`](../src/forze_dst/runtime.py)); `bind_secret_entropy`
(:230) is public, accepts any `SecretEntropy`, and is never called in `src/`.

**Where the package was wrong or out of date:**

- "CryptoDepsModule … no cache TTL": an opt-in `dek_ttl_seconds` exists, default `None`
  ([`module.py:50-54`](../src/forze/application/execution/crypto/module.py)); RFC 0102 owns it.
- F2's "during rotation query both authorized index variants" shipped: `search_variants` with
  `deterministic_previous_root` ([`deterministic.py:225`](../src/forze/application/integrations/crypto/deterministic.py)).
- F1's "disallow private key bytes in serialization/repr/logging" holds for symmetric material
  (`repr=False` on `DataKey.plaintext`, the keyring caches, `deterministic_root`); this RFC adds no
  key material.
- F1's posture integration names only `PostureAware`; it predates `LifecycleContributor`, which §5.9
  keeps for per-spec checks. F1's module layout is, by its own words, not binding; §5.1 follows forze's layers.

## 4. Goals / Non-goals

**Goals:** one vocabulary for RFCs 0098–0116; a suite id as a promise (one immutable construction,
unknown ids refused, nothing registered at runtime); independent requirements whose conjunction is
satisfaction; configured, supported, negotiated and verified kept distinct, with `unknown` never
`pass` (shared model invariant 8); findings on RFC 0061's channel; nothing refused that a
deployment did not declare, except §5.7's production refusals (row 15).

**Non-goals:** a strength score or lattice (invariant 1 rules out a universal level and a global
`pq=true`); new cryptography ([RFC 0101](0101-native-ml-kem-and-ml-dsa-primitives-and-the-cryptography-floor.md)
wraps ML-KEM and ML-DSA); changing an encrypt or decrypt path (0103, 0104, 0106 and 0107 adopt
`require`); a per-request guard (RFC 0061's non-goal stands); FIPS validation, since implementing a
FIPS algorithm is not a validated module (shared model §7); a crypto daemon or new mandatory package
(F1 §Decision).

## 5. Design

### 5.1 Placement

Layers: `forze.application` > `forze.domain` > `forze.base`; within application `hooks` > `execution`
> `integrations` > `contracts` ([`pyproject.toml:1044-1056`](../pyproject.toml)).

| Piece | Module (proposed) | Why there |
| --- | --- | --- |
| `CryptoPurpose`, `SuiteId`, `CryptoProperty`, `Leakage`, `KeyRole`, `SuiteDescriptor`, `SUITE_CATALOGUE`, `REVIEW_REQUIRED`, `suite()`, `suite_by_code()`, `v1_suite()` | `forze/base/crypto/suites.py` (new) | Wire formats (0104) and primitive wrappers (0101) live in `base` and need descriptors. |
| `KeyIdentity` | `contracts/crypto/value_objects.py` | Beside `KeyRef`, which it resolves. |
| `CryptoScope`, `EvidenceLevel`, `KeyCustody`, `Limitation`, `REPORTED_PURPOSES`, `CryptoRequirement`, `CryptoEvidence`, `CryptoEvidenceSource`, `CryptoFinding`, `CryptoAssessment`, `CryptoPolicy`, presets, `assess()`, `ensure_evidence()` | `contracts/crypto/assurance.py` (new) | Integrations and siblings report evidence and consult policy; contracts cannot import execution. |
| `CryptoPolicyDepKey`, `CryptoEvidenceDepKey`; `CryptoEvidenceLedgerPort` | `contracts/crypto/deps.py`; `contracts/crypto/ports.py` | The existing homes. |
| `required_crypto`, `crypto_evidence()` | `execution/crypto/module.py` | Composition. |
| Collection, assessment, escalation; `WiringFinding.exemptable` | `execution/deps/registry.py`, `frozen.py`; `execution/posture.py` | The one point that sees every module and provider. |
| Key-backend evidence | `forze_kms/{local,aws,gcp,yc}`, `forze_vault`, `forze_mock` | Siblings implement contracts. |

The registry imports only `forze.application.contracts.crypto`, never `execution.crypto` (its
`reach.py` imports `..deps`: a cycle). No new import-linter contract.

### 5.2 Purposes, suites and the catalogue

```python
# forze/base/crypto/suites.py — proposed

class CryptoPurpose(StrEnum):          # closed: a new member is a framework change
    AEAD_STORAGE = "aead_storage"      # whole-value and chunked envelopes
    DETERMINISTIC = "deterministic"    # searchable equality (AES-SIV)
    KEY_WRAP = "key_wrap"              # a DEK under a key backend's KEK
    KEM = "kem"                        # public-key key establishment (0106)
    SIGNATURE = "signature"            # publicly verifiable signatures (0107, 0109)
    MAC = "mac"                        # shared-key authentication (0109, 0110, 0115)
    KDF = "kdf"                        # a standalone derivation (0115)
    PASSWORD_HASH = "password_hash"
    COMMITMENT = "commitment"          # a digest, keyed or not, relied on against an adversary (0113, 0114)
    BEARER_SECRET = "bearer_secret"    # random bearer tokens and keys; a nonce takes the purpose it serves (0099)
    TRANSPORT = "transport"            # a TLS leg (0111, 0112)

SuiteId = NewType("SuiteId", str)
"""Lowercase ASCII, at most 64 characters, ``[a-z0-9][a-z0-9.-]*(/[a-z0-9][a-z0-9.-]*)?``.
Compared byte for byte, never normalized: ``FZEV1/AES-256-GCM`` is unknown, not lowered."""

class CryptoProperty(StrEnum):         # facts about a construction, not a strength rating
    KEY_256 = "key_256"                            # symmetric key or random secret >= 256 bits
    HASH_384 = "hash_384"                          # commitment digest >= 384 bits
    NONCE_MISUSE_RESISTANT = "nonce_misuse_resistant"
    HEADER_AUTHENTICATED = "header_authenticated"  # every wire header byte is bound into the AEAD
    MEMORY_HARD = "memory_hard"                    # password hashing
    PQ_KEM = "pq_kem"                              # key establishment includes an ML-KEM share
    PQ_SIGNATURE = "pq_signature"                  # ML-DSA or SLH-DSA
    HASH_BASED_SIGNATURE = "hash_based_signature"  # SLH-DSA: a non-lattice family
    NIST_CATEGORY_5 = "nist_category_5"
    PUBLICLY_VERIFIABLE = "publicly_verifiable"
    PLAINTEXT_REFUSED = "plaintext_refused"        # observed, never implied by a suite: a decoder in 0103's reject mode

Leakage = Literal["length", "equality"]            # what the output reveals by construction
KeyRole = Literal["data_key", "wrapping_key", "root_secret", "kem_keypair", "signing_keypair", "mac_key", "peer"]

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SuiteDescriptor:
    """One immutable wire construction. Lifecycle (issue / read / retired) is policy, not here."""
    id: SuiteId
    code: int             # closed u16 wire code: unique, never reused; 0 is reserved
    purpose: CryptoPurpose
    primitive: str        # "aes-256-gcm", "aes-256-siv", "ml-dsa-65", "x25519mlkem768"
    encoding: str         # "fzev1", "fzec1", "fzev2", "fzsig1", "jws-compact", "tls13-group"
    framing: str          # "whole", "chunked", "field", "detached", "handshake"
    transcript: str       # what the AEAD data or signature input binds: "caller-aad", "header+aad", ...
    key_role: KeyRole
    reader_generation: int  # the forze reader generation that first reads this suite (0105); 1 today
    parameters: Mapping[str, int | str] = attrs.field(factory=dict, converter=MappingProxyType)
    """Exact sizes and fixed choices: key, nonce, tag, public key, ciphertext, signature, context."""
    limits: Mapping[str, int] = attrs.field(factory=dict, converter=MappingProxyType)
    """Bounds a parser enforces before allocating: header, chunk, chunk count, recipients."""
    properties: frozenset[CryptoProperty] = frozenset()
    leakage: frozenset[Leakage] = frozenset()

SUITE_CATALOGUE: Final[Mapping[SuiteId, SuiteDescriptor]]   # MappingProxyType; append-only
REVIEW_REQUIRED: Final[frozenset[SuiteId]]
"""Catalogued suites this release does not consider reviewed for production (§5.7). Release-curated
status, not a descriptor field: a release removes an id when review and interop pass."""

def suite(id: str) -> SuiteDescriptor: ...
def suite_by_code(code: int, *, encoding: str) -> SuiteDescriptor: ...
def v1_suite(alg: str, *, chunked: bool) -> SuiteDescriptor: ...
"""All three raise ``validation``/``core.crypto.unknown_suite`` for anything uncatalogued, without
echoing the input. ``suite_by_code`` also refuses a code whose descriptor belongs to another
encoding, so a v2 header cannot name a v1 or signature suite. ``v1_suite`` is a fixed table over
{"AES-256-GCM", "ChaCha20-Poly1305"} x {fzev1, fzec1}: the trusted mapping a v1 reader uses (0104)."""
```

Of F1's descriptor contents, only "provider compatibility" is not a field: it is evidence (§5.4), which
keeps algorithm, protocol suite and provider capability apart, as F1 also asks.

**The P1 catalogue** holds the constructions forze ships today and the TLS groups RFC 0112 P1
reports; codes are allocated in catalogue order. v1 headers never carry a code; the codes are
reserved all the same.

| Code | Suite id | Purpose | Framing | Parameters | Properties | Leakage |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `fzev1/aes-256-gcm` | `aead_storage` | whole | key 32, nonce 12, tag 16 | `key_256` | length |
| 2 | `fzev1/chacha20-poly1305` | `aead_storage` | whole | key 32, nonce 12, tag 16 | `key_256` | length |
| 3 | `fzec1/aes-256-gcm` | `aead_storage` | chunked | key 32, nonce 12, tag 16 | `key_256` | length |
| 4 | `fzec1/chacha20-poly1305` | `aead_storage` | chunked | key 32, nonce 12, tag 16 | `key_256` | length |
| 5 | `fzsiv1/aes-256-siv` | `deterministic` | field | key 64, HKDF-SHA256 per tenant and field | `key_256`, `nonce_misuse_resistant` | equality, length |
| 6 | `kms/local-v2` | `key_wrap` | whole | master 32, salt 32, nonce 12 | `key_256` | — |
| 7 | `x25519` | `transport` | handshake | — | — | — |
| 8 | `secp256r1` | `transport` | handshake | — | — | — |
| 9 | `secp384r1` | `transport` | handshake | — | — | — |
| 10 | `x25519mlkem768` | `transport` | handshake | — | `pq_kem` | — |
| 11 | `secp256r1mlkem768` | `transport` | handshake | — | `pq_kem` | — |
| 12 | `secp384r1mlkem1024` | `transport` | handshake | — | `pq_kem` | — |

No v1 suite carries `header_authenticated`: v1 binds no header byte (§3). A TLS group keeps its bare
IANA name, lowercased to the `SuiteId` grammar (`X25519MLKEM768` is `x25519mlkem768`), since that
registry already names a complete construction; its descriptor has encoding `tls13-group` and key
role `peer`. The classical groups are catalogued so that a leg which negotiates one is judged
`suite_not_permitted` against a hybrid requirement, not `unknown_suite`. Cataloguing a group says
nothing about whether a preset permits it (§5.5). Later RFCs add entries when they ship, with ids
proposed there and adopted here: `fzev2/*`, `fzec2/*` (0104);
`fzrc1/xwing-hkdf-sha256-aes-256-gcm`, `fzrc1/mlkem768-…`, `fzrc1/mlkem1024-…` (0106, all in
`REVIEW_REQUIRED`); `fzsig1/ml-dsa-65`, `fzsig1/ml-dsa-87`, `fzsig1/slh-dsa-sha2-128s`,
`fzsig1/slh-dsa-sha2-256s`, `fzsig1/ed25519` (0107, each fixing an empty context and its domain
framing); `jws/ml-dsa-65`, `jws/es256`, `jws/hs256`, `cose/es256`, `cose/ml-dsa-65` (0109);
commitment suites (0113, 0114). A forze construction joins in the release that ships its
implementation. A remote KEK is the provider's and unobservable offline, so there are no
`kms/aws`-style entries (row 24).

**No dispatch by name, and no app-declared suites.** An integration turns a descriptor into an
implementation with a closed `match` on `descriptor.primitive` over framework classes; nothing imports
a module named in data (invariant 3; F1 "no attacker-specified module/class dispatch"). An app's
custom `Aead` cannot declare a descriptor (row 3). On v1 it keeps working and reports no suite, which
any requirement on `aead_storage` reads as `unknown`. Under 0104's dispatch by suite it is refused at
wiring with a message naming the fix: use a framework AEAD, or propose the construction upstream.

### 5.3 Key identity

```python
# contracts/crypto/value_objects.py — proposed, beside KeyRef

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class KeyIdentity:
    """The resolved, immutable name of one key version. Carries no key material. ``KeyRef`` stays
    the reference a caller asks for, aliases included; a ``KeyIdentity`` is what resolving it yields,
    and what a persisted record, a cache key or an authorization check names."""
    provider: str          # backend namespace: "aws-kms:<region>", "vault:<mount>", "local:<fingerprint>"
    key_id: str            # opaque provider id, or a content address for a forze-held asymmetric key
    version: str | None    # immutable; None only where the provider's ciphertext names its own version
    algorithm: str | None  # this key's own algorithm, primitive vocabulary; None when the backend does not say
    purpose: CryptoPurpose
    scope: str | None      # tenant id or trust-domain name; None for a deployment-wide key
```

- **Aliases resolve for issuance only**; a record never persists an alias or "current".
- **The identity names the key `key_id` names.** A keyring's KEK has purpose `key_wrap` and the
  provider's wrapping algorithm or `None`; the data keys' AEAD is a suite, which joins a cache key as
  `suite` (0102), never the KEK's `algorithm`.
- **Purpose separates keys**: `require(..., key=)` refuses a key whose `purpose` or known `algorithm`
  does not match the descriptor (`key_purpose_mismatch`). A signing key is never a KEM key.
- **A forze-held asymmetric key's id is a full SHA-256** over the canonical public key and algorithm,
  never a short fingerprint (0107 owns the encoding); provider ids stay opaque.
- **Key metadata is trusted configuration**: a header selects nothing the policy does not permit and
  the directory does not resolve (invariant 2). Derivation is
  [RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md)'s (§5.1 there).

"Scope" is typed apart: `KeyIdentity.scope` is a **value**, `None` for a deployment-wide key, and
`CryptoScope` (§5.4) a **class of path**; `CryptoScope.DEPLOYMENT` is never a key's scope.

### 5.4 Requirements, evidence and findings

```python
# contracts/crypto/assurance.py — proposed

class CryptoScope(StrEnum):
    DEPLOYMENT = "deployment"            # a component serving every path (the keyring, a KMS)
    TENANT_STORAGE = "tenant_storage"
    MESSAGING = "messaging"
    EXTERNAL_API = "external_api"
    INTERNAL_SERVICE = "internal_service"
    ARCHIVE = "archive"
    SIGNING_ROOT = "signing_root"
    RECOVERY = "recovery"

class EvidenceLevel(StrEnum):            # invariant 8; not ordered
    CONFIGURED = "configured"    # forze set it and can read it back; nothing observed
    SUPPORTED = "supported"      # the installed implementation can do it (a capability probe)
    NEGOTIATED = "negotiated"    # observed on a live exchange (a TLS group, a provider response)
    VERIFIED = "verified"        # a self-test, known-answer test, signature check or data scan proved it

class KeyCustody(StrEnum):               # ranked in this order for a minimum
    NONE = "none"            # a test double
    SOFTWARE = "software"    # key bytes live in this process (local KMS, key file)
    REMOTE = "remote"        # the key never leaves a remote service (cloud KMS, Vault)
    HARDWARE = "hardware"    # remote and hardware-protected, per the provider's configuration

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoRequirement:
    id: str                                             # unique in a policy; part of the finding target
    purpose: CryptoPurpose
    scope: CryptoScope | None = None                    # None: every scope
    component_prefix: str | None = None                 # None: every component; "plaintext:": 0103's decoders
    permitted_suites: frozenset[SuiteId] | None = None  # None: any catalogued suite with the properties
    required_properties: frozenset[CryptoProperty] = frozenset()
    minimum_custody: KeyCustody | None = None
    evidence_levels: frozenset[EvidenceLevel] = frozenset(EvidenceLevel)
    legacy_suites: frozenset[SuiteId] = frozenset()     # accepted until legacy_allowed_until
    legacy_allowed_until: datetime | None = None        # required, with owner, when legacy_suites is set
    owner: str | None = None

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoEvidence:
    """What one component reports about one purpose. No key, key id, ciphertext, tenant id or credential."""
    component: str                     # "<dep key name>[:<route>]" or "<surface>", e.g. "crypto.kms"
    purpose: CryptoPurpose
    implementation: str                # "aws-kms", "forze_kms.local", "pyca/cryptography", "forze_mock"
    scope: CryptoScope = CryptoScope.DEPLOYMENT
    provider_version: str | None = None
    level: EvidenceLevel = EvidenceLevel.CONFIGURED
    configured_suite: SuiteId | None = None
    negotiated_suite: SuiteId | None = None
    observed_suites: Mapping[SuiteId, int] = attrs.field(factory=dict, converter=MappingProxyType)  # 0105's histogram
    observed_properties: frozenset[CryptoProperty] = frozenset()   # seen, not implied by a suite
    custody: KeyCustody | None = None  # for several keys, the lowest
    parameters: Mapping[str, int | str] = attrs.field(factory=dict, converter=MappingProxyType)
    verification: Literal["passed", "failed", "not_run"] = "not_run"
    observed_at: datetime = attrs.field(factory=lambda: current_time_source().now())
    expires_at: datetime | None = None # None: valid for the life of the process
    limitations: frozenset[Limitation] = frozenset()  # closed codes; any one caps the finding at unknown
    synthetic: bool = False            # reported by a test double; never satisfies anything

Limitation = Literal[
    "not_enforced",   # what was observed holds for a probe or an exchange forze did not constrain,
                      # not for the path's own traffic (a report-mode probe)
    "not_verified",   # the component could not check what it reports
    "unobservable",   # the component cannot see the property on this path (another stack, a
                      # runtime without the API, a proxy hop)
]
"""Construction refuses any other code: ``configuration``/``policy_declaration``."""

REPORTED_PURPOSES: Final[frozenset[CryptoPurpose]]
"""Purposes for which every framework component that uses them reports evidence in this release.
Release-curated, like ``REVIEW_REQUIRED``. P1: ``key_wrap``, whose every backend reports, and
``kem``, which no framework component uses until RFC 0106 ships one with its reporter. The others
join when every framework component using them reports (RFC 0099's census lists them); a wired
``CryptoDepsModule`` always reports its keyring, so ``aead_storage`` is matched wherever a policy is."""

@runtime_checkable
class CryptoEvidenceSource(Protocol):
    def crypto_evidence(self) -> Iterable[CryptoEvidence]: ...   # sync, no I/O, like posture_findings

FindingStatus = Literal["pass", "fail", "unknown", "not_applicable"]
FindingReason = Literal[
    "satisfied", "legacy_until", "no_component", "no_reporter", "synthetic", "verification_failed",
    "expired", "level_insufficient", "custody_unknown", "custody_below_minimum", "no_suite",
    "unknown_suite", "suite_not_permitted", "legacy_expired", "parameter_mismatch",
    "property_missing", "not_enforced", "not_verified", "unobservable",
]

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoFinding:
    requirement: str            # CryptoRequirement.id
    status: FindingStatus
    reason: FindingReason
    component: str | None       # whose record was judged; None when no record matched

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoAssessment:
    policy: str | None          # CryptoPolicy.name; None when no policy is wired
    assessed_at: datetime
    evidence: tuple[CryptoEvidence, ...]
    findings: tuple[CryptoFinding, ...]

    @property
    def satisfied(self) -> bool:   # the conjunction; there is no other summary
        return all(f.status in ("pass", "not_applicable") for f in self.findings)

def assess(policy: CryptoPolicy | None, evidence: Iterable[CryptoEvidence], *, now: datetime) -> CryptoAssessment: ...
```

F1's `trust_boundary` is `CryptoScope`: the class of path a requirement covers. A named trust
domain is a key's `KeyIdentity.scope` (§5.3).

**`assess` is pure** in its arguments. It judges every record, duplicates included: two records that
share a `(component, purpose)` each yield their findings, so a failing one fails its requirement in
any input order. Identical findings collapse to one, and findings come out sorted, so the assessment
does not depend on the order of its input.

A record **matches** a requirement when the purposes are equal; the requirement's scope is `None`,
equals the record's, or the record's scope is `DEPLOYMENT`; and the record's component starts with
the requirement's `component_prefix`, when one is set. A requirement nothing matches yields one
`not_applicable`/`no_component` when its purpose is in `REPORTED_PURPOSES`, and
`unknown`/`no_reporter` otherwise: a framework component that uses the purpose without reporting is
unobservable, not absent (F1). Otherwise each matching record yields one finding, decided by the
first check that fails:

1. `synthetic` → `fail`/`synthetic`.
2. `verification == "failed"` → `fail`/`verification_failed`.
3. `expires_at <= now` → `unknown`/`expired`.
4. `level` not in `evidence_levels` → `unknown`/`level_insufficient`. Evidence forze only *configured*
   never satisfies a requirement accepting only *negotiated* evidence: the package's "unknown driver
   negotiation cannot become pass via a config string".
5. With `minimum_custody`: no custody → `unknown`/`custody_unknown`; lower rank → `fail`/`custody_below_minimum`.
6. **Suites.** The judged suites are the effective one (negotiated, else configured) and every key of
   `observed_suites` with a count above zero; a zero count observed nothing. Each uncatalogued one →
   `fail`/`unknown_suite`; a legacy one on or after `legacy_allowed_until` → `fail`/`legacy_expired`; one outside `permitted_suites` and not a live
   legacy suite → `fail`/`suite_not_permitted`. No judged suite while `permitted_suites` is set →
   `unknown`/`no_suite`.
7. A key in both a judged descriptor's and the record's `parameters` with different values →
   `fail`/`parameter_mismatch` (a data-key size other than the descriptor's).
8. **Properties.** For each judged suite, its descriptor's properties plus `observed_properties`; with
   no judged suite, `observed_properties` alone. Missing a required property → `fail`/`property_missing`;
   nothing to judge while properties are required → `unknown`/`no_suite`.
9. **Limitations.** Any limitation → `unknown`, its reason the first code in sorted order. A
   limitation stops a `pass`; it never turns a `fail` above into `unknown`.
10. Otherwise `pass`, with reason `legacy_until` if a live legacy suite was judged, else `satisfied`.

A requirement is satisfied only when every matching record passes; the policy only when every
requirement is. No weighting, minimum or maximum, and no "any of" mode: a construction that ANDs
families (0107's keyset policy requiring ML-DSA and SLH-DSA signatures under distinct custody) is one
component reporting the combined properties in `observed_properties`, with its lowest custody.

### 5.5 Policy and presets

```python
CryptoOperation = Literal["issue", "read", "verify", "recovery"]   # recovery: an explicit workflow only

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoPolicy:
    name: str                                       # "pq-standard/1", or the deployment's own
    epoch: int = 0                                  # the policy's own epoch, written in code; owned here, compared by 0108
    requirements: tuple[CryptoRequirement, ...] = ()
    suites: Mapping[CryptoOperation, frozenset[SuiteId]] | None = None
    """Suites each operation may use. None: every catalogued suite outside REVIEW_REQUIRED for issue,
    read and verify, none for recovery. A deployment sets it when it migrates (0105)."""
    mode: Literal["report", "enforce"] = "enforce"
    evidence_ttl: timedelta = timedelta(minutes=15) # caps runtime evidence (§5.8)

    def permits(self, operation: CryptoOperation, suite: str) -> bool: ...
    def require(self, operation: CryptoOperation, suite: str, *, key: KeyIdentity | None = None) -> SuiteDescriptor:
        """:raises CoreException: ``validation`` — ``unknown_suite``, ``policy_denied`` or ``key_purpose_mismatch``."""
    def reporting(self) -> CryptoPolicy: ...        # the same policy in report mode: the canary step
```

Construction raises `configuration`/`policy_declaration` for an uncatalogued id anywhere in the policy,
repeated requirement ids, `legacy_suites` without a date and `owner` (invariant 9), or a naive datetime;
`CryptoEvidence` raises the same for a limitation outside `Limitation`.
`permits` and `require` serve readers and writers (0103–0107, 0109), never the assessment. `epoch` is
0108's to compare with the floor held in deployment state, which this RFC never reads.

**Presets** are `CryptoPolicy` constants, the bundles of shared model §3. A requirement's id is its
purpose, dotted when one purpose has two. They are defined by properties, so a purpose whose suites
have not shipped needs no id; until every framework component of that purpose reports, a requirement
on it reads `unknown`/`no_reporter` (§5.4). `transport.kex` names suites, as RFC 0112 proposes.

| Requirement | Purpose (scope) | `COMPATIBLE` (report) | `PQ_STANDARD` | `PQ_HIGH` | `PQ_DIVERSE` |
| --- | --- | --- | --- | --- | --- |
| `aead_storage` | `aead_storage` | `key_256` | `key_256` | `key_256`, `header_authenticated` | as `PQ_HIGH` |
| `aead_storage.plaintext` | `aead_storage` (components `plaintext:`) | — | `plaintext_refused` | `plaintext_refused` | `plaintext_refused` |
| `deterministic` | `deterministic` | `key_256`, `nonce_misuse_resistant` | same | same | same |
| `key_wrap` | `key_wrap` | custody ≥ software | custody ≥ software | custody ≥ remote | as `PQ_HIGH` |
| `kem` | `kem` | — | `pq_kem` | `pq_kem`, custody ≥ remote | as `PQ_HIGH` |
| `signature` | `signature` | — | `pq_signature` | `pq_signature`, `nist_category_5`, custody ≥ remote, verified | as `PQ_HIGH` |
| `signature.root` | `signature` (`signing_root`) | — | — | — | `pq_signature`, `hash_based_signature`, custody ≥ remote |
| `transport.kex` | `transport` | — | permits `x25519mlkem768`; negotiated or verified | permits `x25519mlkem768`, `secp384r1mlkem1024` | as `PQ_HIGH` |
| `mac` | `mac` | — | `key_256` | `key_256` | `key_256` |
| `bearer_secret` | `bearer_secret` | — | `key_256` | `key_256` | `key_256` |
| `commitment` | `commitment` | — | `hash_384` | `hash_384` | `hash_384` |
| `password_hash` | `password_hash` | — | `memory_hard` | `memory_hard` | `memory_hard` |

- **`COMPATIBLE` reports what P1's reporters cannot see or what disagrees:** a silent key backend,
  a purpose with no complete reporter, a data-key size other than the suite's, a test double (also
  refused regardless, §5.7).
- **Plaintext acceptance is a decoder fact.** RFC 0103's decoders report as components named
  `plaintext:<source>`, name the keyring's suite as `configured_suite` (so `aead_storage` judges them
  as it judges the keyring's record), and observe `plaintext_refused` only in `reject` mode. The strict presets
  require it of them alone (`component_prefix`), so `tolerate` fails `aead_storage.plaintext` under
  a strict preset and draws no requirement under `COMPATIBLE`. No limitation is involved.
- **`PQ_HIGH` requires neither group alone.** RFC 10024 marks `secp384r1mlkem1024` "Recommended: N"
  and OpenSSL 3.5's default list omits it; a leg narrows to it by naming its target (0112).
  Unsatisfiable means `fail` or an explicit `Exempt`, never a silent downgrade (F1).
- **No preset requires `transport.auth`**, 0112's separate status for post-quantum peer authentication (row 34).
- **`PQ_DIVERSE` has no non-lattice KEM clause**: NIST IR 8547 (final 2026-10-27) lists a FIPS for
  HQC-KEM as "under development", with no draft published.
- **No preset permits a `REVIEW_REQUIRED` suite; the names are not an order; a shipped preset never
  changes** (a change is a new constant with a new `name`, row 18).

**Two homes for transport, by design.** RFC 0111's `ProductionPosture.transport` is the classical floor
(TLS on, verified, a minimum version), a posture rule that stands with no crypto policy. `transport.kex`
is a `CryptoPolicy` requirement, judged only over legs that meet the floor (0112 row 1): the floor asks
whether a leg is protected and authenticated, `transport.kex` which group protected it. Whether the
floor folds into `CryptoPolicy` is an `OPEN` row of RFC 0111, split out of its row 21; this design
needs neither answer.

**Two legacy models, one rule.** Ciphertext under a non-permitted suite is a per-suite allowance here;
a value with no ciphertext is RFC 0103's per-source `LegacyPlaintext(source, until, owner, reason)`,
because plaintext is not a suite. Both need an owner and a date (invariant 9) and **both lapse at
boot**: the assessment runs when the registry freezes, and a running process honours either until
restart (`require` reads no dates). Under a report-mode policy a lapsed suite allowance is logged, not
refused; 0103's allowance has no report mode.

### 5.6 Wiring and reporting

```python
# execution/crypto/module.py — added to CryptoDepsModule, beside required_reach
required_crypto: CryptoPolicy | None = None
"""Registered under CryptoPolicyDepKey. None (the default) registers nothing and assesses nothing;
only §5.7 applies. Independent of required_reach and of every route's required_encryption."""
def crypto_evidence(self) -> Iterable[CryptoEvidence]: ...   # for components that cannot speak

# contracts/crypto/deps.py — proposed
CryptoPolicyDepKey = DepKey[CryptoPolicy]("crypto.policy")
CryptoEvidenceDepKey = DepKey[CryptoEvidenceLedgerPort]("crypto.evidence")   # §5.8
```

**What the siblings add to the same module.** Each owner defines its field or key; this RFC reads none:

| Owner | `CryptoDepsModule` field | Dep key it registers |
| --- | --- | --- |
| [RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md) | `budget` | — |
| [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md) | `plaintext` | `PlaintextAcceptanceDepKey` |
| [RFC 0105](0105-crypto-migration-plan-execute-verify.md) | `min_reader_generation` | — |
| [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md) | `security_floor`, `floor_record`, `floor_refresh`, `floor_root`, `floor_file`, `max_grant` (the grant ceiling) | — |

[RFC 0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md)'s `TransportGuardDepKey` is
the program's only other proposed dep key; the runtime binds it from its posture, not this module.

`DepsRegistry.freeze` gains one step. It collects `crypto_evidence()` from every module and provider
declaring it (the posture collection's shape, `_declares` included) plus §5.7's entropy evidence; runs
`assess(policy, evidence, now=current_time_source().now())` with any policy under `CryptoPolicyDepKey`;
stores `FrozenDepsRegistry.crypto_assessment` (read by 0099); escalates into `posture_findings` §5.7's
findings always and, in enforce mode, each `fail` and `unknown` as
`WiringFinding(source="crypto", target=f"crypto:{requirement}:{component}", rule=f"{status}: {reason} under crypto policy {name}")`
(target `crypto:{requirement}` for a `no_reporter` finding, which has no component);
and logs each non-passing finding once, in either mode, without values.

Who reports in P1, each from its own configuration, with no network call:

| Component | Reporter | Record |
| --- | --- | --- |
| Keyring data keys | `CryptoDepsModule` | `crypto.keyring/fzev1` and `/fzec1`, `aead_storage`, suite from `v1_suite(aead.algorithm, …)` (none for a label outside the table), `parameters={"key": n}` when the backend reports its DEK size. |
| Deterministic cipher | `CryptoDepsModule`, when a root is set | `crypto.deterministic`, `fzsiv1/aes-256-siv`. |
| A key backend that reports nothing | `CryptoDepsModule` | A **presence** record (`crypto.kms`, `key_wrap`, `implementation=type(kms).__qualname__`, `limitations={"unobservable"}`, nothing else), so it reads `unknown` under every requirement it matches, one with every field defaulted included, never `pass` or `not_applicable` (F1). |
| `LocalKeyManagement`, `LockableKeyManagement` | adapter | `kms/local-v2`, custody `software`, `dek_bytes` 32. |
| AWS, GCP, Yandex Cloud KMS; Vault transit | adapter | custody `remote`, `parameters={"key": dek_bytes}` where configurable; no suite, since the key-encryption algorithm is the provider's (row 24). |
| `MockKeyManagement`; `MockDepsModule`'s deterministic root | adapter; `MockDepsModule` | custody `none`, `synthetic=True`. |

`HARDWARE` custody is reported only where the adapter's configuration names a hardware-protected key
type, as the provider's claim. Later reporters: the native self-test (0101, `verified`), signers
(0107), tokens (0109, 0110), plaintext acceptance per decoder (0103), transport legs (0112,
`negotiated`), verify histograms (0105, per surface, with `expires_at`), manifests and audit
checkpoints (0113, 0114). A purpose joins `REPORTED_PURPOSES` in the release where its last
framework component starts reporting.

### 5.7 Refusals that need no requirement

Escalated whenever the registry freezes; refused under a production posture, and silent elsewhere,
like every module finding ([`runtime.py:342-345`](../src/forze/application/execution/runtime.py)).

| Target | Rule | Raised when |
| --- | --- | --- |
| `crypto:synthetic:<component>` | `a test double reports this component` | Any record has `synthetic=True`. `MockKeyManagement` and `MockDepsModule`'s deterministic root report it however they are registered (through `CryptoDepsModule`, `MockDepsModule` or raw `Deps`, since providers are polled). |
| `crypto:entropy.secret` | `durable-secret entropy is not the system CSPRNG` | `current_secret_entropy()` at freeze is not exactly `SystemSecretEntropy` (recorded as synthetic `bearer_secret` evidence). |
| `crypto:entropy.replayable` | `replayable entropy is seeded` | `current_entropy_source()` at freeze is a `SeededEntropySource`. |
| `crypto:review_required:<suite>` | `suite awaits independent review` | A `REVIEW_REQUIRED` suite appears in the policy or in any collected evidence. |

`synthetic` is the package's "explicit non-production marker" for test adapters (F1 §Entropy). A
custom `SecretEntropy` (a hardware RNG) boots in production only through an `Exempt`. The entropy
checks see the context at freeze: a tripwire, not a guarantee.

**The review finding takes no `Exempt`**: RFC 0106 makes review and interop a production gate (its
row 1). `WiringFinding` gains `exemptable: bool = True` (proposed, defaulted, so existing findings are
unchanged); `ProductionPosture.findings` keeps an unexemptable finding even when an `Exempt` names it,
and logs that the exemption had no effect.

### 5.8 Evidence TTL, recheck and the runtime ledger

Freeze-time evidence has `expires_at=None` and lives for the process. Runtime evidence (a negotiated
group on a new connection, a remote signer's response) goes to an in-memory ledger that
`CryptoDepsModule` registers under `CryptoEvidenceDepKey`. It ships in P1, in release A, because its
first writer, RFC 0112 P1's report mode, ships there too:

```python
@runtime_checkable
class CryptoEvidenceLedgerPort(Protocol):     # contracts/crypto/ports.py; sync, in-memory
    def record(self, evidence: CryptoEvidence) -> None: ...  # caps expires_at at observed_at + evidence_ttl
    def current(self, component: str, purpose: CryptoPurpose) -> CryptoEvidence | None: ...  # absent == expired
    def invalidate(self, component: str | None = None) -> None: ...

def ensure_evidence(policy: CryptoPolicy, ledger: CryptoEvidenceLedgerPort, *, component: str,
                    purpose: CryptoPurpose, scope: CryptoScope) -> None:
    """Judge the current record at a point of use. Enforce mode raises ``unavailable``/
    ``evidence_unknown`` for unknown or expired evidence, ``validation``/``policy_denied`` for a failing one."""
```

A recheck is the reporter observing again; the ledger never probes, and nothing consults it per
request. A lost capability fails closed only for operations that need it (F1 §Assurance model), and
health reports it as degraded: each `ensure_evidence` refusal is counted per purpose and mode (RFC
0099's metric labels) and logged once per component. Readiness is not withdrawn, so an observation
outage cannot take a fleet down. Key rotation (0102), an epoch change (0108) and a transport policy
change (0112) call `invalidate`.

### 5.9 Deterministic fields: the equality-leakage property

F2's "Deterministic field/search" row asks for an explicit leakage policy. Searchable fields use
AES-256-SIV under per-tenant, per-field HKDF-SHA256 keys
([`deterministic.py`](../src/forze/application/integrations/crypto/deterministic.py)), which reveals
equality by construction:

- `fzsiv1/aes-256-siv` carries `leakage={equality, length}`, printed beside every searchable surface
  (0099, the encryption matrix).
- A scope forbids searchable encryption with
  `CryptoRequirement(id="no-equality-leak", purpose=DETERMINISTIC, scope=..., permitted_suites=frozenset())`.
- No KEM suite has purpose `deterministic`, so a randomized KEM is never a searchable cipher.
- Rotation over both index variants shipped (§3); retiring the old index is `reencrypt_documents`, then
  dropping `deterministic_previous_root`.
- **Per-field findings are demand-gated** (row 22): a sensitivity mark on `FieldEncryption`, read from
  the spec registry `startup_expectations` already receives (RFC 0091).

### 5.10 Error codes

`core.crypto.*` names cryptographic operations and policy. **`core.transport.*` sits beside it, not
inside**: a transport refusal (`core.transport.refused`, 0111 and 0112) says a leg may not carry data,
which is not a cryptographic operation failing and exists with no crypto policy; it stays
`core.transport.refused` even when `transport.kex` caused it. This RFC defines:

| Code | Kind | Raised by | Attacker-reachable |
| --- | --- | --- | --- |
| `core.crypto.unknown_suite` | `validation` | `suite()`, `suite_by_code()`, `v1_suite()`, `require` | yes |
| `core.crypto.policy_denied` | `validation` | `require` (not permitted for the operation); `ensure_evidence` | yes |
| `core.crypto.key_purpose_mismatch` | `validation` | `require(..., key=)` | yes |
| `core.crypto.evidence_unknown` | `unavailable` | `ensure_evidence` | no |
| `core.crypto.policy_declaration` | `configuration` | constructing a `CryptoPolicy`, a `CryptoRequirement`, or a `CryptoEvidence` with an unknown limitation | no |

The same family, owned by the consuming RFCs: `key_revoked` (0102); `legacy_binding_rejected` and the
existing `plaintext_rejected` (0103); `envelope_noncanonical` (0104); `reader_generation_low` (0105);
`recipient_open_failed` (0106); `signature_invalid`, `keyset_rollback`, `keyset_expired` (0107, with
0101 raising `signature_invalid` at the primitive); `policy_below_floor`, `floor_record_missing`,
`floor_signature_invalid`, `floor_regression`, `floor_ahead_of_policy`, `floor_grant_refused` (0108);
`cache_encryption_wiring` (0116); `native_unsupported`, `key_invalid` and `pq_argument_invalid`
(0101's primitive codes). `algorithm_mismatch` stays on the v1 path until 0104 replaces
`ensure_algorithm`. The siblings also cite existing codes, unchanged: `locked`, `key_id_unauthorized`,
`aead_auth_failed`, `aead_key_invalid`, `envelope_unsupported_scheme`, `chunked_unsupported_scheme`. Posture refusals keep
`production_posture_refused`.

Validation details reach the edge ([`egress.py`](../src/forze/base/exceptions/egress.py)), so an
attacker-reachable code carries a fixed summary and never echoes a suite id, code or key id from a
header; specifics go to logs (0099). A consumer may collapse codes into one outcome (0106 does).

### Alternatives considered

- **A numeric level or a third `TierLattice`**: forces an order where none exists and invites the
  "quantum-safe badge" shared model §6 warns against (row 1).
- **Capability flags on the ports**: conflate configured with verified and change every port.
- **Per-module assessment**: transport, signing and token evidence come from other modules (row 12).
- **A runtime registry or app-declared descriptors**: the attacker-chosen dispatch the package forbids (row 3).
- **`review_required` on the descriptor** (0106): dropping it would mutate an immutable descriptor (row 27).
- **A separate crypto posture object**: a second refusal channel and notion of production (row 5).

## 6. Tests

F4 gate names where one applies.

- **Mock gate.** In production, `MockKeyManagement` is refused as `crypto:synthetic:crypto.kms`
  through `CryptoDepsModule`, `MockDepsModule` and raw `Deps`, and the mock root likewise; in a
  `non_production` environment nothing is refused; an `Exempt` boots; synthetic evidence fails under
  `COMPATIBLE` too; runtimes built inside `bind_secret_entropy(...)` or a `SeededEntropySource` binding are refused.
- **Review gate.** A `REVIEW_REQUIRED` suite is refused in production even with an `Exempt` naming it,
  not refused elsewhere; existing findings stay exemptable.
- **No-change leg.** Without `required_crypto`, and with no test double or seeded entropy,
  `posture_findings` equal today's and freeze logs nothing.
- **Assessment battery**, one case per `FindingReason` on `FrozenTimeSource`, including the conjunction
  leg, a presence record reading `unknown`/`unobservable` under a requirement with every field
  defaulted, `configured` against negotiated-only, a legacy suite the day
  before and on its date, one retired suite in a histogram failing its surface and the same suite at
  count zero not judged, an AND-of-families record
  passing `signature.root`, and a data-key size other than the descriptor's giving `parameter_mismatch`.
  Limitations: a record that would pass reads `unknown` under each code; a negotiated
  `x25519mlkem768` record with `not_enforced` never passes `transport.kex`; a limitation never lifts a
  `fail`; an unknown code is refused at construction. Matching: an unmatched requirement on a purpose
  outside `REPORTED_PURPOSES` is `unknown`/`no_reporter`; `aead_storage.plaintext` judges only
  `plaintext:` components, `tolerate` failing it and `reject` passing; a negotiated `x25519` is
  `suite_not_permitted`, and an uncatalogued group such as `x448` is `unknown_suite`. Hypothesis: findings are invariant under permutation,
  duplicates included (a passing and a failing record for one `(component, purpose)` fail their
  requirement in either order), and `assess` reads nothing ambient beyond `now`.
- **Report versus enforce** through `check_wiring` and `build_runtime` (RFC 0061's two-gate legs);
  **no values** in refusals or logs (its key-only leg).
- **Catalogue.** Codes unique and never reused across snapshots of every released catalogue; lookups
  refuse uncatalogued, uppercase, 65-character and other-encoding inputs unechoed; `require` refuses a
  recovery-only suite for `read` and a mismatched key; every `policy_declaration` case raises; preset
  snapshots; key-backend evidence reported with a client double that raises on any call.
- **Not tested:** that descriptor properties are cryptographically true (reviewed with the catalogue);
  primitive known-answer tests are RFC 0101's.

## 7. Docs

- [`production-posture.md`](../pages/docs/running-in-prod/production-posture.md): crypto findings,
  §5.7's targets, report versus enforce, and the path `COMPATIBLE` → `PQ_STANDARD.reporting()` →
  `PQ_STANDARD`. [`encryption.md`](../pages/docs/identity-tenancy-enc/encryption.md): the three axes,
  coverage, reach and assurance. [`encryption-matrix.md`](../pages/docs/reference/encryption-matrix.md):
  suite id and leakage per surface. [`kms.md`](../pages/docs/integrations/kms.md): custody and level
  per backend. [`errors.md`](../pages/docs/reference/errors.md): the codes and the family
  split. [`glossary.md`](../pages/docs/reference/glossary.md): suite, purpose, evidence, limitation,
  finding, preset.
- Wording that must hold: no page calls a preset, suite or deployment "quantum-safe", "quantum-proof" or
  "AI-proof"; "implements FIPS 203/204" is never "FIPS validated"; presets are bundles, not a ranking; a
  green assessment means "the declared requirements are met by the reported evidence".
- No page, skill under `skills/` or example under `examples/` that configures crypto shows a fallback
  to a weaker suite or to plaintext as a way to make a finding pass.

## 8. Out of scope

- Each consuming RFC's surface: census and export (0099); cache keys, revocation and `KeyIdentity`
  derivation (0102); read acceptance and `LegacyPlaintext` (0103); v2 (0104); migration and reader
  generations (0105); KEM and signing ports, as independent ports rather than a wider
  `KeyManagementPort` (0106, 0107); the transport floor and evidence (0111, 0112); the playbook (0098).
- **Epochs**: 0108's floor epoch (deployment state) and 0107's per-trust-domain keyset epoch are
  distinct; `CryptoPolicy.epoch` is only the policy's own number, which 0108 compares.
- F1's `kdf.py` and `mac.py` arrive with a consumer (0115); a `providers/pyca.py` layer would only
  rename pyca's methods. A blind index, per-tenant policy, FIPS module validation (shared model §7).

## 9. Risks

- **A green assessment read as "secure".** §7's wording; there is no score to display.
- **An app test that builds a production posture over test doubles is refused** (an unset
  environment is production). The refusal names the target and the fix: declare the environment
  non-production, or exempt the target. No forze test builds one; row 15 keeps the warn-first
  alternative.
- **Strict presets read `unknown` wherever a purpose has no complete reporter yet.** Honest, and an
  `Exempt` per target until the reporter ships (row 36); `reporting()` shows the gaps first.
- **Descriptor properties and `configured` evidence are claims.** A small catalogue reviewed as a unit;
  the strict requirements that matter accept only `verified` or `negotiated`.
- **An unexemptable finding blocks a deployment that accepts the risk.** Deliberate, and limited to
  unreviewed suites. The entropy tripwire sees only the context at freeze; the type split is the guarantee.
- **Report mode forever, or `Exempt` overuse.** Enforcement is one argument; the inventory lists exemptions.

## 10. Unresolved questions

The `OPEN` rows: a strict default preset (30), per-scope suite tables (31), the final names (32), a
startup describe call (33), `transport.auth` in a preset (34), `secp256r1mlkem768` in `PQ_STANDARD`
(35). Also whether `CryptoAssessment` is public API; the leaning is public and read-only.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | Assurance is a set of independent requirements whose conjunction is satisfaction: no score, ordering of presets, lattice or `pq: bool` (invariant 1). RFCs 0102–0116 define requirements on this. |
| 2 | `LOCKED` | `unknown` is never `pass`, and `synthetic` evidence never satisfies a requirement in any mode (invariant 8). |
| 3 | `LOCKED` | A suite id names one immutable construction, never reinterpreted. The catalogue is append-only, compiled into the framework, changed only by a release: no registration API, no app-declared descriptors, no dispatch by a name found in data. Unknown ids are refused unechoed. |
| 4 | `LOCKED` | Lifecycle status lives in `CryptoPolicy` (per deployment) or `REVIEW_REQUIRED` (per release), never in a `SuiteDescriptor`. |
| 5 | `LOCKED` | Crypto findings ride RFC 0061's channel: `WiringFinding`, `Exempt`, `production_posture_refused`, both gates. No second refusal model or notion of production. |
| 6 | `LOCKED` | `required_crypto` sits beside `required_reach` on `CryptoDepsModule` and is independent of it and of the per-route `required_encryption`; neither lattice changes. |
| 7 | `LOCKED` | Every descriptor has a closed u16 `code`, unique and never reused, 0 reserved; `suite_by_code` refuses a code of another encoding. RFC 0104's v2 headers carry it. |
| 8 | `ASSUMED` | Placement per §5.1; the registry imports only `contracts.crypto`; no new import-linter contract. |
| 9 | `ASSUMED` | `CryptoPurpose` is closed at eleven members; non-security fingerprints are outside it. |
| 10 | `ASSUMED` | `KeyIdentity(provider, key_id, version, algorithm, purpose, scope)` names the key `key_id` names; `algorithm` is that key's own (a KEK's wrapping algorithm or `None`), never the data keys' AEAD. `version` is `None` only where the provider's ciphertext names its own version. |
| 11 | `ASSUMED` | `KeyIdentity.scope` is a value (`str \| None`, `None` deployment-wide); `CryptoScope` is a closed enum of path classes. `CryptoScope.DEPLOYMENT` is never a key's scope. |
| 12 | `ASSUMED` | Evidence is collected at freeze from every module and provider declaring `crypto_evidence()`, and assessed there once. **Amended by row 56.** |
| 13 | `ASSUMED` | A wired component that cannot describe itself gets a presence record carrying the `unobservable` limitation, so it reads `unknown` under every requirement it matches, never `pass` or `not_applicable`. For purposes outside `REPORTED_PURPOSES` the same holds without a record (row 36). |
| 14 | `ASSUMED` | `required_crypto` defaults to `None`: nothing registered, assessed or logged. `COMPATIBLE` is opt-in report mode. **Amended by row 53.** |
| 15 | `ASSUMED` | The test-double and entropy refusals apply from P1, the one exception to report-only P1: a test double in production is the posture's core case. Exemptable, and silent outside production like every module finding. Alternative: warn in P1, refuse in P2. |
| 16 | `ASSUMED` | Entropy is checked at freeze: a `SecretEntropy` not exactly `SystemSecretEntropy` is synthetic evidence; a seeded replayable source is a finding. A tripwire, not a guarantee. |
| 17 | `ASSUMED` | `assess` is pure, judges every record (duplicates by `(component, purpose)` included), collapses identical findings, sorts them, and applies §5.4's order. Every suite in `observed_suites` with a count above zero is judged; with no suite, `observed_properties` alone carry the properties (how an AND of families passes). **Amended by rows 43 and 46.** |
| 18 | `ASSUMED` | Presets are constants named by purpose, defined by properties except `transport.kex`, which names RFC 0112's groups. A shipped preset never changes; a change is a new constant with a new `name`, pinned by a snapshot. The strict presets also carry `aead_storage.plaintext` (row 38). |
| 19 | `ASSUMED` | `PQ_STANDARD` permits `x25519mlkem768`; `PQ_HIGH` permits it and `secp384r1mlkem1024` and requires neither alone. `PQ_DIVERSE` has no non-lattice KEM clause until a standard exists. |
| 20 | `ASSUMED` | Runtime evidence goes to a ledger capped at `observed_at + evidence_ttl` (15 minutes); recheck is the reporter observing again; `invalidate` on key, epoch or policy change. The ledger ships in P1, in release A, with RFC 0112 P1 as its first writer. **Amended by rows 52 and 55.** |
| 21 | `ASSUMED` | Error family per §5.10; `core.transport.*` sits beside `core.crypto.*`. Attacker-reachable codes carry fixed summaries. |
| 22 | `ASSUMED` | Equality leakage is a descriptor fact; a `deterministic` requirement permitting no suite forbids searchable encryption. Per-field findings are demand-gated. |
| 23 | `ASSUMED` | Evidence carries no key material, key id, ciphertext, tenant id or credential, so RFC 0099 can export it (invariant 9). |
| 24 | `ASSUMED` | A remote backend's KEK algorithm is not reported and not assessed: its record names no suite, and no preset's `key_wrap` requirement asks for one. It is not a `Limitation`, which would cap every remote backend at `unknown`. No evidence comes from a network call at freeze. |
| 25 | `ASSUMED` | Each descriptor records the `reader_generation` that first reads it (RFC 0105's gate); 1 for every P1 entry. |
| 26 | `ASSUMED` | A custom `Aead` reports no suite (`unknown` under a policy) on v1 and is refused at wiring under 0104's dispatch. |
| 27 | `ASSUMED` | Review status is the release-curated `REVIEW_REQUIRED` set; such a suite is in no preset and outside `suites=None`; naming or using one is a finding with `exemptable=False`, a new defaulted `WiringFinding` field. |
| 28 | `ASSUMED` | Transport has two homes: 0111's classical floor on `ProductionPosture.transport` and `transport.kex` in `CryptoPolicy`, over legs that meet the floor. |
| 29 | `ASSUMED` | Per-suite legacy allowances here and 0103's per-source `LegacyPlaintext` both need an owner and a date and both lapse at boot; a running process honours either until restart. |
| 30 | `OPEN` | Whether a strict preset becomes the default for new deployments. Shared model §7 makes it a release decision after compatible readers and opt-in enforcement ship. |
| 31 | `OPEN` | Per-`CryptoScope` suite tables (F2 "one active write suite per scope"). Settled by the first [RFC 0105](0105-crypto-migration-plan-execute-verify.md) migration needing two scopes on different suites. |
| 32 | `OPEN` | The final public names, which F1 leaves to maintainers. Settled at P1 review; renames appended as rows. |
| 33 | `OPEN` | Whether a remote backend may make one startup describe call to report its KEK algorithm. Settled per adapter when a strict requirement needs it. |
| 34 | `OPEN` | Whether any preset requires `transport.auth` (0112 row 13). Settled once an ML-DSA chain verifies on `_ssl` and a deployment has one. |
| 35 | `OPEN` | Whether `secp256r1mlkem768` ("Recommended: N" in RFC 10024) joins `PQ_STANDARD` (0112). Settled by a deployment whose peers need a P-256 hybrid. |
| 36 | `ASSUMED` | A requirement nothing matches is `not_applicable` only when its purpose is in the release-curated `REPORTED_PURPOSES`, the purposes every framework component of which reports evidence; otherwise it is `unknown`/`no_reporter`. Without this, a deployment signing tokens with a classical algorithm would satisfy `PQ_STANDARD`'s `signature` requirement until a token reporter shipped. P1's set is `key_wrap` and `kem` (no framework KEM component before RFC 0106); other purposes join with their last reporter. Alternative rejected: a presence record from every module holding a crypto-bearing port, which P1 cannot enumerate across the integrations. **Amended by row 40.** |
| 37 | `LOCKED` | `CryptoEvidence.limitations` takes the closed `Limitation` codes `not_enforced`, `not_verified` and `unobservable`; construction refuses any other. `assess` reads them: any limitation caps a finding at `unknown`, never `pass`, and never lifts a `fail`. Locked because RFC 0112 expresses every non-pass leg state with these codes and its row 1 rests on this cap. |
| 38 | `ASSUMED` | `plaintext_refused` is a `CryptoProperty` a decoder observes only in RFC 0103's `reject` mode, never implied by a suite. The strict presets require it in `aead_storage.plaintext`, matched to RFC 0103's `plaintext:` components by `component_prefix`, so `tolerate` fails under a strict preset and draws no requirement under `COMPATIBLE`. RFC 0103 uses no limitation. |
| 39 | `ASSUMED` | The TLS groups `x25519`, `secp256r1`, `secp384r1`, `x25519mlkem768`, `secp256r1mlkem768` and `secp384r1mlkem1024` are catalogued in P1, with codes 7–12, because RFC 0112 P1 records them in release A. A classical group is catalogued so it reads `suite_not_permitted`, not `unknown_suite`; cataloguing permits nothing. |
| 40 | `ASSUMED` | **`REPORTED_PURPOSES` starts as `{kem}`; `key_wrap` joins it when an archive sealer that is not registered in `Deps` is judged too, as a registered one is.** The keyring, the envelope cipher and a registered archive sealer pass on their key backend's records, but `forze_kits`' `ArchiveSealer` is normally built by hand and no registry polls it. Until then a `key_wrap` requirement that no record matches reads `unknown`/`no_reporter`. Amends row 36. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-619, D-831 and D-894 (Units 67, 73 and 75). |
| 41 | `ASSUMED` | **`core.crypto.evidence_unknown` ships with `ensure_evidence`, its one raiser.** The vocabulary defines only the codes its modules raise: `unknown_suite`, `policy_denied`, `key_purpose_mismatch` and `policy_declaration`. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-620 (Unit 67). |
| 42 | `ASSUMED` | **`CryptoPolicyDepKey` ships with `required_crypto`, its one registrant.** A key under `contracts/` that nothing registers or reads would still need a conformance-manifest claim, mock-coverage triage and a contracts reference row. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-621 (Unit 67). |
| 43 | `ASSUMED` | **Within step 6 the checks run in the listed order, each over every judged suite: `unknown_suite`, then `legacy_expired`, then `suite_not_permitted`, then `no_suite`.** The reason a requirement fails therefore does not depend on the order `observed_suites` was reported in. Amends row 17. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-622 (Unit 67). |
| 44 | `ASSUMED` | **`CryptoPolicy` construction also refuses an unknown `mode`.** A `mode` other than `report` or `enforce` raises `policy_declaration`, so a misspelt mode cannot read as not-`enforce`. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-623 (Unit 67). |
| 45 | `ASSUMED` | **The P1 descriptors carry the strings §5.2's table leaves out: encodings `fzev1`, `fzec1`, `fzsiv1`, `kms-local-v2` and `tls13-group` (the TLS groups); transcripts `caller-aad`, `caller-aad+chunk-index+final`, `none`, `key-ref` and `handshake` in the same order; `kdf=hkdf-sha256` among `fzsiv1`'s parameters; and empty `limits` on every entry.** The catalogue snapshot pins them from the first release that ships them, so they are reviewed with the catalogue before release. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-624 (Unit 67). |
| 46 | `ASSUMED` | **"Does not depend on the order of its input" covers findings and `satisfied`, not the evidence tuple.** `CryptoAssessment.evidence` is the input in the order given: a record holds mappings, so it has no order without an arbitrary key. Amends row 17. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-625 (Unit 67). |
| 47 | `ASSUMED` | **Every mapping field on the vocabulary's value objects is a private read-only copy.** Descriptor `parameters` and `limits` and evidence `observed_suites` and `parameters` use `MappingConverter.frozen`; `CryptoPolicy.suites` is copied into a read-only mapping of frozensets. A bare `MappingProxyType` would let the caller edit a mapping after construction validated it. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-626 (Unit 67). |
| 48 | `ASSUMED` | **The lookups answer `unknown_suite` for input of any other type.** `suite()` and `v1_suite()` refuse anything that is not a `str`, and `suite_by_code()` refuses a `bool`, which would otherwise resolve as code 1. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-627 (Unit 67). |
| 49 | `ASSUMED` | **A suite in both `permitted_suites` and `legacy_suites` is a declaration error.** `CryptoRequirement` refuses it with `policy_declaration`. Step 6 judges a lapsed legacy suite first, so such a suite would pass until its date and fail after it while still permitted. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-630 (Unit 67). |
| 50 | `ASSUMED` | **`assess` fails a judged suite of a purpose other than the requirement's as `suite_not_permitted`, whatever `permitted_suites` says.** A transport group therefore cannot satisfy a `kem` or `aead_storage` requirement through its properties, and `permitted_suites=None` reads as any suite of the requirement's purpose. No new `FindingReason` is added. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-631 (Unit 67). |
| 51 | `ASSUMED` | **A test double's refusal target is §5.7's `crypto:synthetic:<component>` only.** #1092's targets `key_management:mock` and `deterministic_cipher:mock` are retired, so an `Exempt` naming one no longer lets a mock boot. The mocks' `posture_findings()` stays as a bridge, returning the same finding from `synthetic_finding(component)`, until every holder of a key backend reports its evidence. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-830 (Unit 73). |
| 52 | `ASSUMED` | **The ledger is registered with `required_crypto`, with that policy's `evidence_ttl`, and not without it.** `CryptoDepsModule` registers `InMemoryCryptoEvidenceLedger(ttl=policy.evidence_ttl)` under `CryptoEvidenceDepKey` beside the policy. Amends row 20. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-832 (Unit 73). |
| 53 | `ASSUMED` | **With no policy, the freeze still stores the collected evidence as an assessment with no findings; nothing is registered, judged or logged.** `crypto_assessment` is set on every freeze, so RFC 0099's inventory export has the evidence whether or not a policy is set. Under a policy, each finding that does not pass is logged once per freeze. Amends row 14. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-833 (Unit 73). |
| 54 | `ASSUMED` | **The `ensure_evidence` refusal counter ships with the first caller of `ensure_evidence`, labelled with `forze.crypto.purpose` and the mode.** Until then a refusal is logged once per component and not counted; the first caller is RFC 0112 P1. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-834 (Unit 73). **Amended by row 59.** |
| 55 | `ASSUMED` | **The ledger keeps the newest observation per component and purpose, a tie going to the later write.** It drops an observation made before the last `invalidate` of the component or the whole ledger, and counts an `observed_at` ahead of the clock from now. Instants are compared in UTC. Amends row 20. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-847 (Unit 73). |
| 56 | `ASSUMED` | **A component reports its own evidence where its own configuration suffices, the keyring included; `CryptoDepsModule` reports none.** `DeterministicFieldCipher` and `Keyring` report through their own `crypto_evidence()`, and the registry polls each as a provider, so only the registration the store kept reports, over the module or the `Deps` it builds. Amends row 12. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-852 and D-890 (Units 73 and 75). |
| 57 | `ASSUMED` | **In P2, a strict preset judges a reported fact that is not a property, either through a property per fact (a key named, a key serving one purpose) or through a requirement on parameters.** RFC 0110 P3 reports an unnamed active pepper, a secret shared across purposes and an HMAC issuer without a `kid` as parameters (`active_pepper`, `shared_with`, `kid`), and no `CryptoRequirement` field reads a parameter yet. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-934 (Unit 77). **Amended by row 60.** |
| 58 | `ASSUMED` | **Each key backend names its own records `crypto.kms.<backend>`, and a backend that reports nothing gets the presence record `crypto.kms.<class name>`.** The shipped backends are `aws`, `gcp`, `yc`, `vault`, `local` (also `LockableKeyManagement`) and `mock`, so `MockKeyManagement`'s target is `crypto:synthetic:crypto.kms.mock`. An `Exempt` naming one backend's finding names no other's, and the ledger keeps each backend's record apart. Overrides §5.6's presence record name `crypto.kms`. Decided by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-898 (Unit 75). |
| 59 | `ASSUMED` | **The `ensure_evidence` refusal counter waits for its first caller, RFC 0112 P2's strict legs.** RFC 0112 P1 records evidence in report mode and calls no `ensure_evidence`. Amends row 54. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1158 (Unit 82). |
| 60 | `ASSUMED` | **A strict preset judges such facts through `CryptoRequirement.required_parameters`, a mapping of parameter to the value a record must report.** A record that reports a named parameter with another value fails `parameter_mismatch`, checked after the judged suites' parameters; a record that does not report it is not judged on it; values compare exactly. The field stays out of the hash. The strict `mac` requirement asks `active_pepper: named`, `shared_with: none` and `kid: set`. Amends row 57, §5.4's `CryptoRequirement` and step 7. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1250 (Unit 84). |
| 61 | `ASSUMED` | **An enforcing strict preset refuses each requirement no record matches as `crypto:<requirement>` (`unknown`/`no_reporter`) unless an `Exempt` names it, for every purpose outside `REPORTED_PURPOSES`; `kem` alone reads `not_applicable`.** At boot `transport.kex` has no record, since a leg records its group once it connects, so until RFC 0112 P2 judges legs at the point of use an enforcing strict preset needs an `Exempt` for `crypto:transport.kex`. Answers D-844. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1251 (Unit 84). |
| 62 | `ASSUMED` | **Every shipped preset carries `epoch=0`.** A preset is never tightened in place (row 18), and epochs across presets would order them (row 1). The epoch a successor preset carries is RFC 0108's to settle with it. Amends §5.5. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1253 (Unit 84). |
| 63 | `ASSUMED` | **`PQ_HIGH` and `PQ_DIVERSE` accept the evidence levels `PQ_STANDARD` accepts for `transport.kex`, negotiated or verified.** Amends §5.5's table. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1254 (Unit 84). |
| 64 | `ASSUMED` | **The strict presets judge password hashing by `memory_hard` alone.** A minimum per cost needs a requirement field that compares, the numbers, and a new preset name. Amends RFC 0110 §5.8's "the preset's own thresholds". Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1255 (Unit 84). |
| 65 | `ASSUMED` | **`reporting()` changes only `mode`; the name stays.** The strict presets set no `suites` table and the default `evidence_ttl`. Amends §5.5. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1256 (Unit 84). |

## 12. Phasing

- **P1** (execution-ready, release A): `suites.py` with the twelve-entry catalogue (the TLS groups
  included) and lookups; `KeyIdentity`; `assurance.py` with `Limitation`, `REPORTED_PURPOSES`,
  `assess`, `CryptoPolicy` (with `epoch`) and `COMPATIBLE`; `CryptoPolicyDepKey`; `required_crypto`
  and `crypto_evidence()`; the freeze step and `crypto_assessment`; key-backend and mock evidence;
  `WiringFinding.exemptable`; §5.7; the ledger port, its in-memory ledger, `CryptoEvidenceDepKey`
  and `ensure_evidence`; the codes, §6 and §7. Two PRs: vocabulary, then wiring and the ledger.
- **P2** (release B, RFC 0098 §5.6): the strict presets only. `PQ_STANDARD`, `PQ_HIGH`,
  `PQ_DIVERSE`, `reporting()`; snapshots; the adoption docs.
- **Later, as each RFC lands:** catalogue entries and reporters from 0101–0114, each
  purpose joining `REPORTED_PURPOSES` with its last reporter.
- **Sequencing across RFCs:** this RFC's P1 precedes the first phase of each RFC that uses its
  types. The phases that may start before it use none: [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md)
  P1, RFC 0102 P1–P2, RFC 0103 P1, RFC 0109 P1 and RFC 0110 P1–P2. RFCs 0111, 0115 and 0116 depend on
  it in no phase. RFC 0102 P1 adds `suite` to the keyring cache keys, and RFC 0104 P1, which first
  puts two AEADs behind one keyring, follows it.
- **Demand-gated:** rows 22 (per-field findings), 31, 33.
