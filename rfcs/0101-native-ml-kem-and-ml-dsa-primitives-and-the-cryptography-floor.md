# RFC 0101 — Native ML-KEM and ML-DSA primitives and the cryptography floor

- **Status:** 🚧 In progress — the maintainer accepted the floor (row 4) on 2026-12-06; P1 shipped (#1111). P2 is an evaluation of SLH-DSA providers, not a commitment to ship one.
- **Scope:** What forze needs from its native crypto provider to use FIPS 203 ML-KEM and FIPS 204 ML-DSA: the `cryptography` floor in core dependencies (`>=44.0.1` to `>=50`); typed ML-DSA wrappers in `forze/base/crypto/mldsa.py` that check every length before the native call, keep message, context and external mu as separate operations, generate keys from forze's secret-entropy seam and export only seeds; a per-process native self-test in `forze/base/crypto/selftest.py` that runs operations, never imports, and reports per primitive; an ACVP known-answer gate in the unit suite; one CI leg at the floor. Recorded as facts for other RFCs: pyca's single-shot HPKE with its post-quantum suites (recipient encryption is RFC 0106's). P2 evaluates SLH-DSA through PyCryptodome or a remote provider as an optional extra, never core. No ML-KEM wrapper, no public decapsulation, no new mandatory dependency, no change to an existing public type. Suite ids, descriptors and evidence are [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)'s.
- **Related:** [`pyproject.toml`](../pyproject.toml) (`requires-python` :4, `cryptography>=44.0.1` :35, the authn extras and `fido2>=2.2,<3` :164–172); [`uv.lock`](../uv.lock) (cryptography 50.0.2 :991–992, fido2 2.2.1 :1318–1319); [`ci.yml`](../.github/workflows/ci.yml) (`python-compat` matrix :293); [`ciphers.py`](../src/forze/base/crypto/ciphers.py) (the existing `cryptography` import :16–17, `_KEY_INVALID_CODE` :29); [`entropy_source.py`](../src/forze/base/primitives/entropy_source.py) (`secure_random_bytes` :251); [`cpu.py`](../src/forze/base/primitives/cpu.py) (`run_cpu` :806); [RFC 0098](0098-cryptographic-resilience-program.md), [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md), [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md), [RFC 0106](0106-public-key-recipient-encryption.md), [RFC 0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md), [RFC 0109](0109-post-quantum-tokens-in-the-identity-plane.md); pyca's [changelog](https://cryptography.io/en/latest/changelog/) and [ML-DSA docs](https://cryptography.io/en/latest/hazmat/primitives/asymmetric/mldsa/); [NIST ACVP-Server](https://github.com/usnistgov/ACVP-Server).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), documents F4 F-03 and the test-matrix rows "Primitive KAT" and "Dependency/runtime"; F1 §Native providers and dependency strategy (PyCA, the SLH-DSA evaluation, liboqs); shared model invariant 3, adopted with RFCs 0098–0116.

---

## 1. Summary

forze raises its `cryptography` floor to `>=50`, the first line with everything the set needs:
ML-KEM and ML-DSA on the OpenSSL backend (48), typed external-mu signing (49) and the incremental
mu hasher (50). The lock is already 50.0.2, so the raise costs nothing for a fresh resolution.

A version is necessary and not sufficient: pyca built against an OpenSSL older than 3.5 refuses the
same operations. So a **native self-test** runs real operations once per process (key generation
from a known seed checked against a known-answer digest, a round trip, a tamper check) and reports
each primitive as `passed`, `unsupported` or `failed`. Any component that wires a post-quantum
primitive refuses to construct on anything but `passed`, and reports the result as RFC 0100
evidence at `verified` level.

**ML-DSA gets thin typed wrappers**; ML-KEM gets none, because its only consumer, RFC 0106's
recipient encryption, uses pyca's HPKE, which never hands forze a shared secret.

```python
from forze.base.crypto.mldsa import MlDsaSigningKey

key = MlDsaSigningKey.generate("ml-dsa-65")             # seed drawn from SecretEntropy; self-test gated
signature = key.sign(framed_message)                     # empty context, as RFC 9964 requires for JOSE
key.verifying_key().verify(signature, framed_message)    # any failure: core.crypto.signature_invalid
sealed = keyfile.seal(key.seed())                        # 32-byte seed is the only export (RFC 0107 seals it)
```

## 2. Motivation

**The declared floor admits versions where nothing post-quantum works.** `pyproject.toml:35` says
`cryptography>=44.0.1`. On 46 the `mlkem` and `mldsa` modules do not exist; on 47 they import and
every operation raises `UnsupportedAlgorithm` (pyca's 47.0.0 changelog: "Post-quantum algorithm
support requires AWS-LC or BoringSSL … most users will not have access to these APIs yet"). A
resolver that honours forze's floor can therefore install a forze whose post-quantum paths fail at
first use.

**A version check is not a capability check either.** The 48.0.0 changelog adds ML-KEM and ML-DSA
"when using OpenSSL 3.5.0 or later" and warns: "Going forward, we do not guarantee that all
functionality in cryptography will be available when building against OpenSSL." A distro build of
pyca 50 against an older system OpenSSL refuses these operations. The deployment's runtime images
decide which build is installed; only running the operation shows what works.

**Three RFCs consume these primitives and need one place for both answers:**

- RFC 0106 seals to ML-KEM and X-Wing recipients through pyca HPKE;
- RFC 0107's local signer holds ML-DSA keys, signs messages and external mu, and verifies;
- RFC 0109 issues ML-DSA access tokens and refuses a backend without working ML-DSA at construction.

Each would otherwise check versions its own way and wrap pyca its own way.

**F4 F-03 asks for exactly this:** "raise/document cryptography floor, run self-tests at startup,
gate PQ APIs behind explicit feature detection", with known-answer tests from NIST ACVP vectors
and a dependency/runtime matrix.

## 3. Current state

Verified against main `ab7851a93` and the probes in the program's upstream fact file (throwaway
virtual environments per pyca release).

**Pins.** The floor is `cryptography>=44.0.1` ([`pyproject.toml:35`](../pyproject.toml)); the lock
is 50.0.2 ([`uv.lock:991-992`](../uv.lock)); the latest release is 51.0.1 (2026-12-03), which fixed
two Fernet regressions in 51.0.0. `fido2>=2.2,<3` ([`pyproject.toml:170-172`](../pyproject.toml)),
locked at 2.2.1, declares `cryptography!=35,<52,>=2.6`, so the webauthn path caps the provider below
52. `requires-python` is `>=3.13,<3.16` (:4).

**What each pyca line can do** (operation probes, not imports):

| pyca (date) | Bundled OpenSSL | ML-KEM-768 encaps/decaps | ML-DSA-65 sign/verify | External mu |
| --- | --- | --- | --- | --- |
| 46.0.7 (2026-04-07) | 3.5.6 | no `mlkem` module | no `mldsa` module | — |
| 47.0.0 (2026-04-24) | 4.0.0 | imports; `UnsupportedAlgorithm` | imports; `UnsupportedAlgorithm` | — |
| 48.0.0 (2026-05-04) | 4.0.0 | works | works | no |
| 49.0.0 (2026-06-12) | 4.0.1 | works | works | `sign_mu`, `verify_mu` |
| 50.0.2 (2026-09-30), locked | 4.0.3 | works | works | plus `MLDSAMuHasher` |
| 51.0.1 (2026-12-03), latest | 4.1.1 | works | works | as 50 |

**The API on 50.0.2 and 51.0.1** (identical):

- **ML-KEM** (`asymmetric.mlkem`): `MLKEM768` and `MLKEM1024` key classes; `generate()`,
  `from_seed_bytes(64 B)`, `decapsulate(ct)`, `encapsulate() -> (shared_secret, ciphertext)`.
  ML-KEM-768 public key 1184 B and ciphertext 1088 B; ML-KEM-1024 both 1568 B; shared secret 32 B.
  A wrong-length ciphertext raises `ValueError`; a tampered one of the right length returns a
  different 32-byte secret with no exception (implicit rejection).
- **ML-DSA** (`asymmetric.mldsa`): `MLDSA44/65/87` key classes; `from_seed_bytes(32 B)`,
  `sign(data, context=None)`, `sign_mu(mu)` (64 B, else "mu must be 64 bytes"), `verify`,
  `verify_mu`; `MLDSAMuHasher(public_key, context)` with `update`, `copy`, `finalize() -> 64 B`,
  probed equal to FIPS 204's computation, and a `sign_mu` signature verifies through ordinary
  `verify`. Contexts up to 255 B (256 raises `ValueError`); a wrong or missing context is refused.
  There is no HashML-DSA. Signing is hedged: two signatures of one message differ, and there is no
  deterministic option.
- **Sizes:** ML-DSA-44 signature 2420 B, public key 1312 B; ML-DSA-65 3309 B and 1952 B; ML-DSA-87
  4627 B and 2592 B.
- **Private keys serialize as seeds only**: `private_bytes_raw()` is the 64-byte (ML-KEM) or 32-byte
  (ML-DSA) seed, PKCS#8 is the seed form (86 B and 54 B), and the docs say the method "never" returns
  the expanded key. That is the form RFC 9964 (ML-DSA in JOSE, May 2026) requires, where `priv` is
  the seed, and the one RFC 9881 (ML-DSA in X.509, October 2025) recommends; 9881 also permits the
  expanded key, or both.
- **Cross-implementation:** a pyca ML-DSA-65 signature, with and without context, verifies in
  PyCryptodome 4.7.0, and a pyca seed-form PKCS#8 imports there and signs for pyca.

**HPKE** (`hazmat.primitives.hpke`, since 47): KEMs `X25519`, `P256`, `P384`, `P521`, `MLKEM768`,
`MLKEM1024`, `MLKEM768_X25519` ("also known as X-Wing", per pyca's docs) and `MLKEM1024_P384`; KDFs
HKDF-SHA256/384/512 and SHAKE128/256; AEADs AES-128-GCM, AES-256-GCM, ChaCha20-Poly1305. The API is
single-shot, `Suite(kem, kdf, aead).encrypt(plaintext, public_key, info=None)`, returning `enc ‖ ct`,
with no AAD parameter, no PSK or Auth mode and no exporter. Encapsulation lengths are 1088, 1568,
1120 and 1665 B. Hybrid keys are built from component keys; there is no hybrid KEM outside HPKE.
pyca's docs cite only RFC 9180 (Informational) and do not name the draft revision behind the
post-quantum suites; draft-ietf-hpke-pq-05 and the X-Wing draft (-11) are drafts. PyCryptodome
interoperates only for ML-KEM-768 with HKDF-SHA256, so a suite id must pin KEM, KDF and AEAD.

**SLH-DSA** is absent from pyca 50 and 51: no module, and a key generated by the OpenSSL 4.1 CLI fails
to load with `UnsupportedAlgorithm`. PyCryptodome added all twelve FIPS 205 sets in 4.6.0
(2026-11-22); 4.7.0 is current and the 4.x line is about seven weeks old. Probed there,
SLH-DSA-SHA2-256s signs in 0.27 s and verifies in 1.9 ms with a 29792-byte signature; 128s signs in
0.11 s with 7856 bytes. Remote: Vault Transit offers `slh-dsa-sha2-256s` in its Enterprise edition,
GCP Cloud KMS only SLH-DSA-SHA2-128s at the SOFTWARE protection level, AWS KMS none. liboqs-python
0.16.0.2 states that "liboqs is designed for prototyping and evaluating quantum-resistant cryptography".

**In forze today.** `forze/base/crypto` already depends on `cryptography` for AES-GCM and
ChaCha20-Poly1305 ([`ciphers.py:16-17`](../src/forze/base/crypto/ciphers.py)). Nothing under `src/`
uses `mlkem`, `mldsa` or `hpke`. WebAuthn passkeys with ML-DSA already work by configuration: fido2
2.2.1 defines COSE −48, −49 and −50, and the lock's cryptography verifies them (RFC 0109 owns the
defaults). The `python-compat` job runs 3.13, 3.14 and 3.15 ([`ci.yml:293`](../.github/workflows/ci.yml))
after `uv sync --all-groups --all-extras`, so CI always tests the locked versions with every extra;
no job tests the lowest versions the declared ranges admit. Every CI job runs on a Linux x86-64
runner (`runs-on: ubuntu-latest` throughout `.github/workflows/`).

**Standards status.** FIPS 203, 204 and 205 are final (2024-08-13); NIST published errata planning
notes for FIPS 203 (2025-11-17) and FIPS 204 (2026-07-31, "several minor issues"). The ACVP-Server
repository is active (last pushed 2026-12-01). Implementing these standards is not FIPS validation:
no module in forze's dependency tree is claimed as validated here.

**Where the package was wrong or out of date:**

- F1 cites "PyCA 51.0.0" as the stable line. 51.0.1 is the latest; it fixes two regressions in 51.0.0.
- F1's "candidate floor >=48" is enough for ML-KEM and ML-DSA operations, and not for its own
  requirement that external mu be a distinct typed operation (`sign_mu`, 49) or for incremental mu
  (`MLDSAMuHasher`, 50), both of which RFC 0107 uses.
- F1's "OpenSSL 3.5 support appeared after earlier AWS-LC/BoringSSL support" and "SLH-DSA in OpenSSL
  does not prove PyCA exposes it" are confirmed, as is liboqs's prototyping disclaimer.

## 4. Goals / Non-goals

**Goals**

- A floor at which every primitive the set uses exists in the published wheels, with the reason
  for each version written down.
- A capability answer from operations, per primitive, available to construction-time refusals,
  the doctor command (0099) and RFC 0100 evidence.
- ML-DSA reachable through one small typed surface: lengths checked before the native call,
  message, context and external mu separate, seed-only export, forze's error codes.
- Known-answer evidence that the installed backend computes FIPS 203 and FIPS 204 correctly, not only
  self-consistently.
- A CI leg that installs the floor, so the declared range is tested at both ends.

**Non-goals**

- Implementing or patching any primitive (shared model invariant 3): no custom maths, no
  monkeypatching, no global registration, no algorithm chosen by a name in data.
- An ML-KEM wrapper or any public API that returns a KEM shared secret (§5.3).
- HashML-DSA or deterministic ML-DSA signing: pyca offers neither, and nothing in the set needs them.
- SLH-DSA in core, now or after P2. A second native library is never a core dependency.
- Recipient encryption (0106), signing ports and keysets (0107), tokens (0109), transport (0111, 0112).
- FIPS validation, and any claim that a construction is "quantum-proof".

## 5. Design

### 5.1 The floor

```toml
# pyproject.toml [project.dependencies] — proposed
"cryptography>=50",
```

| Version | What it adds that the set uses | Consumer |
| --- | --- | --- |
| 48 | ML-KEM and ML-DSA on the OpenSSL backend, so in the published wheels | 0106, 0107, 0109, WebAuthn |
| 49 | `sign_mu` and `verify_mu`, external mu as its own operation | 0107's `ExternalMuSigningPort` |
| 50 | `MLDSAMuHasher`; ML-DSA in pyca's default X.509 verifier; the fix for CVE-2026-69247 | 0107 P1 computes mu locally |

**Why 50 and not 48.** 48 gives working primitives and would force RFC 0107 to either drop its typed
external-mu operation or carry its own version gate, which is the scattering this RFC removes. 50.0.0
also carries a security fix, CVE-2026-69247: a supporting reason, not the deciding one. The lock is
already 50.0.2, so a fresh resolution changes nothing. The raise only bites an application
that pins `cryptography<50` beside forze, and it bites at resolution, with a clear conflict, rather
than at first use.

**No upper bound in core.** fido2's own `<52` applies wherever the webauthn path is installed, and a
core cap would only duplicate a constraint forze does not own. **The lock stays at 50.0.2.** Moving
it to 51.x is a separate change: 51 deprecates DSA, which the identity plane references at import
([`access_token.py:39`](../src/forze_identity/authn/services/access_token.py)), so that change carries
its own adjustment and is tracked on its own (row 5).

The floor is necessary, not sufficient: §5.4's self-test is the capability answer.

### 5.2 ML-DSA wrappers

```python
# forze/base/crypto/mldsa.py — proposed

MlDsaParameterSet = Literal["ml-dsa-44", "ml-dsa-65", "ml-dsa-87"]   # RFC 0100 primitive names

_SIZES: Final = {  # (public key, signature) in bytes; seeds are 32, mu is 64, context at most 255
    "ml-dsa-44": (1312, 2420), "ml-dsa-65": (1952, 3309), "ml-dsa-87": (2592, 4627),
}

@final
@attrs.define(slots=True, frozen=True)
class MlDsaVerifyingKey:
    parameter_set: MlDsaParameterSet
    _key: Any = attrs.field(repr=False, alias="key")     # the pyca public key

    @classmethod
    def from_public_bytes(cls, parameter_set: MlDsaParameterSet, raw: bytes) -> MlDsaVerifyingKey: ...
    def public_bytes(self) -> bytes: ...
    def verify(self, signature: bytes, message: bytes, *, context: bytes = b"") -> None: ...
    def verify_mu(self, signature: bytes, mu: bytes) -> None: ...
    def mu_hasher(self, *, context: bytes = b"") -> MlDsaMuHasher: ...

@final
@attrs.define(slots=True, frozen=True)
class MlDsaSigningKey:
    parameter_set: MlDsaParameterSet
    _key: Any = attrs.field(repr=False, alias="key")     # the pyca private key

    @classmethod
    def generate(cls, parameter_set: MlDsaParameterSet) -> MlDsaSigningKey:
        """``from_seed(parameter_set, secure_random_bytes(32))``: keys come from SecretEntropy."""
    @classmethod
    def from_seed(cls, parameter_set: MlDsaParameterSet, seed: bytes) -> MlDsaSigningKey: ...
    def seed(self) -> bytes: ...                         # the only private export; 32 bytes
    def verifying_key(self) -> MlDsaVerifyingKey: ...
    def sign(self, message: bytes, *, context: bytes = b"") -> bytes: ...
    def sign_mu(self, mu: bytes) -> bytes: ...           # exactly 64 bytes, from MlDsaMuHasher
    def __getstate__(self) -> NoReturn: ...              # raises TypeError: never pickled

@final
class MlDsaMuHasher:
    """Wraps ``MLDSAMuHasher``: mu over (public key, context, message), fed incrementally."""
    def update(self, data: bytes) -> None: ...
    def copy(self) -> MlDsaMuHasher: ...
    def finalize(self) -> bytes: ...                     # 64 bytes
```

The value over calling pyca directly is a short list, each item a rule a consumer would otherwise
re-implement:

- **Every length is checked before the native call**, from the table above, which matches RFC 0100's
  descriptor parameters for the ML-DSA suites. A public key, seed, mu or context of the wrong size
  never reaches OpenSSL.
- **Message, context and external mu are separate methods.** There is no `prehashed` flag and no
  boolean switch (F1). A digest cannot become mu by accident: `sign_mu` takes the 64 bytes
  `MlDsaMuHasher.finalize()` produces from the verifying key, the context and the message, and RFC
  0107's typed `ExternalMu` wraps exactly that value.
- **The context is a keyword with an empty default**, which is what RFC 9964 requires for JOSE and
  what RFC 0107's `fzsig1/*` suites fix. A context over 255 bytes is refused.
- **Keys come from forze's secret-entropy seam.** `generate` draws a seed from `secure_random_bytes`,
  so RFC 0100's entropy check covers key generation. The hedging randomness inside each signature is
  the backend's; forze exposes no deterministic signing.
- **Private keys leave only as the 32-byte seed** (the form RFC 9964 requires and RFC 9881 recommends), `repr=False`, and
  refuse pickling, so a signing key cannot cross `run_cpu(isolated=True)`'s pickle boundary or land in
  a log. Sealing the seed is the caller's (RFC 0107's signing key file).
- **Construction is gated by the self-test** (§5.4): `generate`, `from_seed` and `from_public_bytes`
  call `ensure_native(parameter_set)` and raise `configuration`/`core.crypto.native_unsupported`
  naming the primitive and the installed versions.
- **Errors are forze's** (§5.6). Every verification failure, wrong length included, is
  `authentication`/`core.crypto.signature_invalid`, the one code RFC 0107 uses at every boundary.

The wrappers are synchronous. Signing with ML-DSA-87 costs milliseconds; a caller on the event loop
offloads through `run_cpu` where a profile shows the need, not by default.

ML-DSA-44 is wrapped although no preset names it: WebAuthn authenticators may use COSE −48, and the
cost is one table row.

### 5.3 ML-KEM: no wrapper, and rules for the first raw consumer

Nothing in the set needs raw ML-KEM from forze. RFC 0106 seals through pyca's HPKE, which performs
encapsulation, decapsulation and key derivation inside one call and returns only plaintext or
`InvalidTag`; the self-test and the known-answer gate call pyca directly. A wrapper now would be an
API with no caller whose main method returns a shared secret.

The first construction that needs raw ML-KEM (a remote decapsulation port, say) follows these rules:

- the wrapper is a private module inside that construction's package, its importers restricted by an
  import-linter `protected` contract, as `forze_kits` and the integration packages already are;
- ciphertext and key lengths are checked against the suite descriptor before the native call, since
  a wrong length raises and a wrong ciphertext of the right length does not;
- the shared secret goes straight into the construction's key schedule and never into a return
  value, a log or an exception, because implicit rejection makes "decapsulation succeeded" meaningless
  on its own;
- every failure is one external outcome (RFC 0106's `core.crypto.recipient_open_failed`).

### 5.4 The native self-test

```python
# forze/base/crypto/selftest.py — proposed

NativePrimitive = Literal["ml-kem-768", "ml-kem-1024", "ml-dsa-44", "ml-dsa-65", "ml-dsa-87"]
NativeStatus = Literal["passed", "unsupported", "failed"]

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class NativeSelfTest:
    cryptography_version: str          # cryptography.__version__
    openssl_version: str               # the backend's openssl_version_text()
    results: Mapping[NativePrimitive, NativeStatus]

def native_self_test() -> NativeSelfTest:
    """Run every check once per process and memoize the result. Never runs at import."""

def ensure_native(primitive: NativePrimitive) -> None:
    """:raises CoreException: ``configuration``/``core.crypto.native_unsupported`` unless the
    primitive's status is ``passed``; the message names the primitive and both versions."""
```

Per primitive, in order, with the first failure deciding:

1. **Key generation from a fixed seed** must yield a public key whose SHA-256 equals an embedded
   digest taken from the ACVP key-generation vectors. This is a known answer, so a backend that is
   consistently wrong fails, which a round trip alone would not catch.
2. **A round trip**: ML-KEM encapsulate then decapsulate yields equal secrets; ML-DSA sign then
   verify passes with an empty context and with a non-empty one.
3. **A tamper check**: an ML-KEM ciphertext with one flipped bit decapsulates without raising to a
   different secret (implicit rejection is present); an ML-DSA signature with one flipped bit, or the
   wrong context, is refused.
4. **External mu (ML-DSA)**: `sign_mu(mu_hasher(context).finalize())` verifies through ordinary
   `verify(message, context)`.

`UnsupportedAlgorithm`, or a missing attribute on an older pyca, is `unsupported`; any other exception
or mismatch is `failed`. The checks take a few milliseconds and run once per process: on first call
to `ensure_native`, which a post-quantum component makes at construction (RFC 0107's local signer,
RFC 0109's `MlDsaSigner`, RFC 0106's suites), and from RFC 0099's `forze crypto doctor`. A deployment
that wires no post-quantum primitive never pays for it. The self-test never imports-and-assumes:
on pyca 47 every import succeeds and every operation fails.

**Evidence.** The component that wires a primitive maps the result into its own RFC 0100
`CryptoEvidence`: `implementation="pyca/cryptography"`, `provider_version` with both versions,
`level=verified`, `verification="passed"` or `"failed"`. An `unsupported` primitive never gets that
far, because construction refuses. The self-test is a known-answer smoke test of the installed
backend, not a validation of it.

RFC 0106 adds its HPKE suites to `NativePrimitive` with one known-answer check each when it ships;
this RFC defines the mechanism, not every entry.

### 5.5 The known-answer gate (CI)

- **Vectors.** A bounded subset of NIST ACVP-Server vectors is vendored under
  `tests/support/vectors/acvp/` (proposed): ML-KEM key generation and encapsulation/decapsulation,
  including the decapsulation cases for modified ciphertexts, for ML-KEM-768 and 1024; ML-DSA key
  generation and signature verification, with and without context and in the external-mu interface
  where the vectors carry it, for ML-DSA-44, 65 and 87. The source commit and each file's SHA-256 are
  recorded in the test module, so an update is a visible diff.
- **What can be checked.** Key generation from seed, decapsulation and verification are deterministic
  and checked byte for byte. ML-DSA signature generation is not: pyca signs hedged and offers no
  deterministic mode, so signing is checked by verifying the result, not by comparing it with a vector.
- **Errata.** FIPS 203 and FIPS 204 carry errata planning notes. When NIST publishes a revision or
  ACVP changes a vector set, the vectors are re-pulled; a vector whose expected value changes is
  reviewed as a finding, never accepted silently.
- **Negative sizes.** Each wrapper refuses a wrong-length public key, seed, signature and mu, and a
  256-byte context (255 passes), before any native call; a wrong-length ML-KEM ciphertext raises in
  pyca and a right-length wrong one does not (the property §5.3 relies on).
- **Operation separation.** A signature made with context A fails under context B and under the empty
  context; a `sign_mu` signature verifies through `verify`; `sign_mu` refuses 32 bytes.

### 5.6 Error codes

| Code | Kind | Raised when |
| --- | --- | --- |
| `core.crypto.native_unsupported` | `configuration` | `ensure_native` finds a primitive not `passed`; at construction, never per call |
| `core.crypto.signature_invalid` | `authentication` | any ML-DSA verification failure, wrong length included (RFC 0107's code) |
| `core.crypto.key_invalid` | `validation` | a public key or seed of the wrong length, or bytes the backend refuses to load |
| `core.crypto.pq_argument_invalid` | `validation` | a context over 255 bytes or a mu that is not 64 bytes, on the signing side |

`core.crypto.key_invalid` is distinct from the existing `core.crypto.aead_key_invalid`
([`ciphers.py:29`](../src/forze/base/crypto/ciphers.py)), which stays the AEAD's. Messages carry the
parameter set and expected size, never key or signature bytes.

### 5.7 CI and the dependency matrix

- **The locked versions, every interpreter.** The `python-compat` legs (3.13, 3.14, 3.15) already sync
  the lock with every group and extra; the known-answer gate and wrapper tests are ordinary unit tests
  and run there. That covers F4's combined-extras row: authn, oidc, webauthn (and so fido2's cap),
  vault and the KMS extras resolve together.
- **The floor, one leg (new).** One job on 3.13 syncs the lock with every extra, replaces
  `cryptography` with the lowest release the floor admits (50.0.0) and runs the unit suite, so the
  declared floor, under fido2's cap, is tested at least once. Only `cryptography` moves: lowering
  every direct dependency (`--resolution lowest-direct`) would test floors this RFC does not set,
  and may not resolve on 3.13. Without the leg, the floor is a claim no job checks.
- **Platforms.** forze ships no native code. The platform-specific part is pyca's wheel, which pyca
  builds and tests per platform, and the self-test (§5.4) runs on whatever platform a deployment
  uses and reports what it finds. F4's linux arm64 leg is therefore demand-gated on a
  platform-specific failure, and macOS and Windows are out of scope (§8).
- **Backends other than the wheels** (a distro build against system OpenSSL) are the deployment's
  runtime images' concern; the self-test reports what it finds there (RFC 0098 gate G1).

### 5.8 SLH-DSA evaluation (P2)

RFC 0107's diverse signing roots and RFC 0100's `PQ_DIVERSE` want a hash-based family that pyca does
not offer. P2 evaluates the candidates and records a result; it adds nothing to core.

| Candidate | Sets | Custody | Fact recorded in §3 |
| --- | --- | --- | --- |
| PyCryptodome ≥4.6.0, in process | all twelve FIPS 205 sets | software | 4.x is about seven weeks old; 256s signs in 0.27 s |
| Vault Transit | includes `slh-dsa-sha2-256s` | remote | Enterprise edition only |
| GCP Cloud KMS | SLH-DSA-SHA2-128s only | remote, SOFTWARE level | no 256s |

The evaluation passes for a candidate only if all of these hold:

- the ACVP SLH-DSA key generation and verification vectors pass for the sets RFC 0107 names;
- signatures cross-verify against a second implementation in both directions;
- the API takes a context and keeps hedged signing as its default;
- for an in-process library, the release cadence and changelog over the evaluation window show no
  API break in the signing surface;
- signing cost fits the rare records it would sign (RFC 0107 signs keyset records and checkpoints,
  not requests).

A passing in-process candidate becomes an optional extra (name proposed: `slhdsa`), imported only by
one module, through the same self-test mechanism (§5.4). An import-linter contract over an external
package enforces that only with `include_external_packages = true`, which the root configuration
([`pyproject.toml:1004`](../pyproject.toml)) does not set today; the extra's PR sets it.
A remote candidate is an RFC 0107 adapter, not a dependency here. **liboqs is research and interop
testing only**: its own README scopes it to prototyping, so it is never a runtime dependency or extra.

### Alternatives considered

- **Floor at 48.** The minimum for working primitives; leaves typed external mu and incremental mu
  behind per-feature version checks in RFC 0107. Rejected (row 4).
- **Floor at 49.** Gives `sign_mu`; RFC 0107 P1 computes mu locally with `MLDSAMuHasher` (50). The lock
  makes 50 free. Rejected.
- **No floor change, a runtime check only.** Keeps the widest range; lets a resolver install versions
  that cannot work and moves the refusal from install to first use. Rejected.
- **An ML-KEM wrapper now.** Symmetry with ML-DSA; an API with no caller whose result is a shared
  secret. Rejected (row 10).
- **A version check instead of a self-test.** Cheaper; wrong for distro builds, which the 48.0.0 note
  warns about. Rejected (row 2).
- **PyCryptodome for ML-DSA too.** One library for all three families; a second native library in
  core for primitives pyca already provides. Rejected.

## 6. Tests

Mapped to F4's test matrix.

- **Primitive KAT** (`tests/unit/test_forze/base/crypto/test_mlkem_kat.py`, `test_mldsa_kat.py`,
  proposed): the vendored ACVP subsets of §5.5, byte for byte where deterministic; the recorded
  vector digests match the files.
- **Wrapper contract** (`test_mldsa.py`): every size refusal before the native call, asserted by a
  double that raises if reached; message, context and mu separation; seed round trip; `repr` carries no
  key bytes; pickling a signing key raises; `generate` draws from a bound known-answer `SecretEntropy`
  in the test, proving it uses the seam.
- **Self-test** (`test_selftest.py`): `passed` on the CI wheels for every primitive; `unsupported` when
  the backend raises `UnsupportedAlgorithm` (simulated by a double for the pyca entry points, standing
  in for pyca 47 or a distro build); `failed` when the fixed-seed digest is wrong; memoized (one run
  across many calls); never invoked at import (importing `forze.base.crypto` with the double armed
  runs nothing); `ensure_native` raises `native_unsupported` naming the primitive.
- **Dependency/runtime**: the existing 3.13/3.14/3.15 legs on the lock, and the new floor leg (§5.7).
- **Cross-implementation** (scheduled, optional extra installed in the job only): pyca ML-DSA-65
  signatures verify in PyCryptodome and back, as the fact file probed; a skip is reported as a skip.
- **Not tested here:** suite framing and keysets (RFC 0107), HPKE suites (RFC 0106), JOSE (RFC 0109).

## 7. Docs

- [`installation.md`](../pages/docs/get-started/installation.md): the floor and why, fido2's cap on
  the webauthn path, and that post-quantum features need a pyca build whose backend supports them,
  which `forze crypto doctor` reports.
- [`encryption.md`](../pages/docs/identity-tenancy-enc/encryption.md): a short "post-quantum
  primitives" section: what forze uses from pyca, what it does not offer (raw ML-KEM, HashML-DSA,
  SLH-DSA in core), and the self-test's three statuses.
- [`errors.md`](../pages/docs/reference/errors.md): the four codes.
- Wording that must hold: "implements FIPS 203/204" never becomes "FIPS validated"; no page calls a
  primitive or construction "quantum-proof" or "AI-proof"; X-Wing and PQ HPKE are named as drafts.

## 8. Out of scope

- Recipient encryption and its HPKE suites (0106); signing ports, keysets, cloud signing adapters and
  the signing key file (0107); ML-DSA tokens and WebAuthn defaults (0109); TLS groups (0111, 0112).
- Suite ids, descriptors, policy and evidence (0100); the census and doctor command (0099).
- Bumping the lock past 50, which travels with its own compatibility change (row 5).
- CI legs on linux arm64, macOS or Windows (§5.7). The self-test reports each deployment's platform.
- A FIPS-validated provider. If a deployment needs one, that is a separate deliverable (shared model §7).

## 9. Risks

- **The floor conflicts with an application's own pin.** It fails at resolution with a named
  conflict; the docs say why 50.
- **pyca changes an API in a later major.** The wrappers are the one place that would change, and the
  self-test and known-answer gate show it on the next lock bump.
- **A deployment's pyca build lacks a primitive.** Construction refuses with the versions in the message,
  rather than failing at first signature; `forze crypto doctor` shows it before deployment.
- **Vendored vectors drift from ACVP or the errata.** The recorded commit and digests make an update
  explicit; §5.5's errata rule makes a changed answer a review, not a sync.
- **SLH-DSA demand arrives before P2 concludes.** The remote candidates need no dependency here; an
  RFC 0107 adapter can come first.

## 10. Unresolved questions

- **The floor gates P1.** Row 4 is graded `LOCKED` because RFCs 0106, 0107 and 0109 build on it. That
  is a grade, not an acceptance: the maintainer's review of the floor gates P1, and a different
  floor would be appended as a new row.
- Which SLH-DSA provider, if any, backs a diverse root (row 21; RFC 0098 row 23).
- When the lock moves to 51.x (row 22).
- The final module and class names (row 23).

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | forze implements and patches no primitive: no custom maths, no monkeypatching, no global registration, no algorithm chosen by a name in data. pyca is the one native provider in core (shared model invariant 3; RFC 0098 row 3). RFCs 0106, 0107 and 0109 build on it. |
| 2 | `LOCKED` | Capability is decided by running operations, never by an import or a version check. `unsupported` never reads as available. RFC 0109's and RFC 0107's construction-time refusals rest on it. |
| 3 | `LOCKED` | Message signing, signing with a context and external-mu signing are separate typed operations; there is no boolean or prehash switch, and no HashML-DSA. RFC 0107's `ExternalMuSigningPort` rests on it. |
| 4 | `LOCKED` | The core floor is `cryptography>=50`: 48 for working primitives in the wheels, 49 for `sign_mu`, 50 for `MLDSAMuHasher` and ML-DSA in the default X.509 verifier, with the fix for CVE-2026-69247 as a supporting reason. The lock already meets it. Locked because RFCs 0106, 0107 and 0109 build on it; the maintainer's review of the floor gates P1 (§10). |
| 5 | `ASSUMED` | No upper bound in core; fido2's `<52` applies on the webauthn path. The lock stays at 50.0.2; moving to 51.x is a separate change that carries the adjustment for 51's DSA deprecation. |
| 6 | `ASSUMED` | ML-DSA wrappers `MlDsaSigningKey`, `MlDsaVerifyingKey` and `MlDsaMuHasher` live in `forze/base/crypto/mldsa.py` and cover ML-DSA-44, 65 and 87. |
| 7 | `ASSUMED` | Every length is checked before the native call, from a size table equal to RFC 0100's descriptor parameters. The context is a keyword defaulting to empty and capped at 255 bytes. **Amended by row 25.** |
| 8 | `ASSUMED` | `generate` seeds from `secure_random_bytes`; per-signature hedging is the backend's; no deterministic signing is exposed. |
| 9 | `ASSUMED` | The only private export is the 32-byte seed; keys are `repr=False` and refuse pickling. **Amended by row 27.** |
| 10 | `ASSUMED` | No ML-KEM wrapper and no public API returning a KEM shared secret. The first raw consumer gets a private module behind a `protected` contract, lengths checked first, the secret consumed only by its key schedule, one external failure. |
| 11 | `ASSUMED` | `native_self_test()` is memoized per process and runs on first `ensure_native`, at construction of a post-quantum component, or from the doctor command; never at import, never per call. |
| 12 | `ASSUMED` | Self-test content per §5.4: a fixed-seed known-answer digest, a round trip, a tamper check, and external-mu equivalence for ML-DSA. `UnsupportedAlgorithm` is `unsupported`; anything else is `failed`. |
| 13 | `ASSUMED` | The component wiring a primitive maps the self-test into its RFC 0100 evidence at `verified` level; the self-test itself reports nothing. |
| 14 | `ASSUMED` | The known-answer gate vendors a bounded ACVP subset with its commit and file digests recorded; deterministic operations are checked byte for byte, ML-DSA signing by verification; a changed expected value after errata is reviewed. **Amended by row 24.** |
| 15 | `ASSUMED` | One new CI leg on 3.13 runs the unit suite over the locked environment with only `cryptography` replaced by the floor's lowest release (50.0.0); the existing 3.13–3.15 legs cover the locked versions with every extra. A linux arm64, macOS or Windows leg is out of scope; the self-test reports each deployment's platform. |
| 16 | `ASSUMED` | Codes per §5.6: `native_unsupported` (configuration), `signature_invalid` (authentication, shared with RFC 0107), `key_invalid` and `pq_argument_invalid` (validation). **Amended by row 26.** |
| 17 | `ASSUMED` | pyca's HPKE facts are recorded here and its suites are RFC 0106's, including their self-test entries. |
| 18 | `ASSUMED` | SLH-DSA is never core. Only a candidate passing every §5.8 criterion becomes an optional extra, imported by one module, enforced by an import-linter contract with `include_external_packages = true`. |
| 19 | `ASSUMED` | liboqs is research and interop testing only, never a runtime dependency or extra. |
| 20 | `ASSUMED` | ML-DSA-44 is wrapped although no preset names it, for WebAuthn's COSE −48. |
| 21 | `OPEN` | Which SLH-DSA provider, if any, backs a diverse signing root: PyCryptodome ≥4.6 in process, Vault Enterprise, or GCP at 128s only (shared model §7; RFC 0098 row 23). Settled by the P2 evaluation against RFC 0107's root requirements. |
| 22 | `OPEN` | When the lock moves to cryptography 51.x. Settled by a change that also adjusts the DSA reference in the identity plane and confirms fido2 still resolves. |
| 23 | `OPEN` | The final public names (`MlDsaSigningKey`, `MlDsaVerifyingKey`, `MlDsaMuHasher`, `NativeSelfTest`, `ensure_native`), which F1 leaves to maintainers. Settled at P1 review. |
| 24 | `ASSUMED` | **ML-KEM decapsulation answers come from seed-format vectors, and encapsulation is checked by round trip.** pyca takes no `m`, so no vector can fix an encapsulation's output. Amends row 14. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-800 (Unit 72). |
| 25 | `ASSUMED` | **The ML-DSA size table equals FIPS 204's values.** RFC 0100's catalogue has no ML-DSA suite, so there are no descriptor parameters to equal. When RFC 0107 catalogues its ML-DSA suites, a test compares their parameters with the table. Amends row 7. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-802 (Unit 72). |
| 26 | `ASSUMED` | **An unknown parameter set is `key_invalid`, and an over-long context given to `mu_hasher` is `pq_argument_invalid`.** §5.6's table names neither refusal. Amends row 16. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-804 (Unit 72). |
| 27 | `ASSUMED` | **A signing key refuses copying as well as pickling.** Amends row 9. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-805 (Unit 72). |

## 12. Phasing

- **P1** (execution-ready; one PR): the floor; `mldsa.py`; `selftest.py`; the four codes; the vendored
  vectors and the §6 suites; the floor CI leg; the §7 pages. It starts after the maintainer's review
  of the floor (§10). It precedes RFC 0107 P1, RFC 0109 P2 and RFC 0106's post-quantum suites, and it
  needs only RFC 0100's names for the size table.
- **P2** (evaluation): the SLH-DSA candidates against §5.8, recorded as a decision row here and in RFC
  0107. An optional extra follows only if a candidate passes.
- **Later:** HPKE self-test entries with RFC 0106; the lock bump to 51.x when row 22 settles.
