# RFC 0106 — Public-key recipient encryption

- **Status:** 📝 Draft — review-gated. Production use needs two things first: an independent
  review of the exact construction, and interoperability tests against a second implementation
  (row 1). The interface is designed now. P1 (native seal and open, refused under a production
  posture) is demand-gated on a named consumer.
- **Scope:** Encrypting to a public key that someone else manages, so that whoever seals a value
  cannot open it and needs no symmetric key it shares with the reader. The construction is
  KEM-DEM:
  - a random data key per envelope;
  - one HPKE (RFC 9180, base mode) stanza per authorized recipient, each wrapping that data key;
  - the payload sealed once with a symmetric suite, inside RFC 0104's v2 container.

  The RFC covers:
  - the ports and value types;
  - the candidate suites and the rule that every stanza meets one policy;
  - the header body and its bounds;
  - one externally visible failure;
  - what revoking a recipient does and does not do;
  - which KMS providers could hold a recipient's private key, and what blocks each;
  - an age adapter as a separate, demand-gated format.

  **No change to existing ports.** `KeyManagementPort` and every cipher port stay as they are.
  Recipient encryption never sits on the field path.

  **Not covered:**
  - the cryptography floor and the native self-test (RFC 0101); this RFC reaches ML-KEM only
    through pyca's HPKE;
  - the suite catalogue and policy vocabulary (RFC 0100);
  - the private-key file format (RFC 0107 §5.8, its row 11);
  - sender authentication (RFC 0107);
  - whether portability archives adopt recipient mode (RFC 0113);
  - the transport leg to a remote KMS (RFC 0111);
  - deployment secrets encrypted with SOPS or age by the release and distribution tooling.
- **Related:**
  - [`aead.py`](../src/forze/base/crypto/aead.py) and [`envelope.py`](../src/forze/base/crypto/envelope.py)
    (the symmetric primitives a recipient envelope reuses);
  - [`contracts/crypto/ports.py`](../src/forze/application/contracts/crypto/ports.py)
    (`KeyManagementPort` :14);
  - [`_crypt.py`](../src/forze_kits/integrations/portability/_crypt.py) (`ArchiveSealer` :60) and
    [`manifest.py`](../src/forze_kits/integrations/portability/manifest.py) (`ArchiveEncryption`,
    `key_id`, `wrapped_dek`);
  - [`cpu.py`](../src/forze/base/primitives/cpu.py) (`run_cpu` :806);
  - [`forze_kms/local`](../src/forze_kms/local/key_file.py) (where native private keys would live);
  - [GCP KMS client](../src/forze_kms/gcp/kernel/client/client.py) and
    [AWS KMS client](../src/forze_kms/aws/kernel/client/client.py);
  - [RFC 0098](0098-cryptographic-resilience-program.md),
    [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md),
    [RFC 0101](0101-native-ml-kem-and-ml-dsa-primitives-and-the-cryptography-floor.md),
    [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md),
    [RFC 0104](0104-envelope-v2-an-authenticated-header-and-dispatch-by-suite.md),
    [RFC 0105](0105-crypto-migration-plan-execute-verify.md),
    [RFC 0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md),
    [RFC 0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md),
    [RFC 0113](0113-signed-portability-manifests.md);
  - [encryption docs](../pages/docs/identity-tenancy-enc/encryption.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F2
  §ML-KEM public recipient encryption; shared model invariant 4 and the reference ledger rows for
  RFC 9180, PQ HPKE, X-Wing, age and SOPS; document F4 F-11; adopted with RFCs 0098–0116.

---

## 1. Summary

Every envelope forze writes today is symmetric. The same KMS key wraps and unwraps the data key,
so anyone allowed to seal through a KMS key can usually open through it too.

Some data has to be sealed by a party that must not read it:

- an export handed to an offline recipient;
- an escrow or recovery copy;
- a write-only drop;
- a transfer to another organization.

That needs public-key encryption, and anything new built for it should resist an adversary who
records ciphertext now and attacks it with a quantum computer later.

This RFC designs the interface now and refuses production use until the exact construction is
independently reviewed and tested against a second implementation:

- **Seal.** `RecipientSealPort.seal(plaintext, *, recipients, aad)` picks a random data key and
  seals the payload once with a symmetric v2 suite. For each recipient it then runs one HPKE
  base-mode encryption of the data key to that recipient's public key, using pyca's HPKE.
- **Open.** `RecipientOpenPort.open(blob, *, aad)` finds the one stanza addressed to a key it
  holds, by fingerprint and without trial decryption. It decapsulates, checks the data key against
  a commitment in the header, and opens the payload. Every failure looks the same from outside.

The candidate suites are:

- **X-Wing** (ML-KEM-768 combined with X25519), which is what age's PQ recipients and GCP's
  recommended KEM use;
- **pure ML-KEM-768**, the only suite shown to interoperate with an independent implementation;
- **ML-KEM-1024**, for the high profile.

There is no classical-only suite. Each candidate pins its KEM, its KDF and its AEAD. PQ HPKE and
X-Wing are drafts. pyca ships their codepoints anyway, as stable API, without naming the draft
revision. Accepting those codepoints, or waiting for the RFC, is an open decision.

Every stanza in an envelope must meet the same policy, because recipients are an OR: an envelope
is as weak as its weakest stanza. "Hybrid" means a reviewed combiner inside one KEM, never two
stanzas.

Revoking a recipient protects only envelopes sealed afterwards. There is no forward secrecy, and
an envelope proves nothing about who sealed it.

## 2. Motivation

- **A KMS envelope gives the writer read access.** `ArchiveSealer` mints a per-archive data key
  under a KMS key and puts the wrapped key in the manifest
  ([`_crypt.py`](../src/forze_kits/integrations/portability/_crypt.py) :60–82). An importer must
  then reach the same KMS key, and so can the exporter. A recipient who holds their own private
  key, with the exporter holding only the public half, is a different trust relation. The KMS port
  cannot express it.
- **There is no public-key encryption in forze at all.** A search of `src/` finds no HPKE, X25519,
  RSA-OAEP or ML-KEM call. Building it now means building it post-quantum from the start, with no
  classical readers to keep.
- **The tools are arriving faster than the standards.**
  - pyca's HPKE exposes ML-KEM-768, ML-KEM-1024, X-Wing and ML-KEM-1024+P-384 suites. The
    module exists since 47.0.0, but its PQ suites work on the published wheels only from 48.0.0;
  - age 1.4.0 makes PQ keys its default;
  - GCP Cloud KMS offers ML-KEM and X-Wing keys.

  The PQ HPKE specification and X-Wing are still drafts. A design that names what it will accept,
  and gates production on review, avoids persisting envelopes under codepoints that later prove
  wrong.
- **Shared model invariant 4** sets the bar. A classical/PQ hybrid must use a reviewed combiner,
  parallel encryption to classical and PQ recipients is an OR, and every independent decryption
  path must meet the confidentiality policy.

## 3. Current state

**forze:**

- **No asymmetric encryption.** The symmetric primitives are `AesGcmAead` and
  `ChaCha20Poly1305Aead` ([`ciphers.py`](../src/forze/base/crypto/ciphers.py)), and every
  envelope is `FZEv` or `FZEc` under a KMS-wrapped data key (RFC 0104 §3).
- **Archive encryption.** `ArchiveSealer` frames the archive with `seal_chunk` and `open_chunk`
  under one data key, and the manifest's `ArchiveEncryption` names `key_id` and `wrapped_dek`.
- **Dependencies.** cryptography is locked at 50.0.2, and the declared floor is `>=44.0.1`
  (`pyproject.toml`). RFC 0101 owns raising it.
- **Precedents in sibling RFCs.** RFC 0107 keeps private keys out of the KMS master-key file
  (§5.8). It runs native public-key work through `run_cpu` under a semaphore (its row 10), and it
  has consumers take signers as arguments instead of a dep key in P1 (its row 18).

**pyca HPKE, probed on 50.0.2 and 51.0.1:**

- **Module and KEMs.** The module is `cryptography.hazmat.primitives.hpke`. Its KEMs include
  `MLKEM768`, `MLKEM1024`, `MLKEM768_X25519` (the docs call it X-Wing) and `MLKEM1024_P384`. The
  KDFs are `HKDF_SHA256/384/512`, `SHAKE128` and `SHAKE256`. The AEADs are AES-128-GCM,
  AES-256-GCM and ChaCha20-Poly1305.
- **API.** It is single-shot only:
  - `Suite(kem, kdf, aead).encrypt(plaintext, public_key, info=None)` returns `enc ‖ ct`, and
    `decrypt` reverses it;
  - there is **no AAD parameter**, no PSK or Auth mode, and no exporter;
  - a tampered ciphertext and a wrong `info` both raise `InvalidTag`.
- **Encapsulation lengths.**

  | KEM | `enc` length |
  | --- | --- |
  | ML-KEM-768 | 1088 |
  | ML-KEM-1024 | 1568 |
  | X-Wing | 1120 |
  | ML-KEM-1024+P-384 | 1665 |

- **Keys and documentation.** Hybrid private keys are built from component keys. The docs cite
  RFC 9180 and "X-Wing", but name no draft revision or codepoint source.
- **Interop with PyCryptodome 4.7.0's HPKE:**
  - ML-KEM-768 + HKDF-SHA256 + AES-256-GCM **interoperates**;
  - the same KEM with SHAKE256 or HKDF-SHA384 does not, because PyCryptodome fixes the KDF per
    KEM, so a suite id must pin the KDF;
  - X-Wing interop is untested, because PyCryptodome cannot import pyca's hybrid keys.

**Standards status:**

| Specification | Status |
| --- | --- |
| FIPS 203 (ML-KEM) | Final (2024-08-13); NIST has noted a planned revision. |
| SP 800-227 (KEM guidance) | Final (2025). |
| RFC 9180 (HPKE) | Informational, IRTF (2022). Its successor is in the RFC Editor queue. |
| draft-ietf-hpke-pq (PQ HPKE) | WG draft, revision 05 (2026-07-06). |
| draft-connolly-cfrg-xwing-kem (X-Wing) | Independent submission, revision 11 (2026-09-23). |
| draft-irtf-cfrg-hybrid-kems (generic hybrid KEMs) | Revision 12. |

**Tools and providers:**

- **age.** Native PQ recipients (HPKE with X-Wing, `age1pq1…`) arrived in 1.3.0 (2025-12-27).
  In 1.4.0 (2026-12-01), `age-keygen` defaults to PQ keys and `age` warns on any non-PQ key.
- **SOPS.** Hybrid age identities arrived in 3.12.0, and the latest release is 3.13.3.
- **GCP Cloud KMS.** It offers `ML_KEM_768`, `ML_KEM_1024` and `KEM_XWING` keys, at the SOFTWARE
  protection level only, with purpose `KEY_ENCAPSULATION`. Encapsulation is done locally;
  decapsulation is a remote call. The locked `google-cloud-kms` 3.19.0 exposes all of it.
- **AWS KMS.** It offers `ML_KEM_512/768/1024`, with `Encapsulate` and `Decapsulate`, which
  return the shared secret. forze's async SDK chain cannot call either operation:
  - botocore first has them in 1.43.119;
  - aiobotocore 3.10.0 caps botocore below 1.43.118;
  - aioboto3 15.5.0 pins aiobotocore 2.25.1.
- **Vault Transit.** It offers no ML-KEM.
- **Yandex Cloud KMS.** No KEM offering was verified.

**The package, checked:**

| Package claim | Verdict |
| --- | --- |
| "Pure ML-KEM-768/1024 is standardized at primitive level; hybrid HPKE and X-Wing are drafts" | Correct. Note that pyca already exposes the draft-codepoint suites as stable API. Using a primitive from a final standard does not make the HPKE construction final. |
| "If age format suits portable file use, consider a native age adapter as distinct format" | Correct as design. Out of date on age: 1.4.0 makes PQ the default (§5.9). |
| "A vetted provider may expose KEM; that alone does not provide authenticated encryption protocol" | Correct, and more binding than stated. pyca's HPKE `decrypt` takes a private-key object. It has no way to accept a shared secret computed by a remote KMS, so a KMS-held recipient key needs a separately reviewed composition (§5.8). |
| "Remote KMS decapsulation output transport must be protected" | Correct. AWS `Decapsulate` returns the plaintext shared secret, and so does any remote decapsulation. |
| `recipient.py` in F1's module sketch | Not binding. The layout follows forze's layers (§5.10). |

## 4. Goals / Non-goals

**Goals**

- An interface that consumers can design against now. Recipient keys, a sealer and an opener, with
  no consumer needing to know the KEM.
- The sealer holds only public keys. Nothing it holds or calls can open what it sealed.
- Every stanza meets the policy's confidentiality requirement, and an envelope with a stanza that
  does not is refused at seal and at open.
- One construction per suite id, pinned down to the KDF, built from a vetted HPKE implementation.
  Never a raw KEM output concatenated into a homemade key derivation.
- Strict bounds before any native call, and a single externally visible failure for every way an
  open can fail.
- Production refused until review and interop pass, enforced by the production posture, not by
  documentation.
- Honest limits. Revocation is future-only, there is no forward secrecy, and there is no sender
  authentication.

**Non-goals**

- **Not field encryption.** Document fields keep symmetric keyring data keys. A recipient stanza
  of more than 1 KiB per value is the wrong cost on a hot path, and `RecipientSealPort` does not
  implement `FieldCipherPort`.
- **Not a TLS substitute.** Static recipient keys have no forward secrecy. Live traffic uses TLS
  (RFC 0111).
- **Not sender authentication.** Anyone with a recipient's public key can seal to it. Origin is a
  signature (RFC 0107).
- **Not an AND across KEM families.** That needs a reviewed generic combiner, and none is final
  (§8).
- **Not a classical recipient path.** There are no recipient readers to stay compatible with.
- **Not SOPS or age for deployment secrets.** The release and distribution tooling encrypts those.
  The package's SOPS version floor is that tooling's to apply.

## 5. Design

### 5.1 Construction

```text
seal(plaintext, recipients, aad):
  dek     = 32 random bytes                       (SecretEntropy seam)
  commit  = HKDF-SHA-256(dek, info="forze/recipient/v1/commit")[:32]
  for r in recipients:                            (≤ max_recipients, fingerprints distinct)
      enc_r ‖ wrap_r = HPKE(suite.kem, suite.kdf, suite.aead).encrypt(dek, r.public_key,
                                                                     info=transcript(r))
  header  = recipient body (§5.3)
  payload = suite.payload_aead(dek).seal(nonce, plaintext,
                                         AD = prefix ‖ header ‖ u32(len aad) ‖ aad)   (RFC 0104 rule)
```

- **One data key per envelope**, never reused or cached. The data key, never the payload, is what
  HPKE encrypts, so the cost per recipient is fixed whatever the payload size.
- **The transcript.** pyca's HPKE has no AAD parameter, so `info` is the only channel that binds
  context into each stanza. `transcript(r)` is a canonical, length-framed encoding of:
  - a domain label;
  - the suite code;
  - the recipient's fingerprint and key version;
  - the purpose (KEM, per RFC 0100);
  - a SHA-384 digest of the caller's AAD.

  A stanza therefore opens only for the recipient, suite and context it was made for. The `enc`
  value is bound by the KEM and the HPKE key schedule. The review confirms this per suite.
- **The whole header is in the payload's associated data**, so stripping, adding, reordering or
  substituting a stanza fails the payload for every recipient. That is the F4 Downgrade gate's
  "attacker strips recipient".
- **Key commitment.** AES-GCM is not key-committing. A sealer could therefore wrap different data
  keys for different recipients so that each of them opens one ciphertext to a different
  plaintext. Every recipient checks `commit` against the data key it unwrapped before it opens the
  payload. age's header MAC, keyed from the file key, serves the same purpose. The exact
  commitment is the review's (row 9).
- **The payload suite** is a symmetric suite of RFC 0104's v2 family, whole-value or chunked. The
  recipient suite id names it, so the KEM, the KDF, the stanza AEAD and the payload AEAD are fixed
  together (RFC 0100: a suite defines the whole construction).

### 5.2 Suites

The ids below are proposals. RFC 0100's catalogue owns them, with purpose `kem`.

| Suite id (proposal) | KEM | KDF | AEAD (stanza and payload) | Why | Status |
| --- | --- | --- | --- | --- | --- |
| `fzrc1/xwing-hkdf-sha256-aes-256-gcm` | X-Wing (ML-KEM-768 + X25519) | HKDF-SHA256 | AES-256-GCM | Matches age's PQ recipients and GCP's recommended KEM. It keeps a classical component inside a combiner. | candidate; interop untested |
| `fzrc1/mlkem768-hkdf-sha256-aes-256-gcm` | ML-KEM-768 | HKDF-SHA256 | AES-256-GCM | The only suite proven against an independent implementation. Its primitive is final (FIPS 203). | candidate |
| `fzrc1/mlkem1024-…-aes-256-gcm` | ML-KEM-1024 | pinned after an interop test (row 5) | AES-256-GCM | `PQ_HIGH` | candidate |

- **No other suite is registered.** In particular, no X25519-only suite and no ML-KEM-1024+P-384
  suite. The second waits for a deployment that needs a NIST-curve hybrid.
- **Which candidate is the default** is open (row 4). So is accepting pyca's draft codepoints at
  all (row 3).
- **Codes.** Every suite code is in RFC 0100's closed u16 code space (its row 7), which RFC 0104's
  header carries. A keyring reader that meets a recipient code refuses it as `unknown_suite`,
  because 0100's `suite_by_code` refuses a code of another encoding; recipient suites are never in
  the AEAD storage read set either. A recipient opener refuses keyring codes the same way.

### 5.3 Header body (proposal, frozen with RFC 0104's format review)

A recipient envelope is a `FZEv` v2 envelope (or `FZEc` v2 for a chunked payload). It has RFC
0104's common prefix (magic, version 2, suite code, `header_len`), followed by this body:

```text
n_recipients   u8                 1 ≤ n ≤ suite.max_recipients
stanza × n     fixed order, sorted by fingerprint, fingerprints distinct:
  fingerprint    32 B             SHA-256(suite id ‖ 0x00 ‖ raw public key)   (RFC 0107 row 6's rule)
  key_version    u8 len | UTF-8   empty when the key has no version
  enc            suite.enc_len B  1088 / 1120 / 1568
  wrapped_dek    48 B             HPKE ciphertext of the 32-byte data key
commit         32 B
payload_nonce  suite.nonce_len B  (chunked: chunk_size u32 and stream nonce, as RFC 0104 §5.4)
```

- **Canonical.**
  - Every length is fixed by the suite or by its prefix.
  - Stanzas are sorted, so a set has one encoding.
  - A duplicate fingerprint, a leftover byte, or a recipient count of 0 or above the cap is
    refused before any native call.
- **Size.** About 1.2 KiB per ML-KEM-768 recipient. The suite's `max_header` is derived from
  `max_recipients`. It is separate from the keyring suites' smaller bound in RFC 0104 §5.5.
- **Recipients are addressed by fingerprint, not by trial decryption.** An opener does one
  decapsulation, and failure accounting stays simple. The cost is that anyone holding the envelope
  learns which keys it is addressed to (row 8). Anonymous recipients are demand-gated (§8).

### 5.4 Interface (proposal)

```python
# forze/application/contracts/crypto/recipient.py (proposal)
@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class RecipientKey:
    key: KeyIdentity          # RFC 0100; purpose `kem`, immutable version
    suite: SuiteId            # RFC 0100
    public_key: bytes = attrs.field(repr=False)   # raw encoding the suite defines; length checked here

    @property
    def fingerprint(self) -> bytes: ...           # SHA-256(suite ‖ 0x00 ‖ public_key)

@runtime_checkable
class RecipientSealPort(Protocol):
    def seal(self, plaintext: bytes, *, recipients: Sequence[RecipientKey], aad: bytes = b"") -> Awaitable[bytes]: ...

@runtime_checkable
class RecipientOpenPort(Protocol):
    def open(self, blob: bytes, *, aad: bytes = b"") -> Awaitable[bytes]: ...
```

- **Where recipients come from.** Always a trusted source: deployment configuration, or a signed
  keyset in the shape of RFC 0107's `Keyset`. Never the envelope, a request body or a lookup keyed
  by attacker input. Whether recipients share RFC 0107's keyset type, with purpose `kem`, is open
  (row 15). Revocation is removal from that source (§5.7).
- **Policy at seal.** Every recipient's suite must be in the issue set of the policy for purpose
  KEM (RFC 0100). Otherwise the whole seal is refused. It never drops that one recipient.
- **One suite per envelope.** Every recipient's suite must also be the same one, because the
  prefix carries one suite code and that suite fixes every stanza's lengths (§5.3). `seal` refuses
  a recipient set with two suites as `configuration`, before any encapsulation, even when both are
  in the issue set. Recipients of two suites need two envelopes. There is no per-stanza suite
  code.
- **Policy at open.** The envelope's suite must be in the read set before any decapsulation.
- **No dep key in P1.** As RFC 0107 does with signers, consumers take a sealer or an opener as an
  argument. The first consumer resolved through a registry adds the dep key, its conformance plane
  and its mock.
- **Streaming.** A `seal_stream` and `open_stream` over RFC 0104's chunked framing arrive with the
  first consumer that seals payloads larger than memory. Archives are the likely one, under RFC
  0113.

### 5.5 Invariant 4: OR, never "hybrid" by parallel stanzas

- **Recipients are alternatives.** Any one stanza opens the envelope. Its confidentiality is the
  minimum over its stanzas, so every stanza must satisfy the same policy (§5.4). Under any preset
  that requires PQ for public-key functions, a classical stanza beside a PQ one is refused at both
  ends.
- **"Hybrid" names one reviewed combiner inside one KEM.** X-Wing is that kind of combiner, and a
  draft one. Sealing one data key to an X25519 stanza and an ML-KEM stanza for the same recipient
  is an OR, and forze never calls it hybrid: not in docs, not in suite names, not in evidence.
- **An AND across KEM families** (both must be broken), which `PQ_DIVERSE` eventually wants with a
  non-lattice KEM, needs a reviewed generic combiner. draft-irtf-cfrg-hybrid-kems is not final,
  and HQC has no FIPS draft. So that is out of scope (§8). forze never concatenates KEM outputs
  into its own KDF.

### 5.6 Bounds, failure and load

- **Before any native call:**
  - `RecipientKey` checks its public-key length at construction (ML-KEM-768 1184 B, ML-KEM-1024
    1568 B, X-Wing 1216 B);
  - `open` checks the prefix, the suite, the recipient count, every fixed length and
    `header_len` against the suite's bounds.
- **Caps.**
  - `max_recipients` per suite, provisionally 16 (row 7);
  - a payload cap for whole-value envelopes, beyond which the chunked form is required.
- **One externally visible failure.** Every open failure raises the same code,
  `core.crypto.recipient_open_failed` (proposal), with the same public message:
  - a malformed or truncated envelope;
  - no stanza for any held key;
  - a wrong-length `enc`;
  - ML-KEM's implicit rejection, which yields a pseudorandom secret and so an HPKE `InvalidTag`;
  - an `InvalidTag` on the data-key unwrap;
  - a commitment mismatch;
  - an `InvalidTag` on the payload.

  The precise reason goes only to an operator log, with lengths and suite codes and never key or
  ciphertext bytes. A malformed public key in configuration is a wiring error, reported by key id,
  never by its bytes.
- **CPU.** Decapsulation and HPKE run through `run_cpu` under a semaphore, as RFC 0107 does for
  signatures. A flood of invalid envelopes therefore queues instead of starving the event loop.
  Callers that accept envelopes from untrusted parties add a rate limit through their port's
  resilience policy (the F4 Load gate).

### 5.7 Revocation, forward secrecy, sender authentication

- **Revoking a recipient** removes them from the trusted source. Only envelopes sealed afterwards
  exclude them.
  - Envelopes they could already open stay open to them, along with every copy they took.
  - To remove their access to stored ciphertext, each such envelope is re-sealed with a fresh data
    key to the remaining recipients. Rewriting only the header would leave the old data key, which
    the revoked recipient may hold.
  - Copies already taken cannot be revoked.

  The re-seal sweep belongs to each consumer. RFC 0105's accounting rules apply: unreadable items
  are failures, and a verify confirms that no envelope still lists the revoked fingerprint.
- **Recipient key rotation** is a new key version. New envelopes go to it, and the old private key
  stays until every envelope sealed to it is re-sealed or retired. RFC 0105's retention rule holds:
  destruction only after proof and an operator action.
- **No forward secrecy.** Whoever obtains a recipient's private key opens every envelope ever
  sealed to it. That is the nature of static-key encryption, and the reason this is not a TLS
  substitute.
- **No sender authentication.** An envelope opens the same whoever sealed it. A consumer that needs
  origin signs with RFC 0107. The order of signing and sealing, and what the signature covers, is
  the consumer's design (RFC 0113 for archives).

### 5.8 Providers for recipient private keys

| Provider | KEM offering | Seal | Open | Status |
| --- | --- | --- | --- | --- |
| Native (pyca HPKE) | every candidate | local | local, private key in process | P1 |
| GCP Cloud KMS | ML-KEM-768, ML-KEM-1024, X-Wing; SOFTWARE level only | local encapsulation to the exported public key, once key-encoding interop is shown | remote `decapsulate` | blocked (below) |
| AWS KMS | ML-KEM-512/768/1024 | `Encapsulate` | `Decapsulate` | blocked by the SDK chain (§3) |
| Vault Transit | none | — | — | not applicable |
| Yandex Cloud KMS | none verified | — | — | not applicable until verified |

**Remote decapsulation is blocked by the composition.** A remote KMS returns the KEM shared
secret. pyca's HPKE cannot take one: it decrypts with a private-key object. Opening through a
KMS-held key therefore needs either a library that exposes HPKE's key schedule over an external
shared secret, or a forze-side composition of that key schedule. Either one needs its own review,
and must produce byte-for-byte the same stanza as the native suite.

A KMS-held recipient key reports its custody through RFC 0100's evidence as a `KeyCustody` value:
`remote` for GCP's software protection level (RFC 0107's `remote-software` label). It is never
inferred to mean `hardware`.

**Native private keys** live in a key file separate from the KMS master-key file, beside RFC
0107's signing keys in `forze_kms.local`. They are held as their 64-byte ML-KEM seed (for X-Wing,
with the X25519 component). If RFC 0107 row 11 (`OPEN`) settles on a typed FZKF v2, that file
carries purpose `kem`, and its reader refuses it when loaded into anything but a recipient
opener. This RFC needs only that
private keys never sit in a document, a model or a log, and that a locked opener raises
`core.crypto.locked`.

### 5.9 The age adapter (demand-gated, distinct format)

age is the established portable format for files encrypted to public keys. Its 1.4.0 release
makes PQ recipients (X-Wing through HPKE) the default.

An age adapter would produce and read **age files**: a distinct format with its own suite id
(`age/v1-pq`, proposal). It would never appear in a field, never be decoded by RFC 0104's
dispatcher, and never be a universal cipher.

It waits for two things:

- a deployment that hands files to tools outside forze;
- either a Python implementation of age's PQ recipients that passes age's test vectors (none was
  verified for this RFC), or a deployment willing to run the age binary.

It reuses the upstream format exactly. A private reimplementation is the thing the package's
ledger warns against.

### 5.10 Where the code goes

| Piece | Module | Why |
| --- | --- | --- |
| `RecipientKey`, `RecipientSealPort`, `RecipientOpenPort` | `forze.application.contracts.crypto.recipient` (proposal) | Contracts beside the other crypto ports. |
| The construction (header codec, transcript, commitment, seal and open over pyca HPKE) | `forze.base.crypto.recipient` (proposal) | Pure functions beside `envelope.py`, over raw public and private keys and a `SuiteDescriptor` (RFC 0100's `forze/base/crypto/suites.py`): base cannot import the contracts' `RecipientKey` or `KeyIdentity`. cryptography is already a core dependency. PQ HPKE needs the floor RFC 0101 sets (ML-KEM on the published wheels needs ≥48), and the module refuses with a named error when the backend lacks a suite. |
| `NativeRecipientSealer`, `LocalRecipientOpener` | core integrations (sealer) and `forze_kms.local` (opener, beside RFC 0107's `LocalSigner`) | The sealer needs only public keys. The opener holds private keys, so it sits with local custody. |
| Remote openers | `forze_kms.gcp`, `forze_kms.aws` | Blocked (§5.8). |

Core never imports `forze_kits` or an integration package, and the contracts import nothing from
pyca. There is no mock adapter: the native implementation runs in-process with generated keys, so
tests use it directly. Its evidence is marked `synthetic` when keys come from a test fixture.

### 5.11 The production gate

- Recipient suites are in **no** RFC 0100 preset's issue or read set until review and interop pass.
- Each recipient suite is in [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)'s release-curated `REVIEW_REQUIRED` set
  (its §5.2), not flagged on its descriptor: descriptors are immutable (0100 rows 3 and 4).
- Under a production posture, a policy or evidence that names a `REVIEW_REQUIRED` suite raises
  0100's `crypto:review_required:<suite>` finding (its §5.7), and boot is refused. That finding
  carries `WiringFinding.exemptable = False` (0100 row 27), so it takes no `Exempt`, because the
  package makes review a production gate and not a waivable default.
- **The policy comes from the registry.** The posture judges only what the deps registry holds.
  The native sealer and opener therefore take no free-standing policy object. Each resolves
  `CryptoPolicyDepKey` from the execution context it is built in, refuses with `configuration`
  when none is registered, and seals or opens only the recipient suites that policy permits. A
  deployment that can use a recipient suite has registered a policy naming it, which the check
  above refuses under a production posture.
- Development, test and evaluation deployments may enable the suites without restriction.
- When review and interop pass for one suite, a release removes its id from `REVIEW_REQUIRED`;
  the descriptor is unchanged, and the release notes name the reviewed revision.

### 5.12 Alternatives considered

- **Raw ML-KEM plus forze's own KDF and AEAD.** It is simple, and it is what SP 800-227 and the
  package warn against. Every detail of a KEM-DEM composition is a place to be wrong. HPKE has
  been specified and analysed.
- **HPKE over the whole payload, once per recipient.** That multiplies the payload size by the
  recipient count. Wrapping one data key keeps the payload single.
- **Trial decryption, as age does.** It hides recipient identities, but costs one decapsulation per
  stanza per open, and makes "no stanza for me" indistinguishable from a forged stanza in
  accounting. It is demand-gated.
- **Waiting for the PQ HPKE RFC before designing anything.** Consumers would then design around
  the KMS envelope, which gives the writer read access. The interface does not depend on the
  codepoints.
- **A classical X25519 suite for compatibility.** There is nothing to be compatible with, and it
  would become a permanent OR path.
- **Remote-KMS-first.** AWS is blocked by the SDK chain, and both providers by the composition.
  Native custody with a reviewed construction is the shortest path to something safe.

## 6. Tests

Each family names the F4 gate it serves.

- **Primitive KAT:** the test vectors that the pinned draft revisions publish for each candidate
  suite, where they publish them. Also ML-KEM's NIST ACVP vectors, through RFC 0101. A suite
  without published vectors relies on the interop tests below and on the review.
- **Cross-provider and interop:**
  - in a test-only job, PyCryptodome (≥4.2) opens forze stanzas for the ML-KEM-768 suite, and
    forze opens PyCryptodome's;
  - for X-Wing, an interop target is a condition of review (row 6): age's implementation, GCP's
    `decapsulate` against a GCP-held key, or a second library;
  - a skipped interop job is reported as a skip, never a pass.
- **Parsing/fuzz:**
  - recipient counts of 0 and above the cap;
  - duplicate and unsorted fingerprints;
  - wrong `enc` and `wrapped_dek` lengths;
  - leftover and truncated bytes;
  - a keyring suite code given to an opener, and a recipient code given to a keyring reader;
  - a recipient set mixing two suites, both in the issue set, refused at seal;
  - `hypothesis` mutations never open to different plaintext, and peak memory stays within the
    suite bounds.
- **Downgrade:**
  - stripping, adding, reordering or substituting a stanza fails the payload for every recipient;
  - adding a classical stanza is refused by policy at open;
  - substituting the suite fails.
- **Key commitment:** a deliberately inconsistent sealer gives two recipients different data keys,
  and the recipient whose key does not match `commit` gets `recipient_open_failed`, never a
  plaintext.
- **Failure normalization:** a wrong-length `enc`, a valid-length random `enc` (implicit
  rejection), a wrong `aad`, a tampered payload and an envelope for another key all produce the
  same code and public message. The operator log carries the reason and no key or ciphertext
  bytes.
- **Tenant and purpose:** an envelope sealed with one `aad` fails under another; a recipient key
  of purpose other than KEM is refused at construction.
- **Production gate:** a production posture with a `REVIEW_REQUIRED` suite in policy or evidence
  refuses boot, and an `Exempt` naming it has no effect (RFC 0100's review gate).
- **Load:** a flood of invalid envelopes stays within the semaphore's concurrency and a bounded
  queue, and the event loop stays responsive.
- **Performance:** seal and open time and size for 1, 4 and 16 recipients, and a 1 MiB and a
  1 GiB chunked payload, in `tests/perf`. No field-path benchmark, because there is no field path.

## 7. Docs

- **New `pages/docs/identity-tenancy-enc/recipient-encryption.md`, with P1:**
  - what recipient encryption is for, with the archive and escrow examples;
  - the candidate suites, with PQ HPKE and X-Wing named as drafts;
  - the production gate;
  - the OR rule and what "hybrid" means;
  - that revocation is future-only;
  - no forward secrecy and no sender authentication;
  - why it is not for fields.

  Wording: a suite "uses ML-KEM-768 (FIPS 203)". Never "FIPS validated", and never
  "quantum-proof".
- **[Encryption matrix](../pages/docs/reference/encryption-matrix.md):** a recipient-envelope row.
- **[KMS](../pages/docs/integrations/kms.md):** the provider KEM table from §5.8, with each block
  named.
- **[Errors](../pages/docs/reference/errors.md):** `core.crypto.recipient_open_failed`.
- **[Portability](../pages/docs/running-in-prod/portability.md):** only when RFC 0113 adopts
  recipient mode.

## 8. Out of scope

- **Field and hot-path use** (§4).
- **An AND across KEM families.** It waits for a reviewed generic combiner and a standardized
  non-lattice KEM.
- **HPKE PSK and Auth modes, and the exporter.** pyca offers none of them. Auth mode would not
  replace RFC 0107's signatures in any case.
- **Anonymous recipients through trial decryption.** They wait for a consumer whose recipients'
  identities must be hidden from envelope holders.
- **The age adapter** (§5.9).
- **Remote decapsulation adapters** (§5.8).
- **A streaming seal** (§5.4).
- **ML-KEM-1024+P-384.** It waits for a deployment that needs a NIST-curve hybrid.
- **Re-sealing tooling for revocation.** It comes per consumer, using RFC 0105's accounting.

## 9. Risks

- **Draft codepoints change before the RFC.** Envelopes persisted under today's pyca suites could
  stop matching other implementations. *Mitigation:*
  - the production gate;
  - suite ids that pin the reviewed revision;
  - a successor suite that forze reads beside the old one, migrated through RFC 0105.
- **pyca drops or changes a draft suite.** forze then cannot open what it sealed. *Mitigation:*
  committed fixtures for each suite, which every dependency upgrade must open.
- **A construction error that round trips cannot reveal.** Two copies of one bug agree.
  *Mitigation:* vectors, a second implementation and the external review. Round trips alone are
  not evidence.
- **Recipient identities are visible.** Fingerprints name keys. *Accepted*, and stated in the docs.
- **Misuse as transport or as proof of origin.** The docs state both limits.
- **A consumer builds on the interface and hits the gate in production.** *Intended.* The status
  line and the posture finding make it visible early.

## 10. Unresolved questions

**Before P1 (the review settles them, together with RFC 0104's format review):**

- accepting draft codepoints (row 3);
- the default suite (row 4);
- the ML-KEM-1024 KDF (row 5);
- the X-Wing interop target (row 6);
- the commitment construction (row 9);
- the transcript encoding (row 10).

**Maintainer choices:**

- who performs the review (row 1);
- cross-language interoperability of recipient envelopes (row 16).

**Free for implementation:**

- the module split between core and `forze_kms.local`;
- the semaphore default;
- the fixture layout.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | **Production use is refused until an independent review of the exact construction and interop tests against a second implementation pass.** Recipient suites are in RFC 0100's release-curated `REVIEW_REQUIRED` set and appear in no preset. A production posture refuses a policy that permits one, with no exemption (0100's `WiringFinding.exemptable = False`). The native sealer and opener take their policy only from the registered `CryptoPolicyDepKey`, so the posture sees every recipient suite they can use. Envelopes cannot be recalled once persisted. Who performs the review is row 21. |
| 2 | `LOCKED` | **The construction is HPKE (RFC 9180, base mode) from a vetted implementation, wrapping a random per-envelope data key.** The payload is sealed once with a symmetric v2 suite. A raw KEM output is never concatenated into a forze-built KDF or AEAD. |
| 3 | `OPEN` | **Whether to accept pyca's draft-codepoint PQ suites, or wait for draft-ietf-hpke-pq to become an RFC.** pyca names no revision. Settled by the review: it pins a revision, confirms pyca's codepoints against that revision's vectors, and weighs the migration cost if they change. |
| 4 | `OPEN` | **The default suite: X-Wing** (matches age and GCP, keeps a classical component inside a combiner; interop untested) **or pure ML-KEM-768** (final primitive, interop shown). Settled by the review and the X-Wing interop result. |
| 5 | `OPEN` | **The KDF for the ML-KEM-1024 suite.** PyCryptodome fixes the KDF per KEM, so the wrong choice is not interoperable. Settled by an interop test before the suite is registered. |
| 6 | `OPEN` | **The X-Wing interop target:** age's implementation, GCP `decapsulate` against a GCP-held key, or a second library. Settled before the X-Wing suite leaves `REVIEW_REQUIRED`. |
| 7 | `ASSUMED` | **Bounds:** `max_recipients` per suite, provisionally 16. Every length is fixed by the suite and checked before any native call. Public keys are checked at `RecipientKey` construction. |
| 8 | `ASSUMED` | **Stanzas are addressed by a 32-byte fingerprint (RFC 0107 row 6's rule), not found by trial decryption.** One decapsulation per open and clear accounting, at the cost of visible recipient identities. Anonymous recipients are demand-gated. |
| 9 | `ASSUMED` | **Every recipient checks a key commitment to the data key, carried in the header, before opening the payload,** so recipients cannot be shown different plaintexts. Its exact construction is settled by the review. |
| 10 | `ASSUMED` | **Each stanza's HPKE `info` is a canonical transcript** of a domain label, suite code, recipient fingerprint, key version, purpose and a SHA-384 digest of the caller's AAD, and **the whole header is in the payload's AD.** pyca has no AAD parameter. The exact encoding freezes with the format review. |
| 11 | `LOCKED` | **Every stanza must meet the same policy, at seal and at open, because recipients are an OR. "Hybrid" means only a reviewed combiner inside one KEM.** Parallel classical and PQ stanzas are never called hybrid. Shared model invariant 4. Reversing it would let one weak stanza lower every envelope. |
| 12 | `ASSUMED` | **No classical-only recipient suite is registered,** and no ML-KEM-1024+P-384 suite until a deployment needs one. |
| 13 | `ASSUMED` | **Every open failure raises one code, `core.crypto.recipient_open_failed`, with one public message,** including implicit rejection. The reason goes only to operator logs, without key or ciphertext bytes. |
| 14 | `ASSUMED` | **Revocation protects only envelopes sealed afterwards.** Removing access to stored ciphertext needs a re-seal with a fresh data key per consumer, under RFC 0105's accounting, and copies already taken stay exposed. The docs say so, along with the absence of forward secrecy and of sender authentication. |
| 15 | `OPEN` | **Whether recipient keys share RFC 0107's `Keyset` type, with purpose `kem`, or get their own trusted set.** Settled with RFC 0107's P2 keyset records, when the first consumer needs signed recipient lists. |
| 16 | `OPEN` | **Cross-language interoperability of recipient envelopes** (package §7). If required, a non-Python reader joins the interop tests. Portable files to external tools are the age adapter's job (row 18). A maintainer choice. |
| 17 | `ASSUMED` | **No recipient path on document fields;** the recipient ports do not implement `FieldCipherPort`. |
| 18 | `ASSUMED` | **An age adapter is a distinct, demand-gated format,** reusing the upstream format and its vectors exactly, never decoded by RFC 0104's dispatcher. |
| 19 | `ASSUMED` | **Remote decapsulation adapters wait for a reviewed composition over an external shared secret** (pyca's HPKE cannot take one). AWS additionally waits for an async SDK chain that exposes `Encapsulate` and `Decapsulate`. |
| 20 | `ASSUMED` | **Contracts in `forze.application.contracts.crypto`, the construction in `forze.base.crypto`, the private-key opener in `forze_kms.local`.** No new dep key in P1 (consumers take the ports as arguments); the native implementations resolve their policy from `CryptoPolicyDepKey` (§5.11). No mock: the native implementation runs in tests. |
| 21 | `OPEN` | **Who performs the independent review that row 1 requires, and what counts as independent.** A maintainer choice, settled before any recipient suite leaves `REVIEW_REQUIRED`. Row 1's refusal holds until then. |
| 22 | `ASSUMED` | **One suite per envelope.** Every recipient's suite equals the suite the prefix's code names, which fixes every stanza's lengths. `seal` refuses a mixed recipient set as `configuration`, even when every suite is in the issue set; there is no per-stanza suite code. |

## 12. Phasing

- **Now:** this RFC and its interface. Nothing ships.
- **P1, demand-gated on a named consumer** (archives under RFC 0113 are the likely one), after
  RFC 0100 P1 (the policy and the `REVIEW_REQUIRED` set), RFC 0101's floor and RFC 0104's v2
  container:
  - contracts, construction and native sealer and opener for the candidate suites;
  - fixtures, fuzz, normalization, load and commitment tests;
  - the production gate.

  Usable in development and test only.
- **P2, after review and interop:**
  - a release removes the reviewed suites from `REVIEW_REQUIRED` and names the revision;
  - private-key custody through RFC 0107's local key file;
  - the docs page.
- **Demand-gated:**
  - streaming seal and open;
  - the age adapter;
  - a GCP opener after the composition review;
  - an AWS opener after the SDK chain;
  - anonymous recipients;
  - ML-KEM-1024+P-384.
