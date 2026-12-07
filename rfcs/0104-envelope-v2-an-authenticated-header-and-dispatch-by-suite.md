# RFC 0104 — Envelope v2: an authenticated header and dispatch by suite

- **Status:** 🚧 In progress — P1 shipped (#1125): the v1 golden fixtures and dispatch by suite
  id, no byte change. The v2 byte layout in §5.3 and §5.4 is a proposal and freezes only after an
  independent review of the format (row 4).
- **Scope:** The wire format of forze's two keyring envelopes, `FZEv` (whole value) and `FZEc`
  (chunked stream), and how a reader chooses the construction that opens one.
  - **Dispatch:** every reader parses a suite id from the envelope, checks it against policy, and
    opens with that suite alone. v1 envelopes map to suite ids through a closed table. No reader
    ever tries a second suite after a failure.
  - **v2:** keeps both magics and bumps the version byte. It adds a canonical, bounded protected
    header that the AEAD authenticates together with length-framed caller AAD, and strict chunk
    framing.
  - **Fixtures:** golden fixtures pin v1 byte-exactly forever, and v2 once it freezes.
  - **Provider context:** provider-side encryption context is bound where a KMS supports it, and
    providers that cannot bind one are recorded.

  Surfaces covered: document fields, object storage (S3, GCS, local directory, mock), every
  payload surface that seals through the keyring, and the inner envelope of sealed SQLite rows and
  sealed series rows. Those two stores keep their own row and file formats.

  **No port signature changes.** `BytesCipherPort`, `FieldCipherPort`, `StreamingBytesCipherPort`
  and `KeyManagementPort` keep their methods. Provider context is an opt-in sub-protocol.

  **Not covered:** recipient (public-key) envelopes, a suite family designed in RFC 0106 that
  reuses this container; migrating stored data (RFC 0105); which decoders accept legacy plaintext
  (RFC 0103); keyring cache keys and authorization (RFC 0102); the suite and policy vocabulary
  itself (RFC 0100); portability archives (RFC 0113); deterministic AES-SIV fields; cursor tokens
  (RFC 0115).
- **Related:**
  - [`envelope.py`](../src/forze/base/crypto/envelope.py) (`_MAGIC` :25, `_SCHEME_VERSION` :37,
    `pack_envelope` :86, `is_envelope` :122, `ensure_algorithm` :157, `unpack_envelope` :178);
  - [`chunked.py`](../src/forze/base/crypto/chunked.py) (`_CHUNK_MAGIC` :41, `DEFAULT_CHUNK_SIZE` :47,
    `_chunk_aad` :118, `pack_chunked_header` :150, `_try_parse_header` :247);
  - [`aead.py`](../src/forze/base/crypto/aead.py) and [`ciphers.py`](../src/forze/base/crypto/ciphers.py)
    (`AesGcmAead.algorithm` :106, `ChaCha20Poly1305Aead.algorithm` :175);
  - [`keyring.py`](../src/forze/application/integrations/crypto/keyring.py) (`encrypt` :485,
    `decrypt` :511, `encrypt_stream` :533, `decrypt_stream` :583, `open_chunked_stream` :663,
    `ensure_unwrapped` :717, `freeze_decryptor` :981, `_unwrap` :1060);
  - [`cipher.py`](../src/forze/application/contracts/crypto/cipher.py) (`EnvelopeCipher` :32);
  - [`codec.py`](../src/forze/application/integrations/crypto/codec.py) (`_maybe_envelope` :81,
    `prepare_decrypt` :256);
  - [`storage/adapter.py`](../src/forze/application/integrations/storage/adapter.py)
    (`_encryption_aad` :247, `_decrypt_ranges` :932, `_decrypt_full` :984,
    `_chunked_download_range` :1194);
  - [`contracts/crypto/ports.py`](../src/forze/application/contracts/crypto/ports.py)
    (`KeyManagementPort` :14);
  - the KMS clients: [AWS](../src/forze_kms/aws/kernel/client/client.py) (:233, :267),
    [GCP](../src/forze_kms/gcp/kernel/client/client.py) (:187, :202),
    [YC](../src/forze_kms/yc/kernel/client/client.py) (:194, :222),
    [Vault](../src/forze_vault/kernel/client/client.py) (:449, :495), and
    [local](../src/forze_kms/local/adapters/key_management.py);
  - [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
    (suite ids, `SuiteDescriptor`, `CryptoPolicy`, `KeyIdentity`, error family);
  - [RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md),
    [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md),
    [RFC 0105](0105-crypto-migration-plan-execute-verify.md),
    [RFC 0106](0106-public-key-recipient-encryption.md),
    [RFC 0113](0113-signed-portability-manifests.md);
  - [RFC 0087](0087-sealed-series-store.md) and
    [RFC 0092](0092-sealed-sqlite-documents-and-counters.md), the sealed stores;
  - [encryption docs](../pages/docs/identity-tenancy-enc/encryption.md) and the
    [encryption matrix](../pages/docs/reference/encryption-matrix.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F2
  §Decision, §V2 wire contract, §Chunked format, the dispatch half of §Registry and migration
  behavior, and the document-field and object-storage rows of §Integration-specific decisions;
  document F4 F-09 and its Parsing/fuzz gate; adopted with RFCs 0098–0116.

---

## 1. Summary

Today an envelope names its AEAD by a free string, and a store reads only what its one wired
AEAD wrote. The header around the ciphertext is not part of what the AEAD authenticates.

This RFC changes that in two steps.

**Step 1 (P1, no byte change).** Every read parses a suite id first: a v1 envelope maps to one
through a closed table, keyed by its magic and its `alg` string. The reader checks that suite
against RFC 0100's `CryptoPolicy` read set and opens with the AEAD that suite names. A deployment
can then read AES-GCM and ChaCha20-Poly1305 envelopes side by side, and refuse either one by
policy. Golden fixtures pin today's bytes.

**Step 2 (P2, review-gated).** It adds v2: the same `FZEv` and `FZEc` magics with version byte
`2`. A v2 envelope carries:

- a u16 suite code;
- a length-prefixed, fixed-order header holding the key reference, the wrap scheme, the wrapped
  data key and the nonce material.

The AEAD's associated data is every byte before the payload, followed by the caller's AAD as one
length-framed field. A v2 chunked stream adds strict framing on top: fixed-length non-final
frames, exactly one final frame, nothing after it, and suite-level caps on chunk size and frame
count. A ranged read authenticates the frames it opens, and says only that.

Keeping the magic is what makes v2 safe in a mixed fleet. A forze build that predates v2 refuses
a v2 value with `core.crypto.envelope_unsupported_scheme` (`FZEv`) or
`core.crypto.chunked_unsupported_scheme` (`FZEc`). It never passes the value through as legacy
plaintext. v2 writes start only behind RFC 0105's reader-generation gate.

**Step 3 (P3).** Each KMS adapter that can bind provider-side encryption context gets an opt-in
way to do so, and the ones that cannot are recorded.

## 2. Motivation

- **A store reads exactly one AEAD.** `ensure_algorithm` is a string-equality check of the
  envelope's `alg` against the one wired `aead.algorithm`, and raises
  `core.crypto.algorithm_mismatch` otherwise ([`envelope.py`](../src/forze/base/crypto/envelope.py)
  :157–172). The chunked paths repeat the check inline (`keyring.py:612`, `:678`). Switching
  `CryptoDepsModule.aead` therefore makes every existing envelope unreadable. Moving data to a new
  construction needs a read path for the old one alongside the new one, and there is none.
- **The header is not authenticated.** The v1 header fields sit outside the AEAD's associated
  data. The AAD is whatever the caller passes
  (`keyring.py:497`, `:529`), and the chunk AAD is that AAD plus index and final flag
  (`chunked.py:118–127`). That is a design fact of v1, not a flaw in any one reader. It does mean
  that suite agility built on v1 would rest on a selector the cryptography never sees. The package
  asks for "authenticate exact protected-header bytes".
- **Algorithm names are free strings.** `Aead.algorithm` is whatever an implementation returns,
  and the writer copies it into the envelope (`keyring.py:500`, `:560`). A suite catalogue
  (RFC 0100) needs a closed set of ids, each naming one complete construction.
- **The next format must not be mistaken for plaintext.** Every permissive reader decides
  "ciphertext or legacy plaintext" from the 4-byte magic alone:
  - the field codec, which also pre-filters on the base64 of `FZE` (`codec.py:81–98`);
  - storage (`adapter.py:962`, `:970`, `:1001`, `:1011`);
  - idempotency (`idempotency/encryption.py:115`);
  - the series engine (`series/engine.py:235`, `:271`).

  A new magic would be read as plaintext by every one of them. That one fact decides the shape of
  v2 (§5.2).

Per the package's own §Decision, v2 is the second of two changes. Lifecycle hardening and strict
acceptance (RFCs 0102 and 0103) come first, and v2 exists for real migration needs. It does not
put a KEM on every field, and it does not make adapters choose suites.

## 3. Current state

**`FZEv` v1** ([`envelope.py`](../src/forze/base/crypto/envelope.py)):

```text
"FZEv" | u8 version=1 | alg (u8) | key_id (u16) | key_version (u8) | nonce (u8) | wrapped_dek (u16) | ciphertext (tail)
```

- `name (uN)` is a big-endian uN length followed by that many bytes of the field (`pack_envelope`
  :99–112). The `FZEc` diagram below uses the same notation.
- `key_version` is empty when the provider reports none.
- The ciphertext is the unbounded tail.
- An unknown version raises `core.crypto.envelope_unsupported_scheme`, and a missing magic raises
  `envelope_bad_magic` (:200–207, :185–189).
- `is_envelope` checks the 4-byte magic only (:122–129).
- `pack_envelope` refuses a field longer than its length prefix allows (:99–108).

**`FZEc` v1** ([`chunked.py`](../src/forze/base/crypto/chunked.py)):

```text
header: "FZEc" | u8 version=1 | alg (u8) | key_id (u16) | key_version (u8) | wrapped_dek (u16) | u32 chunk_size
frame*: u8 is_final | nonce (u8) | ciphertext (u32)
```

- Each frame's AAD is `base_aad ‖ "|i=" ‖ u64 index ‖ "|f=" ‖ flag` (:118–127). The index is
  positional and never stored.
- `decrypt_stream` refuses:
  - a frame after the final one (`chunked_trailing_data`);
  - a stream with no final frame (`chunked_truncated`);
  - bytes left after the final frame (`keyring.py:583–656`).
- `encrypt_stream` mints a fresh data key per stream and never caches it (`keyring.py:555`).
- A ranged read opens only the frames the range covers, plus the last frame to confirm the
  terminator (`adapter.py:1194–1262`). It threads the ETag through as `if_match`, so a range proves
  the frames it read and the terminator, nothing more.
- `DEFAULT_CHUNK_SIZE` is 1 MiB (:47).

**Who writes and reads envelopes:**

- **The keyring** writes both formats and reads them through `decrypt`, `decrypt_sync`,
  `decrypt_envelope_sync`, `ensure_unwrapped`, `freeze_decryptor`, `decrypt_stream` and
  `open_chunked_stream`.
- **`EnvelopeCipher`**, a public, provider-agnostic helper that writes `FZEv` with a fresh data
  key per value ([`cipher.py`](../src/forze/application/contracts/crypto/cipher.py) :32).
- **The field codec**, which parses envelopes in its batch pre-pass (`codec.py:256–272`).
- **The search snapshot**, which calls `unpack_envelope` directly (`search/snapshot.py:318`).
- **Portability's `ArchiveSealer`**, which reuses `seal_chunk` and `open_chunk` frames with a
  per-archive data key carried in the manifest
  ([`_crypt.py`](../src/forze_kits/integrations/portability/_crypt.py) :60, :188, :237). It does
  not use the `FZEc` header.

**Every keyring-sealed surface goes through these two formats:**

- document fields;
- whole objects (`FZEv`) and streamed objects (`FZEc`) in the shared storage adapter, which serves
  S3, GCS, the local directory and the mock;
- outbox and consumer payloads;
- durable payloads;
- rotating credentials;
- the document cache;
- idempotency results and search snapshots;
- the Temporal payload codec;
- sealed series rows (`series/codec.py:81`, `:95`);
- sealed SQLite rows and their token key (`forze_sqlite/kernel/sealed.py:189`, `:368`, `:374`).

The sealed stores add their own layer around the envelope:

- SQLite has a file format in `PRAGMA user_version` (`sealed.py:35`), an AAD path
  `forze/sqlite/v1/{file}/…`, AES-SIV id refs and HMAC-SHA256 counter refs. RFC 0092 §5.10 owns
  migrations of that format.
- Series has an AAD path `forze/series/v1/{name}/{tier}/{at}` (`series/codec.py:24`).

**Caller AAD today** is delimiter-joined text built by each surface:

| Surface | AAD |
| --- | --- |
| Storage | `forze.storage\|{bucket}\|{key}\|tenant={t}` (`adapter.py:247–254`) |
| Payloads | `forze.{domain}\|tenant={t}\|id={id}` (`payload.py:95`) |
| Fields | `{label}\|field=…\|tenant=…[\|id=…]` (`codec.py:277`) |

No tenant id or record id is stored in any envelope. The key id is stored, and under
`TenantTemplateKeyDirectory` it is formatted from the tenant id (`directory.py:160`).

**Provider context.** No KMS adapter binds a provider-side context today:

- AWS sets `KeyId` on Decrypt and sends no `EncryptionContext` (`aws/.../client.py:233`, `:257–267`);
- GCP sends no `additional_authenticated_data` (`gcp/.../client.py:187`, `:202`);
- YC sends no `aad_context` (`yc/.../client.py:194`, `:222`);
- Vault's `datakey` call sends no `context` (`forze_vault/.../client.py:449–457`).

The local KMS binds `key_id` and version in its own wrap AAD, under a per-wrap HKDF subkey
([`key_management.py`](../src/forze_kms/local/adapters/key_management.py)). The KMS port argues
deliberately for two methods (`ports.py:14–41`).

**The package, checked:**

| Package claim | Verdict |
| --- | --- |
| `FZEv` records AEAD, key id and version, nonce, wrapped DEK and ciphertext; `FZEc` has index- and final-bound framing and range reads | Correct (above). |
| "Reuse magic/version machinery" | Correct, and it is the only safe choice: a new magic reads as plaintext on every permissive reader (§2). |
| "Enforce one final frame, no trailing frames, no reordering or truncation" | Already shipped for v1 (`keyring.py:625–656`). Suite-level caps and an authenticated header are new. |
| "If total length is unknown until finish, use authenticated terminal manifest" | v1 already authenticates the terminator through the final flag in each frame's AAD. The total length follows from the final frame. v2 keeps that design. |
| "Use a unique DEK per stream/object where practical" | Already shipped for streams (`keyring.py:555`). A whole-value `upload()` uses the shared active key. |
| The document-field row lists sealed SQLite next to Postgres, Mongo, Firestore and mock | **Out of date.** Sealed SQLite seals whole rows through the keyring, not through the field codec (#1067). |
| The object-storage row: "validate … presigned URL limitations" | Already shipped: presigned and multipart-session transfers are refused on encrypting routes (`encryption-matrix.md:64–70`). |

## 4. Goals / Non-goals

**Goals**

- A reader opens any envelope whose suite its policy permits, and refuses every other envelope
  before a KMS call. It never tries a second suite.
- Every v1 envelope a framework AEAD wrote within documented limits stays readable, byte for
  byte, while policy permits it.
- A v2 envelope authenticates the exact bytes of its header, so the suite, key reference, wrap
  scheme and chunk size cannot be changed without the open failing.
- Strict, bounded parsing: fixed field order, every field present once, lengths checked against
  the suite's bounds before any allocation sized from them, and no trailing bytes.
- A mixed fleet fails closed. An old reader given a v2 value raises; it never returns the bytes as
  plaintext.
- One implementation serves every surface. Document fields, objects on all four storage engines,
  payloads, and the sealed stores' inner envelopes change in the keyring and the shared storage
  adapter, not per backend.
- Provider-side context is bound where the provider supports it. Where it does not, the inventory
  says so.

**Non-goals**

- **Not a migration.** Moving stored v1 data to v2 is RFC 0105. This RFC makes both readable.
- **Not strict acceptance.** Whether a decoder may still pass legacy plaintext through, and whether
  the field codec's record-binding retry stays, is RFC 0103. Both are decoder policy. Neither is
  part of the envelope.
- **Not a new symmetric algorithm.** The v2 suites use the AEADs that ship today. AES-GCM-SIV
  (RFC 8452, available in pyca 50 and 51) is a separate future suite and is demand-gated (§8).
- **Not a KEM per value.** Fields keep symmetric keyring data keys. Recipient envelopes are
  RFC 0106 and never sit on the field path.
- **Not header confidentiality.** The key reference stays readable in the header, as in v1.
  "Authenticated" means tamper-evident, not hidden.

## 5. Design

### 5.1 Suites and dispatch

Suite ids, `SuiteDescriptor` and `CryptoPolicy` are RFC 0100's. This RFC adds the envelope suites
to 0100's catalogue (0100's `v1_suite()` is the v1 table below):

| Suite id | Wire | AEAD | Status at P1 |
| --- | --- | --- | --- |
| `fzev1/aes-256-gcm` | `FZEv` v1, `alg = "AES-256-GCM"` | AES-256-GCM | read and issue (default) |
| `fzev1/chacha20-poly1305` | `FZEv` v1, `alg = "ChaCha20-Poly1305"` | ChaCha20-Poly1305 | read; issue if wired |
| `fzec1/aes-256-gcm` | `FZEc` v1, `alg = "AES-256-GCM"` | AES-256-GCM | read and issue (default) |
| `fzec1/chacha20-poly1305` | `FZEc` v1, `alg = "ChaCha20-Poly1305"` | ChaCha20-Poly1305 | read; issue if wired |
| `fzev2/aes-256-gcm`, `fzec2/aes-256-gcm` | v2 (§5.3, §5.4) | AES-256-GCM | catalogued at P2, after the format review |
| `fzev2/chacha20-poly1305`, `fzec2/chacha20-poly1305` | v2 | ChaCha20-Poly1305 | catalogued at P2 |

The v1 rows form a **closed, trusted table** keyed by `(magic, version, alg string)`. It is the
"configured historic algorithm registry with trusted expected mapping" the package asks for. Any
other `alg` string is refused with `core.crypto.unknown_suite`.

Each descriptor fixes:

- key length;
- nonce length;
- tag length;
- framing;
- the bounds of §5.5;
- the reader generation that first reads it (RFC 0105).

Every read follows one order, and stops at the first refusal:

1. **Parse** the magic and version. v1 maps `alg` through the table; v2 reads the u16 suite code.
   An unknown code raises `unknown_suite`.
2. **Policy.** The suite must be in the read set of RFC 0100's `CryptoPolicy` for AEAD storage,
   else `core.crypto.policy_denied`.
3. **Bounds.** Every length is checked against the descriptor (§5.5), else
   `core.crypto.envelope_noncanonical` (new) or the existing `envelope_truncated`.
4. **Authorize.** The key reference is authorized against the caller's scope (RFC 0102), before
   any cache lookup or KMS call.
5. **Unwrap** through the KMS, or hit the cache.
6. **Open** with the suite's AEAD and the suite's associated data. v1 uses the caller AAD, as
   today; v2 is §5.3.

The data key's length must equal the descriptor's key length, on seal and on open.

A failure at step 6 raises the AEAD's `core.crypto.aead_auth_failed`. No other suite is ever
attempted. Two suites that would both "work" cannot exist, because the parse step yields exactly
one.

**Write side.** A keyring has exactly one issue suite per purpose and framing. From the AEAD
storage suites in policy's `issue` set (RFC 0100), `encrypt` takes the one whose descriptor has
`framing="whole"`, and `encrypt_stream` the one with `framing="chunked"`.

- Wiring refuses with `configuration` an issue set that holds two suites of one framing, or none
  for either.
- A policy with no `suites` lets every catalogued suite outside `REVIEW_REQUIRED` issue (RFC
  0100 §5.5). The keyring then issues the wired AEAD's v1 pair, as today.
- Until RFC 0105's gate raises the minimum reader generation, the pair is the wired AEAD's v1
  pair: `fzev1/aes-256-gcm` and `fzec1/aes-256-gcm` by default, `fzev1/chacha20-poly1305` and
  `fzec1/chacha20-poly1305` for a keyring wired with ChaCha20-Poly1305. The bytes written are
  identical to today's.

Per-tenant issue suites are out of scope for P2 (row 22).

**Code shape.** The proposed names are few:

```python
# forze/base/crypto/envelope.py, beside the v1 functions, which keep their v1 meaning
@attrs.define(slots=True, frozen=True, kw_only=True)
class ParsedEnvelope:
    suite: SuiteId                # RFC 0100
    key_namespace: str | None     # None for v1
    key_id: str
    key_version: str | None
    wrap: WrapScheme              # PROVIDER_DEFAULT for v1
    wrapped_dek: bytes
    nonce: bytes
    associated_prefix: bytes      # every byte before the payload; b"" for v1
    ciphertext: bytes

def parse_envelope(blob: bytes) -> ParsedEnvelope: ...   # v1 or v2, through the closed table
```

- `unpack_envelope`, `pack_envelope` and `EncryptedEnvelope` stay exported and keep their v1
  meaning, so no public import breaks.
- `ensure_algorithm` is superseded by the policy check. It stays exported for one release and is
  then deprecated.
- The keyring keeps one `Aead` per permitted suite, compiled at wiring from RFC 0100's
  catalogue. That replaces today's single `aead` field on the read side.
- `EnvelopeCipher` reads through `parse_envelope` and writes the issue suite.

A custom `Aead` passed to `CryptoDepsModule(aead=…)` today writes its own `alg` string. There are
no app-declared descriptors (RFC 0100 row 3), so dispatch cannot serve it, and its `alg` string
is never silently mapped. In release A (P1), a keyring wired with a custom `Aead` keeps today's
single-AEAD path and reports no suite, which reads `unknown` under a policy (0100 row 26). The
wiring pass warns, naming the fix: use a framework AEAD, or propose the construction upstream.
In release B (P2), the module refuses it at wiring.

### 5.2 Keep the magic, bump the version

v2 keeps `FZEv` and `FZEc` and writes version byte `2`:

- **A new magic** would be read as legacy plaintext by every permissive reader that predates it:
  the field codec, storage, idempotency and series (§2). In a mixed fleet, an old replica would
  hand ciphertext to the application as if it were the value.
- **The same magic with a new version** makes every old reader raise
  `envelope_unsupported_scheme` (`envelope.py:200–207`) or `chunked_unsupported_scheme`
  (`chunked.py:261–266`). That is fail-closed.
- The field codec's base64 pre-filter (`ENVELOPE_B64_PREFIX`, the encoding of `FZE`) keeps
  matching, so v2 field values need no new sniffing.

### 5.3 v2 whole-value format (proposal, frozen only after review)

```text
offset  field         encoding
0       magic         "FZEv"
4       version       u8 = 2
5       suite         u16, a code from 0100's closed catalogue; never reused
7       header_len    u16, the byte length of `header`; must not exceed the suite's max_header
9       header        fixed order, every field exactly once:
          key_ns        u8 len  | ASCII    provider namespace of the KeyIdentity (RFC 0100)
          key_id        u16 len | UTF-8
          key_version   u8 len  | UTF-8    empty: the provider reports none
          wrap          u8                 0 = provider default; 1 = provider context bound (§5.7)
          wrapped_dek   u16 len | bytes
          nonce         u8 len  | bytes    length must equal the suite's nonce length
9+H     ciphertext    the rest: AEAD output, tag included
```

- **Associated data:** `AD = blob[0 : 9+H] ‖ u32(len(aad)) ‖ aad`. Every byte that precedes the
  payload is authenticated. The caller's AAD is appended as one length-framed field, so the
  boundary between header and caller context is unambiguous whatever the caller's bytes contain.
- **Canonical:** a byte left over inside `header` after the last field is refused, and so is any
  wrap code other than 0 or 1. A positional layout cannot carry duplicate fields. A new field
  needs a new suite or a new version, never an optional extension.
- **What is not in the header:** the tenant id and the record id. Scope is reconstructed from the
  caller's context and bound through the caller AAD (and, where supported, the provider context,
  §5.7), as v1 does today. Purpose and algorithm are implied by the suite.
- **Size:** about the same as v1. The 12 bytes of the `alg` string give way to the suite code,
  `header_len`, `key_ns` and `wrap`, about 13 bytes for a typical namespace.

The caller's AAD stays an opaque `bytes`. Every surface keeps building it exactly as today, so
moving from v1 to v2 binds the same context. Whether to add a structured, length-framed AAD
builder for new callers is open (row 19).

The `header` body above belongs to the keyring suites. The prefix (magic, version, suite,
`header_len`) and the associated-data rule are common to every v2 suite. A suite family may define
its own body behind that prefix, as RFC 0106's recipient suites do. A reader learns which body to
parse from the suite code, before it reads the body, so dispatch stays exact.

### 5.4 v2 chunked format (proposal, frozen only after review)

```text
0       magic         "FZEc"
4       version       u8 = 2
5       suite         u16
7       header_len    u16
9       header        fixed order: key_ns | key_id | key_version | wrap | wrapped_dek   (as §5.3)
                                   | chunk_size u32   (1 ≤ chunk_size ≤ suite.max_chunk_size)
                                   | stream_nonce     (u8 len | bytes; length fixed by the suite)
9+H     frame*        flag u8: 0x00 = more, 0x01 = final; any other value is refused
                      non-final: ciphertext of exactly chunk_size + tag bytes
                      final:     u32 plaintext_len (≤ chunk_size) | ciphertext of plaintext_len + tag bytes
```

The frame layout and the stride below are shown for derived frame nonces. If the review keeps a
random nonce per frame (row 9), `stream_nonce` is dropped, each frame carries its nonce after the
flag, and the stride grows by the nonce length.

- **Per-frame associated data:** `blob[0 : 9+H] ‖ u32(len(aad)) ‖ aad ‖ u64(index) ‖ u8(flag)`.
  The header, and so `chunk_size`, is authenticated by every frame. The first frame a reader
  opens proves the header the reader sized its buffers from.
- **Bounds before allocation:** the reader checks `chunk_size` against the suite's
  `max_chunk_size` before it sizes any buffer from it.
- **Exactly one final frame:**
  - the stream must end with the final frame, else `chunked_truncated`;
  - nothing may follow it, else `chunked_trailing_data`;
  - a frame index at or past the suite's `max_frames` is refused.

  An empty plaintext is one final frame with `plaintext_len = 0`.
- **Fixed stride:** a non-final frame is exactly `1 + chunk_size + tag` bytes, so a ranged read
  computes offsets from the header alone. It no longer probes a frame's length prefix
  (`chunk_frame_stride`, `chunked.py:401`, stays for v1). The final frame's length must agree
  with the object's stored size.
- **Ranged reads:** a range opens the frames it covers and the final frame, as today. Its result
  states that those frames and the terminator were verified, and claims nothing about frames it
  did not open. A caller who needs the whole object proven intact reads the whole stream.
- **Partial output:** `decrypt_stream` yields each chunk once it is authenticated. Truncation or a
  bad terminator is known only at the end of the stream. The streaming contract
  (`StorageQueryPort.download_stream`, `contracts/storage/ports.py:36`) gains a statement of
  this, and of the rule that a consumer stages output before any irreversible effect, in memory or on storage the deployment
  already trusts with the plaintext, never on an untrusted disk. A whole-object `download()` returns
  only after the final frame verifies. Memory stays bounded to one chunk plus the header.
- **Nonce strategy:** how each frame's nonce is formed (derived from `stream_nonce` and the index,
  or random per frame as in v1) is settled by the format review (row 9). The derived form is
  sound only while every stream has its own data key, which ships today (`keyring.py:555`). If it
  is chosen, that becomes an invariant of the `fzec2` suites.

### 5.5 Bounds

Each descriptor carries the bounds its parser enforces before it allocates or calls the KMS. The
values below are provisional (row 8). They are settled by measuring the wrapped-key and key-id
sizes every shipped adapter actually produces, the chunk sizes forze has written
(`DEFAULT_CHUNK_SIZE`, `chunked.py:47`), and each storage provider's I/O limits:

| Bound | Provisional | Why |
| --- | --- | --- |
| `max_header` | 2 KiB | A cloud KMS's wrapped 32-byte key is a few hundred bytes at most. |
| `key_ns` | 32 B | A provider namespace label. |
| `key_id` | 512 B | Cloud key resource names. |
| `key_version` | 64 B | Provider version strings. |
| `wrapped_dek` | 1 KiB | Measured per adapter before freezing. |
| `max_chunk_size` | 16 MiB | Above the 1 MiB default, below any size that strains memory. |
| `max_frames` | per the nonce strategy | Keeps the suite's nonce-collision or counter bound. |
| `max_payload` (whole value) | open (row 8) | Settled against current `upload()` sizes. Larger values go to the chunked format. |

### 5.6 Surfaces

| Surface | What changes |
| --- | --- |
| Document fields (Postgres, Mongo, Firestore, mock) | The codec's pre-pass (`codec.py:262–272`) and sync decrypt parse through `parse_envelope`. The keyring dispatches. `ENVELOPE_B64_PREFIX` still matches. No backend code changes. |
| Object storage (S3, GCS, local directory, mock) | The shared adapter's magic dispatch is unchanged (`adapter.py:962`, `:1001`). The keyring parses the version. `_chunked_download_range` uses the v2 fixed stride and keeps the v1 probe for v1 objects. Presign and upload sessions stay refused on encrypting routes. No backend code changes. |
| Payloads, idempotency, snapshots, document cache, durable, rotating credentials, Temporal | They seal through `BytesCipherPort`, so v2 reaches them through the keyring. What each decoder accepts is RFC 0103's. |
| Sealed SQLite | Each row, and the token key, is a keyring envelope. v2 reaches them unchanged. The file format (`user_version`), the AAD path `forze/sqlite/v1/…` and the AES-SIV and HMAC refs stay the store's, versioned under RFC 0092. |
| Sealed series | Each row is a keyring envelope, so v2 reaches it. The AAD path `forze/series/v1/…` and the canary stay RFC 0087's. |
| Portability archives | They keep v1 frames under a per-archive key in the manifest. RFC 0113 decides whether a new archive format adopts `fzec2` frames. Archives already written stay readable. |
| `EnvelopeCipher` | It reads through `parse_envelope` and writes the issue suite. |

The package's per-surface checks, answered:

- **Projected and partial reads** open only the sealed fields they return. Each field is its own
  envelope, so v2 changes nothing there.
- **Field renames.** The field AAD names the field (`codec.py:277`), and v2 keeps the caller AAD
  as it is. A rename stays a migration (RFC 0105 re-seals under the new name), never an AAD alias.
- **Patch and update** re-seal only the fields they write, under the issue suite. A record may
  then hold v1 and v2 fields side by side, and per-value dispatch reads both.
- **Object metadata** stays outside the envelope, as in v1. v2 neither seals nor binds it.
- **Partial failure and abort** keep the storage adapter's existing failure path. A stored
  stream with no final frame is refused as `chunked_truncated`, in v1 and v2.

The two sealed stores keep their own row formats, for three reasons:

- Their outer layer is a store layout with its own versioning and migrations already in place.
- What sits inside each row is the keyring's envelope, so it moves to v2 by itself.
- Folding their refs and AAD paths into the envelope would tie two independent version lines
  together for no gain.

### 5.7 Provider encryption context (P3)

A wrapped data key can be bound, at the provider, to context that must be presented again to
unwrap it. Most providers expose one form of this. No forze adapter uses it today (§3).

| Provider | Mechanism | Plan |
| --- | --- | --- |
| AWS KMS | `EncryptionContext` on `GenerateDataKey` and `Decrypt` | bind |
| GCP Cloud KMS | `additional_authenticated_data` on `Encrypt` and `Decrypt` | bind |
| Yandex Cloud KMS | `aad_context` on `GenerateDataKey` and `Decrypt` | bind |
| Vault Transit | `context` applies to keys created with derivation | open (row 14): bind only where the provisioner creates derived keys; otherwise recorded as "cannot bind" |
| Local KMS | its own wrap AAD, which already carries the key id and version | extend the AAD with the context under a new wrapped-form byte, readable beside today's `0x02` form |
| Mock | none | ignores the context; its evidence is marked `synthetic` (RFC 0100) |

**Shape.** `KeyManagementPort` keeps its two methods (`ports.py:14–41`). An adapter that can bind
also implements a sub-protocol (proposal):

```python
@runtime_checkable
class ContextBindingKeyManagementPort(KeyManagementPort, Protocol):
    def generate_data_key_bound(self, key_ref: KeyRef, *, context: bytes) -> Awaitable[DataKey]: ...
    def unwrap_data_key_bound(self, *, wrapped: bytes, key_ref: KeyRef, context: bytes) -> Awaitable[bytes]: ...
```

**What the context binds.** A cached data key is shared by every value sealed under its key id
until rotation (`max_dek_messages`, `keyring.py:318`). The context can therefore bind only what is
constant for the key's life:

- the purpose;
- the suite family;
- the scope.

The scope is the KEK's `KeyIdentity.scope` (RFC 0100 §5.3, derived in RFC 0102 §5.1): a tenant
only where the key directory gives that tenant its own key, as an S1 call under a per-tenant
directory resolves. Otherwise it is `None`, a deployment-wide key, as for every S2 call and every
call under a static directory, where one active data key serves every tenant (0102 row 3), so a
tenant in its wrap context could not. Per-record binding
stays in the AEAD's associated data.

The context sent is a digest over those length-framed fields, under a forze domain label. It is
treated as non-secret, because a provider may log it. It never carries a raw tenant or record id.

**In the header.** v2 reserves the `wrap` byte from P2, so P3 needs no format change.

- A reader passes the context exactly when `wrap = 1`. A wrapped key made with context does not
  unwrap without it, and one made without it does not unwrap with it, so the byte is not a
  downgrade lever. It is also authenticated by the payload AEAD.
- A policy may require `wrap = 1` for a scope. Envelopes with `wrap = 0` in that scope are then
  refused before the KMS call.
- At wiring, a `CryptoFinding` records whether the bound adapter can bind context: `pass`, `fail`,
  or `not_applicable` (RFC 0100).

Authorizing the key against the scope before any KMS call or cache hit is RFC 0102's work, and
this RFC relies on it.

### 5.8 Alternatives considered

- **A new magic for v2.** It would give clean separation, but permissive readers would take v2
  ciphertext for plaintext (§5.2). Rejected outright.
- **Trial decryption across permitted suites.** It needs no format change, but every failure
  becomes an oracle and a cost multiplier, and a weak suite left in the read set gets tried after
  a strong one fails. The package forbids it, and so does row 3.
- **CBOR, JSON or TLV headers.** All three are extensible, but each needs canonicalization rules,
  duplicate-key refusal and ordering checks, and CBOR adds a dependency. A fixed-order binary
  layout is canonical by construction, and a new field is a new suite.
- **A hash commitment to the header in each frame's AAD**, instead of the header bytes. That saves
  a few hundred bytes of AAD per frame. It adds a collision assumption and a second encoding to
  review, so the review may still choose it (row 5).
- **Changing every port to take structured AAD parts.** That would touch every caller and every
  decoder for a property that framing the whole AAD as one field already gives.
- **`rewrap` or `context` keywords on `KeyManagementPort` itself.** A keyword would break every
  adapter and test double that has the narrower signature, and would weaken the port's
  "a few lines of adapter" property. A sub-protocol keeps unknown KMSes cheap.

## 6. Tests

Each family names the F4 gate it serves where one applies.

- **Golden fixtures** (F2 migration checklist, item 1):
  - committed v1 files written by the current code, covering:
    - `FZEv` under both AEADs, with and without `key_version`;
    - an empty plaintext;
    - a 64 KiB value;
    - `FZEc` with one frame, several frames, an exact multiple of the chunk size, and an empty
      stream.

    Each comes with a sidecar holding the data key, the AAD and the plaintext. Every build opens
    every fixture, and `pack_envelope(unpack_envelope(b)) == b` holds byte for byte. These files
    never change.
  - v2 fixtures, committed when the format freezes, covering the same cases plus a maximum-size
    header and a stream at the frame cap.
- **Parsing/fuzz** (F4 Parsing/fuzz), `hypothesis`, already a dev dependency:
  - a mutated valid envelope either fails to parse or fails to open; it never opens to different
    plaintext;
  - every truncation point is refused, and none opens. A cut inside the magic or a header fails
    the parse, and a cut inside a chunked frame raises `chunked_truncated`. A cut inside a
    whole-value ciphertext, which records no length, fails the AEAD with `aead_auth_failed`;
  - every header byte flipped in a v2 envelope is refused, and none opens. The parse, policy,
    bounds or authorization step may refuse it before any open, as it must for a wrap code of
    `2`; otherwise the unwrap or the AEAD fails;
  - in a v2 envelope, unknown suite codes, bad wrap codes, bad flag bytes, leftover header
    bytes, a nonce of the wrong length, over-bound lengths, a `chunk_size` outside
    `[1, max_chunk_size]`, a frame index at the cap, a second final frame, a frame after the
    final one, and a missing final frame are each refused with their code;
  - the parser's peak buffer stays within the suite bounds on hostile input.
- **Dispatch and downgrade** (F4 Downgrade, Tenant and purpose):
  - a store holding v1 AES-GCM, v1 ChaCha20-Poly1305 and v2 values opens each one when policy
    lists all three;
  - removing one suite from the read set refuses only that suite;
  - a keyring wired with ChaCha20-Poly1305 and no policy `suites` writes `fzev1/chacha20-poly1305`
    and `fzec1/chacha20-poly1305`, byte-identical to today's writer;
  - an instrumented AEAD shows exactly one open attempt per value, including after a failure;
  - swapping a v2 suite code for another catalogued code fails;
  - an envelope moved to another field, record, bucket key or tenant fails.
- **Mixed fleet:**
  - a pinned copy of today's v1 parser, the field codec and the storage dispatch at reader
    generation 1 are each given v2 bytes and raise `envelope_unsupported_scheme` or
    `chunked_unsupported_scheme`;
  - none returns the bytes as a value.
- **Storage parity:**
  - the storage conformance battery runs with issue suite `fzec2` and `fzev2` on mock, S3, GCS
    and local directory, ranged reads included;
  - the document parity suites run with v2 field writes on Postgres, Mongo, Firestore and mock;
  - the sealed SQLite and series suites run with a v2 keyring.
- **Ranged reads:**
  - tampering a frame outside the range leaves the range readable, which the docs state;
  - tampering a frame inside the range, or the final frame, fails it.
- **Provider context** (F4 Cross-provider):
  - unit tests per adapter for the request fields;
  - integration tests on emulators where they honour context, and scheduled real-credential jobs
    otherwise, where a skip is reported as a skip, not a pass;
  - with `wrap = 1`, a wrong scope fails at the provider.
- **Performance:** field encrypt and decrypt over a 1k and 10k batch, v2 against v1, under the
  repository's interleaved A/B perf gate. v2 must stay within its threshold.

## 7. Docs

- **New `pages/docs/reference/envelope-format.md`:** the normative byte specification of v1 and
  v2, the closed suite table, the bounds, and the fixture locations. This is the standalone spec
  the package asks for. It lands with P2, after the review.
- **[Encryption](../pages/docs/identity-tenancy-enc/encryption.md) §The envelope:** suites
  replace "the algorithm metadata", the v1 and v2 coexistence, and one line saying that
  "authenticated header" means tamper-evident, not hidden (key ids stay readable).
- **[Encryption matrix](../pages/docs/reference/encryption-matrix.md):** a wire-format column per
  surface (`FZEv` or `FZEc`, versions readable), the sealed SQLite and series rows naming their own
  outer formats, and the provider-context support per KMS.
- **[KMS](../pages/docs/integrations/kms.md) and [Vault](../pages/docs/integrations/vault.md):**
  context binding per provider, including "cannot bind" where it applies.
- **The `download_stream` docstring and the streaming section:** partial-output semantics, and
  what a ranged read proves.
- **[Errors](../pages/docs/reference/errors.md):** `core.crypto.unknown_suite`,
  `core.crypto.policy_denied` and `core.crypto.envelope_noncanonical`.
- **`CHANGELOG.md`:** P1 (release A) records a deprecation for apps that wire a custom `Aead`:
  a wiring warning naming the fix (use a framework AEAD, or propose the construction upstream).
  P2 (release B) records the **behaviour change**: the module refuses it at wiring. Row 18
  records the choice.

## 8. Out of scope

- **Recipient envelopes.** RFC 0106 defines a suite family that reuses this container, with its
  own header body. Its suites are refused here until catalogued.
- **Migrating stored data, reader-generation gating and key retention.** RFC 0105.
- **Legacy plaintext and decoder strictness,** including the field codec's id-less AAD retry and
  the Temporal codec's acceptance. RFC 0103.
- **Data-key cache keys, authorization before cache hits, budgets.** RFC 0102.
- **An AES-GCM-SIV suite.** It is available in pyca, and it would be a new suite id, never a
  silent swap. It waits for a deployment that measures nonce-misuse risk it cannot otherwise
  bound.
- **Opaque key references** that hide tenant-derived key ids from the header. They would need a
  directory-issued handle and a lookup on every read, and wait for a deployment whose key names
  must not be readable at rest.
- **A cross-language reader.** Whether forze formats must be readable outside Python is a
  maintainer choice (row 23). The spec page and fixtures make one possible.
- **Deterministic AES-SIV fields and cursor tokens.** These are not envelopes; RFCs 0100 and 0115
  cover them.

## 9. Risks

- **Writers enabled before readers.** In a mixed fleet, old replicas fail every read of a v2 value.
  That fails closed, but it is still an outage. *Mitigation:* v2 issue is refused below RFC 0105's
  minimum reader generation (row 20).
- **A custom `Aead` breaks at P2.** An app that wired its own AEAD must move to a framework AEAD,
  or propose its construction upstream.
  *Mitigation:* a release of wiring warnings first, then a refusal at wiring, with the fix in the
  message and in the changelog.
- **The review delays v2.** *Accepted:* v1 keeps working, and P1 already delivers multi-suite
  reads.
- **The v2 header is read as hiding something.** It does not: key ids, and under template
  directories the tenant ids inside them, stay readable as in v1. The docs say so.
- **A ranged read is taken as proof of the whole object.** The result and the docs say what was
  verified.
- **Fixture rot.** Fixtures are files, not regenerated in tests. A change that alters them fails
  CI, and the review is that failure.
- **Hot-path regression.** One extra parse step and a longer AAD. *Mitigation:* the perf gate
  in §6.

## 10. Unresolved questions

**Before v2 freezes** (the review settles these, and implementation must not):

- frame nonce strategy (row 9);
- adopting pyca's C2SP chunked-encryption recipe instead (row 10);
- key commitment (row 21);
- the header-bytes-or-digest choice for per-frame AAD (row 5);
- exact bounds (row 8).

**Free for implementation:**

- the module layout inside `forze/base/crypto`;
- whether `ParsedEnvelope` subsumes `ChunkedHeader`;
- the fixture directory name.

**Maintainer choices:**

- cross-language interoperability (row 23);
- who performs the format review, and what counts as independent (row 26).

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | **v2 keeps the `FZEv` and `FZEc` magics and bumps the version byte to 2.** Every permissive reader decides ciphertext from the 4-byte magic alone, so a new magic would be read as legacy plaintext by old replicas, while a new version makes them raise `envelope_unsupported_scheme` or `chunked_unsupported_scheme`. Locks the version byte as the format selector for every later format. |
| 2 | `LOCKED` | **Every v1 envelope a framework AEAD wrote within documented limits stays readable while policy permits.** The committed golden fixtures never change. A release may add a v1 refusal, each with a migration path (RFC 0105). Whether a deployment may read v1 is policy (RFCs 0100 and 0103). Stored data written since 0.4.0 depends on it. **P1 departs from its last sentence for the wired AEAD's own suites: row 28, ended by row 29.** |
| 3 | `LOCKED` | **Dispatch is by the suite id parsed from the envelope, and nothing else.** v1 maps through a closed `(magic, version, alg)` table; v2 carries a u16 code. The policy check runs before any KMS call. No reader ever tries a second suite after a failure. RFCs 0103 and 0106 rely on this as their downgrade guarantee. |
| 4 | `LOCKED` | **The v2 byte layout freezes only after an independent review of the format, with v2 fixtures committed.** No v2 writer, and no v2 suite in any preset, ships before then. Persisted bytes cannot be recalled. |
| 5 | `ASSUMED` | **v2 associated data is every byte before the payload, then the caller's AAD as one u32-length-framed field,** and for chunks a u64 index and the flag. The review may substitute a header digest in per-frame AAD. |
| 6 | `ASSUMED` | **The header is a fixed-order, length-prefixed binary layout, behind a u16 `header_len`.** Every field appears once, leftover bytes are refused, and a new field means a new suite or version. CBOR, JSON and TLV were rejected for their canonicalization burden (§5.8). |
| 7 | `ASSUMED` | **The v2 header carries `key_ns`, `key_id`, `key_version`, `wrap`, `wrapped_dek` and nonce material, never a tenant or record id.** Scope is bound through the caller AAD and the provider context. Purpose and algorithm are implied by the suite. |
| 8 | `ASSUMED` | **Bounds live in each suite descriptor and are enforced before allocation and before the KMS.** The provisional values are in §5.5. Exact values, and the whole-value `max_payload`, are settled before the freeze by measuring every adapter's wrapped-key and key-id sizes, the chunk sizes forze has written, and each storage provider's I/O limits. |
| 9 | `OPEN` | **The frame nonce strategy for `fzec2`:** derived from `stream_nonce` and the index, with frames carrying no nonce, or random per frame as in v1. The derived form requires a fresh data key per stream, which ships today, and would make that a suite invariant. Settled by the format review against the suite's frame cap. |
| 10 | `OPEN` | **Whether `fzec2` adopts the C2SP chunked-encryption construction** that pyca ships as a recipe since 50.0, instead of a forze-specific framing. Settled by the format review, which weighs reuse of a published spec against fit with ranged reads and the header binding. |
| 11 | `ASSUMED` | **Chunked v2 framing:** fixed-length non-final frames, one final frame carrying its plaintext length, nothing after it, a frame cap and a chunk-size cap per suite. A ranged read authenticates only the frames it opens plus the terminator, and never reports the whole stream as verified. |
| 12 | `ASSUMED` | **Partial output is documented, not prevented:** a stream yields authenticated chunks and learns of truncation only at the end, so the contract tells consumers to stage output before irreversible effects, never on an untrusted disk. A whole-object download returns only after the final frame verifies. |
| 13 | `ASSUMED` | **Provider context binding is an opt-in sub-protocol, `ContextBindingKeyManagementPort`, not new keywords on `KeyManagementPort`.** It binds a non-secret digest of purpose, suite family and scope, signalled by `wrap = 1`. Adapters that cannot bind one are recorded as findings, never assumed. |
| 14 | `OPEN` | **Vault Transit context binding.** It applies to derived keys only, so it means changing what the provisioner creates. Settled by testing against the Vault editions the deployment runs. Until then Vault is recorded as "cannot bind". |
| 15 | `ASSUMED` | **The sealed SQLite and sealed series stores keep their own row and file formats.** Their inner envelope is the keyring's and moves to v2 with it. Their outer layout keeps its own versioning (RFCs 0092 and 0087). |
| 16 | `ASSUMED` | **Portability archives keep v1 frames.** RFC 0113 decides whether a new archive format adopts `fzec2` frames. |
| 17 | `ASSUMED` | **`unpack_envelope`, `pack_envelope` and `EncryptedEnvelope` keep their v1 meaning; `parse_envelope` and `ParsedEnvelope` are added.** `ensure_algorithm` is deprecated after one release. `EnvelopeCipher` moves to `parse_envelope` and the issue suite. **Amended by row 30.** |
| 18 | `ASSUMED` | **A custom `Aead` is warned at wiring in release A and refused in release B.** There are no app-declared descriptors (RFC 0100 row 3). In release A it keeps today's single-AEAD path and reads `unknown` under a policy (0100 row 26). Its `alg` string is never silently mapped. The refusal is a breaking change, so it waits for a release of warnings and is recorded in the changelog. **Amended by row 33.** |
| 19 | `OPEN` | **Whether to add a structured, length-framed AAD builder for new callers.** Existing callers keep their AAD strings, so the bound context does not change between v1 and v2. Settled when a new caller needs one, or when RFC 0099's census finds an AAD builder that should have one. |
| 20 | `LOCKED` | **A v2 issue suite is refused while RFC 0105's minimum reader generation is below the generation that reads it.** v1 stays the issue suite until then. Writing v2 first would turn every old replica into a read outage. |
| 21 | `OPEN` | **Whether the `fzev2` and `fzec2` suites add key commitment.** AES-GCM and ChaCha20-Poly1305 are not key-committing. A single wrapped key per envelope limits the exposure, and RFC 0106's multi-recipient suites need it more. Settled by the format review. |
| 22 | `ASSUMED` | **One issue suite per purpose and framing per keyring:** one whole-value and one chunked suite, picked from policy's issue set by the descriptor's `framing`. Per-tenant issue suites wait for a deployment that migrates tenants on different schedules. RFC 0105 then names it. |
| 23 | `OPEN` | **Cross-language interoperability of forze formats** (package §7: "decide whether private artifact formats need cross-language interoperability"). If it is required, the format review includes a reader in a second language against the fixtures. A maintainer choice. |
| 24 | `ASSUMED` | **New codes:** `core.crypto.envelope_noncanonical`, plus RFC 0100's `unknown_suite` and `policy_denied`; the existing envelope codes stay. Attacker-facing rendering follows RFC 0100's normalization. |
| 25 | `ASSUMED` | **The data key's length is checked against the suite on seal and on open.** **Amended by row 32.** |
| 26 | `OPEN` | **Who performs the format review that row 4 requires, and what counts as independent.** A maintainer choice, settled before P2 starts. Row 4's rule that nothing v2 ships before the review holds either way. |
| 27 | `ASSUMED` | **With no policy a reader opens its wired AEAD's v1 suites only.** It refuses another framework suite with `algorithm_mismatch`, as before. A policy's read set adds the other framework suites it opens, and one the read set leaves out raises `policy_denied`. Keeps rows 2 and 3. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1050 (Unit 80). |
| 28 | `ASSUMED` | **In P1 the wired AEAD's own v1 suites open whatever the policy's read set says.** The read set governs only the other framework AEAD's suites. This departs from row 2's "Whether a deployment may read v1 is policy" for P1 only, and row 2 stands as written. Release A keeps every default (RFC 0098 §5.6): before P1 a read set had no runtime effect, and applying it to the wired suites would refuse values a keyring reads today and its own new writes. Row 29 ends the departure. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1051 and D-1061 (Unit 80). |
| 29 | `ASSUMED` | **P2 refuses at wiring an issue suite outside the read set; from then on the read set applies to every suite.** A keyring then cannot seal what it cannot read, and row 2's policy authority covers the wired AEAD's suites again. Ends row 28's departure. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1051 and D-1061 (Unit 80). |
| 30 | `ASSUMED` | **In release A the codec, the snapshot and `EnvelopeCipher` keep the structural parse, and the reader dispatches each envelope first.** They move to `parse_envelope` with the custom-`Aead` refusal, because a custom `Aead` keeps today's single-AEAD path in release A (row 18). Amends row 17. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1052 (Unit 80). |
| 31 | `ASSUMED` | **In P1 `ParsedEnvelope` carries the v1 fields and the suite only.** It gains `key_namespace`, `wrap` and `associated_prefix` with v2. Settles which phase adds §5.1's code-shape fields. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1053 (Unit 80). |
| 32 | `ASSUMED` | **The data key's length is checked on seal for every suite, and on open for v2 suites.** The AES-GCM open accepts 16- and 24-byte keys, so v1 values sealed under them keep opening, as row 2 requires. Amends row 25. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1055 (Unit 80). |
| 33 | `ASSUMED` | **In release A a custom `Aead` is warned by a log line when a reader is built, not by a wiring finding.** The line names the class and the fix. Amends row 18. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-1057 (Unit 80). |

## 12. Phasing

- **P1, one PR, execution-ready after RFC 0100's descriptors and RFC 0102 P1's `suite` cache
  key** (release A, compatible):
  - the v1 golden fixtures;
  - `parse_envelope` with the closed v1 table;
  - suite dispatch in the keyring, `EnvelopeCipher`, the codec pre-pass and the snapshot;
  - multi-AEAD reads from policy;
  - the custom-`Aead` wiring warning.

  No byte written changes.
- **P2, review-gated** (row 4), after RFC 0102 and RFC 0103:
  - the format review;
  - the spec page;
  - the v2 reader and writer;
  - the v2 fixtures, the fuzz gate and the storage and document parity runs;
  - the custom-`Aead` refusal at wiring (breaking, release B).

  The v2 reader ships in release B. v2 issue is enabled per deployment only through RFC 0105's
  gate, in release C.
- **P3, after P2:** the provider context sub-protocol and the AWS, GCP, YC and local adapters,
  plus the Vault decision (row 14). The format already reserves `wrap`.
- **Demand-gated:** opaque key references; an AES-GCM-SIV suite; per-tenant issue suites (row 22).
