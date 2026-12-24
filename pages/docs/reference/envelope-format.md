---
title: Envelope format
icon: lucide/binary
summary: The wire layout of FZEv and FZEc envelopes — v1 as shipped and the frozen v2 — with suites, associated data, bounds and golden fixtures
---

This page is the byte-level specification of the two keyring envelopes: `FZEv` for a value
sealed whole and `FZEc` for a streamed value. Version 1 is shipped and its golden fixtures
never change. Version 2 was frozen by an independent crypto-format review and owner
ratification on 2026-12-24; its golden fixtures never change either.

All integers are big-endian. `uN` is an unsigned integer of `N` bits. `name(uN)` is a `uN`
length followed by that many bytes. A header is self-describing; a caller needs its key
backend and the associated data below to open a value, never an out-of-band scheme.

## Envelope suite table

A suite id names one complete construction. The wire `u16` code is closed, unique and never
reused; `0` is reserved. A v1 envelope carries an algorithm label and maps through the closed
table below; a v2 envelope carries the code directly.

| Code | Suite id | Wire | AEAD | Framing | Key / nonce / tag |
|---|---|---|---|---|---|
| 1 | `fzev1/aes-256-gcm` | `FZEv` v1, `alg = "AES-256-GCM"` | AES-256-GCM | whole | 32 / 12 / 16 B |
| 2 | `fzev1/chacha20-poly1305` | `FZEv` v1, `alg = "ChaCha20-Poly1305"` | ChaCha20-Poly1305 | whole | 32 / 12 / 16 B |
| 3 | `fzec1/aes-256-gcm` | `FZEc` v1, `alg = "AES-256-GCM"` | AES-256-GCM | chunked | 32 / 12 / 16 B |
| 4 | `fzec1/chacha20-poly1305` | `FZEc` v1, `alg = "ChaCha20-Poly1305"` | ChaCha20-Poly1305 | chunked | 32 / 12 / 16 B |
| 37 | `fzev2/aes-256-gcm` | `FZEv` v2, code 37 | AES-256-GCM | whole | 32 / 12 / 16 B |
| 38 | `fzev2/chacha20-poly1305` | `FZEv` v2, code 38 | ChaCha20-Poly1305 | whole | 32 / 12 / 16 B |
| 39 | `fzec2/aes-256-gcm` | `FZEc` v2, code 39 | AES-256-GCM | chunked | 32 / 12 / 16 B |
| 40 | `fzec2/chacha20-poly1305` | `FZEc` v2, code 40 | ChaCha20-Poly1305 | chunked | 32 / 12 / 16 B |

Codes 37–40 are the next four slots after the released catalogue's 1–36, in the same order as
the v1 four, catalogued with the frozen v2 layout. Both v2 encodings have reader generation 2.
An unknown code, a code of another encoding, or an unknown v1 label is refused with
`core.crypto.unknown_suite`, without echoing the value.

A reader parses the magic and version first, maps v1 through the closed table or reads the v2
code, checks the suite against the policy's read set (refusing with `core.crypto.policy_denied`
before any key lookup or KMS call), checks the bounds, authorizes the key reference, unwraps
the data key and opens with that one suite. It never tries a second suite after a failure.

## Version 1 (shipped)

### `FZEv` v1 — whole value

```text
offset  field         encoding
0       magic         "FZEv"
4       version       u8 = 1
5       alg           name(u8)  UTF-8 AEAD label
        key_id        name(u16) UTF-8
        key_version   name(u8)  UTF-8; empty when the provider reports none
        nonce         name(u8)  bytes
        wrapped_dek   name(u16) bytes
        ciphertext    the rest: AEAD output, tag included
```

- **Associated data:** the caller's AAD bytes, as given. No header byte is bound into the
  AEAD; v1's transcript is `caller-aad`.
- The ciphertext is the unbounded tail; there is no declared length.
- `pack_envelope(unpack_envelope(b)) == b` holds for every committed fixture.

### `FZEc` v1 — chunked stream

```text
header: "FZEc" | u8 version=1 | alg name(u8) | key_id name(u16) | key_version name(u8)
        | wrapped_dek name(u16) | u32 chunk_size
frame*: u8 is_final | nonce name(u8) | ciphertext name(u32)
```

- `chunk_size` is in `[1, MAX_CHUNK_SIZE]` (`u32` ceiling); a writer emits at most
  `DEFAULT_MAX_CHUNK_SIZE` (64 MiB) and defaults to `DEFAULT_CHUNK_SIZE` (1 MiB).
- **Per-frame associated data:** `base_aad ‖ "|i=" ‖ u64(index) ‖ "|f=" ‖ flag`, where
  `base_aad` is the caller's AAD, `index` is the positional frame counter (never stored) and
  `flag` is `0x00` for a non-final frame and `0x01` for the final one.
- Frames are parsed to a single final frame, which must be the last bytes of the stream:
  nothing after it (`core.crypto.chunked_trailing_data`), a missing final frame or any cut
  (`core.crypto.chunked_truncated`).
- A whole-object read returns plaintext only after the final frame verifies. A ranged read
  opens only the frames its range covers plus the last frame to prove the terminator, and
  claims nothing about the frames it did not open.

## Version 2 (frozen)

Version 2 keeps both magics and writes version byte `2`. A generation-1 reader rejects it with
`envelope_unsupported_scheme` or `chunked_unsupported_scheme`, never as plaintext. Every permissive reader decides
"envelope or legacy plaintext" from the magic alone, so a new magic would be read as plaintext
by an old replica; the same magic with a new version makes an old reader raise
`core.crypto.envelope_unsupported_scheme` or `core.crypto.chunked_unsupported_scheme` instead.
A v2 issue suite stays refused while RFC 0105's minimum reader generation is below the v2
generation; v1 remains the issue suite and no byte written changes until that gate opens.

### Common prefix

```text
offset  field       encoding
0       magic       "FZEv" or "FZEc"
4       version     u8 = 2
5       suite       u16, a code from the closed catalogue (37–40 for v2)
7       header_len  u16, the byte length of `header`; must not exceed the suite's max_header
9       header      fixed order, every field exactly once
9+H     payload     ciphertext (whole) or frames (chunked)
```

The prefix `blob[0 : 9]` and the requirement that every header byte precedes the payload are
common to every v2 suite. A suite family may define its own body behind the prefix; a reader
learns the body from the suite code before it reads the body.

Every v2 header body begins with the same fixed-order fields, each appearing exactly once:

```text
key_ns        name(u8)  ASCII    provider namespace (derived from KEY_WRAP evidence implementation)
key_id        name(u16) UTF-8
key_version   name(u8)  UTF-8    empty when the provider reports none
wrap          u8                0 = provider default; 1 = provider context bound
wrapped_dek   name(u16) bytes
```

There is no optional extension: a byte left over inside `header` after its last field is
refused, and a new field means a new suite or a new version. `wrap` is `0` (provider default)
today; `1` reserves provider-context binding, which is the opt-in P3 sub-protocol.

`key_ns` is a provider namespace, not a tenant or record id and not a key version. The v2
writer derives it from the key backend's `KEY_WRAP` evidence implementation (`aws-kms`,
`gcp-kms`, `yandex-cloud-kms`, `vault-transit`, `forze_mock`, `forze_kms.local`, …), falling
back to the backend class qualname when no evidence is available; the `KeyManagementPort`
exposes no richer provider string, so these values are coarser than the
`aws-kms:<region>` / `local:<fingerprint>` examples of `KeyIdentity.provider`. A deployment
can override it with `Keyring(key_namespace=…)` / `CryptoDepsModule(key_namespace=…)`. The header never carries a tenant
id or a record id — scope is bound through the caller AAD and the provider context, as in v1.
Purpose and algorithm are implied by the suite. The header is authenticated (tamper-evident),
not hidden: key ids, including tenant-derived ones under a template directory, stay readable.

### `FZEv` v2 — whole value

The whole-value body ends with the per-message nonce:

```text
key_ns | key_id | key_version | wrap | wrapped_dek | nonce name(u8)
```

`nonce` must be exactly the suite's nonce length (12 bytes). `header_len` is the length of the
body, including the field length prefixes. The payload is the AEAD ciphertext of the rest,
tag included.

- **Associated data:** `AD = blob[0 : 9+H] ‖ u32(len(aad)) ‖ aad`. Every byte before the
  payload is authenticated, and the caller's AAD is one length-framed field, so the boundary
  is unambiguous whatever the caller's bytes contain.
- **Payload bound:** the plaintext must not exceed `max_payload`; the ciphertext tail must be
  at most `max_payload + tag` bytes, checked before the AEAD open.
- **Size:** about the same as v1. The 12 bytes of the `alg` label give way to the `u16` suite
  code, `header_len`, `key_ns` and `wrap`.

### `FZEc` v2 — chunked stream

The chunked body ends with the chunk-size declaration and the stream nonce:

```text
key_ns | key_id | key_version | wrap | wrapped_dek | chunk_size u32 | stream_nonce name(u8)
```

`chunk_size` must be in `[1, suite.max_chunk_size]` and `stream_nonce` must be exactly the
suite's nonce length (12 bytes). Both are authenticated by every frame. Frames follow,
concatenated with no padding:

```text
frame:
  flag u8: 0x00 = more, 0x01 = final; any other value is refused
  non-final: ciphertext of exactly chunk_size + tag bytes (nonce derived, not stored)
  final:     u32 plaintext_len (<= chunk_size) | ciphertext of plaintext_len + tag bytes
```

- **Derived frame nonce (settled, row 9):** treat `stream_nonce` as a big-endian 96-bit
  integer and XOR it with the zero-extended big-endian `u64` frame index, re-encoding the
  96-bit result big-endian. Frames carry no nonce. Within one stream the map from index to
  nonce is injective; the suite requires a fresh data key per stream (which the keyring
  already mints per stream), so nonces never repeat under one key. The frame index must be
  below `max_frames`.
- **Per-frame associated data:**
  `AD[i] = blob[0 : 9+H] ‖ u32(len(aad)) ‖ aad ‖ u64(i) ‖ u8(flag)`. The header, and so
  `chunk_size` and the stream nonce, is authenticated by every frame; the first frame a
  reader opens proves the header it sized its buffers from.
- **Bounds before allocation:** `chunk_size` is checked against the suite's `max_chunk_size`
  before any buffer is sized from it; a declared frame ciphertext beyond `chunk_size + tag`
  is refused before buffering.
- **Strict framing:** fixed-length non-final frames give a fixed stride of
  `1 + chunk_size + tag` bytes, so a ranged read computes offsets from the header alone.
  The final frame's plaintext length must agree with the object's stored size.
  Exactly one final frame ends the stream: a missing final frame or a cut is
  `core.crypto.chunked_truncated`; a second final frame or any frame after the final one is
  `core.crypto.chunked_trailing_data`; an index at or past `max_frames` is refused. An empty
  plaintext is one final frame with `plaintext_len = 0`.
- **Ranged reads** open the frames the range covers plus the final frame, as in v1. The
  result states that those frames and the terminator were verified and claims nothing about
  frames it did not open; a whole-object `download()` returns only after the final frame
  verifies.
- **Partial output:** `decrypt_stream` yields each chunk once authenticated; truncation or a
  bad terminator is learned only at the end. Consumers stage output before any irreversible
  effect, in memory or on storage the deployment already trusts, never on an untrusted disk.

### Settled by the format review

The independent crypto-format review and owner ratification settled these on 2026-12-24:

- **Row 5 — header bytes in per-frame AAD.** Every header byte is authenticated as written
  above, with no header digest (the extra hashing and collision assumption were not worth the
  saved bytes).
- **Row 9 — frame nonce strategy.** The derived nonce above, with a fresh data key per stream
  as a load-bearing suite invariant asserted by the writer. Random per frame as in v1 was
  rejected: fixed strides suit ranged reads and the derived map is injective.
- **Row 10 — C2SP chunked encryption.** Not adopted (pyca's "Cobblestone"): it delegates the
  key through an HKDF layer forze's KMS-wrapped DEK does not need, fixes 16 KiB chunks, and
  covers only AES-GCM. The forze framing stays.
- **Row 21 — key commitment.** No key commitment in `fzev2`/`fzec2`; deferred to RFC 0106's
  multi-recipient suites. One wrapped key per envelope under the trusted KMS leaves no
  cross-key ambiguity.

## Bounds (settled by measurement)

The bounds live in each suite descriptor and are enforced before allocation and before any
KMS call. Provisional numbers in the RFC were replaced by the measurements below; the exact
numbers are recorded here and in the spec's phase log.

Measured changes from the RFC's provisional table: `key_ns` 32 → 128 B (a local KMS namespace
is `local:` plus a 64-character fingerprint, 70 B), `max_chunk_size` 16 → 64 MiB (the shipped
writer ceiling), `max_frames` fixed at 81920, `max_payload` fixed at 16 MiB; `max_header`
(2 KiB), `key_id` (512 B), `key_version` (64 B) and `wrapped_dek` (1 KiB) held.

| Bound | Settled value | Measurement |
|---|---|---|
| `max_header` | 2048 B | Largest valid body, filling every variable field to its bound: 1748 B whole, 1752 B chunked. |
| `key_ns` | 128 B | Sized for `KeyIdentity.provider` examples `local:<sha256 hex>` = 70 B, `aws-kms:<region>` = 20 B, `vault:<mount>` = 13 B; the writer default derives a shorter namespace from `KEY_WRAP` evidence implementation. |
| `key_id` | 512 B | Measured key-id templates: AWS alias 49 B, AWS ARN 75 B, CMK id 36 B; GCP resource name 85 B (115 B with a UUID tenant); Vault Transit name 43 B; YC minted id 20 B. |
| `key_version` | 64 B | Vault `v11` = 3 B; YC version id (UUID) = 36 B. |
| `wrapped_dek` | 1024 B | Measured wrapped data keys: mock 32 B, local KMS 93 B, Vault Transit 90 B at v11, AWS on floci 106 B, GCP emulator 172 B. |
| `nonce` | 12 B | Suite nonce length; a v2 header declaring another length is refused. |
| `chunk_size` | `[1, 64 MiB]` | Shipped `DEFAULT_MAX_CHUNK_SIZE` = 67,108,864 B and keyring writer ceiling; default `DEFAULT_CHUNK_SIZE` = 1,048,576 B; tests write down to 32 B, fixtures include 64 B and 1 B. |
| `max_frames` | 81920 | `ceil(5 TiB / 64 MiB)` = 81920: covers the 5 TiB maximum object size of S3 and GCS at the largest chunk size. Frame indices are 0–81919. |
| `max_payload` (whole) | 16 MiB | A whole-value writer cap (proposed at freeze), enforced at the writer and on parse, not derived from a transfer-part size: `upload()` always encrypts whole and `upload_stream()` always encrypts chunked, with no size switch at 8 MiB. The largest whole-value golden fixture is 64 KiB; larger values use the chunked format. |
| `wrap` | `0` or `1` | Any other byte is refused. |

Provider-side measurements and limits consulted:

- **AWS KMS (`forze_kms.aws`):** floci emits a 106-byte `CiphertextBlob` for an `AES_256`
  data key. The botocore `GenerateDataKey` schema allows up to 6144 B, a parser bound that
  also covers asymmetric blobs; this adapter requests only symmetric `AES_256` keys.
- **GCP KMS (`forze_kms.gcp`):** the fake-cloud-kms emulator emits a 172-byte ciphertext for
  a 32-byte data key; a CryptoKey resource name was 85 B.
- **Vault Transit (`forze_vault`):** an `aes256-gcm96` key returns an 89-byte `vault:v1:…`
  token and a 90-byte `vault:v11:…` token after ten rotations.
- **Local KMS (`forze_kms.local`):** the salted v2 wrap is 93 B
  (`0x02 | salt(32) | nonce(12) | ciphertext(32+16)`).
- **Mock (`forze_mock`):** 32 B XOR wrap.
- **Yandex Cloud KMS (`forze_kms.yc`):** no emulator and no credentials in this environment,
  so its opaque `data_key_ciphertext` is unmeasured here. Its symmetric data-key ciphertext is
  analytically about 130 B (version id 36 B + IV + 32 B key + tag), far under the 1 KiB bound;
  the bound has a `u16` length prefix and is a relaxable parser/writer bound, not persisted
  bytes. The v2 writer asserts `len(wrapped_dek) <= suite.max_wrapped_dek` before writing any
  bytes, so an over-bound YC blob is refused at seal. A credential-backed measurement is
  required before the first YC-backed deployment issues `fzev2`/`fzec2`.
- **Storage I/O:** S3 requires non-final multipart parts of at least 5 MiB and accepts
  objects up to 5 TiB; GCS accepts objects up to 5 TiB and composes at most 32 sources per
  call. The shared adapter transfers in `stream_part_size` = 8 MiB parts and reads a chunked
  header with an 8192-byte probe; the local directory store reads in 1 MiB blocks; the mock
  holds objects in memory with no provider limit.

Reproduce the measurements from the repository root:

```bash
PYTHONPATH=$PWD/src:$PWD/tests .venv/bin/python -m tests.support.envelope_v2.measure_bounds
```

Add `--containers` to also start the floci, Vault and fake-cloud-kms Docker containers and
print their wrapped-key sizes.

## Refusal codes

| Code | Kind | Raised for |
|---|---|---|
| `core.crypto.envelope_bad_magic` | `validation` | an `FZEv` blob without the magic |
| `core.crypto.chunked_bad_magic` | `validation` | an `FZEc` blob without the magic |
| `core.crypto.envelope_unsupported_scheme` | `validation` | an `FZEv` version the reader does not support (a generation-1 reader refuses every v2 value this way) |
| `core.crypto.chunked_unsupported_scheme` | `validation` | an `FZEc` version the reader does not support (a generation-1 reader refuses every v2 stream this way) |
| `core.crypto.envelope_truncated` / `core.crypto.chunked_truncated` | `validation` | a cut in the header, a missing final frame, or a cut inside a frame |
| `core.crypto.envelope_bad_encoding` / `core.crypto.chunked_bad_encoding` | `validation` | a text field that is not valid UTF-8 |
| `core.crypto.envelope_field_too_large` / `core.crypto.chunked_field_too_large` | `validation` | a v1 field longer than its length prefix |
| `core.crypto.unknown_suite` | `validation` | an unknown v1 label, an unknown v2 code, or a code from another encoding |
| `core.crypto.policy_denied` | `validation` | a suite outside the policy's read set, checked before any key or KMS call |
| `core.crypto.envelope_noncanonical` | `validation` | new in v2: leftover header bytes, a `wrap` other than 0/1, a nonce of the wrong length, an over-bound field, a bad frame flag, or a frame index at or past `max_frames` |
| `core.crypto.chunked_bad_chunk_size` | `validation` | a v2 `chunk_size` outside `[1, max_chunk_size]`, or v1's own bounds |
| `core.crypto.chunked_frame_too_large` | `validation` | a frame ciphertext larger than `chunk_size + tag` |
| `core.crypto.chunked_trailing_data` | `validation` | a frame after the final one, a second final frame included |
| `core.crypto.aead_auth_failed` | `validation` | a tampered ciphertext, nonce, header or AAD at the AEAD open |

## Golden fixtures

Fixtures are files, not regenerated in tests. A change that alters one fails CI; that failure
is the review. Each case has two files:

- `<case>.hex` — the packed envelope in hex, 64 characters per line;
- `<case>.json` — a sidecar with the data key, the AAD, the plaintext and the header fields.

| Version | Location | Status |
|---|---|---|
| v1 | `tests/support/envelope_v1/` | Shipped; never changes. Every build opens every fixture and `pack_envelope(unpack_envelope(b)) == b` holds byte for byte. |
| v2 | `tests/support/envelope_v2/` | Frozen by the independent review and owner ratification (2026-12-24); never changes. Covers both AEADs, whole and chunked, empty and 64 KiB values, one/several frames, an exact chunk multiple, maximum-size headers for both framings, and a stream at the frame cap. |

The v2 fixtures are built by a clean-room generator in `tests/support/envelope_v2` (it uses
`cryptography` directly and nothing from `forze`'s writer). Reproduce them with:

```bash
PYTHONPATH=$PWD/src:$PWD/tests .venv/bin/python -m tests.support.envelope_v2
```

The v1 fixtures live under the same names described in [Encryption](../identity-tenancy-enc/encryption.md);
v1's layout, the closed suite table and the bound checks above are the whole contract.
