# RFC 0113 — Signed portability manifests

- **Status:** 📝 Draft — P1 is execution-ready once [RFC 0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md)'s
  P1 ships the signing ports. Format 3's field list is coordinated with
  [RFC 0065](0065-snapshot-consistent-export-verification.md), also a Draft (§5.10). Recipient
  encryption waits for [RFC 0106](0106-public-key-recipient-encryption.md).
- **Scope:** An opt-in signed manifest format, `"3"`, for the portability plane's archives:
  - **Export.** An exporter given signers writes format 3: the v2 fields plus an export id, a
    creation time, each file's size and SHA-384 digest, the same commitment to every other file
    it writes (the spec shapes, and a plaintext object list per storage route that commits to the
    blobs), the encryption record as a suite id, and the signature policy it was signed under. A
    detached `manifest.sig` carries the signatures over the exact `manifest.json` bytes.
  - **Format-3 import requirements:**
    - verify the signature, then parse strictly;
    - bound sizes and counts before reading;
    - confine every path to the archive and refuse symlinks and duplicates;
    - verify every file and blob before any key is unwrapped, and the storage indexes before the
      first write;
    - an importer given a sealer refuses an archive with no encryption record.
  - **Trust and reporting.** Trust settings choose whether a legacy unsigned archive is accepted
    at all, and the import report says which kind it was.
  - **Offline verification.** `verify_archive`, a library function, checks an archive with keys
    provisioned outside the deployment and no database, KMS or network.

  Touches `forze_kits.integrations.portability` only (`manifest.py`, `export.py`, `import_.py`,
  `format.py`, `report.py`), on top of RFC 0107's contracts. The unsigned format 2 stays
  byte-identical, and the default until row 18 is settled. Not covered: `migrate` (it writes no
  archive), recipient encryption (RFC 0106), a `forze` CLI command (§5.8), and backup semantics,
  which the plane's doctrine refuses.
- **Related:**
  - [`manifest.py`](../src/forze_kits/integrations/portability/manifest.py) (`FORMAT_VERSION`
    :21, `ArchiveFile` :43–56 with `content_digest` "not an integrity check", `ScopeManifest`
    :62–77 "plaintext and unauthenticated", `ArchiveEncryption` :83–103, `Manifest` :109–147);
  - [`export.py`](../src/forze_kits/integrations/portability/export.py) (`ArchiveExporter` :91,
    `_prepare_encryption` :339, `_export_storage` :398–460, `export_archive` :592,
    `_write_spec_shape` :659–668, `_write_manifest` :694–735);
  - [`import_.py`](../src/forze_kits/integrations/portability/import_.py) (`ArchiveImporter` :55,
    `__call__` :99–128, `_import_storage` :315, `import_archive` :533, `_load_manifest` :568,
    `_assert_compatible` :583, `_verify_files` :772, `_assert_archive_complete` :809–860);
  - [`format.py`](../src/forze_kits/integrations/portability/format.py) (`file_sha256` :278,
    `verify_file` :293, `_BlobSink` :406, `write_blob` :456, `read_blob` :487), and
    [`_crypt.py`](../src/forze_kits/integrations/portability/_crypt.py) (`ArchiveSealer` :60,
    `ArchiveCipher` :107);
  - [`report.py`](../src/forze_kits/integrations/portability/report.py) (`ImportReport` :136);
  - [`pyproject.toml`](../pyproject.toml) :1117–1121 (only `forze_fastapi` may import
    `forze_kits`);
  - [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
    (suite ids, `KeyIdentity`, crypto policy), [RFC 0104](0104-envelope-v2-an-authenticated-header-and-dispatch-by-suite.md)
    (the sealed frames' header), [RFC 0105](0105-crypto-migration-plan-execute-verify.md),
    [RFC 0114](0114-audit-checkpoints-merkle-batches-with-external-anchors.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F3
  §3 (first paragraph), F4 §F-12 (archive part) and the "Archive and audit" gate (archive part),
  adopted with RFCs 0098–0116.

---

## 1. Summary

An archive today proves to an importer that its files match its manifest, but nothing proves who
wrote the manifest. Format 3 makes that provable, without changing what an archive contains:

```python
await export_archive(runtime, dest, scope=scope, sealer=sealer,
                     signers=(archive_signer,), keyset=archive_keyset)          # writes format "3"

report = await import_archive(runtime, src, sealer=sealer,
                              trust=ArchiveTrust(keyset=archive_keyset))
assert report.authenticity == "verified"

verdict = await verify_archive(src, ArchiveTrust(keyset=keyset_from_file))      # offline
```

The exporter signs the manifest's exact bytes under the `forze.portability.manifest/v3` domain.
The manifest commits to the scope, the export's identity, the schema fingerprint, every file's
size and SHA-384 digest (blobs through a plaintext object list per route), the encryption record
and the signature policy. The importer verifies the signature against keys it was given, never
keys the archive names. It then parses and checks bounds, paths and every file and blob before
any key is unwrapped, then the storage indexes, and only then writes. An archive without a
signature is reported as `legacy_unsigned` and is never treated as signed. An importer with trust
settings refuses one unless `allow_legacy_unsigned` is set.

## 2. Motivation

- **Checksums are only as good as the manifest.** Format 2 carries a SHA-256 digest per file and
  no signature. Whoever can replace the files can also replace `manifest.json`. The plane already
  says so: `ScopeManifest` is "plaintext and unauthenticated — import treats it as a claim"
  (`manifest.py` :62–77), and the importer's `tenant` anchor exists because of it
  (`import_.py` :71–78).
- **Archives travel.** Portability moves a tenant between deployments, regions and providers. The
  archive passes through hands, buckets and tools the target never controls, which is when an
  integrity check without authenticity matters.
- **Sealing is not signing.** `ArchiveSealer` encrypts the data files under a DEK wrapped by the
  deployment's KMS (`_crypt.py` :60). That gives confidentiality and per-frame integrity under
  that DEK. It does not bind the plaintext manifest, the scope claim or the set of files, and it
  identifies no exporter. Anyone who can wrap a DEK under the target's KEK can produce a sealed
  archive.
- **Long-lived artifacts want long-lived signatures.** An archive may be restored years after
  export. RFC 0107 gives ML-DSA and, where available, SLH-DSA signatures with an AND policy, so an
  archive's provenance does not rest on one family or one key.

## 3. Current state

- **The manifest.** `FORMAT_VERSION = "2"` (`manifest.py` :21). `Manifest` (:109–147) holds:
  - `format_version`, `forze_version` and `registry_fingerprint`;
  - `compression`, `scope`, `consistency`, `encryption`;
  - `identity_included`, `files`, `rebuild` and `quiesce_attestation`.

  It has no export id, no creation time and no signature. `ArchiveFile` is `(path, sha256, rows,
  content_digest)` (:43–56). `content_digest` is an order-independent digest of the logical
  content, documented as "a reproducibility signal, not an integrity check" (:48–56).
  `ArchiveEncryption` is `(algorithm, key_id, key_version, wrapped_dek, chunk_size)`, a plaintext
  bootstrap record (:83–103).
- **Export.** The exporter writes data files, then `manifest.json` last, as indented JSON;
  "its presence is what marks the archive complete" (`export.py` :694–735). Storage blobs are
  written content-addressed under `<section>/blobs/<route>/objects/<sha256>`; the final name is
  the hash of the bytes, so "a storage key … never dictates a path" (`format.py` :406–445). Each
  route's JSONL index row carries `{key, sha256, size, content_type, tags}`, and the index file is
  what the manifest lists (`export.py` :398–460). With a sealer, `_prepare_encryption` mints one
  DEK per archive and records it wrapped (:339–363); every file is sealed in `FZEc` frames bound to
  the file's identity. That includes each storage index, so its rows are readable only after the
  DEK is unwrapped (:406–416, :427–432), while a blob's name is the SHA-256 of its stored bytes,
  ciphertext when sealed (`format.py` :456–469). The exporter also writes each spec's portable
  shape to `specs/<plane>.<name>.json`, which the manifest does not list because it derives from
  the fingerprint the manifest carries (`export.py` :659–668).
- **Import.** `ArchiveImporter.__call__` loads the manifest, then checks compatibility (format and
  registry fingerprint), the confirmed scope, the expected tenants and the file digests. Then it
  plans sections, checks completeness, prepares the cipher and imports (`import_.py` :118–128).
  `_assert_archive_complete` checks the listed files against the target's own export plan and
  refuses data files the manifest does not list; spec shapes and blob objects are outside that
  check (:809–860). `read_blob` verifies a blob's digest before streaming it (`format.py`
  :487–516).
- **Comparison.** `determinism.compare_content` compares two archives by content (`determinism.py`
  :85), and `run_manifest` (:199) records a run.
- **Layering.** Only `forze_fastapi` may import `forze_kits` (`pyproject.toml` :1117–1121), so
  `forze_cli` cannot call the portability plane.

### The package's claims, checked

| Claim | Verdict |
| --- | --- |
| Manifest v2 uses SHA-256 file digests, unauthenticated if the manifest is replaced (F3 §3) | Correct (`manifest.py` :21, :43–56; no signature anywhere in the plane). |
| Reuse the existing encrypted archive sealer and chunking (F3 §3) | Correct, and adopted: format 3 changes no sealed byte (§5.9). |
| "Legacy content digest semantics separate" (F3 §3) | Correct: `content_digest` is a reproducibility signal (:48–56). Format 3 keeps it and adds a separate security digest over the file's bytes. |
| Offline verify belongs in `forze_cli` (F3 §4 census row) | **Placement wrong for this repository.** `forze_cli` cannot import `forze_kits` (`pyproject.toml` :1117–1121). Offline verification ships as a library function (§5.8). |
| Recipient mode "only when vetted protocol ready" (F3 §3) | Adopted; that is RFC 0106. Format 3 records today's single wrapped DEK only. |

## 4. Goals / Non-goals

**Goals**

- An archive whose manifest, scope claim, schema fingerprint, file set and encryption record are
  bound to an exporter's keys, and checkable by anyone holding the public keys.
- A format-3 importer that verifies authenticity, bounds, paths and every byte of every file and
  blob before any key is unwrapped, and changes the target only after all of it.
- Format 2 stays readable and byte-identical; an unsigned archive is never reported as signed.
- Offline verification with externally provisioned keys, with no KMS, database or network.

**Non-goals**

- **Not authorization.** A valid signature says which key signed the manifest. Whether the operator
  meant to import that tenant stays the importer's `tenant` and `expect_tenants` anchors.
- **Not backup.** Same doctrine as the plane (`__init__.py`): portability, not point-in-time
  recovery.
- **Not a new archive container.** Still a directory of files, compressed or sealed as today. No
  tar format, no new frame format.
- **Not migration-in-place.** `migrate` streams between stores without an archive, so it has
  nothing to sign.

## 5. Design

### 5.1 Opt-in, and how a reader tells formats apart

`ArchiveExporter` and `export_archive` gain two fields:

- `signers: tuple[DigitalSigningPort, ...] = ()`;
- `keyset: Keyset | None = None`, required when there are signers. It is used to verify each
  fresh signature, and for external mu (RFC 0107 §5.3).

With no signers, the export is format 2, byte for byte as today. With signers, it is format 3.
A crypto policy (RFC 0100) that requires signed archives makes an unsigned export refuse with
`core.crypto.policy_denied`.

A reader tells the formats apart by the signature file, not by trusting the manifest:

| `manifest.sig` present | Path | `format_version` must be |
| --- | --- | --- |
| yes, importer has `trust` | verify the signatures over the raw `manifest.json` bytes, then parse | `"3"` |
| yes, importer has no `trust` | parse, report `unverified` (§5.7) | `"3"` |
| no | parse (legacy path) | `"2"`; a `"3"` without a signature is refused |

A stripped signature cannot pass as format 3, and a format-3 manifest cannot be reread as format
2, because `format_version` sits inside the signed bytes. What an attacker *can* do is rewrite
the whole archive as format 2. That is why trust settings refuse format 2 by default (§5.7). A
format-2 reader refuses `"3"` already, through its format check.

### 5.2 The format-3 manifest

Format 3 keeps every format-2 field with its meaning and adds:

| Field | Type | Meaning |
| --- | --- | --- |
| `export_id` | UUID | Fresh per export; the archive's identity. Stable across re-reads, never reused. |
| `created_at` | aware datetime, UTC | From the context clock when the manifest is written. |
| `files[].size` | int | Exact byte length of the file as stored (ciphertext when sealed). |
| `files[].digest` | `"sha384:<96 hex>"` | The security digest of the stored bytes. |
| `encryption.suite` | suite id (RFC 0100) | Replaces `algorithm` in format 3; names the frame format and AEAD exactly. |
| `signature_policy` | `{trust_domain, epoch}` | What the exporter signed under; checked against the importer's keyset, never used to choose it (§5.6 step 4). |
| `support_files[]` | `{path, size, digest}` | Every file the archive carries outside `files`, `manifest.json`, `manifest.sig` and the blobs: the spec shapes under `specs/` and each storage route's object list (§5.5). |

- `sha256` stays wherever format 2 has it: in `files[]` for comparison tooling, and in index rows
  and object lists as the blob content address. In a format-3 archive no security decision uses
  it.
- `scope` (kind, tenant id, tenants), `registry_fingerprint`, `consistency`, `identity_included`,
  `rebuild` and `quiesce_attestation` are unchanged. They become authenticated claims because
  they are now inside the signed bytes.
- The parser for format 3 is strict:
  - unknown fields are refused at every level, so adding a field later is a new format version;
  - duplicate JSON members are refused before validation;
  - the number of files, the length of every string and the total size are bounded (§5.6).

### 5.3 What is signed

```text
manifest.json   the exact bytes the exporter wrote
manifest.sig    {"format": "forze.portability.signatures/v1",
                 "signatures": [{"suite", "provider", "key_id", "key_version", "value": base64url}]}
signed message  signed_message("forze.portability.manifest/v3", manifest.json bytes)   (RFC 0107 §5.4)
```

The exporter writes every data and support file, computes the manifest, signs its bytes with every signer
(all or none, RFC 0107 §5.3), writes `manifest.sig`, then writes `manifest.json` last, atomically,
so the completion marker keeps its meaning. A verifier hashes and verifies those bytes, then
parses them. Nothing is re-serialized, so no canonical JSON is needed.

The signature covers the manifest. The manifest covers each data file and each support file by
size and SHA-384, and each object list covers its route's blobs the same way (§5.5). §5.6 step 6
refuses every other file, so one signature commits to every byte of the archive, and a verifier
can check all of them before any key is unwrapped.

### 5.4 Security digest and legacy digest

SHA-384 is the security commitment for format 3. It is chosen over SHA-256 so long-lived archives
keep a wide collision margin, and over SHA-512 for shorter hex with the same family. The digest
string carries its algorithm, and the importer refuses an algorithm its policy does not allow, so
a later format can move to SHA-512 without ambiguity.

The exporter computes SHA-384 alongside SHA-256 in the same pass over each file and blob, as it
is written. `content_digest` keeps its meaning, a digest over logical content for reproducibility,
and is never an integrity check.

### 5.5 Storage blobs

Blobs stay content-addressed by the SHA-256 of their stored bytes under `objects/`, because the
name is how dedup works and it never comes from a storage key. Their commitments cannot live in the
storage index alone: under a sealer the index is sealed with the data (§3), so its rows are
readable only after the DEK is unwrapped, and §5.6 verifies every byte before any unwrap.

So in format 3 each storage route also gets an **object list**,
`<section>blobs/<route>/objects.jsonl`: one row `{sha256, size, sha384}` per stored object, sorted
by `sha256`, unique, uncompressed, and never sealed. It describes only stored bytes (ciphertext
when sealed), whose names and sizes the directory already shows, so it discloses nothing the
archive does not. `support_files` commits to each object list, so the signature reaches every blob
before any key is unwrapped.

The index rows keep their format-2 shape. Before the first write, every row's `sha256` and `size`
must name an entry of its route's object list, and every entry must be named by a row (§5.6
step 9). The importer resolves a blob path only as `objects/<sha256>` from such a row: 64
lowercase hex characters, never a path taken from a key.

### 5.6 Format-3 import requirements

These are the import contract for format 3, in this order:

1. **Bounds before reading.**
   - `manifest.json` and `manifest.sig` must be regular files (checked with `lstat`), at most 16 MiB
     and 256 KiB by default.
   - The archive root must not be writable by group or other.
2. **Authenticity before parsing.** Parse `manifest.sig` strictly, then verify the signature set
   over the raw manifest bytes with RFC 0107's `SignatureVerifier`, under `trust.pinned` when
   the operator pinned an older keyset for this restore (§5.7), else under `trust.keyset`, the
   importer's current keyset. Under either, a key `trust.keyset` lists as `revoked` is refused.
   Nothing in the archive selects the keyset.
3. **Strict parse.** Duplicate members, unknown fields, and over-count or over-length values are
   refused.
4. **Claims**, checked and never trusted (RFC 0107 §5.5):
   - The `signature_policy` trust domain must equal the verifying keyset's, and its epoch must not
     exceed that keyset's. A lower claimed epoch selects nothing: step 2 already verified under
     that keyset, and refused any key it or `trust.keyset` holds as revoked, whatever the archive
     claims.
   - With `max_age` set, a `created_at` older than it is refused. A `created_at` beyond a small
     future skew is refused.
5. **Existing anchors.** Format and registry fingerprint, confirmed scope (`tenant`) and expected
   tenants (`expect_tenants`) apply as today. Each anchor is still required: a signature does not
   replace it.
6. **Paths.** Every path in `files` and `support_files` must be:
   - relative, POSIX, UTF-8, with no NUL and no backslash;
   - free of empty, `.` and `..` components;
   - under its section's prefix, or under `specs/` for a spec shape;
   - unique, compared case-insensitively.

   Every component of every path is checked with `lstat`, and no symlink is followed. Files are
   opened with `O_NOFOLLOW`. Any regular file under the archive that is not the manifest, the
   signature, a path in `files` or `support_files`, or a blob in a verified object list is
   refused.
7. **Every byte before any unwrap.** Each file in `files` and `support_files` must have an `lstat`
   size equal to `size` before it is hashed, and a SHA-384 equal to `digest`. Then each object list
   is parsed with the same bounds (sorted, unique, 64-hex names), and every blob it lists is checked
   the same way. This is one extra read pass over the blobs, by design (§9).
8. **Encryption.** An importer given a sealer refuses an archive with no encryption record. An
   encryption record whose suite the crypto policy does not allow is refused before any unwrap.
   The DEK is unwrapped only now, so the KMS is never asked to unwrap a key from an archive whose
   bytes have not verified.
9. **Indexes before any write.** Each storage index is read with the same bounds, decrypted under
   the DEK when sealed. Every row's `sha256` and `size` must name an entry of its route's object
   list, and every entry must be named by a row. This adds no commitment, since the index's stored
   bytes passed step 7 and the DEK comes from the signed record. It checks that the exporter's two
   views of the blobs agree before anything lands.
10. **Write.** Only now does the first write reach the target. At use, each file is hashed again as
    it is read, and a mismatch aborts the import. This catches a file changed after step 7, as
    `read_blob` already does for blobs. The archive directory is assumed not to be writable by
    another party during an import; step 1's permission check enforces the cheap half of that.

Every refusal before step 10 leaves the target untouched. The error names the failing check and
the path, never file contents.

### 5.7 Trust settings and the report

```python
@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class ArchiveTrust:
    keyset: Keyset                      # RFC 0107; the current one, provisioned out of band
    pinned: Keyset | None = None        # an older keyset pinned for one restore
    allow_legacy_unsigned: bool = False
    max_age: timedelta | None = None
```

`ArchiveImporter` gains `trust: ArchiveTrust | None = None`, and `ImportReport` gains
`authenticity`, `export_id` and `signed_by`:

| Importer | Format 3 | Format 2 |
| --- | --- | --- |
| `trust` set | verified, or refused | refused, unless `allow_legacy_unsigned`, then `legacy_unsigned` |
| `trust` unset | imported as `unverified` (signature not checked) | `legacy_unsigned` |

`verified` appears only when step 2 passed against the importer's keyset. An `unverified` import
skips steps 2 and 4 and still meets the rest of §5.6. A crypto policy that requires signed
archives refuses, with `core.crypto.policy_denied`, an importer without `trust` and every format-2
import, whatever `allow_legacy_unsigned` says: under that policy only a `verified` archive
imports. The report and a log line say which column an import fell in, so `legacy_unsigned` is
never a silent outcome.

Restoring with current or recovery keys:

- After a signing key rotates, its entry stays `verify_only` in the keyset, and old archives keep
  verifying under the current keyset, whatever epoch they name.
- An archive that needs an older epoch's keys or policy verifies only under a keyset the operator
  pins for the restore, `trust.pinned` (RFC 0107 §5.6). The epoch the archive names never selects
  it. `trust.keyset` stays the current keyset, and every key it lists as `revoked` stays refused
  under the pinned one: RFC 0107 carries each revocation forward into every later record, so the
  current keyset holds them all. `ArchiveTrust` refuses at construction a `pinned` keyset of
  another trust domain or of an epoch above `keyset`'s. Format 3 carries no trusted timestamp
  (§8), so pinning is its only route to an older keyset.
- A restore under a deployment's recovery policy uses the recovery keyset that policy names. That
  is the same code with a different keyset, and nothing in the archive can select it.

### 5.8 Offline verification

```python
async def verify_archive(src: Path, trust: ArchiveTrust) -> ArchiveVerification: ...
```

`verify_archive` runs steps 1–4, 6 and 7, the suite check of step 8, and step 9 on an unsealed
archive. It needs no `ExecutionContext`, registry, KMS or network, and never decrypts. Every byte
of a format-3 archive, sealed or not, is verified, since the object lists are plaintext (§5.5).
What it cannot check is reported `unknown`, never passed:

- Step 5 needs a target. With no registry, `tenant` or `expect_tenants`, it reports the registry
  fingerprint and the scope claim, and their match with a target is `unknown`.
- Step 9 needs the DEK, so it is `unknown` for a sealed archive.
- A format-2 archive, read only under `allow_legacy_unsigned`, has no object list. Its files are
  checked against their `sha256`, and an unsealed one's blobs against its index. A sealed one's
  index is sealed, so whether every blob it names is present is `unknown`.

It reports authenticity, export id, creation time, signers, the scope claim, file and blob counts,
and every failure with its path. The keys come from whatever the operator provisions, for example
a keyset file distributed with the deployment's release tooling.

It is a library function in `forze_kits.integrations.portability`, not a `forze` command, because
`forze_cli` may not import `forze_kits`. A deployment wraps it in its own script. If the layering
contract later sanctions a CLI importer for `forze_kits`, a command is a thin wrapper (§8).

### 5.9 The encryption record and recipients

Format 3 records the same single wrapped DEK as format 2, with `algorithm` replaced by a RFC 0100
suite id, plus key id, key version, wrapped DEK and chunk size, all inside the signed bytes. The
sealed files are byte-identical to format 2's. Signing first and verifying digests before
decryption means the AEAD only ever opens ciphertext the exporter committed to.

The AEAD does not bind the frame headers inside each sealed file; the signed file digest does,
since any change to any byte is refused before decryption. Header binding inside the frame is
RFC 0104's subject.

Public-key recipients (RFC 0106) add a `recipients` list, each entry a suite, a `KeyIdentity` and
an encapsulated key. Because format 3 refuses unknown fields, that is a new format version, built
when RFC 0106's protocol is ready.

### 5.10 Coordination with RFC 0065

RFC 0065 adds a `snapshot` consistency level and two manifest fields (the snapshot record and
`server_version`) to format 2 without a format bump. Format 3 refuses unknown fields (§5.2), so on
the signed side its fields follow the strict parser's rule:

- if RFC 0065 ships first, format 3 includes its fields from its first release;
- if this ships first, RFC 0065's fields reach signed archives as a new format version, `"4"`,
  with the detection table of §5.1 extended to it.

Either way, an older format-3 reader refuses a newer archive by its version check, never by an
unknown-field error, and never reads it with the fields ignored.

### 5.11 Errors

| Code (proposed) | Kind | When |
| --- | --- | --- |
| `core.crypto.signature_invalid` | `authentication` (RFC 0107) | The signature set does not verify against the importer's keyset |
| `archive_signature_missing` | `precondition` | A format-3 manifest without `manifest.sig` |
| `archive_unsigned_refused` | `precondition` | A format-2 archive with `trust` set and `allow_legacy_unsigned` off |
| `archive_rejected` | `precondition` | A bound, path, duplicate, symlink, unlisted-file, size, digest, index, claim or encryption-record check failed; the message names the check and the path |
| `core.crypto.policy_denied` | (RFC 0100) | An unsigned export, a trust-less import or a format-2 import (with `allow_legacy_unsigned` on or off) under a policy that requires signing, or an encryption suite the policy forbids |

The existing compatibility, scope and tenant refusals keep their codes. The new codes follow
`forze_kits`' bare snake_case convention (as `audit_record_sealed_index` does).

### Alternatives considered

- **Sign a canonical re-serialization of the parsed manifest** (JCS-style). The manifest could stay
  pretty-printed in any form. But a verifier then depends on two serializers agreeing on every
  value, and a parser difference becomes a signature bypass. Signing the stored bytes avoids both.
  The package lists canonical JSON; the fact files did not verify that standard, and this design
  does not need it.
- **Embed signatures inside `manifest.json`.** One file. But the verifier would have to parse the
  manifest to find the signature it needs before parsing, which is the order this design refuses.
- **Sign every data file separately.** No manifest trust needed. But N signatures cost N times the
  CPU and space (29 792 bytes each for SLH-DSA-SHA2-256s), and a missing file still needs a signed
  list. One signature over a digest list is the standard shape.
- **Make format 3 the default.** Signed by default is the better end state. But it needs signing
  keys provisioned in every deployment before the next export works. Defaults are a release
  decision (00 §7, row 18), so a policy turns it on per deployment.
- **Rely on the sealer's AEAD for integrity.** The data files are authenticated under the DEK
  already. But the manifest, the scope claim and the file set are not, and the DEK holder is not an
  identified exporter.

## 6. Tests

Mapped to the package's "Archive and audit" and "Parsing/fuzz" gates.

- **Round trip:** export with an ML-DSA-65 signer, then import with trust, gives `verified`, and
  `compare_content` matches a format-2 export of the same data. The same holds with two signers
  under a two-family policy, sealed and unsealed.
- **Trusted external root:** a keyset loaded from a file the test writes separately, never from the
  archive, verifies. A keyset of another trust domain refuses.
- **Mutation:** each of these is refused before the first write, and the target stays empty:
  - one byte changed in the manifest, a data file, an index, a spec shape, an object list or a
    blob;
  - a changed `size`, path or digest;
  - a removed, added or reordered file entry;
  - a scope claim edited to another tenant.

  The test asserts the target's emptiness, not just the error, observing that no write happened.
- **Stripping and downgrade:**
  - `manifest.sig` deleted gives `archive_signature_missing`;
  - the archive rewritten as format 2 gives `archive_unsigned_refused` with trust set, and
    `legacy_unsigned` with the flag; under a policy that requires signed archives it gives
    `core.crypto.policy_denied` with the flag on too;
  - a signature from a key outside the keyset, a `signature_policy` edited after signing, a
    signed claim of an epoch above the keyset's, and one of two required signatures removed are
    each refused.
- **Paths (format 3):** `..`, absolute, backslash, NUL, case-only duplicates, a symlinked file, a
  symlinked directory component, a duplicate `files` entry and an unlisted extra file are each
  refused.
- **Encryption (format 3):** an importer with a sealer given an archive without an encryption
  record is refused. A suite outside the policy is refused before the KMS is called, checked with a
  counting KMS double.
- **Sealed blobs:** in a sealed archive with a storage section, a changed blob is refused before
  the KMS is asked to unwrap (counting KMS double). An index row naming an object outside its
  route's list, and a listed object no row names, are each refused before the first write.
- **Bounds and fuzz:** an oversized manifest or signature file is refused before it is read, and
  so are an over-count `files`, duplicate JSON members, unknown fields at every level, and
  malformed base64.
- **Restore with current or recovery keys:** after the keyset moves from epoch 1 to epoch 3, an
  archive whose key is still `verify_only` verifies under the current keyset; one whose key epoch 2
  revoked is refused whatever epoch it names, also under a pinned epoch-1 keyset that lists it
  `active`; one that needs epoch 1's policy verifies only with a pinned epoch-1 keyset. A pinned
  keyset of another trust domain, or of an epoch above the current one, is refused at
  construction. A recovery keyset verifies only when the importer is given it.
- **Offline:** `verify_archive` passes and fails on the same cases without a context, verifies
  every blob of a sealed format-3 archive, and reports step 9 `unknown` there. It reports step 5's
  match with a target `unknown` for an archive of another tenant and fingerprint, and blob
  completeness `unknown` for a sealed format-2 archive. A test asserts it makes no network or KMS
  call.
- **At use:** a file swapped between verification and import aborts the import.

## 7. Docs

- [Portability](../pages/docs/running-in-prod/portability.md): a "Signed archives" section
  covering:
  - how to turn signing on;
  - provisioning the importer's keyset out of band;
  - the authenticity column table;
  - why `allow_legacy_unsigned` exists and when to turn it off;
  - `verify_archive` for offline checks;
  - the plain line that a signature proves who exported, not that the import is authorized.
- The signing page from RFC 0107 links here as its first consumer.
- [Errors](../pages/docs/reference/errors.md): the new codes.
- `CHANGELOG.md`.

## 8. Out of scope

- **Recipient encryption** (RFC 0106). It arrives as a later format version.
- **A `forze` CLI command.** Blocked by the layering contract. Reopened if `forze_cli` becomes a
  sanctioned importer of `forze_kits`.
- **Signing `migrate`.** It writes no artifact.
- **Timestamping by a third party.** An archive's `created_at` is the exporter's claim. Evidence
  of when an archive existed is RFC 0114's anchoring problem, and is added here if a deployment
  needs archive timestamps that survive a compromised exporter key.
- **Re-signing old archives.** A format-2 archive stays format 2. Re-exporting from the source is
  the way to a signed copy, which RFC 0105's migration plan can schedule.

## 9. Risks

- **One more read pass.** Verifying every blob before the first write reads blob data twice. For a
  large storage section that is real time. The design takes that cost because a half-imported
  tenant is worse; the docs give the cost.
- **Object lists grow with storage.** One row per stored object, plaintext. Bounded by the count
  bound (row 16), and it shows nothing the directory listing does not.
- **`unverified` read as `verified`.** An importer without trust imports a format-3 archive without
  checking it. Mitigation: the report value, a log line, and a policy that refuses trust-less
  imports.
- **`allow_legacy_unsigned` left on.** It reopens the downgrade in §5.1. Mitigation: off by default,
  a policy that requires signed archives refuses format 2 whatever the flag says (§5.7), and the
  crypto evidence (RFC 0100) reports an importer with it on.
- **Keyset distribution is the operator's.** A verifier that loads its keyset from the same bucket
  as the archive verifies nothing. The docs say so in the first paragraph of the section.
- **Field coordination with RFC 0065** can slip. The strict parser makes a miss fail loudly rather
  than silently.

## 10. Unresolved questions

- **The default size and count bounds** (manifest 16 MiB, signature file 256 KiB, a file-count
  cap). They are settled against the largest real archive a deployment reports; until then they
  are configuration on the importer.
- **Whether `created_at` should be paired with a per-source sequence number,** so an importer can
  refuse an older export from the same source. The package allows timestamp or sequence. Settled by
  the first deployment that schedules repeated exports into one target.
- **Free for implementation:** the case-folding rule's exact function and the at-use hashing chunk
  size.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | Format 3 is opt-in: an exporter writes it only when given signers, and format 2 stays byte-identical. Locked because every existing archive and importer depends on format 2 being unchanged. Which format is the default is row 18. |
| 2 | `LOCKED` | The signature covers the exact `manifest.json` bytes, framed as `signed_message("forze.portability.manifest/v3", bytes)`, in a detached `manifest.sig`. The verifier checks bytes, then parses; nothing is re-serialized. Locked because every signed archive's validity depends on this rule. |
| 3 | `ASSUMED` | Format detection comes from the signature file: with `manifest.sig` the manifest must be format 3 (verified when the importer has `trust`, else `unverified`); without, format 2, and a format-3 manifest without a signature is refused. |
| 4 | `ASSUMED` | Format 3 adds `export_id`, `created_at`, `files[].size`, `files[].digest` (`sha384:<hex>`), `encryption.suite` (replacing `algorithm`), `signature_policy {trust_domain, epoch}` and `support_files[] {path, size, digest}` (the spec shapes and the object lists), keeps every format-2 field, and refuses unknown fields and duplicate members. |
| 5 | `ASSUMED` | SHA-384 is the security digest. `sha256` stays as the content address and for comparison tooling, never as a format-3 integrity check. `content_digest` stays a reproducibility signal. The digest string names its algorithm, checked against the policy. |
| 6 | `ASSUMED` | Storage index rows keep their format-2 shape. Each storage route gets a plaintext, never-sealed object list (`sha256`, `size`, `sha384` per stored object) committed in `support_files`, so every blob verifies before any key is unwrapped, sealed or not. After the unwrap and before the first write, the index rows and the object list must name the same objects. Blob paths resolve only as `objects/<sha256>` from such a row. |
| 7 | `LOCKED` | For format 3, no write reaches the target until bounds, authenticity, strict parsing, claims, existing anchors, paths, the size and digest of every file and blob, and then the index check have passed, in that order, and no DEK is unwrapped before every byte has verified. Locked because a partial import cannot be undone by the plane. |
| 8 | `ASSUMED` | Format-3 path rules: relative POSIX, no empty, `.` or `..` components, no NUL or backslash, under the section prefix (or `specs/`), unique case-insensitively, no symlink in any component (`lstat`, `O_NOFOLLOW`), and no regular file anywhere in the archive outside `files`, `support_files` and the verified object lists. |
| 9 | `ASSUMED` | An importer given a sealer refuses a format-3 archive with no encryption record. An encryption suite outside the policy is refused before any unwrap, and unwrap happens only after every file and blob digest has verified. |
| 10 | `ASSUMED` | `ArchiveTrust(keyset, pinned=None, allow_legacy_unsigned=False, max_age=None)` on the importer. With trust, format 3 must verify and format 2 is refused unless allowed. Without trust, format 3 is `unverified` and format 2 `legacy_unsigned`. `ImportReport` gains `authenticity`, `export_id` and `signed_by`. |
| 11 | `ASSUMED` | A crypto policy (RFC 0100) that requires signed archives refuses unsigned exports, trust-less imports and format-2 imports with `core.crypto.policy_denied`. `allow_legacy_unsigned` cannot override it: the flag relaxes the importer's own trust settings, never the policy. |
| 12 | `ASSUMED` | `verify_archive(src, trust)` is an async library function in `forze_kits.integrations.portability`: no context, registry, KMS or network, no decryption. It verifies every byte of a format-3 archive. It reports `unknown`, never a pass, for what it cannot check: step 5's match with a target always, the index check for a sealed archive, and blob completeness for a sealed format-2 one. Not a `forze` command while `forze_cli` may not import `forze_kits`. |
| 13 | `ASSUMED` | Sealed files are byte-identical to format 2's. Recipient encryption (RFC 0106) is a later format version. |
| 14 | `ASSUMED` | A field added to the signed manifest after format 3 ships is a new format version, RFC 0065's included: if RFC 0065 ships first its fields are in format 3 from the start; otherwise they reach signed archives as format `"4"`. An older reader refuses a newer archive by its version check. RFC 0065's format-2 change needs no bump. |
| 15 | `ASSUMED` | Errors: `core.crypto.signature_invalid` (RFC 0107), and the proposed `archive_signature_missing`, `archive_unsigned_refused` and `archive_rejected` (`precondition`), naming the check and path, never content. |
| 16 | `OPEN` | Default bounds for the manifest size, the signature file size, the file count and the object-list size. Settled against the largest real archive a deployment reports; configuration until then. |
| 17 | `OPEN` | Whether format 3 also carries a per-source sequence number beside `created_at` for replay refusal. Settled by the first deployment that imports repeated exports from one source. |
| 18 | `OPEN` | Whether format 2 stays the export default once format 3 ships, or a release makes signed export the default. A release decision the package leaves to maintainers (00 §7); settled at the release that ships P1, and format 2 stays the default until then. |
| 19 | `ASSUMED` | Signatures verify under `trust.pinned` when the operator pins an older keyset for a restore, else under `trust.keyset`, the importer's current keyset, and a key the current keyset lists as revoked is refused under either. The archive's `signature_policy` claim is checked, never trusted: another trust domain or an epoch above the keyset's is refused, a lower epoch selects nothing, and a revoked key is refused whatever the archive claims (RFC 0107 §5.5–§5.6). |

## 12. Phasing

- **P1** (after RFC 0107 P1):
  - format 3 export and import;
  - the format-3 import requirements of §5.6, `support_files` and the object lists;
  - `ArchiveTrust` and the report fields;
  - `verify_archive`;
  - the errors, the tests of §6 and the docs section.
- **P2 (demand-gated):** a per-source sequence (row 17), and a CLI wrapper if the layering
  contract allows one.
- **P3:** recipient encryption, with RFC 0106.
