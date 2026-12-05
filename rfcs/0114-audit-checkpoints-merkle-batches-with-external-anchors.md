# RFC 0114 — Audit checkpoints: Merkle batches with external anchors

- **Status:** 📝 Draft — demand-gated, as [RFC 0060](0060-audit-spec.md)'s P4 tamper-evidence
  phase. Review-gated: the leaf encoding, tree shape and anchoring need an outside review of the
  construction before any build. Builds on [RFC 0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md)'s
  signing ports and keyset records.
- **Scope:** Tamper evidence for the audit trail, added beside it:
  - **Sequencing and checkpoints.** A checkpointer assigns each audit row a position in a
    per-tenant log, hashes rows into Merkle batches, and writes signed checkpoints chained by the
    previous checkpoint's digest.
  - **Anchors.** Each checkpoint is anchored with a party whose trust does not depend on the
    database or the checkpoint signer.
  - **Verification.** A verifier recomputes leaves, roots and the chain, detects edits, deletions,
    reordering and truncation against a trusted latest checkpoint, and produces membership proofs
    that verify offline.
  - **Retention.** Any purge verifies first.

  Touches `forze_kits.integrations.audit` (three framework-owned document specs, for leaves,
  checkpoints and anchor receipts, and the checkpointer; P3 adds a retention record), plus one
  proposed port in `forze.application.contracts.audit` for anchors.
  `AuditPort`, `AuditEntry`, `DocumentAuditPort` and the audit row's shape are unchanged. Not
  covered: retention policy itself (RFC 0060 P4's other half), WORM storage, signing individual
  events, and any claim that audited actions were authorized or true.
- **Related:**
  - the audit contracts: [`ports.py`](../src/forze/application/contracts/audit/ports.py)
    (`AuditPort.record` :12–21) and
    [`value_objects.py`](../src/forze/application/contracts/audit/value_objects.py) (`AuditEntry`);
  - the audit integration: [`record.py`](../src/forze_kits/integrations/audit/record.py)
    (`AuditDoc` :29, `AuditRecord` :59, `_QUERIED_FIELDS` :106, `audit_record_spec` :124),
    [`port.py`](../src/forze_kits/integrations/audit/port.py) (`DocumentAuditPort` :20,
    `AuditDepsModule` :65) and [`inventory.py`](../src/forze_kits/integrations/audit/inventory.py)
    (the framework-owned shape);
  - [`dlock.py`](../src/forze_kits/scopes/dlock.py) (`DistributedLockScope` :29), and the
    document `create(..., id=...)` that "fails on a primary-key conflict"
    ([`ports.py`](../src/forze/application/contracts/document/ports.py) :330–360);
  - [`pyproject.toml`](../pyproject.toml) :910–918 (the audit key's conformance exemption);
  - the "Not tamper-evident" warning in
    [`audit.md`](../pages/docs/identity-tenancy-enc/audit.md) :225–230;
  - [RFC 0060](0060-audit-spec.md) §4, §8 and §12 P4, [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
    (findings vocabulary), [RFC 0105](0105-crypto-migration-plan-execute-verify.md) (re-keying),
    [RFC 0113](0113-signed-portability-manifests.md) (the sibling signed artifact).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F3
  §3 (second paragraph), F4 §F-12 (audit part) and the "Archive and audit" gate (audit part),
  adopted with RFCs 0098–0116.

---

## 1. Summary

The audit trail is rows in the application's database, and whoever can write that table can
rewrite it. The docs say so plainly. This RFC makes rewriting detectable, within a stated limit:

```python
checkpointer = AuditCheckpointer(spec=audit_record_spec(), signers=(audit_signer,),
                                 keyset=audit_keyset, anchor=anchor,
                                 commitment_root=audit_root, batch_max=4096)
await checkpointer.run_once(ctx)               # periodic, per tenant, single writer

report = await verify_audit_log(ctx, spec=audit_record_spec(),
                                trust=AuditTrust(keyset=audit_keyset, anchor=anchor,
                                                 commitment_roots=(audit_root,)))
proof = await prove_membership(ctx, spec=audit_record_spec(), audit_id=row_id)
verify_membership_offline(row, proof, keyset=audit_keyset)
```

Rows are written exactly as today. A periodic checkpointer then:

1. picks up rows not yet sequenced and gives each the next position in the tenant's log;
2. hashes each row's content into a leaf, and a batch of leaves into a Merkle root;
3. signs a checkpoint naming the log, the range, the count, the root and the previous checkpoint's
   digest;
4. anchors the checkpoint's digest outside the database.

A verifier walks the chain and recomputes everything. Any edited, deleted or reordered row in a
checkpointed range shows up. So does an entry slipped into such a range, and a log cut back behind
the latest checkpoint the verifier trusts. A row newly written to the table is not something it can
tell from the application's own: it is sequenced like any late row (§5.6).

**The limit, stated once and plainly.** Signatures alone do not stop an attacker who controls both
the database and the checkpoint signer. That attacker can re-sequence, re-hash and re-sign any
range that is not yet anchored. Only the external anchor bounds that. Rows deleted before their
first checkpoint leave no trace at all.

## 2. Motivation

- **Regulated trails get asked.** RFC 0060 named tamper evidence in §8 "because a DPO will ask" and
  deferred it to a demand-gated P4. This RFC is that design, ready for the first deployment that
  must answer the question.
- **Per-event signatures are the wrong shape.** Signing every row costs a signature per audited
  action: 3309 bytes and a signing operation for ML-DSA-65, 29 792 bytes and about 0.27 s for
  SLH-DSA-SHA2-256s. Even then a deleted row leaves nothing behind. Batches cost one signature per
  checkpoint and catch deletion.
- **A hash chain per row would change the write path.** Linking each row to the previous row
  serializes every audited write in a tenant behind one predecessor, inside the operation's
  transaction. Checkpoints keep `AuditPort.record` exactly as fast and as concurrent as it is.
- **Signing only moves the trust.** If the signing key sits beside the database, an attacker with
  both rewrites history and re-signs it. An independent anchor is the only part of the design that
  addresses that, which is why the package requires one and this RFC does not make it optional for
  a "tamper-evident" claim.

## 3. Current state

- **The port.** `AuditPort.record(entry)` writes one row, joining the operation's open transaction
  (`contracts/audit/ports.py` :12–21).
- **The row.** `DocumentAuditPort.record` creates an `AuditCreate` inside
  `ctx.tx_ctx.scope(tx_route)` (`integrations/audit/port.py` :20). `AuditDoc` holds:
  - `action`, `outcome`, `actor_id`, `subject_id`, `actor_ids`;
  - `object_type`, `object_id`, `metadata` (scalars only);
  - `at`, `surface`, `execution_id`, `correlation_id`;
  - plus the document base fields `id`, `rev`, `created_at` and `last_update_at`
    (`record.py` :29–41).

  The spec is meant to be wired tenant-aware (:129). Only `metadata` may be sealed, because the
  other fields are how the trail is queried (:106–141).
- **The shape is framework-owned.** The application binds the collection to a table and "cannot
  change its columns" (`inventory.py` :1–7).
- **The audit dep key is exempt from the engine matrix**, because an audit row is a document and its
  storage behaviour is the document plane's (`pyproject.toml` :910–918).
- **No tamper evidence exists.** There is no sequence number, hash chain, Merkle tree or checkpoint.
  The docs say: "Hash chaining, append-only storage and external anchoring … none of them is built"
  (`audit.md` :225–230).
- **RFC 0060** shipped P1 (#468) and P2 (#473). P4 ("retention policy, nested metadata,
  tamper-evidence") is demand-gated. Its row 17 refuses non-finite floats in metadata.
- **Seams this RFC uses:**
  - `DistributedLockScope` (`forze_kits/scopes/dlock.py` :29);
  - document `create(..., id=...)`, a caller-chosen put that fails on a primary-key conflict;
  - RFC 0107's `sign_payload`, `SignatureVerifier` and keyset records.

### The package's claims, checked

| Claim | Verdict |
| --- | --- |
| RFC 0060 has no tamper evidence (F3 §3) | Correct (`audit.md` :225–230; RFC 0060 §4, §8). |
| Sign batches or checkpoints, not every event (F3 §3) | Adopted (§2 gives the cost). |
| "Preserve existing audit ports" (F3 §3) | Adopted: `AuditPort` and the row shape are unchanged; sequencing lives in a separate ledger (§5.3). |
| Merkle hashing, deterministic encoding, checkpoint fields (F3 §3) | Adopted as specified (§5.2–§5.4). The package names no standard here, and the fact files verified none, so the construction is described in full rather than by citation. |
| An external anchor is required, or a database-plus-signer attacker rewrites history (F3 §3) | Correct, and stated as the design's limit (§1, §5.6). |

## 4. Goals / Non-goals

**Goals**

- Detect an edit, deletion or reordering of any checkpointed audit row, an entry inserted into a
  checkpointed range, and truncation of the log behind a trusted checkpoint. A new row written to
  the table is outside this (§5.6).
- Leave the audit write path, its port and its row shape untouched.
- One signature per checkpoint, with no per-row signing.
- Membership proofs that a third party can verify offline with the public keyset (sealed metadata
  as a commitment, opened only where the operator discloses it; §5.3).
- Survive the operations the trail already supports: re-keying sealed metadata, export and import
  to another backend, and (when built) retention purge.
- State the residual limits without softening them.

**Non-goals**

- **Not WORM storage.** Append-only enforcement needs backend guarantees the framework cannot make
  on an arbitrary store (RFC 0060 §8). A deployment may add them; this design does not depend on
  them. This refines RFC 0060 §8's premise that tamper evidence needs those guarantees: the
  independent anchor supplies the one guarantee the design needs, outside the store (§5.6).
- **Not prevention.** An attacker with database access can still delete or change rows. They are
  caught, not stopped.
- **Not authorization or truth.** A verified checkpoint proves that these rows existed in this form
  when they were checkpointed. It says nothing about whether the recorded action was authorized,
  or whether any content, including model-generated content, is true.
- **Not per-event signatures** (§2).

## 5. Design

### 5.1 Where it lives

| Piece | Module (proposed) | Why |
| --- | --- | --- |
| Leaf encoding, Merkle helpers | `forze_kits.integrations.audit.checkpoint` (private) | One consumer; moved to base only if a second appears |
| `audit_leaf_spec()`, `audit_checkpoint_spec()`, `audit_anchor_spec()` | `forze_kits.integrations.audit` | Framework-owned document specs, catalogued like `audit_record_spec` |
| `AuditCheckpointer`, `verify_audit_log`, `prove_membership`, `verify_membership_offline` | `forze_kits.integrations.audit` | Over the document ports the trail already uses |
| `CheckpointAnchorPort`, `AnchorReceipt` | `forze.application.contracts.audit` | Core, so an integration package can implement an anchor without importing `forze_kits` |

The leaf, checkpoint and anchor records are documents on the same store and transaction route as
the trail, so they inherit the audit key's exemption from the engine matrix. An anchor adapter
registered through a dep key gets a conformance plane when the first one ships.

### 5.2 The log and its sequence

There is one log per audit collection and tenant. Its `log_id` is `"<collection>:<tenant id>"`,
or `"<collection>:-"` for a deployment without tenancy. The checkpointer runs inside the tenant's
scope, and the leaf and checkpoint collections are wired tenant-aware like the trail.

A row's **sequence number** is its position in the log, from 0, assigned by the checkpointer. It is
not the row's time order. A row that commits late takes the next free position when it is found.

### 5.3 Leaves and the ledger

The audit row is never updated. Sequencing lives in a separate, insert-only **leaf ledger**:

```text
AuditLeaf   id = uuid5(namespace, f"{log_id}/{seq}")
            log_id, seq, audit_id, leaf (SHA-384 hex),
            root_version (the commitment root's version; null unless metadata is sealed)
```

The leaf hash is computed from the row's content as read through the document port, never from
stored ciphertext, so re-keying under RFC 0105 leaves every leaf valid:

```text
leaf = SHA-384(0x00 ‖ "FZAL" ‖ 0x01 ‖ enc(id) ‖ enc(action) ‖ enc(outcome) ‖ enc(actor_id)
               ‖ enc(subject_id) ‖ enc(actor_ids) ‖ enc(object_type) ‖ enc(object_id)
               ‖ enc(m) ‖ enc(at) ‖ enc(surface) ‖ enc(execution_id) ‖ enc(correlation_id))
```

`m` is the metadata itself when the spec leaves it in the clear, and its keyed commitment when the
spec seals it.

**Sealed metadata is committed under a key, never hashed bare.** An unkeyed hash of plaintext
metadata, stored beside a row whose other fields are plaintext, lets anyone with read access test
guessed metadata values against the leaf, and metadata is often low-entropy. The portability
plane drops its content digest for sealed files for the same reason
([`format.py`](../src/forze_kits/integrations/portability/format.py) :261–272). So for a spec that
seals `metadata`:

```text
k_row = HKDF-SHA-384(commitment root, salt = "forze.audit.commit/v1",
                     info = "meta|" ‖ log_id ‖ "|" ‖ audit_id, length = 48)
m     = HMAC-SHA-384(k_row, enc(metadata))       encoded under its own type tag, "commitment"
```

- The **commitment root** is a stable secret of at least 32 bytes, separate from every encryption
  key, and versioned; a ledger entry records the version it used. It follows
  `DeterministicFieldCipher`'s pattern of keys derived by HKDF from one stable root
  ([`deterministic.py`](../src/forze/application/integrations/crypto/deterministic.py) :9–15,
  :128–134). Re-keying the metadata's encryption never touches it. Rotating it applies to new
  leaves only, so no leaf is rewritten, and old versions stay configured while their leaves are
  verified.
- Unsealed metadata is encoded as plaintext: it already sits in the clear beside the leaf.
- **The trade-off is offline proofs.** A third party holding a membership proof verifies the row's
  other fields and an opaque commitment to its metadata (§5.7). It can check the metadata's
  content only when the operator discloses that row's `k_row` in the proof, and one row's key
  reveals nothing about another's. `verify_audit_log` holds the root and checks everything.

`enc` is a typed, length-prefixed encoding, so no two different rows encode to the same bytes:

- Every value starts with a type tag (absent, null, bool, integer, decimal, string, UUID, list,
  map, timestamp, commitment). A string is a big-endian u32 length followed by its UTF-8 bytes,
  unnormalized. A UUID is its 16 raw bytes.
- `at` is the UTC instant truncated to whole milliseconds. That is the precision every supported
  document backend is expected to keep; each backend's round-trip test confirms it (§6). The
  leaf commits to `at` only to that precision, so an edit within the same millisecond (Postgres
  keeps microseconds) is not detected. That is the price of a leaf that survives a move between
  backends, since Mongo's dates keep milliseconds.
- **Numbers by value.** A metadata integer, or a float with an integral value, encodes as its
  canonical decimal integer. Any other finite float encodes as its shortest round-trip decimal. A
  backend that returns `1` for a stored `1.0` therefore yields the same leaf, and non-finite values
  never reach a leaf (RFC 0060 row 17).
- `metadata` entries are sorted by the UTF-8 bytes of their keys. `actor_ids` keep their order,
  because order is meaning (nearest actor first).
- **Excluded:** `rev`, `created_at` and `last_update_at`. Import resets `rev` to 1 and may rewrite
  the timestamps, while `id` and `at` survive it. A field added to the row later changes the
  encoding version byte, never the meaning of version 1.

### 5.4 Batches, trees and checkpoints

A batch is a contiguous range of sequence numbers, at most `batch_max` leaves (default 4096). Its
root is a Merkle tree over the leaves in sequence order:

- the leaf hash is as above, with prefix `0x00`;
- an internal node is `SHA-384(0x01 ‖ left ‖ right)`;
- for *n* > 1 leaves the tree splits at the largest power of two smaller than *n*, left subtree
  first, recursively, the shape public transparency logs commonly use. Proofs need no padding.

The distinct prefixes keep a leaf from ever being read as a node.

A **checkpoint** is stored as the exact bytes that were signed, plus queryable copies of its
`log_id`, `index` and `end_seq`, and its unsigned discovery hint `high_water` (§5.5):

```text
AuditCheckpoint  id = uuid5(namespace, f"{log_id}#{index}")
  body (signed bytes, JSON):
    format: "forze.audit.checkpoint/v1"
    log_id, tenant (UUID or null), index (0, 1, 2, …)
    start_seq, end_seq, count (= end_seq - start_seq + 1)
    root            SHA-384 hex of the batch tree
    previous        SHA-384 hex of the previous checkpoint's body ("" at index 0)
    keyset          {trust_domain: "audit", epoch}
    created_at      UTC
  signatures: RFC 0107 signature set over signed_message("forze.audit.checkpoint/v1", body)
```

`previous` commits to the prior checkpoint's root and to everything before it. The chain is
contiguous: `start_seq` is the previous `end_seq + 1`. A checkpoint's digest, the value that is
anchored, is SHA-384 of its body.

`keyset.epoch` is the package's "policy epoch": the `audit` trust domain's RFC 0107 keyset epoch,
distinct from RFC 0108's security epoch. It never decreases along the chain: a checkpoint names an
epoch at or above its predecessor's.

### 5.5 The checkpointer

`AuditCheckpointer.run_once(ctx)` runs per tenant under a `DistributedLockScope` keyed by `log_id`,
from whatever scheduler the deployment uses:

1. **Discover.** Read the latest checkpoint and its `high_water`: the greatest `(at, id)` among
   the rows the log has sequenced. Page through audit rows from `at >= high_water.at - overlap`
   (from the oldest row, before the first checkpoint) to `at <= now - settle`, in `(at, id)`
   order. Each page is a `find_many` with those sorts and a limit
   ([`ports.py`](../src/forze/application/contracts/document/ports.py) :145). The next page
   starts after the last row returned, by the filter `at > a OR (at = a AND id > i)` on that
   row's values as read. Filters, sorts and a limit are what every document adapter takes. On
   Firestore the disjunction holds range filters on two fields, which needs a composite index on
   `(at, id)`; the docs name it, and the paging test below runs on every document adapter. The
   adapters' own cursors are not used, since Mongo's and Firestore's seek on `id` alone and refuse
   an `(at, id)` sort ([`read.py`](../src/forze_mongo/kernel/gateways/read.py) :682–686;
   [`read.py`](../src/forze_firestore/kernel/gateways/read.py) :474–478). Drop ids that
   already have a ledger entry, and stop when `batch_max` new rows are collected or the window
   ends. Already-sequenced rows never fill the batch, so the log advances however many of them the
   overlap holds; the cost is that every run re-reads the overlap window. `settle` (default 2
   minutes) is longer than the longest audited transaction the deployment allows; `overlap`
   (default 1 hour) catches rows that committed late. `high_water` sits outside the signed body: a
   wrong value costs a rescan or a sweep report (below), never a dropped row.
2. **Hash.** Compute each leaf, assign `end_seq + 1 …`, build the tree and the checkpoint body.
3. **Sign** outside any transaction, with RFC 0107's `sign_payload` under the current `audit`
   keyset (all signers or none, verified before returning). The checkpointer refuses to sign under
   an epoch below the previous checkpoint's. SLH-DSA costs nothing that matters at one
   signature per batch.
4. **Commit** the ledger entries and the checkpoint in one transaction on the trail's route. Ids
   are deterministic and `create(id=...)` fails on a conflict. If a lease expired and a second
   checkpointer wrote first, this one's transaction fails whole and it re-reads. This is the fence:
   a lock lease can lapse, but a primary key cannot be written twice.
5. **Anchor** after commit: submit the checkpoint body, store the receipt as an `AuditAnchor`
   record, and retry later on failure. A checkpoint without a receipt is valid but **unanchored**,
   and reported as such.

A **completeness sweep** counts rows per closed `at` window against ledger entries and finds any
row older than `overlap` that is still unsequenced. Discovery starts at `high_water.at - overlap`,
so it never reaches such a row again; the sweep has to hand it over:
- `verify_audit_log(..., sweep=True)` reports such rows, and only reports;
- `run_once(ctx, sweep=True)` runs the same sweep and puts the rows it finds into that run's
  batch, ahead of the window.

A deployment schedules a sweeping run as often as it wants such rows sequenced, usually less often
than a plain run, since the sweep counts every closed window. A row is reported because it
exceeded the window, and it is never dropped.

### 5.6 Anchors

```python
class CheckpointAnchorPort(Protocol):
    def anchor(self, log_id: str, index: int, body: bytes) -> Awaitable[AnchorReceipt]: ...
    def verify(self, receipt: AnchorReceipt, digest: bytes) -> Awaitable[None]: ...
    def latest(self, log_id: str) -> Awaitable[AnchorReceipt | None]: ...
```

The requirement is independence. Whoever can rewrite the anchor's record must not be whoever
controls the database or the checkpoint signer: different credentials, a different administrative
domain, ideally a different organization. Candidates:

- a write-once object store under separate administration, with a retention lock;
- a witness service that cosigns each checkpoint under its own keyset, after checking it extends
  the last one it cosigned;
- an external append-only timestamping or transparency service.

`anchor` takes the exact signed body, whose SHA-384 is the digest (§5.4). An adapter sends out
only what its anchor needs: a store or a timestamping service gets the digest, and a witness gets
the body, since checking that a checkpoint extends the last one means reading its `previous`. A
body names `log_id` and `tenant`, so a witness learns both (row 21).

The first adapter is row 13's open question. `latest(log_id)` is what makes truncation detectable
without trusting the database.

**What anchoring buys, and what it does not:**

- **Anchored checkpoints.** Rewriting a range covered by an anchored checkpoint needs the anchor
  too, so the rewrite is detected.
- **Unanchored tail.** Rows after the last anchored checkpoint can be rewritten, then re-hashed and
  re-signed, by an attacker holding the database and the signer. While anchoring succeeds, the
  exposure window is the anchor interval plus the checkpoint interval. While it fails, the window
  grows without bound until a receipt lands, so the report gives the tail's actual age, from its
  oldest unanchored checkpoint's `created_at`. That is a database value: it informs an operator
  and proves nothing.
- **Rows added to the table.** A database writer can insert a new audit row with any `at`. Nothing
  outside the write transaction can tell it from a row the application wrote: the checkpointer
  sequences it, late if its `at` is old, and signs it. A backdated row older than `overlap` is
  reported by the sweep as late, and that is all the design sees. A checkpoint shows that a row
  existed when it was checkpointed, never who wrote it. What is detected is an entry inserted into
  a range already checkpointed.
- **Rows never checkpointed.** A row deleted before its first checkpoint leaves no evidence. No
  construction outside the write transaction can see it. That window is `settle` plus one
  checkpoint interval at best, and it has no fixed bound:
  - it grows while the checkpointer is stopped, failing, or behind by more than `batch_max` rows;
  - a row whose `at` lies ahead of the clock is not read until `now - settle` passes its `at`.

  The docs state this window.
- **No anchor configured.** Checkpoints still detect tampering by anyone who cannot sign. The
  verification report then says `anchored: none`, and the docs say the trail is not tamper-evident
  against a database-plus-signer attacker.

### 5.7 Verification and proofs

`verify_audit_log(ctx, spec, trust, *, from_index=0, sweep=False)` returns a report of findings,
using RFC 0100's rule that `unknown` never counts as `pass` and findings are never scored. It
checks:

1. **The chain.** `previous` must link, ranges must be contiguous, `count` must be consistent, and
   the keyset epoch must never decrease (`epoch(i+1) ≥ epoch(i)`). Signatures verify under the
   verifier's current `audit` keyset (RFC 0107 §5.6), which keeps rotated keys as `verify_only`;
   that covers the unanchored tail. An older record's keys or policy apply only to an anchored
   checkpoint whose receipt time precedes the next record's `issued_at`, or under a keyset the
   operator pins. The epoch a checkpoint names never selects them, and a key revoked in any record
   the verifier holds is refused whatever the checkpoint claims. A checkpoint whose key was
   revoked reports its signature `fail`; if it is anchored, the report also says the anchor shows
   its body existed by the receipt's time.
2. **The roots.** Each batch root is recomputed from ledger leaves.
3. **The rows.** Each ledger entry's audit row must exist and re-encode to its leaf. A missing row
   is a finding, unless a retention record covers it (§5.8).
4. **Truncation.** The chain must reach the trusted latest checkpoint with the same digest. That
   checkpoint comes from `anchor.latest(log_id)` or from a digest the verifier holds outside the
   database. A shorter chain, or a different body at that index, is truncation or a fork.
5. **Anchors.** Each receipt is verified. The report gives the last anchored index, the unanchored
   tail and the tail's age (§5.6).
6. **The sweep**, when asked: rows that are still unsequenced (§5.5).

A **membership proof** for one row holds:

- `log_id` and `seq`;
- the leaf and its audit path (sibling hashes, bottom-up);
- for a sealed spec, the metadata commitment `m`, and that row's `k_row` only if the operator
  chooses to disclose its metadata (§5.3);
- the checkpoint body and its signatures;
- the anchor receipt, if present.

`verify_membership_offline(row, proof, keyset, anchor_verifier=None)` works with no database:
- it re-encodes the row, using `m` from the proof for sealed metadata and checking it against the
  row's metadata when `k_row` is disclosed;
- it requires the proof's `log_id` to equal the signed body's, and reports the body's `log_id`
  and `tenant`, never the proof's copy;
- it checks that `seq` lies in the signed body's `start_seq`…`end_seq`;
- it recomputes the root from the leaf, the audit path and the offset `seq - start_seq` among
  `count` leaves. The offset fixes the side each sibling joins on and how many siblings the path
  holds, and a path of any other length is refused. A changed `seq` therefore fails even for a
  single-leaf batch, whose path is empty;
- it verifies the checkpoint signatures under the keyset it is given.

A path holds at most `ceil(log2(batch_max))` hashes. A receipt dates the checkpoint only once a
trusted `anchor_verifier`, the anchor's own `verify`, accepts it against the body's digest. The
proof then also shows the checkpoint existed by the receipt's time. Without a verifier that time
is `unknown`, and a receipt the verifier refuses fails the proof.

### 5.8 Retention and compaction

Retention itself is RFC 0060 P4's other half, and its policy is per deployment. This RFC adds
requirements that any purge path meets:

- **Verify before purging.** Purge only rows inside whole checkpointed batches whose chain, roots
  and rows verify at purge time. A batch that fails verification is not purged, and the finding
  stands.
- **Keep the evidence.** Ledger entries, checkpoints and anchor records are kept. The chain and
  every root still verify from leaf hashes alone. Purged rows can no longer be proven, by design.
- **Record the purge, signed.** A retention record names the log, the sequence range and the
  policy. It is signed under the `audit` keyset through RFC 0107, in its own domain
  `forze.audit.retention/v1`, so a database writer cannot forge one. §5.7 step 3 reports `purged`
  only for a missing row that a verified record covers, in a whole checkpointed batch that is
  anchored, whose receipt the anchor verifies (step 5) with a receipt time that is, at
  verification time, older than the retention period the verifier holds outside the database
  (`AuditTrust.retention`, proposal). A checkpoint's own `created_at` is a database value, so it
  dates nothing. A covered row in a batch with no verified receipt reports `unknown`, as covered
  rows do for a verifier given no period. Any other missing row stays `missing`. A
  database-plus-signer attacker can still forge a record, but only for rows the verifier's own
  period already lets go. The purge is itself an audited action.
- **Never purge an unsequenced row.** Never-checkpointed rows are not eligible.

Compacting the ledger (dropping leaf hashes behind an anchored checkpoint) is not designed. It is
demand-gated and would be reported as a distinct finding.

### 5.9 Errors

| Code (proposed) | Kind | When |
| --- | --- | --- |
| `audit_checkpoint_conflict` | `conflict` | Another checkpointer wrote the same index or sequence first; retried |
| `audit_verification_failed` | `precondition` | A purge refused because its range does not verify |
| `core.crypto.signature_invalid` | `authentication` (RFC 0107) | `verify_membership_offline` with a proof whose signatures do not verify |

`verify_audit_log` reports findings rather than raising, so an operator sees every problem in one
pass.

### Alternatives considered

- **A nullable `seq` on the audit row.** It is one collection, and "unsequenced" becomes a simple
  query. But it makes the trail updatable when it could be granted insert-only, it changes a
  framework-owned table every deployment has already migrated, and a retention purge would destroy
  the leaves the chain needs. The separate ledger avoids all three, at the cost of discovery by
  time window plus a sweep.
- **One ever-growing tree with consistency proofs.** Proving that a new root extends an old one
  takes logarithmic space instead of a walk over the checkpoints between them. That is better for
  external auditors holding one old root. But it needs consistency-proof code and a tree-state
  store. A chain of batch trees is simpler and verifies a year of minutely checkpoints in seconds;
  a consistency-proof layer can be added on top if an auditor needs compact proofs.
- **Per-row hash chain.** It detects deletion row by row, but serializes every audited write
  behind its predecessor inside the operation's transaction (§2).
- **Canonical JSON for leaves.** A familiar shape. But float and integer canonicalization differ
  across backends, and the fact files verified no canonical-JSON standard. A typed length-prefixed
  encoding has one reading.
- **Anchor optional, with "tamper-evident" claimed anyway.** Less to deploy. But it would be a false
  claim against the attacker the package names, so the report says `anchored: none` instead.

## 6. Tests

Mapped to the package's "Archive and audit" and "Parsing/fuzz" gates, run on the mock store and
the Postgres and Mongo document adapters:

- **Encoding:**
  - the encoding vectors are fixed;
  - two rows that differ in any single field, in an absent versus an empty value, or in
    `actor_ids` order, give different leaves;
  - the same metadata entries inserted in a different order give the same leaf (§5.3 sorts them);
  - `1` and `1.0` give the same leaf;
  - `at` values that differ below a millisecond give the same leaf (truncation, not rounding),
    which pins the stated limit on sub-millisecond edits.
- **Sealed metadata:** under a sealed spec, the leaf differs from the one the same row gives with
  plaintext metadata, and a test holding every other field but not the root cannot reproduce it
  from a guessed metadata value. A disclosed `k_row` verifies its own row's metadata offline and
  fails against another row's. Rotating the commitment root leaves old leaves verifying under
  their recorded version.
- **Round-trip with every value type:** write rows covering every metadata type and `None` in
  every optional field, read them back on each backend, and check that the leaves are unchanged.
  Then export, import into a different backend and verify the log.
- **Tamper:** each of these is found by `verify_audit_log`:
  - an edited field;
  - a deleted row;
  - a ledger entry inserted inside a checkpointed range;
  - two swapped sequence positions (reorder);
  - an edited ledger leaf;
  - a deleted or edited checkpoint;
  - a checkpoint re-signed under an unknown key;
  - a lowered keyset epoch (rollback), and an epoch that decreases along the chain.
- **Truncation:** cut the chain back behind the trusted latest checkpoint and it is detected
  through `anchor.latest`. With no anchor and no held digest, the report says truncation is
  `unknown`, never `pass`.
- **Rewrite with the signer:** an attacker double holding the signer re-signs a rewritten tail. It
  is caught when the range is anchored, and reported as the unanchored tail when not. Both
  outcomes are asserted, so the stated limit is tested and not just written. With the anchor
  failing for several runs, the reported tail age grows past one anchor interval.
- **Rows added to the table:** a backdated row a database writer inserts, older than `overlap`, is
  reported late by the sweep and then sequenced, never reported as tampering. That asserts the
  stated limit.
- **Concurrency:**
  - two checkpointers with an expired lease produce one checkpoint per index; the loser's
    transaction fails whole;
  - a crash between commit and anchor leaves an unanchored checkpoint that the next run anchors;
  - a row that commits after its `at` passed the window is sequenced by the next run, or reported
    by the sweep; a row with `at` before `high_water.at - overlap` is reported by
    `verify_audit_log(sweep=True)` and sequenced by the next `run_once(sweep=True)`;
  - with more than `batch_max` already-sequenced rows inside the overlap window, a new row is
    still sequenced by the next run;
  - more rows at one `at` than a discovery page holds are all sequenced, once each, on every
    document adapter (mock, Postgres, Mongo and Firestore) through the conformance harness.
- **Proofs:** a membership proof verifies offline. Altering any path element, the leaf, the body or
  a signature makes it fail. So does a `seq` outside the checkpoint's range, or one whose offset
  disagrees with the path: a single-leaf checkpoint covering sequence 0 with the proof's `seq` set
  to 99. A proof whose `log_id` is changed to another log's fails. A fabricated receipt dates
  nothing: without an `anchor_verifier` the anchor time is `unknown`, and with one the proof
  fails. Proof size is bounded by `batch_max`.
- **Retention:** a purge of a batch that does not verify is refused. After a purge, the chain still
  verifies, and rows purged from an anchored batch whose verified receipt is older than the
  period report `purged`. A covered row in an unanchored batch reports `unknown`, also when its
  checkpoint's `created_at` was backdated past the period. A deleted row under a retention record
  that does not verify, or that covers a batch whose receipt is younger than the period, reports
  `missing`.
- **Re-keying:** re-encrypting sealed metadata leaves every leaf valid.
- **Restore with current or recovery keys:** after the audit keyset rotates with the old key kept
  `verify_only`, old checkpoints verify under the current keyset. A checkpoint signed by a key a
  later record revoked reports `fail` whatever epoch it names, and an older policy applies only to
  an anchored checkpoint dated before the next record or under a pinned keyset. A recovery keyset
  verifies only when the verifier is given it.
- **Write path:** `audit_row_per_effect` and the existing audit tests pass unchanged, which
  confirms the write path did not move.

## 7. Docs

- [Audit](../pages/docs/identity-tenancy-enc/audit.md): replace the "Not tamper-evident" warning
  with a "Tamper evidence" section, written when this ships, covering:
  - what is detected;
  - the limits in §5.6, in substance unchanged;
  - why an anchor must be independent;
  - the `settle` and `overlap` settings;
  - verifying and proving.

  The warning stays for deployments with no checkpointer and no anchor.
- The signing page from RFC 0107 lists the audit trust domain as a consumer.
- [Errors](../pages/docs/reference/errors.md) and
  [Contracts](../pages/docs/reference/contracts.md) (the anchor port).
- `CHANGELOG.md`.

## 8. Out of scope

- **Retention policy.** Per deployment (package 00 §7); this RFC only constrains how a purge
  behaves.
- **Ledger compaction.** Demand-gated (§5.8).
- **Consistency proofs between distant roots.** Added if an external auditor needs compact proofs
  (§5 alternatives).
- **Audit-on-read rows** (RFC 0060 P3). They are rows like any other and need nothing new here once
  they exist.
- **Signing the domain events behind audited actions.** That is RFC 0107 §5.11's demand-gated
  signed messages.

## 9. Risks

- **Read as "tamper-proof".** It is detection with stated windows, not prevention. The docs lead
  with the limits, and the report always names the unanchored tail.
- **A misconfigured `settle`.** If it is shorter than the longest audited transaction, rows
  committing late land in later batches. That is correct, but noisy in the sweep. Mitigation: a
  default above typical transaction limits, and the sweep reports the lateness it saw.
- **Encoding drift across backends.** A backend that changes a value's representation on read
  would break leaves after a migration. Mitigation: typed number encoding, millisecond time, and the
  every-value-type round-trip test per backend.
- **Ledger growth.** One small row per audit row, kept through retention. That is proposed as the
  price of verifiable purges, and stated in the docs.
- **An anchor that is not independent.** A deployment can point the anchor at a bucket the same
  admin controls. The design cannot detect that. The docs name it, and RFC 0100's evidence reports
  the anchor's declared custody.
- **The commitment root is a long-lived secret.** Leaked, it reopens guessing of sealed metadata
  against leaves, though not forgery: leaves stay bound by the tree and the signatures. Lost, rows
  under its version can no longer be re-encoded, so §5.7 step 3 reports them `unknown`, never
  `pass`. It travels with the trail: a target that verifies an imported log needs the source's
  root versions. The docs treat it like the deterministic cipher's root.

## 10. Unresolved questions

- **The construction review** (Status). An outside review of §5.3–§5.6 before any build: the leaf
  encoding, the keyed metadata commitment, the tree, the chain and the anchoring claims.
- **What the anchor learns about the log.** `log_id` carries the tenant id to an external party.
  An opaque keyed id would hide it, but it must stay stable across key rotation, or `latest` stops
  finding the log and truncation goes undetected. Settled with the construction review (row 21).
- **The first anchor adapter** (row 13). Settled by the first deployment that needs the claim,
  according to which independent party it actually has.
- **`settle`, `overlap` and `batch_max` defaults.** Settled against the first deployment's write
  rate and transaction limits.
- **Free for implementation:** the uuid5 namespace, and whether the sweep is a flag or its own
  function.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | Tamper evidence is added beside the trail. `AuditPort`, `AuditEntry`, `DocumentAuditPort` and the audit row's shape are unchanged, and the row is never updated. Locked because every deployment's trail table and the RFC 0060 invariants depend on it. |
| 2 | `ASSUMED` | Signed checkpoints over Merkle batches; no per-event signatures and no per-row hash chain. |
| 3 | `ASSUMED` | One log per audit collection and tenant (`log_id = "<collection>:<tenant>"`; whether the anchor sees that form is row 21). A row's sequence number is its position in the log, assigned by the checkpointer, not its time order. |
| 4 | `ASSUMED` | Sequencing lives in an insert-only leaf ledger (`log_id`, `seq`, `audit_id`, `leaf`, and `root_version` for a sealed spec) at a deterministic id. A nullable `seq` on the audit row is rejected (updatable trail, framework-owned table change, purge destroys leaves). |
| 5 | `ASSUMED` | Leaf = `SHA-384(0x00 ‖ "FZAL" ‖ 0x01 ‖ typed length-prefixed fields)`, node = `SHA-384(0x01 ‖ left ‖ right)`, tree split at the largest power of two below *n*. Assumed until the construction review (Status, §10) passes, since nothing depends on it yet. It is to be locked when the first leaf is stored, because every stored leaf, root and proof then depends on it; a change after that is a new version byte. |
| 6 | `ASSUMED` | The leaf covers `id` and every payload field, computed from read values, never stored ciphertext. Unsealed metadata is encoded as plaintext. Sealed metadata is encoded only as `HMAC-SHA-384(k_row, enc(metadata))`, with `k_row` derived by HKDF from a versioned commitment root per `(log_id, audit_id)`, so read access to the database cannot test guessed metadata against a leaf; a third party checks sealed metadata offline only when the operator discloses that row's `k_row`. Numbers are encoded by value, `at` truncated to UTC milliseconds (so an edit within one millisecond is not detected), and metadata sorted by key bytes. `rev`, `created_at` and `last_update_at` are excluded. |
| 7 | `ASSUMED` | The checkpoint body (stored as signed bytes) holds `format`, `log_id`, `tenant`, `index`, `start_seq`, `end_seq`, `count`, `root`, `previous` (SHA-384 of the prior body), `keyset {trust_domain, epoch}` and `created_at`. It is signed through RFC 0107 under the `forze.audit.checkpoint/v1` domain. |
| 8 | `ASSUMED` | A single writer per log under `DistributedLockScope`, fenced by deterministic ids and `create(id=...)` failing on conflict. Signing happens outside the transaction, and ledger entries and the checkpoint commit in one transaction. |
| 9 | `ASSUMED` | Discovery by `at` window (`settle`, `overlap`) plus a completeness sweep. The window starts at `high_water`, the greatest sequenced `(at, id)`, minus `overlap`, and is paged in `(at, id)` order by `find_many` with a limit, each page seeking past the last row by filter, since Mongo's and Firestore's cursors seek on `id` alone, until `batch_max` new rows are found, so already-sequenced rows never stall the log. A late row is sequenced when found, never dropped, and reported once it exceeds `overlap`. A row older than the window reaches a batch only through the sweep: `verify_audit_log(sweep=True)` reports it, and `run_once(sweep=True)` sequences it. |
| 10 | `LOCKED` | Without an independent anchor, an attacker controlling the database and the signer can rewrite unanchored history. The design, the report and the docs say so, and nothing claims tamper evidence against that attacker for an unanchored range. Locked because the claim the whole feature makes rests on it. |
| 11 | `ASSUMED` | `CheckpointAnchorPort` (`anchor`, `verify`, `latest`) and `AnchorReceipt` live in `forze.application.contracts.audit`. `anchor` takes the signed body, so a witness can check that it extends the last one, and an adapter sends a store only the digest. Receipts are stored as separate records after commit, and an anchor failure leaves the checkpoint valid but unanchored. The exposure window is bounded only while anchoring succeeds; the report gives the unanchored tail's actual age. |
| 12 | `ASSUMED` | Truncation is judged against a trusted latest checkpoint from the anchor or held outside the database. Without one, truncation is reported `unknown`, never `pass`. |
| 13 | `OPEN` | The first anchor adapter: a write-once store under separate administration, a cosigning witness, or an external append-only service. Settled by the first deployment that needs the claim, according to which independent party it has. |
| 14 | `ASSUMED` | Membership proofs carry leaf, audit path, checkpoint body, signatures and an optional receipt, plus for a sealed spec the metadata commitment and, only if the operator discloses it, that row's `k_row`. They verify offline with the keyset alone, only when the proof's `log_id` equals the signed body's and for a `seq` inside the signed range whose offset agrees with the path's shape. A receipt dates the checkpoint only when a trusted anchor verifier accepts it; otherwise the anchor time is `unknown`. |
| 15 | `ASSUMED` | Any purge verifies first, removes only whole checkpointed batches, keeps the ledger, checkpoints and anchors, writes a retention record signed under the `audit` keyset, and never touches unsequenced rows. A missing row reads `purged` only under a verified record, in an anchored batch whose verified receipt is older than the retention period the verifier holds; a checkpoint's own `created_at` dates nothing. A covered row with no verified receipt, or under a verifier with no period, is `unknown`; any other missing row is `missing`. |
| 16 | `OPEN` | The retention policy itself (periods, legal holds) is per deployment, as the package's shared model says. Settled with RFC 0060 P4's retention half. |
| 17 | `ASSUMED` | Provenance stays apart from authorization: a verified checkpoint proves existence and integrity since checkpointing, never that an action was authorized or content true. |
| 18 | `ASSUMED` | The leaf, checkpoint and anchor records are documents on the trail's store and route, inheriting the audit key's engine-matrix exemption. An anchor dep key gets a conformance plane with its first adapter. |
| 19 | `ASSUMED` | Errors: `audit_checkpoint_conflict` (`conflict`) and `audit_verification_failed` (`precondition`), plus RFC 0107's `signature_invalid` for offline proofs. `verify_audit_log` reports findings instead of raising. |
| 20 | `ASSUMED` | Checkpoint signatures verify under the verifier's current `audit` keyset, which covers the unanchored tail. An older record's keys or policy apply only to an anchored checkpoint whose receipt predates the next record's `issued_at`, or under an operator-pinned keyset. The epoch a checkpoint names never selects them, it never decreases along the chain, and a revoked key is refused whatever the checkpoint claims (RFC 0107 §5.6). |
| 21 | `OPEN` | Whether `log_id` is opaque to the anchor. Row 3's `"<collection>:<tenant>"` tells an external party the tenant id; a keyed opaque id hides it but must stay stable across key rotation, or `latest` stops finding the log and truncation goes undetected. Settled with the construction review; row 3's form stands until then. |
| 22 | `ASSUMED` | A new row a database writer adds to the table is outside what the design detects: it is sequenced and signed like any late row, and the sweep reports it late only if its `at` is older than `overlap`. Detection covers entries inserted into a range already checkpointed. Closing it needs a commitment made inside the write transaction, and row 1 leaves the write path unchanged. |

## 12. Phasing

The whole RFC is demand-gated, behind the construction review.

- **P1:**
  - the leaf encoding with the keyed metadata commitment, the ledger and checkpoint specs, and the
    checkpointer;
  - `verify_audit_log` without anchors (reporting `anchored: none`);
  - membership proofs;
  - the tests of §6 except anchoring.

  It needs RFC 0107 P1, and P2 if the audit keyset rotates.
- **P2:** `CheckpointAnchorPort` and the first adapter (row 13), truncation through
  `anchor.latest`, and the docs section replacing the warning. With it, RFC 0060 gets an appended
  decision row recording that the independent anchor refines its §8 premise on storage
  guarantees.
- **P3:** the purge requirements of §5.8, with the signed retention record and
  `AuditTrust.retention`, landing with RFC 0060 P4's retention.
- **Demand-gated:** ledger compaction and consistency proofs.
