---
title: Crypto migration runbook
icon: lucide/key-round
summary: Plan, execute and verify a suite or key migration, then retire the old key with proof
---

This runbook covers moving stored ciphertext from one suite or key to another and retiring
the old key. It does **not** describe routine key-version rotation: envelopes are
self-describing, so a new version of the same key needs no rewrite. It also does not restore
secrecy after a compromise — a rewrap changes no key and is never offered as a remedy.

## Operations

The kit registers four operations, served through `forze ops`, HTTP and MCP behind your
required authorization guards. There is no new `forze_cli` command; `forze_cli` cannot
import `forze_kits`, and a second path would bypass authorization and audit.

| Operation | Reads data | Writes data | Purpose |
| --- | --- | --- | --- |
| `crypto_migration.plan` | no item values | no | classify every surface, count, horizons, preconditions |
| `crypto_migration.start` | yes, decrypting | yes, in place | begin a durable migration run |
| `crypto_migration.status` | no item values | no | read the durable record, checkpoints and counters |
| `crypto_migration.verify` | yes, under the census | no | judge rewrite, expiry and no-path surfaces |

`forze ops call crypto_migration.plan --input '{"reason":"rotation"}'` against an `OpsApp`
whose registry includes `build_crypto_migration_registry`. Plan opens no stored value: it
calls counts and listings only.

## Surface classes

`plan` sorts every encrypted surface into exactly one class:

| Surface | Class | How it moves |
| --- | --- | --- |
| Document specs with encrypted fields | rewrite | `reencrypt_documents`; the application supplies `to_update` |
| Storage specs with encryption | rewrite | `reencrypt_objects` per prefix |
| Sealed series | rewrite | `SeriesAdminPort.reencrypt`; quarantined rows count as unreadable |
| Sealed SQLite documents | no path | no `reencrypt` until RFC 0092 P2; keep the old key and report a finding |
| Sealed SQLite token key and counters | no path | keep the old key; reported as a finding |
| Outbox, broker messages, idempotency results, caches, snapshots, durable payloads | expiry | aged out under configured retention |
| Temporal histories | expiry or no path | no path unless the deployment declares the retention |
| Portability archives and backups | no path | operator-held copies |

A `no path` surface is a failing finding with a named owner, never a silent gap. Unbounded
retention is reclassified `no path`. An exception needs an owner and a `legacy allowed until`
date.

## Plan, execute, verify

1. **Survey.** Run `crypto_migration.verify` before any execute. It is the same census pass
   as a post-migration verify and gives the starting histogram. A verify passes only as a
   conjunction: no unreadable item, no contended item, no undeclared plaintext, only the
   target suite and key in the census, a census hook on the surface's read path, and every
   item of the starting id set read or gone. Items inserted during the pass are counted
   separately as `new`.
2. **Plan.** Run `crypto_migration.plan` with the target suite and key configured on the
   registry. Check every `no path` finding and the expiry horizons. Expiry horizons come
   from configured retention, never a guessed window.
3. **Start.** Run `crypto_migration.start` with a migration id. Checkpoints and counters live
   in the kit-owned migration record (`crypto_migration_record_spec`, updated by CAS). The
   durable run supplies lease, fencing and resume; its journal holds ids and counts only.
   Batches checkpoint through `on_batch`, `read_back` is on, and the kit always isolates.
   The record persists a canonical fingerprint of the full target configuration (target
   suites, key reference and version, every surface's configuration). Every kit-owned record
   write — checkpoint, counter, status — is conditioned on the durable run's current attempt
   / fence: a worker whose lease was reclaimed cannot land a record write, and is refused
   with `crypto_migration.durable_run_fence_lost`.
4. **Resume.** After a crash or a store outage, recover the durable run. A resume compares the
   recorded target fingerprint (the full target configuration: suites, key reference and
   version, every surface's configuration) with the configured target and refuses any delta
   with `crypto_migration.resume_target_mismatch`, not only a change of suite or key. Rows
   created before the fingerprint existed fall back to comparing the recorded suite and key
   (logged as a warning); a successful `start` resume backfills the fingerprint. Once the
   target matches, the run continues from the last recorded checkpoint; a batch written before
   its checkpoint is redone harmlessly. A second `start` for the same migration id while one
   is running is refused.
5. **Verify.** Run `crypto_migration.verify` with the target suites and key. The verdict
   carries its explicit selected scope (`scope: selected`; `surfaces` lists exactly the
   surfaces the request selected) and makes no deployment-wide claim: a verify that selects
   a subset speaks only for those surfaces. Each run emits one `CryptoEvidence` per rewrite
   surface into RFC 0099's inventory, with suite counts and no key ids. A verify against the
   mock KMS is marked `synthetic` and never satisfies a production requirement.

Verify's result speaks only for the deployment's own surfaces. Archives, exports, backups
and copies a third party took are outside its view and are listed as legacy copies needing
the old key until retired.

## Reader rollout and the minimum generation

Readers come before writers. Raise every reader — replicas, workers, the CLI, restore tooling,
portability import and offline clients — to the target before any write issues it. Set
`min_reader_generation` to the lowest generation every reader can read; wiring refuses an issue
suite above it and refuses a build below it. Where a fleet is wired, its reported generation is
the evidence; readers outside any fleet are covered by an `Exempt` with a reason, never assumed
(reader-gate wiring and the fleet finding arrive with P3).

## Dual read, single write

During the migration the policy lists the old and new suites under `read` and only the new one
under `issue`; the directory names the old key as previous. Rewrites are in place, so no secret
exists in both forms. Verify never proves anything about a writer still sealing under the old key:
move writers to the new key before the verify that closes the migration.

## Cutover

1. Verify passes for every rewrite surface.
2. Drop the old suite from the policy's `read` set and the old key from the directory.
3. Redeploy: wiring is frozen per process, so the change drains active work and starts each
   process with an empty key cache. If the old suite is needed for restores, move it to the
   policy's `recovery` set behind authorization.
4. Raise the security epoch (RFC 0108) so a configuration rollback cannot bring the old
   suite back into `issue` or `read`.

## Compromise mode

Compromise mode needs fresh data keys, not a different wrapping of old ones:

- start refuses a target equal to the compromised key;
- start refuses until a redeploy has emptied every replica's key cache; where no fleet is
  wired, the operator supplies `redeploy_attested_at` through the authorized operation;
- the payload is re-encrypted under data keys minted after that redeploy;
- every result states: "stored ciphertext now uses fresh keys; ciphertext and keys captured
  before the migration remain exposed."

A rewrap is never offered as a compromise remedy: it leaves captured wrapped keys and
ciphertext as useful to the holder of the old key.

## Retire the key

Retirement has three steps; only the first two belong to forze.

1. **Leave the read path.** Drop the old key from the directory after a passing
   deployment-wide verify. This is reversible.
2. **Prove it unneeded.** Verify with the old key absent, against the live deployment and
   against an independent restore of the most recent backup inside the retention window.
   Account for every retained backup, and close every `no path` exception in the key's scope.
   Record these facts in the kit's retirement record.
3. **Destroy.** An explicit operator action, after step 2 passes and legal approval. No
   migration or retirement code calls a destroy or schedule-deletion API.

A tenant provisioner with `allow_deletion=True` destroys a key only on a passing retirement
record read through the core `retirement_proof` callable (`RetirementProof`, over the core
`RetirementRecord` and `retirement_gate_passes`). Without a passing record, `deprovision`
leaves the key, records a pending retirement and lets the rest of the teardown run.
`allow_deletion=True` with no `retirement_proof` refuses at construction.

### Recover an interrupted retirement

A retirement proof claims the key's record before the provider delete starts and marks the
operation started. After a crash, a cancelled call whose provider operation cannot be
confirmed finished, or a store outage during the delete, the record keeps the started claim
and `pending_retirement=True`; later `deprovision` calls leave the key and do not start a
second delete. That fail-closed state is deliberate: a Vault Transit key name can be reused
for a re-created tenant key, so a stale approval must not authorize a delete against the
replacement. `pending_retirement=True` always means a key was left behind with a recorded
recovery path; a fully consumed proof (`consumed=True`) does not record a pending
retirement.

To recover, first verify the worker process that held the claim has stopped, then inspect
the provider key state for the record's `key_id`:

- **Key is gone.** Record the success by consuming the claim with the row's `claim_token`:
  `MigrationRecordStore.commit_retirement(key_id, claim_token=...)`.
- **Key is still present.** Release the claim with the same token:
  `MigrationRecordStore.release_retirement(key_id, claim_token=...)`, then re-run the
  retirement once the proof gate still passes; the next `deprovision` can claim and delete
  the key.

Automatic recovery needs provider key-instance identity for reusable names and is tracked
in issue #1244.
