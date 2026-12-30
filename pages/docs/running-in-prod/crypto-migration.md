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
| Sealed SQLite store (documents, counters, token keys) | rewrite | `SqliteSurface` with `forze_sqlite.SqliteStoreAdmin`; one surface per store re-seals both files and verifies all three |
| Outbox, broker messages, idempotency results, caches, snapshots, durable payloads | expiry | aged out under configured retention |
| Temporal histories | expiry or no path | no path unless the deployment declares the retention |
| Portability archives and backups | no path | operator-held copies |

A `no path` surface is a failing finding with a named owner, never a silent gap. Unbounded
retention is reclassified `no path`. An exception needs an owner and a `legacy allowed until`
date.

### Sealed SQLite stores

Register one `SqliteSurface` per store with its app-declared `name` and `location` (the
declared identity carried by the target fingerprint) and an app-supplied admin object on an
execution context holding the store's `SqliteClient` and keyring. The kit never imports
`forze_sqlite`; the admin supplies the whole-store reseal and verify callables:

```python
from forze_kits.aggregates.crypto_migration import SqliteSurface
from forze_sqlite import SqliteStoreAdmin

surface = SqliteSurface(
    name="state",
    location="var/lib/app/state.db",
    admin=SqliteStoreAdmin(store="state"),
)
```

`execute` re-seals both files through `forze_sqlite.reseal_sqlite_store`, one transaction
per file (documents then counters): each file's token key and every document and counter row
are re-encrypted under the current key, while refs, document ids and revisions, counter
suffixes, values and expiries, and the token-key plaintext stay unchanged. A row that does
not open is listed by its ref hex and error code and left in place; the surface is done only
after both files, and a failure between the two file transactions leaves it unfinished for
a safe rerun. `verify` uses the admin's read-only census (`forze_sqlite.verify_sqlite_store`,
`verifier: "verify_sqlite"`) to prove the documents, counters and both token keys under the
target suite and key; a store still under the old key fails. Drop the old key only after
verify passes and the store opens under the new key alone. The same helper remains available
as a manual step:

```python
from forze_sqlite import reseal_sqlite_store

report = await reseal_sqlite_store(ctx, store="state")
```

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
   / fence: a worker whose lease was reclaimed is refused with
   `crypto_migration.durable_run_fence_lost`. The fence check and the record write are not
   atomic; see Accepted residual below.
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
suite above it (`core.crypto.reader_generation_low`) and refuses a build below it.

The written generation is durable. With `floor_record=True` and the `security_floor` spec
catalogued in `build_runtime(specs=...)`, the `crypto.reader_floor` startup step reads the
`migration:deployment` record in the security-floor spec before the first issue; without the
catalogued spec the floor startup steps do not run, so nothing records or refuses ([Security
floor](security-floor.md)):

- when the highest generation of the configured whole and chunked issue suites is above the
  stored value, it raises the record with a rev-checked write (the first issue of generation
  *N* records *N*); an equal or lower generation is a no-op;
- a build whose `CRYPTO_READER_GENERATION`, or a configuration whose `min_reader_generation`, is
  below the stored value refuses startup (`core.crypto.reader_generation_below_floor`), so a
  binary rollback below the last written generation fails at boot rather than on a read;
- a failed write refuses startup (`core.crypto.reader_floor_write_failed`): no request path
  writes the record, and no build issues a generation the record lacks.
- a floor store that seals its records with the keyring still records the floor: the floor's
  own startup read and write may issue under that store's own keyring issue suite while every
  other suite and task remains blocked until it finishes.
- a stored `migration:deployment` epoch that is not a JSON integer of at least 1 — a bool,
  numeric string, float, null, object or array — refuses startup
  (`core.crypto.reader_floor_invalid`) instead of being coerced.
- the keyring and the deterministic cipher refuse to issue before the step records the floor
  (`core.crypto.reader_floor_pending`). An issue-capable startup hook waits for the gate with
  `after=("crypto.reader_floor",)`, while required backend initialization still runs
  before it; steps that depend on or require a capability of such a hook are ordered after the
  gate too, and the ordering covers the full merged plan, including steps contributed by any
  `LifecycleContributor`; a hook that does not wait fails startup before issuing any value.

The record lives beside the security epoch in the same tenant-global floor store, but is its own
`migration:` record: the operator-only raise rule governs `security_epoch` alone.

Each replica publishes its reader generation in its fleet report under `crypto_reader_generation`
(`fleet_membership_lifecycle_step` adds it by default, or wrap a custom report with
`crypto_reader_generation_report`). Beside the membership step, run the lifecycle check
`crypto_reader_generation_lifecycle_step(spec, minimum=...)`: it reports a `CryptoFinding`
(`pass` when every serving member is at or above the minimum, `fail` naming any member below it
or whose report is missing or malformed, `unknown` where no fleet is wired or its view has no
members to judge yet). When both the membership step and this check are wired, the check runs
after the membership step's first beat. Under a `CryptoPolicy` in `enforce` mode a production
posture refuses a failing or unknown finding unless an `Exempt` names its target:
`crypto:reader_generation` for the unknown fleet, or `crypto:reader_generation:<member_id>` for
a named member. Readers outside any fleet are covered by an `Exempt` with a reason, never
assumed.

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
record read through the core `retirement_proof` (`RetirementProof`, over the core
`RetirementRecord` and `retirement_gate_passes`). Without a passing record, `deprovision`
leaves the key, records a pending retirement and lets the rest of the teardown run.
`allow_deletion=True` with no `retirement_proof`, or with a plain callable that has no
`begin`/`renew`/`commit`/`release` lifecycle hooks, refuses at construction
(`core.crypto.retirement_proof_invalid`). While `allow_deletion=False`, any callable
proof — including a plain callable — stays accepted, and `provision` does not consult it.

`deprovision` calls the proof with `key_instance`, `provider_created_at` and `present`
keywords (the provider evidence). A lifecycle proof's call signature must accept them:

```python
async def __call__(
    self,
    key_ref: KeyRef,
    *,
    key_instance: str | None = None,
    provider_created_at: datetime | None = None,
    present: bool = True,
) -> bool: ...
```

A proof that only accepts `key_ref` is a **breaking** mismatch: `deprovision` raises
`TypeError` instead of authorizing destruction.

### Bind the approval to the provider key instance

An approval row is keyed by `(kind, key_id, key_instance)`: `key_id` is the reusable
name a directory resolves (Vault Transit key name, GCP CryptoKey resource name, AWS
alias, Yandex Cloud folder-scoped `yc:{folder_id}:{name}` — see below), and
`key_instance` is the provider-observed identity of
the key the name currently addresses. `deprovision` reads that identity before asking
the proof, so a fresh approval is needed for each instance:

| Provider | `key_instance` |
|---|---|
| Vault Transit | `creation_time` plus the sorted version set |
| AWS KMS | the CMK ARN plus `CreationDate` |
| GCP KMS | the sorted CryptoKey version resource names |
| Yandex Cloud KMS | the provider-minted key UUID |

Vault metadata has second granularity. A key recreated in the same second with the same
version set has the same instance string; do not delete and re-create a tenant key
within that second, and rely on the provision fence below to keep a successor from
being created while an approval row is non-terminal. The application owns the record
table migration: drop the old unique index on `(kind, key_id)` and create the index
declared by `crypto_migration_record_spec` on `(kind, key_id, key_instance)`
(`skip_null`), or successor rows for a reused name will be rejected by the old index.

Destruction targets exactly the approved instance. GCP KMS destroys only the version
resource names captured at approval and does not re-list versions at execution, so a
version rotated in after approval survives. Vault Transit deletes by key name and has no
per-version delete endpoint (only whole-key delete, or trimming a prefix of oldest
versions); `deprovision` therefore re-reads metadata immediately before the delete and
refuses with `core.crypto.retirement_instance_changed` when the observed instance differs
from the approved one, leaving the key and its pending retirement row for operator
recovery. A rotation between that re-read and the name-addressed delete remains the
accepted #1253-class check-then-delete race; no transactional port closes it.

A consumed row (`consumed=True`) is terminal for its instance and never blocks fresh
evidence for a successor instance. Rows created before instance binding have a
`key_instance=None` (legacy unbound rows):

- `deprovision` deletes an unbound row's reusable name only when the provider key and
  every version predate the row's `operator_action_at`. The row is then promoted to the
  observed instance.
- If the provider key cannot be proven older (missing creation time, or created at or
  after `operator_action_at`), the unbound row is consumed and a pending row for the
  observed instance is recorded. No deletion happens.

Rows written before #1255 by the AWS KMS and Yandex Cloud provisioners are keyed by
physical key ID — the AWS CMK id or the Yandex Cloud key UUID — not by the reusable name.
Name-based lookup and the provision fence do not find them, so they are **inert**: they
authorize nothing and do not fence a successor. Operators reconcile them manually; no
runtime compatibility shim, migration tooling or new client method reads them.

### Manual downgrade from instance-bound rows

Downgrading to a build that reads name-only rows is a supported manual procedure:

1. Stop every writer.
2. Reconcile the record table to at most one row per `(kind, key_id)`: terminal duplicate
   instance rows must be physically deleted (consuming them only sets `consumed=True` and
   leaves the rows in place to block the old unique index). Fail closed — refuse the
   downgrade — if any `(kind, key_id)` still has more than one non-terminal row or any
   started claim remains. Resolve those rows through the recovery procedure first.
3. Drop the new unique index on `(kind, key_id, key_instance)` and recreate the old unique
   index on `(kind, key_id)`.

The downgrade is not supported while duplicate non-terminal rows or a started claim remain:
the name-only reader has no single-row guarantee.

### Provision fence

The fence applies when `allow_deletion=True`, where a proof can authorize destruction.
`provision` then consults the proof's `before_provision` hook (the kit's
`build_retirement_proof` implements it as `MigrationRecordStore.assert_provisionable`).
If any retirement row for the name is non-terminal (`consumed=False`), creation of a
successor key under that name is refused with
`crypto_migration.provision_fenced`, so a delayed delete-by-name cannot reach a
replacement. With deletion enabled the fence is fail-closed: a supplied proof object
without a callable `before_provision` hook is refused at `provision` with
`core.crypto.retirement_proof_invalid` before any key is created, because the
provisioner cannot prove that no non-terminal row exists. With `allow_deletion=False`,
`provision` does not consult the proof, so a plain callable is accepted unchanged.

The GCP KMS and Vault Transit provisioners check whether the key already exists before
consulting the provision fence. An existing key is a no-op retry even while a non-terminal
retirement row is pending, with one exception: an existing GCP key with zero versions
remains fenced, because `list_crypto_key_versions` returns `()` for both an absent key and
an existing key with no versions.

### Yandex Cloud KMS retirement identities are folder-scoped

The Yandex Cloud provisioner builds the retirement identity through
`yc_retirement_key_id(folder_id, name)` in
`forze_kms.yc.adapters.tenant_provisioner`: `key_id` is `yc:{folder_id}:{name}`, while the
physical `key_instance` remains `yc:{uuid}`. The encryption path is unchanged: the key
directory still resolves a tenant to the provider-minted UUID, and only retirement rows
use the folder-scoped identity. A same-named key in another folder can no longer consume,
fence or authorize deletion against a row in this folder.

Existing name-keyed YC retirement rows migrate **in place** (only `key_id` changes; row
id, instance binding, approval fields, claim fields and state are preserved). The kit
exposes `rekey_retirement_rows(store, ...)` from
`forze_kits.aggregates.crypto_migration`; there is no CLI, HTTP or MCP operation, and
folder assignment is operator input — it is never derived from the row or the provider.

**Prerequisite — drain old workers.** Deploy the new build everywhere and wait until no
pre-#1257 worker remains before migrating. Old and new identities are disjoint keyspaces:
old-format rows are inert to new workers and new-format rows are invisible to old ones, so
new workers need no downtime, but old workers keep the original cross-folder flaw until
gone. During the overlap the provision fence/visibility gap is accepted and bounded by
that no-old-workers check: an old build's `assert_provisionable(name)` misses new-format
rows, and the new build misses old-format rows. Deletion safety still rests on the
instance UUID binding.

**Pause retirement writers of every build.** For the migration window, pause every
retirement/deprovision writer — old and new builds alike — so no worker creates or
consumes retirement rows between the inventory, the dry run and the apply. A new-build
writer still active during the window can create a folder-scoped pending row for a name
outside the assignment map (conflicting with `unmapped_scoped_row` on down-migration) or
alongside an existing bare-name row with the same `key_instance` (duplicate rows).

**Duplicate-row reconciliation.** If rows share a `key_instance` — for example a
folder-scoped pending row plus a bare-name row for the same provider key — the rekey
refuses with `target_row_exists`. Find rows sharing `key_instance`, keep the approved
bare-name row canonical (it carries the proof fields), then consume **and physically
delete** the spurious folder-scoped pending row: consuming alone leaves the unique-index
`(kind, key_id, key_instance)` blocker, and the app/owner owns the record table. Re-run
the dry run, then apply.

**Migration steps**

1. **Inventory.** List the old name-keyed YC rows in the migration selection (`kind="retirement"`,
   across all states including consumed/terminal). Cover every key name that may exist:
   the directory's current `template`, its `previous_template` while set, and any
   historically used template.
2. **Map.** Build explicit assignments from the deployed directory:

   ```python
   from forze_kms.yc.adapters.tenant_provisioner import yc_retirement_key_id
   from forze_kits.aggregates.crypto_migration import rekey_retirement_rows

   templates = {directory.template, *legacy_templates}
   if directory.previous_template is not None:
       templates.add(directory.previous_template)
   names = {
       template.format(tenant_id=tenant_id)
       for template in templates
       for tenant_id in tenant_ids
   }
   assignments = {
       name: yc_retirement_key_id(directory.folder_id, name) for name in names
   }
   report = await rekey_retirement_rows(store, assignments=assignments, dry_run=True)
   ```

   One `folder_id` per records store is the documented invariant. The helper refuses on
   any evidence of another folder scope: any folder-scoped YC row whose folder differs
   from the operator-supplied folder conflicts, regardless of the row's key name; with no
   operator-supplied folder, any folder-scoped row conflicts. Assignment mappings are
   one-step source-to-final-target: chains and cycles (`chained_mapping`) are refused
   before any write, never resolved. Use `row_assignments={row_id: new_key_id}` for an
   explicit per-row override, never a provider guess; an override target is final for
   that row and cannot repair an assignment chain. Bound rows must have a `yc:<uuid>`
   `key_instance`; rows with another provider shape are a conflict and are never touched
   (Vault/AWS/GCP isolation). `key_instance=None` rows require `allow_unbound=True`,
   which asserts the store is YC-only; the same qualification applies to rows already at
   a final target, so retries pass the same flag. Optionally verify present keys with the
   existing `client.find_key_identity(folder_id, name)` and assert the observed UUID
   matches `row.key_instance` before applying.
3. **Dry run.** The default `dry_run=True` writes nothing. It reports
   `scanned` / `matched` / `rekeyed` / `skipped` (`skipped` is the converged count),
   conflicts with per-row reasons (existing target row, duplicate mapping, chained
   mapping, count mismatch, ambiguous provider instance, other folder scope, unbound not
   allowed, unmapped YC row, unmapped scoped row, unknown row, identity assignment,
   invalid or empty assignment), per-source/per-target key counts of the plan, and
   before/after checksums
   over every model field except `rev` and `last_update_at` (including `key_id`), plus
   the preserved checksum over every model field except `rev`, `last_update_at` and
   `key_id`. Pass `expected={assignment_source: count}` to assert the inventory counts:
   each assignment source counts rows at its source or its target (including already
   migrated rows), and `row_assignments` override rows are excluded from every bucket
   (use report counts/checksums for override-only work). Re-running with the same counts
   after a partial or full apply passes; a changed inventory conflicts with
   `count_mismatch` and writes nothing.
4. **Apply.** Re-run with `dry_run=False`. All rows are preflighted before the first write;
   any conflict refuses the whole run. Apply uses the existing CAS patch retry, so
   re-running after a partial or full apply converges with zero conflicts: rows already
   at a final target count as `skipped` (converged), not `identity_mapping`, including
   rows at a bare down-migration target (not `unmapped_yc_row`); an override row already
   at its override target is a no-op. A re-run revalidates every preflight check
   (expected inventory, target collisions, foreign folder evidence, unmapped rows), not a
   blind "already done" fast path. On a conflict the report keeps `rekeyed=0` and
   unchanged before/after checksums and writes nothing. Check the applied report equals
   the dry-run report and the preserved checksum is unchanged.

**Down-migration.** Stop every new-build writer first (the old build does not read
folder-scoped rows), snapshot/backup the record store, then call the same helper with the
reverse mapping `{yc:{folder_id}:{name}: name}` covering **every** folder-scoped row in
the store — every state, including consumed/terminal rows and rows whose provider keys
are already absent — using `dry_run=True` then `dry_run=False`. A reverse-shaped call
requires every folder-scoped row in the operator's folder to be covered by a mapping
source or a `row_assignments` override; any leftover scoped row conflicts with
`unmapped_scoped_row` and nothing is written. Rows at a bare-name target are converged
skips, so a partial or full down-migration can be retried safely. The helper refuses when
two folders map to the same name (`duplicate_mapping`) or any other folder-scoped row
remains (`other_folder_scope`), and restores the pre-upgrade fields. Keep this separate
from the manual `(kind, key_id)` index downgrade below (#1255 procedure).

### Accepted residual: fence check and record write are not atomic

Every kit-owned record write checks the durable run's current attempt / fence and then
issues the write as a separate command. The check and the write are not atomic: a reclaim
between them is not excluded, so the fence is best-effort read-then-write. This is a
**permanent accepted residual** under D4, not a pending fix — no transaction spans the run
store and the record store, and no fence token is carried in the record row. The provision
fence read and the successor key create that follows it have the same best-effort property.

### Recover an interrupted retirement

A retirement proof claims the key's record before the provider delete starts and marks the
operation started. After a crash, a cancelled call whose provider operation cannot be
confirmed finished, or a store outage during the delete, the record keeps the started claim
and `pending_retirement=True`; later `deprovision` calls leave the key and do not start a
second delete. That fail-closed state is deliberate: a reusable name can be re-created, so
a stale approval must not authorize a delete against the replacement. `pending_retirement=True`
always means a key was left behind with a recorded recovery path; a fully consumed proof
(`consumed=True`) does not record a pending retirement.

At claim time the proof reconciles the provider evidence automatically, taking only
provable branches:

- **Approved instance is absent** (`present=False`): fail-closed. The proof consumes
  nothing: unconsumed and started retirement rows stay pending for an operator or a later
  present observation. A row created after the absence observation is never consumed by
  that earlier absence check. This supersedes the earlier approved-absent auto-consume
  behavior.
- **A different instance is present under the name**: every unconsumed old row for the
  name that does not hold a started claim is consumed and one pending row bound to the
  observed instance is recorded. A started sibling keeps its claim, token and started
  marker for operator commit or release; reconciliation never consumes it.
- **The approved instance is present and its operation already started**: fail-closed.
  The claim is never auto-released; the row stays claimed with `pending_retirement=True`.
- **The approved instance is present with only a claim (operation not started)**: the
  claim stays fail-closed until its lease expires, after which the claim-only row is
  automatically reclaimable. The claim records `pending_retirement=True` while waiting.
- **A consumed row matches the instance**: no fresh approval; the proof returns `False`
  without recording pending retirement.

To recover, first verify the worker process that held the claim has stopped, then inspect
the provider key state and the rows for the record's `(key_id, key_instance)`
(`MigrationRecordStore.find_retirement_rows(key_id)`):

- **Key is gone.** Record the success by consuming the claim with the row's `claim_token`:
  `MigrationRecordStore.commit_retirement(key_id, claim_token=..., key_instance=...)`.
- **Key is still present.** Release the claim with the same token:
  `MigrationRecordStore.release_retirement(key_id, claim_token=..., key_instance=...)`,
  then re-run the retirement once the proof gate still passes; the next `deprovision` can
  claim and delete the key. Passing `key_instance` is required when the row is bound so
  the wrong instance cannot be committed or released.
- **Provider key was replaced** before recovery: release is not consume. `release` clears
  `claimed`, `claim_token` and `operation_started` but leaves `consumed=False`, so the row
  still fences. For a replaced key, `deprovision` on the new instance reconciles the old
  unstarted row; for a started claim, read `claim_token` from the row and commit or
  release it. A fresh passing approval is required before the successor can be deleted.

Operator proof-entry operations that capture the instance at approval time are deferred
to the R20 work; the reconciler above covers the provable recovery branches in the
meantime.
