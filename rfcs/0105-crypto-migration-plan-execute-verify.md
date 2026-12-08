# RFC 0105 — Crypto migration: plan, execute, verify

- **Status:** 🚧 In progress — P1 shipped (#1136): resumable sweeps with item isolation and an
  opt-in read-back, the envelope census, and a library verify. P2 (the governed operations and
  their durable driver) follows P1. The write gate (P3) waits on RFC 0104 P2 and
  RFC 0108. Destroying key material always needs the retirement proof and an operator's action
  (row 4).
- **Scope:** How a deployment moves its stored ciphertext from one suite or key to another, and
  proves that it did.
  - **Plan:** a cheap, read-only operation. It names every encrypted surface, how each one
    migrates, its row count, the readers that must be upgraded, and the keys that must be kept.
  - **Execute:** resumable and conditional. It runs over the existing `reencrypt_documents`,
    `reencrypt_objects` and series `reencrypt`, with checkpoints, bounded concurrency and a KMS
    rate limit.
  - **Verify:** re-reads every surface through an envelope census. It counts each item's suite and
    key, and counts every unreadable item as a failure.

  Around these sit five more pieces:

  - a reader-generation gate, so new writes start only after every reader can read them;
  - dual-read, single-write overlap through RFC 0100's policy sets;
  - a rollback floor kept beside RFC 0108's security epoch;
  - a compromise mode that requires fresh data keys;
  - the preconditions for retiring a key, which end in an operator action outside forze.

  **Where the code goes:** primitives extend core
  `forze.application.integrations.crypto.maintenance`; orchestration is a `forze_kits` registry
  served through `forze ops` (RFC 0077). No new CLI command, no port changes.

  **Not covered:** the wire format (RFC 0104), decoder strictness and legacy plaintext (RFC 0103),
  the inventory's schema (RFC 0099), the epoch mechanism (RFC 0108), keyring cache fencing
  (RFC 0102), backup tooling, and KMS key destruction beyond gating the tenant provisioners'
  opt-in deletion (§5.9).
- **Related:**
  - [`maintenance.py`](../src/forze/application/integrations/crypto/maintenance.py)
    (`ReencryptReport` :24, `reencrypt_documents` :104, `reencrypt_objects` :158);
  - [`series/engine.py`](../src/forze/application/integrations/series/engine.py) (`reencrypt`
    :715) and [`contracts/series/ports.py`](../src/forze/application/contracts/series/ports.py)
    (`SeriesAdminPort.reencrypt` :90);
  - [`contracts/crypto/ports.py`](../src/forze/application/contracts/crypto/ports.py)
    (`KeyManagementPort` :14, the "two methods, deliberately" note);
  - [`contracts/crypto/directory.py`](../src/forze/application/contracts/crypto/directory.py)
    (`TenantTemplateKeyDirectory` :160, `previous_template`);
  - [`keyring.py`](../src/forze/application/integrations/crypto/keyring.py) (`purge` :385);
  - [`codec.py`](../src/forze/application/integrations/crypto/codec.py) (`prepare_decrypt` :256);
  - [Vault client](../src/forze_vault/kernel/client/client.py) (`transit_rewrap` :741, no caller);
  - [`rotator.py`](../src/forze_kits/integrations/secrets/rotator.py) (the durable-workflow
    precedent) and [`durable_admin`](../src/forze_kits/aggregates/durable_admin/__init__.py) (the
    kit-registry precedent);
  - [`fleet`](../src/forze_kits/integrations/fleet/lifecycle.py) and
    [`progress`](../src/forze_kits/integrations/progress/record.py);
  - [`posture.py`](../src/forze/application/execution/posture.py) (`Exempt` :228);
  - resilience [`RateLimitStrategy`](../src/forze/application/contracts/resilience/value_objects.py)
    :93;
  - [RFC 0077](0077-operation-cli.md), [RFC 0087](0087-sealed-series-store.md),
    [RFC 0092](0092-sealed-sqlite-documents-and-counters.md) (row 26),
    [RFC 0098](0098-cryptographic-resilience-program.md),
    [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md),
    [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md),
    [RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md),
    [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md),
    [RFC 0104](0104-envelope-v2-an-authenticated-header-and-dispatch-by-suite.md),
    [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md);
  - [encryption docs §Re-encrypting stored data](../pages/docs/identity-tenancy-enc/encryption.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F2
  §Registry and migration behavior (bullets 2–4) and §Migration acceptance checklist; shared
  model invariants 9 and 10; document F4 F-10 and operator runbook steps 3, 4 and 6 (their
  migration parts); adopted with RFCs 0098–0116.

---

## 1. Summary

Today a key rotation is two library calls run from a script. They rewrite everything, stop at
the first error, and report two numbers. This RFC keeps those calls and puts three verbs around
them.

**Plan** reads nothing from the data. It lists the deployment's encrypted surfaces from the spec
inventory (and RFC 0099's crypto inventory once it ships), and sorts each surface into one class:

- **rewrite:** a sweep exists;
- **expiry:** the data ages out under a configured retention;
- **no path:** nothing can move it.

It reports row counts, the minimum reader generation the target needs, which keys must stay
readable, and every precondition that fails.

**Execute** runs the existing sweeps per surface, resumably:

- a keyset checkpoint after each batch;
- compare-and-swap writes, as today;
- a bounded retry on contention;
- isolation of unreadable items, so one bad row no longer aborts the pass;
- a read-back of each batch against an in-memory digest of what was written.

**Verify** re-reads every rewrite surface under an envelope census, a scoped tally of the suite,
the key, or legacy plaintext behind each value read. It succeeds only as a conjunction:

- no unreadable item;
- no contended item;
- no undeclared plaintext;
- the census shows only the target suite and key;
- every item present at the start was read or is gone; items inserted meanwhile are counted
  separately.

New writes start only when a configured minimum reader generation says every reader can read
them. Once data in a generation exists, a rollback below it is refused. Compromise mode waits
for a redeploy that empties every replica's key cache, and refuses to run under the compromised
key. A rewrap is never offered as a remedy for compromise. Retiring a key needs a passing
verify, an independent restore proof, every retained backup and "no path" copy accounted for,
and an explicit operator action. The tenant provisioners' opt-in deletion, the one forze path
that destroys a key, takes the same proof.

## 2. Motivation

- **A migration cannot resume.** A rerun of `reencrypt_objects` "is just re-encrypted again"
  ([`maintenance.py`](../src/forze/application/integrations/crypto/maintenance.py) :180–182), and
  `reencrypt_documents` restarts from the first row. A sweep over tens of millions of rows that
  stops at 90% pays the whole cost again.
- **One bad item aborts the pass, and the report cannot say what is left.** Both helpers re-raise
  every error except a deletion (:46–54, :143–148, :240–242). `ReencryptReport` has two fields,
  `rewritten` and `skipped_missing` (:24–40). Nothing reports which suite or key the data is under
  now, so an operator cannot tell whether the old key is still needed.
- **There is no gate between "new code deployed" and "new format written".** Once RFC 0104's v2
  ships, a single replica writing v2 before every reader can read it turns every older replica,
  worker, CLI and restore tool into a read failure. The package asks for readers before writers,
  and for writes gated on a minimum reader generation.
- **Key retirement has no proof step.** The docs say to drop `previous_template` "once the sweep
  is done" (`directory.py` `previous_template` docstring). The only evidence available is that the
  script returned. Destroying a key on that evidence is irreversible.
- **Compromise needs different rules from rotation.** Re-sealing under a cached data key minted
  before a compromise protects nothing. The keyring caches the active key across up to 2²⁰ seals
  (`keyring.py:318`). Shared model invariant 10 states the rest: "wrapping an old compromised DEK
  again cannot restore secrecy."

## 3. Current state

**`reencrypt_documents(query, command, *, to_update, filters=None, chunk_size=500)`** (`:104`):

- streams `find_stream`, which decrypts on read, and writes `command.update(doc.id, doc.rev, …)`;
- compare-and-swap by revision, so a concurrent change raises `revision_mismatch`, unless the
  document keeps history, in which case the write merges;
- a deleted row is skipped;
- `to_update` is app-supplied per spec, for example
  `lambda d: CustomerUpdate(email=d.email)`.

**`reencrypt_objects(query, command, *, prefix=None, page_size=100)`** (`:158`):

- enumerates every key first, because listing order is unspecified;
- streams each object down and back to the same key with `if_match` set to its ETag, so the
  bucket/key AAD stays valid;
- re-reads and retries once on a precondition failure;
- counts a deletion as skipped only after re-probing that the bucket still answers.

Both helpers run sequentially, and neither has a dry run, a checkpoint, a rate limit, or a filter
for "only items not yet under the target".

**`SeriesAdminPort.reencrypt(*, chunk_size=500)`**
([`ports.py`](../src/forze/application/contracts/series/ports.py) :90, engine :715):

- re-seals every row under the current key;
- moves a row that does not open into a quarantine;
- reports `rewritten`, `skipped_missing` and `quarantined`.

**Sealed SQLite** has no `reencrypt`. RFC 0092 row 26 makes one P2 and demand-gated, and its docs
say never to remove a master key a store was sealed under. Its documents can still be rewritten
through `reencrypt_documents`, since every write seals the whole row. Its token key and counters
file cannot.

**Keys:**

- **Read overlap ships.** `KeyDirectoryWithPrevious`, `StaticKeyDirectory(previous_key_ref)` and
  `TenantTemplateKeyDirectory(previous_template, previous_default_key_id)` let reads accept the
  previous key while writes use the current one (`directory.py:160`;
  `test_kek_migration.py`).
- **The port is two methods on purpose.** `KeyManagementPort` explains why it has no `rewrap`: "a
  rewrap that swapped only the wrapped data key would save no I/O … and no backend agrees on how
  to express it" (`ports.py:23–41`).
- **Vault has a rewrap no one calls.** `VaultClientPort.transit_rewrap` exists and has no caller
  in `src/` (`client.py:741`).
- **Tenant provisioners can destroy a key, on opt-in.** The AWS, GCP, YC and Vault tenant
  provisioners take `allow_deletion` (default `False`). With it on, `deprovision` schedules the
  key's deletion on AWS ([`tenant_provisioner.py`](../src/forze_kms/aws/adapters/tenant_provisioner.py)
  :115), destroys every version on GCP
  ([`tenant_provisioner.py`](../src/forze_kms/gcp/adapters/tenant_provisioner.py) :87), and deletes
  the key on YC ([`tenant_provisioner.py`](../src/forze_kms/yc/adapters/tenant_provisioner.py) :80)
  and Vault ([`tenant_provisioner.py`](../src/forze_vault/adapters/tenant_provisioner.py) :82).
  That is forze's one destroy path. No migration or rotation code calls one.
- **`Keyring.purge()`** drops every cached key, and runs on `on_lock` (`keyring.py:385`).

**Seams a driver can reuse:**

- **The secrets rotator** is a durable four-step workflow: memoized steps, lease reclaim, attempt
  fencing, and an optional distributed lock for single flight
  ([`rotator.py`](../src/forze_kits/integrations/secrets/rotator.py) :1–33).
- **`build_durable_admin_registry`** is a kit registry an app merges and serves over HTTP, MCP and
  `forze ops`, behind required authorization.
- **`forze ops`** runs governed operations from the command line (RFC 0077).
- **Fleet membership** reports a flat map per live replica.
- **The progress `JobRecord`** observes long-running work.
- **The spec inventory** (`FrozenSpecRegistry`) enumerates document and storage specs, with their
  encryption field sets. Portability's export and `migrate` already walk it.
- **`RateLimitStrategy`**, attached to a port through a resilience policy, caps admission, and a
  patient retry around it turns throttling into waiting.

**Import rule.** `forze_cli` may not import `forze_kits`: it is a protected module and only
`forze_fastapi` may import it (`pyproject.toml`, contract "Only sanctioned consumers may import
forze_kits"). A `forze crypto migrate` command in `forze_cli` could not reach a kit
implementation. An app's `OpsApp` can.

**The package, checked:**

| Package claim | Verdict |
| --- | --- |
| "Migration worker uses existing `reencrypt_documents`/`reencrypt_objects` and existing operation controls: plan/dry-run, snapshot or stable scan, conditional write by version/ETag, checkpoint, retries with idempotent CAS, bounded concurrency and KMS quotas" | **Partial.** The CAS by revision and by ETag, the stable key enumeration and one retry on objects exist. Plan, checkpoint, concurrency control, a KMS quota and a target filter do not. |
| "Existing key directory supports previous key IDs" | Correct. |
| "If only KEK changes, existing round-trip remains simplest; metadata-only rewrap is optional future optimization" | Correct, and the KMS port's docstring argues the same against a rewrap method. |
| "Retain previous key directory entries only during authorized overlap" | The overlap ships. Nothing yet decides when it may end. |
| A SQLite `reencrypt` | Not shipped; RFC 0092 P2. |

## 4. Goals / Non-goals

**Goals**

- A migration that survives a crash, a redeploy and a KMS outage, and resumes from its last
  checkpoint without redoing finished work.
- Every unreadable, unknown or undeclared-plaintext item is counted as a failure, by id, and the
  pass continues past it. A KMS or network outage stops the pass and counts as nothing.
- One verify that answers "is anything still under the old suite or key?" per surface, with
  counts an operator can act on and evidence the inventory can hold.
- New writes start only after every reader can read them, and a rollback below what was written
  is refused.
- Compromise mode that cannot accidentally reuse a pre-compromise data key, and that says plainly
  what it cannot undo.
- A key leaves forze's reach only after evidence, and is destroyed only on an operator's action:
  at the provider, or through a tenant provisioner's opt-in deletion, which needs the same
  evidence.

**Non-goals**

- **Not a new rewrite primitive.** The three shipped sweeps stay the only code that rewrites data.
- **Not a backup system.** Backups are the operator's. This RFC sets what a restore proof must
  show.
- **Not a new destroy path.** No migration or retirement code calls a provider's destroy or
  schedule-deletion API. The tenant provisioners' opt-in deletion already exists; this RFC gates
  it (§5.9).
- **Not a cross-backend move.** Portability's `migrate` copies between runtimes. This RFC changes
  ciphertext in place.
- **Not decoder policy.** Whether a decoder passes legacy plaintext through is RFC 0103's. This
  RFC counts what it finds.

## 5. Design

### 5.1 Three verbs and where they run

| Verb | Reads data | Writes data | KMS calls | Output |
| --- | --- | --- | --- | --- |
| `plan` | no; counts and configuration only | no | one probe per key | surfaces with class, count, preconditions, keys to keep, reader generation needed |
| `execute` | yes, decrypting | yes, in place, CAS | unwrap per distinct old key; generate per new key | per-surface outcome and checkpoint |
| `verify` | yes, decrypting, under the census | no | unwrap per distinct key | per-surface census and outcome, pass or fail |

A verify run before execute is the survey: the same pass, giving the starting histogram.

- **Core primitives** extend `maintenance.py`: resumable sweeps, outcome accounting, the census.
  Core keeps the "no `forze_kits`" rule, so these are plain async functions usable from any
  script.
- **The kit layer** (`forze_kits/aggregates/crypto_migration/`, proposal) composes them:
  - `build_crypto_migration_registry(...)` returns operations `crypto_migration.plan`, `.start`,
    `.status` and `.verify`, behind required authorization, as `durable_admin` does;
  - `.start` begins a durable run that drives `execute`.

An operator runs `forze ops call crypto_migration.plan --input …` against the app's `OpsApp`. The
same operations answer over HTTP and MCP, with identity, authz and audit applied.

### 5.2 Surface classes

`plan` sorts every encrypted surface into exactly one class:

| Surface | Class | How it moves |
| --- | --- | --- |
| Document specs with field encryption (Postgres, Mongo, Firestore, mock), including identity specs such as TOTP and rotating-credential stores | rewrite | `reencrypt_documents` per spec; `to_update` supplied per spec (row 14) |
| Storage specs with `encrypt=True` (S3, GCS, local directory, mock) | rewrite | `reencrypt_objects` per spec and prefix |
| Sealed series | rewrite | `SeriesAdminPort.reencrypt`; its quarantined rows count as unreadable |
| Sealed SQLite documents | rewrite | `reencrypt_documents` per spec |
| Sealed SQLite token key and counters | no path until RFC 0092 P2 | the old key must be kept; reported as a finding |
| Outbox rows, messages held by a broker (queues, streams, pub/sub), idempotency results, document cache bodies, search snapshots, durable run payloads | expiry | rewritten by nothing; aged out under their configured retention or TTL. `plan` reports the latest time an old value can exist. Unbounded retention is reclassified "no path". |
| Temporal histories | expiry, under namespace retention outside forze | reported as "no path" unless the operator declares the retention |
| Portability archives and backups at rest | no path | operator-held copies. `plan` lists them as legacy copies that need the old key until retired. |

A "no path" surface is not a silent gap. It becomes a `CryptoFinding` with status `fail` (or
`not_applicable` when the old suite was never used there) and a named owner. A legacy exception
needs a `legacy allowed until` date, under RFC 0100's `CryptoRequirement`.

### 5.3 Plan

**Inputs:**

- a **target**: the issue suite and current key the data should end under, per scope;
- a **reason**: `rotation` or `compromise` (§5.8);
- optionally, a subset of surfaces.

**`plan` reports, per surface:**

- the class;
- a row or object count, from `DocumentQueryPort.count` or a listing;
- the earliest moment an expiry surface is clean.

**Across the deployment, it reports:**

- **The reader generation the target needs** (§5.5), set against the configured minimum.
- **Keys to keep readable.** The directory's previous references, and any key the census last
  saw.
- **Preconditions,** each pass, fail or unknown:
  - the target suite is in policy's issue set and the old suite in its read set;
  - the previous key is configured for reads;
  - a KMS probe can generate under the target key and unwrap one sample under the old;
  - for compromise, the target key differs from the compromised one.
- **Reader evidence:** what the fleet reports, and the readers outside any fleet that the
  operator must attest (workers, CLI, restore tooling, portability import, offline clients).

Plan opens no stored value and holds no plaintext.

**Where operator data goes.** The operation result may carry key ids, because the operator needs
them to act. The inventory and metrics never do: what reaches RFC 0099's export is suite ids,
counts and finding codes. Shared model invariant 9 rules out secrets in inventories, logs and
metrics.

### 5.4 Execute

**Resumable sweeps.** The core helpers gain keyword-only options. Their defaults keep today's
behaviour:

```python
async def reencrypt_documents(query, command, *, to_update, filters=None, chunk_size=500,
                              after: UUID | None = None,        # resume: ids > after, sorted by id
                              isolate_unreadable: bool = False,
                              max_conflict_retries: int = 0) -> ReencryptReport: ...

async def reencrypt_objects(query, command, *, prefix=None, page_size=100,
                            after_key: str | None = None,       # resume: enumerated keys, sorted, > after_key
                            isolate_unreadable: bool = False,
                            max_conflict_retries: int = 1) -> ReencryptReport: ...

@attrs.define(slots=True, frozen=True, kw_only=True)
class ReencryptReport:              # existing fields keep their meaning
    rewritten: int
    skipped_missing: int
    contended: int = 0              # still conflicting after max_conflict_retries
    unreadable: int = 0             # data errors, by id below
    unreadable_items: tuple[UnreadableItem, ...] = ()   # (id or key, error code); capped, count stays exact
    superseded: int = 0             # read-back found a newer revision or ETag than the sweep wrote
    last: str | None = None         # the checkpoint: last id or key finished
```

- **Checkpoint.** Documents are streamed with `sorts` on `id` and resumed with `id > after`;
  `find_stream` already takes both. Objects are enumerated, sorted locally, and resumed past
  `after_key`. The checkpoint is a plain id or key. It holds no secret, so it may be journaled and
  logged.
- **Isolating unreadable items.** When a batch fails with a data error, the sweep lists that
  batch's ids from the checkpoint with `project_stream(fields=["id"])`, which opens no sealed
  field, and re-reads them one at a time. It records each failing id and its error code,
  and continues past it. Data errors are:
  - envelope parse errors;
  - `unknown_suite` and `policy_denied` (RFC 0104);
  - `aead_auth_failed`;
  - `key_id_unauthorized`;
  - a KMS `not_found` for the named key.

  Infrastructure, timeout and throttling errors are not data errors. They stop the pass with its
  checkpoint intact, and count as neither rewritten nor unreadable.
- **Sealed SQLite cannot isolate a row.** Every read there except one by id opens every row of
  the spec (`forze_sqlite/adapters/documents.py:1-5`), so the id-only listing fails on the same
  row. RFC 0092 already makes an unreadable row fail every read of its spec (its §5.8).
  - The sweep of that spec stops at `sqlite_row_unreadable` with its checkpoint, and records
    one unreadable item for the spec, with no id. Other surfaces go on, and verify fails the
    surface.
  - The operator restores or removes the row, as the app's own reads already require. RFC 0092
    P2's operator quarantine is the per-row path once it ships.
- **Contention.** A revision or ETag conflict re-reads that one item and retries, up to
  `max_conflict_retries`. Past that, it counts as `contended`, never as rewritten. A later pass
  picks it up.
- **Read-back.** After each batch, the driver re-reads the rewritten items and compares a digest
  of their decrypted encrypted fields with the digest of what it wrote. The digest lives in memory
  only, for the batch. For objects, it compares `head` content type, metadata and tags before and
  after. The comparison runs only when the item's revision or ETag still equals the one the sweep
  wrote. A newer one means a concurrent write or a history merge landed, and the item counts as
  `superseded`, not as a failure. A mismatch at the sweep's own revision is a failure, and the
  pass stops. This is the package's "semantic equivalence".

**The durable driver** (P2, kits):

- **One durable run per migration id.** The rotator's substrate gives lease reclaim and attempt
  fencing. An optional distributed lock keyed by the migration id keeps it single-flight across
  replicas.
- **Checkpoint storage.** The run keeps per-surface checkpoints and counters in a kit-owned
  migration record, CAS-updated after each batch (`crypto_migration_record_spec`, proposal). It
  follows the `job_record_spec` pattern: the framework's collection, the application's table. The
  durable journal therefore does not grow with the row count, and it holds ids and counts only.
- **Progress.** The run reports through the existing progress reporter, so `status` and any UI
  read the job record.
- **Concurrency.** Surfaces run concurrently up to `max_concurrency`, and each surface runs
  sequentially along its keyset (row 18).
- **KMS quota.** KMS calls go through the KMS port's resilience policy. An operator caps them with
  a `RateLimitStrategy` on that port. The driver wraps each item in a patient retry, so a throttled
  call waits; it never falls back.

Cost is dominated by distinct data keys, not rows:

- a field sweep unwraps once per distinct old wrapped key, then seals under the cached active key;
- an object sweep mints one key per object, because streams always have.

A suite change always gets fresh data keys: a data key is cached per suite (RFC 0102 §5.1), so
the first seal under the target suite mints one, and no data key serves two suites.

`plan` estimates both.

**Concurrent app writes** are safe by construction. Every rewrite is conditional, so a newer
write wins, and the item is then already under the issue suite.

### 5.5 Readers before writers

- **Reader generation.** The generation is a monotonically increasing integer naming the
  envelope suites a build can read. It is recorded in each suite descriptor as the generation
  that first reads it (RFC 0100, field proposed here), and exposed as
  `CRYPTO_READER_GENERATION: Final[int]` in `forze.base.crypto` (proposal). It is 1 today, and 2
  in a build with RFC 0104's v2 reader.
- **The gate.** `CryptoDepsModule` gains `min_reader_generation: int = 1` (proposal), the
  operator's statement that every reader of this deployment's data runs at least that generation.
  Wiring refuses:
  - an issue suite whose generation is higher than `min_reader_generation`, with
    `core.crypto.reader_generation_low`;
  - a build whose own generation is below `min_reader_generation`.
- **Evidence.**
  - Where fleets are wired, each replica adds `crypto_reader_generation` to its fleet report.
  - A lifecycle check in `forze_kits`, beside the fleet lifecycle, reports a `CryptoFinding`
    (core cannot import kits):
    - `pass` when every serving member is at or above the minimum;
    - `fail` naming any member below it;
    - `unknown` where no fleet is wired.
  - Under a strict policy, `unknown` refuses (RFC 0100) unless the deployment declares an
    `Exempt(target, reason)` for it. That fits readers no fleet can see: batch workers, the CLI,
    restore tooling, portability import, offline clients.

  RFC 0104 row 20 holds the writer to this gate.
- **The rollback floor.** When a suite of generation *N* is first issued, *N* is recorded as the
  deployment's written reader generation. It is its own monotonic record, `migration:<scope>`, in
  the floor spec of [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md)
  §5.2, never the security epoch and never derived from the app version.
  - *Scope.* `<scope>` names the data whose readers the record guards. This RFC writes one,
    `migration:deployment`, for the `CryptoDepsModule`'s `min_reader_generation`, since the
    issue suite is deployment-wide.
  - *Writer.* A startup step, `crypto.reader_floor`, added with the floor store, writes it
    before the first issue: when the configured issue suite's generation exceeds the stored
    value, it raises the record with a `rev`-checked write. A failed write refuses startup, so
    no request path ever writes it and no build issues a generation the record lacks. Under a
    read-only `floor_file` (RFC 0108 §5.2) the step cannot write, so it refuses startup instead,
    and the operator ships a signed file carrying the new value.
  - RFC 0108's operator-only raise governs `security_epoch` alone. A build or a
  configuration below it refuses at boot. That turns "an old binary fails every v2 read" into one
  clear refusal. It also lets the business rollback to any build that is still reader-capable,
  which the package asks for ("preserve rollback to new reader-capable code only").

### 5.6 Dual read, single write, and cutover

During a migration, RFC 0100's `CryptoPolicy` for AEAD storage lists the old and new suites under
`read` and only the new one under `issue`. The directory names the old key as previous.

- **No duplicates.** Rewrites happen in place: the same row, the same object key. A sweep never
  writes a second copy, so no secret exists in both an old and a new form.
- **Backups.** A backup taken after cutover holds only new-format data. Older backups are listed
  as legacy copies (§5.2) until retention retires them.
- **Cutover is a configuration change, and it follows a passing verify:**
  1. Drop the old suite from `read`, and the old key from the directory.
  2. Wiring is frozen per process, so the change takes effect through a redeploy. That drains
     each replica's active work (fleet `draining`) and starts each process with an empty key cache.
  3. If the old suite must stay readable for restores, it moves to policy's `recovery` set. Only
     operations that declare recovery, behind authorization, may read through it. That is the
     access-controlled quarantine path of the shared model's §6, not a fallback.
  4. The operator raises RFC 0108's epoch, so a rollback of configuration cannot bring the old
     suite back into `issue` or `read`.
- **A legacy read exception** carries an owner and a `legacy allowed until` date. Past that date
  its finding fails.

### 5.7 Verify and the envelope census

**The census** is a context-scoped tally (`observe_envelopes()`, proposal, in core
`integrations/crypto`). While bound, decoders record what each value was:

- one of: a suite id with key namespace, key id and version; legacy plaintext; or null, which is
  not counted;
- grouped by surface.

It hooks where envelopes are already parsed once per batch:

- the field codec's `prepare_decrypt` pre-pass (`codec.py:256–272`);
- the storage adapter's magic dispatch;
- the series codec's open;
- the sealed SQLite gateway's `_open`, which opens each fetched batch of rows
  (`forze_sqlite/adapters/documents.py:192-221`). Each row is one keyring envelope (RFC 0104 §3).

When unbound it costs one context-variable read per batch.

**`verify`** walks every rewrite surface with the sweeps' isolation and checkpointing, writing
nothing, under the census. It passes for a surface only when all of these hold:

- `unreadable == 0` and `contended == 0`;
- no legacy plaintext is counted, unless RFC 0103 declares that dataset legacy;
- the census shows only the target suite, and only the target key for the scope;
- the surface's read path has a census hook. A rewrite surface with none fails, rather than
  passing on an empty census. On a surface where each item is one envelope (objects, series
  rows, sealed SQLite rows), an item read with no observation fails too;
- every item in the id set taken at the start (an ids-only `project_stream(fields=["id"])` scan,
  or the object listing) was read, or is now gone. Items read that are not in that set are
  counted separately as `new`, and the census judges them like the rest.

A deployment passes only when every rewrite surface passes, every expiry surface is past its
horizon, and every "no path" surface has an owned, dated exception. The verdict is that
conjunction. There is no score. A verify against the mock KMS is marked `synthetic` (RFC 0100)
and never satisfies a production requirement.

**Evidence into the inventory.** Each verify emits one `CryptoEvidence` per surface into RFC
0099's inventory:

- component: the spec;
- configured suite;
- the observed suite histogram;
- `observed_at`, and an `expires_at` that sets how long the evidence stands;
- limitations, from RFC 0100's closed codes only: an expiry surface not yet past its horizon
  carries `not_verified`, which caps its finding at `unknown`.

That evidence is what G6's "legacy coverage zero" reads. It carries no key ids (§5.3).

**What verify cannot see.** Data held by readers outside the deployment: archives, exported
files, copies a third party took. `verify` says so in its result text rather than implying them
covered; its evidence speaks for the deployment's own surfaces only.

### 5.8 Compromise mode

A migration started with `reason="compromise"`:

1. Refuses unless the directory's current key differs from the compromised key reference.
2. Refuses until every replica has restarted since the directory stopped resolving the
   compromised key, so no data key cached before the compromise is reused. `Keyring.purge()` is
   per process, so a redeploy is the mechanism. The evidence is the fleet: no member that served
   when the compromise was declared still serves. Where no fleet is wired, the operator attests
   the redeploy for this migration: a `redeploy_attested_at` on the migration's checkpoint, later
   than the compromise declaration, written through the same authorized operation and audited.
   Each compromise migration needs its own; a static `Exempt` cannot stand in, since it never
   expires and would pass every later compromise.
3. Seals every rewritten value under a data key minted after that redeploy. This is already how
   the sweep writes once the cache is empty.
4. Reports, in every result: "stored ciphertext now uses fresh keys; ciphertext and keys captured
   before the migration remain exposed."

**A rewrap is not offered for compromise.**

- It changes the wrapping of a data key, not the key, so it cannot restore secrecy. A rewrap under
  a new KEK leaves every captured wrapped key and ciphertext exactly as useful to whoever holds
  the old KEK.
- As routine KEK retirement, a metadata-only rewrap is demand-gated. It would be an
  adapter-specific capability (Vault's unused `transit_rewrap` is the ready seam), never a third
  method on `KeyManagementPort`. The port's own argument holds: the row or object is rewritten
  either way. It would carry an explicit format contract, and no report would ever call it
  protection.

Re-signing under a compromised signing key is the same mistake in another plane, and RFC 0107
owns it.

### 5.9 Key retention and retirement

**Retiring a key has three steps, and only the first two are forze's:**

1. **Leave the read path.** Drop the previous reference from the directory, after a passing
   deployment-wide verify (§5.7). This is reversible: re-adding it restores reads.
2. **Prove it unneeded.** Run `verify` with the directory lacking the old key:
   - against the live deployment;
   - against an **independent restore**: the most recent backup inside the retention window,
     restored into a separate runtime and verified there.

   The restore proof shows that the new key alone restores that backup. It speaks for no other
   copy, so two more conditions cover the rest:
   - **Every retained backup is accounted for.** The deployment's retention approval lists the
     backups inside the retention window. Each was taken after the passing deployment-wide
     verify of step 1, so its rewrite and expiry surfaces hold only new-key data (§5.6), or it
     was itself restored and verified with the key absent.
   - **No "no path" copy still needs the key.** No owned exception for a "no path" surface
     (§5.2) in the key's scope is still open. Each copy it covers is retired, or its owner
     records that the copy may become unreadable.
3. **Destroy.** An operator action, after step 2 passes in full and the deployment's legal
   approval (shared model §7): at the provider, or through a tenant provisioner's opt-in
   deletion, gated below. No migration or retirement code calls a destroy or schedule-deletion
   API.

**The provisioners' deletion path.** A tenant provisioner with `allow_deletion=True` destroys a
tenant's KEK in `deprovision` (§3). It takes the same proof as step 3:

- `deprovision` destroys a key only when a retirement record for that key passes. The record,
  kept in the kit's migration record, holds all of step 2 for the key's scope:
  - the live verify and the restore verify, both run with the directory lacking the key;
  - the retention approval, accounting for every retained backup;
  - no open "no path" exception.

  The operator carries the restore half and the retention approval over through the same
  authorized operations; what counts as an accepted restore proof is row 20's.
- The provisioner reads the record through a callable it is given at construction
  (`retirement_proof`, proposal), typed in core `contracts/crypto` so that `forze_kms` and
  `forze_vault` import no kit. The kit builds it over its record.
- Without a passing record, `deprovision` leaves the key in place and does not raise: the rest of
  the tenant's teardown in `CompositeTenantProvisioner.deprovision`
  ([`provisioning.py:100-102`](../src/forze/application/contracts/tenancy/provisioning.py)) and
  `deprovision_tenant` (`management.py:249-256`) still runs. It logs one warning naming the
  missing proof and records a pending retirement for the key, which a later `deprovision` or the
  kit's retire step deletes once the record passes. A raise here would fail every offboarding for
  the whole backup retention window and leave the teardown half done.
- `allow_deletion=True` with no `retirement_proof` refuses at construction. That is a behaviour
  change, recorded in the CHANGELOG.
- For an offboarded tenant, the live verify of its scope reads nothing and passes. The restore
  verify fails while a backup inside the retention window still holds the tenant's data, so the
  KEK outlives that data until those backups age out.

Until step 3, the key stays in the provider. Until the retention window of every backup holding
old ciphertext has passed, it stays usable for recovery under §5.6's recovery path.

### 5.10 Alternatives considered

- **A `forze crypto migrate` command in `forze_cli`.** It reads naturally, but `forze_cli` may not
  import `forze_kits`, and a second governance path would bypass the authz and audit that
  `forze ops` already applies (RFC 0077).
- **Checkpoints as durable step memos, one step per batch.** No new spec. But the journal grows
  with the row count (20,000 steps for 10 million rows), and every replay walks it. A record
  updated by CAS keeps the journal small. Row 16 leaves room to revisit if the durable substrate
  gains a continue-as-new.
- **A raw, header-only scan** that reads envelopes without decrypting. It would cost no KMS or
  AEAD work, but needs a new gateway capability on every backend. The census rides reads the
  backends already do, and its KMS cost is per distinct key, not per row.
- **Trusting the sweep's return as proof.** It is what exists today. It misses data errors after
  the first, plaintext the decoder passed through, and items the filter never selected.
- **Filtering to "rows not yet migrated" in the database.** The envelope is opaque to every
  backend. A base64-prefix match on the version byte would work in some and not others. Re-sealing
  an already-migrated row is harmless, and resumable checkpoints remove the waste that matters.

## 6. Tests

Each family names the F4 gate or the F2 checklist item it serves.

- **Interrupted migration** (F2 checklist item 3; F4 DST/lifecycle):
  - a sweep killed after each batch, and between write and checkpoint, resumes without skipping or
    double-counting;
  - a durable run whose worker dies is reclaimed and continues;
  - a second `start` for the same migration id is refused while one runs.
- **Concurrency:**
  - app writes racing the sweep on the same rows: the newer write survives, the item ends under the
    issue suite, and a CAS conflict past the retry budget counts as `contended`;
  - an object replaced twice mid-rewrite counts as `contended`, not `rewritten`.
- **Failure accounting:**
  - stores seeded with a tampered envelope, an unknown suite code, an envelope under an
    unauthorized key and a plaintext value each finish the pass with that item listed under
    `unreadable`, or under plaintext;
  - a KMS outage, and a storage write refused for capacity, each stop the pass, count nothing for
    the failing batch, and resume later;
  - on the mock and on Postgres, Mongo and S3.
- **Verify:**
  - it fails on each conjunct alone: one unreadable item; one plaintext value; one value under the
    old key; one row of the starting id set never read;
  - rows inserted during the pass are counted as `new` and do not fail it;
  - a sealed SQLite spec holding one row under the old key fails, and a rewrite surface with no
    census hook fails;
  - it passes only when all hold;
  - a verify on the mock KMS is marked synthetic.
- **Reader gate** (F4 Downgrade):
  - an issue suite above `min_reader_generation` is refused at wiring;
  - a build below the minimum is refused;
  - a fleet member reporting a lower generation yields `fail`, and no fleet yields `unknown`;
  - a booted build below the recorded rollback floor refuses;
  - `crypto.reader_floor` raises `migration:deployment` before the first v2 issue, and a failed
    write refuses startup with no envelope written.
- **Compromise:**
  - start refuses when the directory still resolves the compromised key, and while a fleet member
    that served at the declaration still serves;
  - after the purge, no rewritten envelope carries a wrapped data key seen before the migration
    (compare the sets of wrapped keys);
  - the report text is asserted.
- **Retirement:** verify with the previous key dropped passes on a migrated store and fails on one
  with a single old envelope.
- **Retirement gate:** a tenant provisioner with `allow_deletion=True` and no passing retirement
  record leaves the key, records a pending retirement and lets the rest of a composite teardown
  run, with one it deletes, and with no `retirement_proof` it refuses at construction. A record
  that leaves a retained backup from before the verify unaccounted for, or that has an open "no
  path" exception in the key's scope, does not pass. All of it runs for AWS, GCP, YC and Vault
  against their doubles.
- **Backup restoration** (F2 checklist): a backup taken before the migration, restored into a
  separate runtime, fails verify with the old key absent and passes with it present; a backup
  taken after cutover restores and verifies with the new key alone.
- **Read-back:** a sabotaged write path that changes a field value fails the pass at that batch;
  a concurrent write that lands between the rewrite and the read-back counts as `superseded`.
- **Coverage and reach** (F2 checklist item 4): the existing encryption coverage and reach suites
  run unchanged, and the series and SQLite suites run their sweeps under the census.
- **Performance** (F2 checklist item 5):
  - throughput and KMS call counts per 10k documents and per 1k objects;
  - storage amplification from v1 to v2;
  - cache residency during a sweep, all in `tests/perf`.

  Fields never touch a KEM (RFC 0106).

## 7. Docs

- **[Encryption §Re-encrypting stored data](../pages/docs/identity-tenancy-enc/encryption.md):**
  plan, execute and verify, the surface classes, what verify proves and cannot see, and
  compromise mode with its honest sentence.
- **A runbook page, `pages/docs/running-in-prod/crypto-migration.md`:** reader rollout and the
  minimum generation, dual read, cutover, the epoch raise, retirement, and the restore proof. It
  covers runbook steps 3, 4 and 6.
- **[Operations CLI](../pages/docs/running-in-prod/operations-cli.md):** the `crypto_migration.*`
  operations.
- **[Encryption matrix](../pages/docs/reference/encryption-matrix.md):** each surface's migration
  class.
- **[Errors](../pages/docs/reference/errors.md):** `core.crypto.reader_generation_low`.
- **`CHANGELOG.md`** per phase.

The docs must not say "rotation protects past data". They must say that a rewrap changes no key.

## 8. Out of scope

- **A SQLite `reencrypt`** for the token key and counters. That is RFC 0092 P2. This RFC reports
  the gap as a finding until it ships.
- **A metadata-only rewrap** (§5.8). It waits for a deployment whose KEK retirement cannot afford
  a rewrite. It would be adapter-specific.
- **A generic `to_update` for every document spec** (row 14). It is derivable only where the
  spec's update DTO covers its encrypted fields.
- **Search-index probes after rewrite.** Sampling a lookup by each searchable field waits for a
  deployment that rotates its deterministic root during a migration. `reencrypt_documents`
  already re-seals searchable fields under the current root.
- **Backup tooling, archive re-encryption and third-party copies.** These are the operator's;
  §5.2 lists them as legacy copies.
- **Per-tenant migration schedules.** RFC 0104 row 22.

## 9. Risks

- **The minimum reader generation is set too early.** An operator raises it before a worker or
  restore image is upgraded. *Mitigation:* fleet evidence where available, refusal of `unknown`
  under strict policy, and a runbook checklist for readers outside fleets. The failure mode is
  closed: reads raise.
- **Verify cost.** A full decrypting pass over a large deployment is not free. *Accepted:* it is
  the evidence that permits retiring a key. Its KMS cost is per distinct key.
- **The read-back doubles reads.** *Accepted* for a data-integrity check during a one-off
  migration. It is a per-run option for an operator who measures and decides otherwise.
- **Expiry horizons depend on configured retention.** A surface whose retention is unbounded or
  unknown never comes clean. *Mitigation:* `plan` reclassifies it as "no path", with an owner.
- **"Verify passed" read as "nothing anywhere needs the old key".** Its result names what it
  cannot see: archives, exports, third-party copies.
- **Compromise mode read as remediation of past exposure.** The result text says it is not.
- **An offboarding that must erase at once** waits for the tenant's backups to age out before
  the provisioner deletes its KEK. *Accepted:* a deployment whose legal process requires earlier
  destruction destroys the key at the provider, outside forze, and owns that decision.

## 10. Unresolved questions

**Maintainer choices** (package §7):

- the migration cutover owner;
- exception expiry;
- the recovery proof's acceptance;
- break-glass authorization for the recovery path (row 20);
- retention and regulatory requirements per deployment (row 21).

**Before P2:**

- the default `max_concurrency` (row 18).

**Free for implementation:**

- the cap on `unreadable_items`;
- the batch size of the read-back;
- the operation DTO shapes.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | **A rewrap does not restore secrecy, and compromise mode requires fresh data keys:** start only after a redeploy has emptied every replica's key cache, refuse a target equal to the compromised key, re-encrypt the payload, and report that earlier captures stay exposed. A rewrap is never offered as a compromise remedy. Shared model invariant 10, carried by RFC 0098. Reversing it would let a report claim protection that does not exist. |
| 2 | `LOCKED` | **Unknown, unreadable and undeclared-plaintext items are failures, never successes.** Each is listed by id and error code, and a pass with any of them fails verify. Infrastructure errors stop the pass and count as nothing. Verify results decide whether a key may be retired, which is irreversible. |
| 3 | `LOCKED` | **Readers before writers.** An issue suite above `min_reader_generation` is refused at wiring, and once a generation is written, a rollback below it is refused. RFC 0104 row 20 depends on it. |
| 4 | `LOCKED` | **Key destruction needs a passing live verify, a passing verify on an independent restore with the old key absent, the deployment's retention approval accounting for every retained backup, no open "no path" exception for the key, and an explicit operator action.** No migration or retirement code calls a destroy API. The tenant provisioners' opt-in deletion, forze's one destroy path, runs only on a passing retirement record for that key (row 23). Destruction cannot be undone. |
| 5 | `ASSUMED` | **Three verbs: `plan` (no data read), `execute` (resumable sweeps) and `verify` (census pass).** A verify before execute is the survey. **Amended by row 30.** |
| 6 | `ASSUMED` | **Core extends `maintenance.py`; the kit composes.** `reencrypt_documents` and `reencrypt_objects` gain keyword-only `after`/`after_key`, `isolate_unreadable` and `max_conflict_retries`, with today's defaults. `ReencryptReport` gains `contended`, `unreadable`, `unreadable_items`, `superseded` and `last`, defaulted. No port changes. **Amended by rows 24, 25, 31 and 32.** |
| 7 | `ASSUMED` | **The migration surfaces as kit operations served by `forze ops`, HTTP and MCP** (`build_crypto_migration_registry`, proposal), behind required authorization. No new `forze_cli` command, because `forze_cli` may not import `forze_kits` and a second path would bypass governance. |
| 8 | `ASSUMED` | **Every surface is classed as rewrite, expiry or no path.** A "no path" surface is a failing finding with an owner, never a silent gap. Expiry surfaces report their horizon from configured retention, and unbounded retention is reclassified "no path". |
| 9 | `ASSUMED` | **Unreadable items are isolated by re-reading a failing batch one item at a time, then continuing past them.** No new gateway capability. Sealed SQLite cannot list ids without opening every row, so an unreadable row there stops that spec's sweep and fails its verify, until RFC 0092 P2's quarantine. |
| 10 | `ASSUMED` | **Each batch is read back and compared against an in-memory digest of the written encrypted fields** (objects: `head` content type, metadata and tags), only while the item's revision or ETag is still the one the sweep wrote. A newer one counts as `superseded`. A mismatch at the sweep's own revision stops the pass. The digest is never persisted. **Amended by rows 25 and 26.** |
| 11 | `ASSUMED` | **The envelope census is context-scoped and hooks batch pre-passes** (codec `prepare_decrypt`, storage dispatch, series open, sealed SQLite `_open`). A rewrite surface with no hook fails verify. It costs one context-variable read per batch when unbound. **Amended by row 37.** |
| 12 | `ASSUMED` | **Verify passes only as a conjunction:** no unreadable item, no contended item, no undeclared plaintext, only the target suite and key in the census, a census hook on the surface's read path, and every item of the id set taken at the start read or gone, with items inserted meanwhile counted separately as `new`. Mock runs are synthetic. Each run emits `CryptoEvidence` per surface into RFC 0099's inventory, without key ids. **Amended by rows 30 and 33.** |
| 13 | `ASSUMED` | **KMS quotas are enforced by the KMS port's resilience policy (`RateLimitStrategy`), with a patient retry around each item.** Throttling waits and never falls back. |
| 14 | `OPEN` | **A generic `to_update` per document spec,** derived from its encrypted field set and update DTO. Settled when RFC 0099's inventory exposes both and every framework spec's update DTO is checked to cover its encrypted fields. Until then the app supplies `to_update` per spec, as today. |
| 15 | `ASSUMED` | **Dual read and single write through RFC 0100's policy sets:** old and new under `read`, new alone under `issue`. Rewrites are in place, so no secret has two forms. After cutover, the old suite moves to `recovery`, readable only by recovery operations behind authorization. |
| 16 | `ASSUMED` | **Checkpoints and counters live in a kit-owned migration record updated by CAS** (`crypto_migration_record_spec`, proposal; app's table, framework's collection). The durable run supplies the lease, fencing and resume, and its journal holds ids and counts only. |
| 17 | `ASSUMED` | **The rollback floor (the written reader generation) is its own monotonic record, `migration:<scope>`, in RFC 0108's floor spec, never the security epoch.** Settled in RFC 0108 §5.2. It is written by the `crypto.reader_floor` startup step before the first issue under a new reader generation, scoped `migration:deployment`, and a failed write refuses startup; RFC 0108's operator-only raise (its row 4) governs `security_epoch` alone. It never derives from the app version. |
| 18 | `OPEN` | **The default `max_concurrency` across surfaces.** Within a surface, work is sequential along the keyset. Settled by the perf run in §6 against a rate-limited KMS. |
| 19 | `ASSUMED` | **The reader generation is an integer recorded per suite descriptor and exposed as `CRYPTO_READER_GENERATION`.** Fleet members report it. Readers outside fleets are covered by an `Exempt` with a reason, never assumed. |
| 20 | `OPEN` | **Cutover ownership, exception expiry, acceptance of the recovery proof and break-glass authorization for the `recovery` path** (package §7). Maintainer and deployment choices, to be fixed before any production default changes. |
| 21 | `OPEN` | **Retention and regulatory windows that bound key retention.** These are per deployment (package §7). This RFC supplies the evidence, and the deployment sets the windows. |
| 22 | `ASSUMED` | **A metadata-only rewrap is demand-gated and adapter-specific,** never a `KeyManagementPort` method (the port's own reasoning), and never reported as protection. |
| 23 | `ASSUMED` | **A tenant provisioner deletes a KEK only on a passing retirement record for that key:** step 2's live and restore verifies, retention approval and "no path" check for its scope, recorded in the kit's migration record and read through a `retirement_proof` callable typed in core. Without one, `deprovision` leaves the key, records a pending retirement and lets the rest of the teardown run; `allow_deletion=True` with no `retirement_proof` refuses at construction, a behaviour change. The provisioners are forze's one destroy path, so row 4's proof applies to them. |
| 24 | `ASSUMED` | **The sweeps take keyword-only `on_batch`, awaited with the run's report after each batch.** A script stores its `last`; P2's driver stores it in the migration record. Amends row 6. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1100 (Unit 81). |
| 25 | `ASSUMED` | **The read-back is the core sweeps' keyword-only `read_back=False`.** Per item, it compares the values the update DTO set, as stored and as read; the write it checks is never merged onto a newer revision. The kit turns it on. Amends rows 6 and 10. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1102 (Unit 81). |
| 26 | `ASSUMED` | **An object read-back compares the head before and after the rewrite.** With no ETag from the overwrite, any difference stops the pass and only a deletion counts as `superseded`, until the storage command port returns the written ETag. Amends row 10. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1103 (Unit 81). |
| 27 | `ASSUMED` | **A data error is a `validation` error under `core.crypto.`, a local backend's `master_key_unknown`, or `sqlite_row_unreadable`.** A cloud backend's missing key stops the pass until its adapter reports it with a code of its own. Amends §5.4's data errors, which named a KMS `not_found`. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1104 (Unit 81). |
| 28 | `ASSUMED` | **`unreadable_items` lists every item and `unreadable` is its length.** Bounding the list waits for P2's migration record, which can page it. Amends §5.4's report sketch, which capped the list. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1105 (Unit 81). |
| 29 | `ASSUMED` | **The census keys an envelope by suite, key id and key version.** The key namespace joins when a v2 header carries one. Amends §5.7. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1107 (Unit 81). |
| 30 | `ASSUMED` | **Verify is `verify_documents` and `verify_objects`, naming a collection of suites and a `KeyRef`.** In P1 it is one read-only pass, not resumable, and its report names the failing checks. The inventory evidence is P2. Amends rows 5 and 12. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1108 (Unit 81). |
| 31 | `ASSUMED` | **Sealed SQLite documents are a "no path" surface until RFC 0092 P2's `reencrypt`.** A sweep counts an update that leaves the revision unchanged as `unchanged`, never `rewritten`, on every backend; verify reports such rows off target. Amends §3, §5.2's surface table and row 6. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1110 and D-1112 (Unit 81). |
| 32 | `ASSUMED` | **Past `max_conflict_retries` an item counts as `contended` when `isolate` is set; otherwise the conflict stops the pass, as before.** `isolate` also sets aside items that do not open. The kit always isolates. Amends row 6, which names `isolate_unreadable`. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1101 and D-1113 (Unit 81). |
| 33 | `ASSUMED` | **An object replaced while verify reads it is read once more from a fresh head; replaced again, it is listed as unread, and verify goes on.** Verify writes nothing, so it has no `contended` count. Amends row 12. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1117 and D-1122 (Unit 81). |
| 34 | `ASSUMED` | **A series verify waits for a read-all-rows path on the series admin port.** Until then an operator runs `reencrypt` twice under `observe_envelopes()` and reads the second census, which cannot show a quarantined row. No report history shows one either: each report counts only the rows its own pass moved, and `append` compacts without returning its report. A series is not shown clear of quarantined rows until the admin port can list its quarantine. Amends §5.7, whose verify walks every rewrite surface. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1109, D-1118 and D-1122 (Unit 81). |
| 35 | `ASSUMED` | **Object enumeration is to page after the last key it returned, so a concurrent delete cannot move a live key past the listing.** That needs a storage query port that pages after a key. Until then the listing pages by offset and is stable only while nothing deletes under the prefix, so a sweep or verify run meanwhile can miss a live object. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1119 (Unit 81). |
| 36 | `ASSUMED` | **The census is to read a whole envelope's header without copying its body.** That needs a header-only parse in `forze.base.crypto` that the census and the keyring share. Until then a read under a census copies each whole-envelope object's body once. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1120 (Unit 81). |
| 37 | `ASSUMED` | **The census counts where each decoder opens a value:** the async field pre-pass per batch, the sync field decode and the series codec per row, storage per object. A cursor page's look-ahead row is decoded with none bound. Sealed SQLite classifies each row a read opens, in a map that read alone holds, and counts those it returns. A bound census keeps a sync decode inline. Unbound, each hook costs one context-variable read. Amends row 11. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1106, D-1115 and D-1121 (Unit 81). |

## 12. Phasing

- **P1, core, execution-ready after RFC 0104 P1:**
  - the resumable sweep options;
  - outcome accounting and item isolation;
  - the read-back;
  - the census;
  - a library `verify`;
  - the tests in §6 that need no kit.

  These are usable from scripts at once, and are release A compatible.
- **P2, kit:**
  - `build_crypto_migration_registry` with `plan`, `start`, `status` and `verify`;
  - the durable driver, the migration record and the progress reporting;
  - the retirement record, the core `retirement_proof` type and its gate in the AWS, GCP, YC and
    Vault tenant provisioners (a behaviour change, row 23);
  - the inventory evidence, once RFC 0099 ships;
  - the runbook page.
- **P3, with RFC 0104 P2 and RFC 0108:**
  - `min_reader_generation` and the wiring refusal;
  - the fleet report and the finding;
  - the rollback floor, as RFC 0108's `migration:<scope>` record;
  - the compromise-mode refusals.

  This is what lets a deployment turn on v2 writes (release C).
- **Demand-gated:**
  - a metadata-only rewrap (row 22);
  - a generic `to_update` (row 14);
  - search probes;
  - the SQLite token-key path, which arrives with RFC 0092 P2.
