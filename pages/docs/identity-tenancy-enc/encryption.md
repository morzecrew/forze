---
title: Encryption
icon: lucide/lock
summary: Envelope encryption with your own keys — applied per field, per object, or end-to-end across the outbox, and refused below a declared floor
---

Forze encrypts data with **envelope encryption**: a key backend you control (a
KMS) holds the key-encryption key (the *KEK*), and the framework only ever asks
it to wrap and unwrap short-lived data keys (*DEKs*). The KEK never leaves the
backend, so the same model covers managed keys and full *bring-your-own-key*
(BYOK) — the difference is only which backend, and whose tenant, the key belongs
to.

The result is the same shape you already know from
[multi-tenancy](multi-tenancy.md): a cross-cutting concern declared on the spec,
applied by adapters without a line in your handlers, and **fail-closed** — a
field marked for encryption that finds no key wired refuses to persist as
plaintext rather than degrading silently.

## The envelope

![A key backend wraps a data key; the AEAD encrypts the value with it; the wrapped key and ciphertext travel together as a self-describing envelope](../_diagrams/light/crypto-envelope.svg#only-light){ data-src="../_diagrams/light/crypto-envelope.svg#only-light" }
![A key backend wraps a data key; the AEAD encrypts the value with it; the wrapped key and ciphertext travel together as a self-describing envelope](../_diagrams/dark/crypto-envelope.svg#only-dark){ data-src="../_diagrams/dark/crypto-envelope.svg#only-dark" }

Each value is sealed into a self-describing `EncryptedEnvelope` — the wrapped
DEK, the AEAD ciphertext, and the algorithm metadata travel together, so a
reader needs only the key backend to open it, never an out-of-band scheme. The
`Keyring` generates a DEK, has the backend wrap it, and **caches and reuses** it
within its `DataKeyBudget`, by default up to 2^20 seals per DEK with no TTL — one KMS
round-trip amortized over many values. The budget bounds sealing and opening apart:
`encrypt_max_uses`, `encrypt_max_bytes` and `encrypt_ttl` retire an active DEK, and the
next seal takes a fresh one; a single value longer than `encrypt_max_bytes` is refused
with `core.crypto.value_over_budget`. Under a byte bound, the `warm` before each write
also readies the next DEK once the current one has sealed anything, so a write whose
values together fit one DEK never fails at the rotation; the backend is asked for each
DEK a write or more early. A stream takes a DEK of its own, and
`stream_max_chunks` refuses one at the chunk past it with the same code. `decrypt_ttl`
bounds how long an unwrapped DEK, and each scope's resolved key, stays cached. Pass it as `CryptoDepsModule(budget=DataKeyBudget(...))`.
`max_dek_messages` and `dek_ttl_seconds` remain as shorthands, and either one set to
anything but its default beside `budget` is refused.

A cached key answers only to what it was resolved under. Sealing reuses a key for
the same key id and version, so a directory that repoints the version takes effect
at the next seal. A synchronous seal cannot read the directory, so it takes the
repoint at the next `warm`, which the field codec runs before each write; once a
read has seen the new key, a synchronous seal before that `warm` raises
`cipher_not_warm` rather than seal under the old one. Opening reuses an unwrapped
key only for calls in the same scope: a tenant, or, with no tenant, the deployment,
which opens only the key the directory resolves for no tenant and its previous key.
The keyring remembers each scope's current key for at most the budget's `decrypt_ttl`,
so a key the directory stops naming may still open until that TTL runs out, or
until `purge()` or `revoke()`; a newer directory answer or the cache's size bound can
end it sooner. `keyring.purge()` drops every cached key and lets work in
flight finish with its key; `keyring.revoke()` drops them too
and stops in-flight streams and decrypt snapshots at their next chunk or open with
`core.crypto.key_revoked`. Both act on this process only, and both drop references
rather than erase memory.

Every ciphertext is bound to **associated data** (AAD): at minimum the tenant
and the field name (plus the spec name for document fields), so an envelope lifted from one tenant or column cannot be
replayed into another. The cipher is AEAD (AES-256-GCM by default, ChaCha20-
Poly1305 optional) — tampering fails the open, it doesn't return garbage.

### Reading more than one AEAD

An envelope names its construction by magic, version and suite. Version 1 carries an AEAD
label mapped through a closed table; version 2 carries a `u16` suite code (frozen:
`fzev2/…` and `fzec2/…`, both reader generation 2). `parse_envelope` returns a
`ParsedEnvelope` naming the suite; any unknown code, unknown v1 label, or code from another
encoding is refused with `core.crypto.unknown_suite`. The full byte layout, suites, AAD
framing and bounds are in [Envelope format](../reference/envelope-format.md).

Which suites a keyring opens and writes depends on its policy:

- **No policy:** a reader opens only the v1 suites of the AEAD it is wired with; a value under
  another AEAD raises `core.crypto.algorithm_mismatch`, and a v2 value is refused too (no
  policy reads v2).
- **A policy** (`CryptoDepsModule(required_crypto=…)`, or `policy=` on a `Keyring` or an
  `EnvelopeCipher`): when it names AEAD-storage suites, its read set applies to every suite,
  including the wired AEAD's own. A deployment migrating between AEADs or from v1 to v2 reads
  every suite in the set while old values remain; a suite outside it is refused with
  `core.crypto.policy_denied` before any key check or KMS call. A policy without `suites`, such
  as `COMPATIBLE`, reads every catalogued envelope suite.
- **A policy that names no AEAD-storage suites** (for example one that only lists `jws/*` or
  `x25519mlkem768` suites for tokens or transport) does not govern envelope read or issue: the
  keyring keeps the wired AEAD's v1 default for both, so other components reach their own policy
  checks. Row 29 applies to every policy that names AEAD-storage suites.
- **Issue set:** a policy with `suites` names exactly one AEAD-storage suite per framing for
  writing; wiring refuses an empty or ambiguous set (`core.crypto.policy_declaration`) and an
  issue suite outside the read set (`core.crypto.policy_denied`, row 29). Without a policy (or
  with a policy whose `suites` is `None`) the keyring issues the wired AEAD's v1 pair, byte for
  byte as before. A v2 issue suite is refused while `min_reader_generation` is below its
  reader generation (`core.crypto.reader_generation_low`); raise `min_reader_generation=2` only
  when every reader of the deployment's data is generation 2. v1 stays the default. A process
  with `floor_record=True` whose runtime catalogues the `security_floor` spec also records the
  written generation in the `migration:deployment` floor record at startup
  (`crypto.reader_floor`) and refuses to boot below the stored value
  (`core.crypto.reader_generation_below_floor`); without the catalogued spec the floor startup
  step does not run ([security floor](../running-in-prod/security-floor.md)). Fleet evidence is
  covered in the
  [crypto migration runbook](../running-in-prod/crypto-migration.md#reader-rollout-and-the-minimum-generation).

Version 2 authenticates every header byte, together with the length-framed caller AAD: a
tampered header, key id, nonce, chunk size or frame flag fails the open. The header is
tamper-evident, not hidden — key ids stay readable, as in v1. Streams derive each frame's
nonce from a per-stream nonce and the frame index under a fresh data key per stream, which the
writer asserts; frames carry no nonce. v1 streams keep their per-frame random nonce.

The v2 header's `key_ns` (provider namespace) is derived by the writer from the key backend's
`KEY_WRAP` evidence implementation — for example `aws-kms`, `forze_mock` or `forze_kms.local`,
which is coarser than the `aws-kms:<region>` or `local:<fingerprint>` examples in
[Envelope format](../reference/envelope-format.md); the `KeyManagementPort` exposes no finer
provider string. Override it with `Keyring(key_namespace=…)` or
`CryptoDepsModule(key_namespace=…)` when a deployment wants its own namespace. It never carries
a tenant or record id.

An AEAD of your own, whose name the table does not know, is refused. Building a keyring or an
`EnvelopeCipher` over it, or calling a `CryptoDepsModule` wired with it, raises `configuration`
(`core.crypto.aead_uncatalogued`). Wire `AesGcmAead` or `ChaCha20Poly1305Aead` instead, or
propose the construction upstream. No reader opens the values such an AEAD sealed, so re-seal
them under a framework AEAD before you upgrade.

## Wiring the keyring

`CryptoDepsModule` composes the whole stack from a key backend and a directory
that maps a tenant to its KEK reference:

```python
from forze.application.execution import CryptoDepsModule
from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze_vault.adapters import VaultTransitKeyManagement

CryptoDepsModule(
    kms=VaultTransitKeyManagement(client=vault),  # mount lives on the client config
    directory=StaticKeyDirectory(KeyRef(key_id="app-kek")),  # one KEK for the deployment
)
```

That registers the key manager, the AEAD, the directory, and the composed
`Keyring` under their dep keys. Integrations that opt into encryption resolve the
keyring from here — they never construct one. Swap `kms` for any backend that
holds your KEK: [Vault Transit](../integrations/vault.md), AWS, Google Cloud,
and Yandex Cloud [KMS](../integrations/kms.md), or — for self-hosted
deployments with no cloud and no Vault —
[`LocalKeyManagement`](../integrations/kms.md#self-hosted-keys-no-cloud), which
wraps data keys under operator-provided master keys in process. For per-tenant
keys, swap the directory (see [Per-tenant keys](#per-tenant-keys-byok) below).

!!! warning "`MockKeyManagement` is dev/test only"

    The in-memory `MockKeyManagement` from `forze_mock` derives keys locally —
    it is for tests and local runs, never production. It exists so the encryption
    paths exercise end-to-end without a real KMS; it protects nothing. Because its
    key derivation is pure computation (`SyncKeyManagementPort`), the mock adapters
    run the full field-encryption path — declared fields are sealed in `MockState`
    and every read decrypts, with the real `Keyring` enforcing the same key-ownership
    policy as production. That makes the mock's *policy* conformant; it does not make
    a mock-backed deployment secure. A [production posture](../running-in-prod/production-posture.md)
    refuses a boot that wires it, named `crypto:synthetic:crypto.kms.mock`, and refuses the mock
    module's `MockDeterministicFieldCipher` for searchable fields, named
    `crypto:synthetic:crypto.deterministic`, unless `CryptoDepsModule(deterministic_root=...)`
    replaces it.

## Where data gets encrypted

Each surface opts in independently, declaring its own coverage. You encrypt only
what needs it — at a glance:

| Surface | What's sealed | Coverage | Reach |
|---------|---------------|----------|-------|
| Document fields (+ search, analytics, graph — one shared policy) | the marked fields | per-field — `encrypted` (randomized) · `searchable` (deterministic) | at rest |
| Object storage | the object bytes | whole object | client-side — the backend only ever stores the envelope |
| Outbox · direct queue / stream / pub-sub | the message payload | whole payload | `at_rest` (relay decrypts) or `end_to_end` (consumer decrypts) |
| Idempotency result | the cached return value | whole result | at rest |

Not encrypted: the **inbox** (dedup state) and the general **cache** (except a
search route's result snapshots and a field-encrypting document's cached body, both sealed
automatically). Durable runs, steps and events, Temporal payloads, rotating credentials,
TOTP secrets and SQLite stores are sealed too. The full surface — reach,
searchability, AAD binding, per-tenant keys, and the fail-closed code per surface
— is the [encryption reference](../reference/encryption-matrix.md). The rest of this
page is the per-surface detail.

### Document fields

A document spec names the fields to seal. Tiers run weakest to strongest —
`none` < `field` < `envelope` — and a spec derives its tier from what it marks:

```python
DocumentSpec(
    name="patients",
    read=Patient,
    encryption=FieldEncryption(
        encrypted=frozenset({"ssn", "diagnosis"}),
        searchable=frozenset({"email"}),   # deterministic — see below
        binds_record_id=True,              # bind the row id into the AAD
    ),
)
```

A single `FieldEncryption` policy declares the whole shape, and the `SearchSpec`
over the same table shares the *same* object — so the two can't drift.
`encrypted` fields are randomized AEAD ciphertext; `searchable` fields use a
deterministic cipher so equality queries still match. Setting `binds_record_id=True`
folds the record's `id` into the AAD of every randomized field, so a ciphertext
can't be copied between rows — it applies only to randomized fields, never
searchable ones (whose ciphertext must stay record-independent to compare).

By default the read path **tolerates plaintext** in a sealed field, so you can
enable encryption on a live table and backfill without downtime. The one value it
never takes as plaintext is a searchable value shaped like its ciphertext — base64
of at least 17 bytes, not hex digits alone — that fails to authenticate: that is
ciphertext under another root, tenant or field, and the read raises. Rewrite
legacy plaintext of that shape before upgrading (or before marking the field
`searchable`). The tolerance is also a fail-open hole once the backfill is done —
a ciphertext swapped for chosen plaintext would be accepted. Set `reject_plaintext=True` on the policy
after backfill: a non-ciphertext (or unauthentic searchable) value in a sealed
field then raises `core.crypto.plaintext_rejected` on read, and id-bound
ciphertext stops accepting the legacy pre-binding fallback. To close the same hole on every
encrypting surface at once, see [Turning tolerance off](#turning-tolerance-off).

!!! warning "Marking a field requires a wired keyring"

    A spec that marks any field for encryption but finds no `KeyringDepKey` (or
    no deterministic cipher, when it declares searchable fields) raises at
    factory time rather than writing plaintext. The check is fail-closed by
    design.

The **same** `FieldEncryption` policy carries across planes. Point a `SearchSpec`,
an `AnalyticsSpec`, or a graph node/edge kind at it and those surfaces seal the
same fields on write and decrypt them out of every read path — search results,
warehouse rows (offset / cursor / chunked / projections), and graph
get / neighbors / walk / shortest-path. Encrypted fields stay **confidential**:
they're never content-searchable, aggregatable, or matchable in a graph predicate
(that's physics, not a limit) — so encrypt what you store-and-return but never
query by, and use `searchable` (deterministic) fields for the equality lookups you
do need.
One caveat when sharing a policy: `binds_record_id` needs a stable per-record id. The document plane,
search and key-addressed graph kinds take it from each row. An `AnalyticsSpec` accepts it only with
`sealed_by` (below), because the rows it ingests have no id. An endpoint-identity graph edge
and procedure params reject it. Leave it off the policy you share with those, or give them
their own.

A document's ciphertext is also bound to the **document spec's name**, so it can't be
moved between aggregates. A search or analytics spec that reads the document's table in
place — Postgres or Mongo search, a warehouse query over that table — names that document
with `sealed_by`, and its read codec binds the same name:

```python
PATIENT_FIELDS = FieldEncryption(encrypted=frozenset({"ssn"}))

DocumentSpec(name="patients", read=Patient, encryption=PATIENT_FIELDS)
AnalyticsSpec(
    name="patient_report",
    read=Report,
    queries=...,
    encryption=PATIENT_FIELDS,
    sealed_by="patients",
)
```

Without `sealed_by`, those reads fail with `core.crypto.aead_auth_failed`: a ciphertext
is never opened under another name. When the policy sets `binds_record_id`, each ciphertext is
also bound to its row's id, so the read must return the document's `id` column as `id`. A read
that leaves it out, such as an analytics query that doesn't select `id`, fails with
`core.crypto.record_id_required`: an id-bound value is never opened without its id. Data a plane seals itself keeps the plane's own label,
so an external index (Meilisearch), the kit's index sync, outbox sync and rebuild, and an
`AnalyticsSpec` with `ingest` refuse `sealed_by`. A `HubSearchSpec`'s `sealed_by` governs
every hub row it decodes: a member's `sealed_by` must be unset or equal to the hub's, and
any other is refused when the spec is built. Each federated member names its own. Graph
and procedure params read no document table, so they have no `sealed_by`.

The downstream caches inherit it: when a search route encrypts, its result-snapshot
runs (the frozen models kept for stable re-pagination) are sealed at rest too, so the
snapshot store never re-exposes what the document sealed — automatic, no extra config.

### Object storage

Object bytes encrypt per route with a single flag — the stored object is the
envelope, decrypted transparently on read:

```python
S3StorageConfig(bucket="uploads", encrypt=True)
```

The flag covers streaming too: `upload_stream` seals the object chunk by chunk
in bounded memory, and `download_range` on such an object decrypts only the
chunks the range covers. A chunk holds at most 64 MiB (`chunk_size` defaults to
1 MiB), and a read refuses an object whose header declares more with
`core.crypto.chunked_bad_chunk_size`. To read an object written with a larger
chunk, raise `max_chunk_size` on `CryptoDepsModule` (or the `Keyring`) to cover
it. An object uploaded whole is a single sealed blob, so it
cannot be sliced — read it back whole, via `download` or `download_stream`.

### Outbox and inbox

The transactional outbox chooses **how far** ciphertext travels, via
`OutboxEncryptionTier` on the spec — `none` < `at_rest` < `end_to_end`:

| Tier | Encrypted where | Decrypted by |
|------|-----------------|--------------|
| `none` | nowhere | — |
| `at_rest` | the outbox row | the relay, before publishing |
| `end_to_end` | row **and** broker payload | the consumer, before the handler |

```python
OutboxSpec(name="events", codec=codec, encryption="end_to_end")
```

At `at_rest` the payload is ciphertext in your database and plaintext on the
wire; at `end_to_end` it stays sealed through the broker and is opened only by
the consumer after dedup — the message broker never sees plaintext. The payload
AAD is reconstructable from the envelope headers (tenant and event id), so any
transport carries it: queue, stream, or pub/sub, across every messaging
backend. Legacy plaintext rows written before a tier was raised still relay, until you
[turn tolerance off](#turning-tolerance-off).

### Idempotency result cache

The idempotency store replays an operation's full **result** for a duplicate
request, so a Forze-owned store (Redis/Postgres) holds that return value at rest.
Seal it with one flag — the result is sealed on commit and opened on replay
(metadata stays plaintext), bound to `(tenant, op:key)`:

```python
IdempotencySpec(name="orders", encrypt_result=True)
```

## Searchable fields and rotation

Deterministic (searchable) fields need a stable root secret, set on the crypto
module — the same plaintext always seals to the same ciphertext, which is what
lets equality queries hit:

```python
CryptoDepsModule(
    kms=...,
    directory=...,
    deterministic_root=load_secret("search-root"),          # >= 32 bytes
    deterministic_previous_root=load_secret("search-root-prev"),  # rotation only
)
```

Rotating the root is a two-phase overlap: set `deterministic_previous_root` to
the old value, and reads match values written under *either* root while new
writes use the current one. Run `reencrypt_documents` to re-index every
searchable value under the new root, then drop the previous one.

!!! note "Searchable fields trade secrecy for queryability"

    Deterministic encryption leaks equality — identical plaintexts are visible as
    identical ciphertexts. Mark a field `searchable` only when you must query it
    by exact value; otherwise leave it randomized in `FieldEncryption.encrypted`.

## Re-encrypting stored data

Routine KEK rotation needs no sweep: envelopes are self-describing, so a value
sealed under an older key version still decrypts. You re-encrypt for a different
reason — to retire key material after a suspected compromise, or as the re-index
step of a searchable-key rotation.

There is one sweep per **persistent** surface:

```python
from forze.application.integrations.crypto import reencrypt_documents, reencrypt_objects

await reencrypt_documents(docs_q, docs_c, to_update=lambda d: CustomerUpdate(email=d.email))
await reencrypt_objects(blobs_q, blobs_c)
```

Each streams the data through and writes it back; the read→write round-trip re-seals
it under a fresh data key. `reencrypt_objects` rewrites every object **in place** — an
object's associated data binds it to its key, so it is never copied to a new one — and
holds only one chunk in memory, however large the object. Both tolerate churn: an object
or row deleted by normal traffic before the sweep reaches it has nothing left to
re-encrypt, so it is skipped rather than aborting the pass — each sweep returns a
`ReencryptReport` whose `rewritten` and `skipped_missing` counts keep the two outcomes
apart.

The object sweep and `verify_objects` list a route's keys first, page by page, and the
storage port pages only by offset. An object deleted from an earlier page while the listing
runs moves every later key back one place, so the next page can start past a live one,
which neither then reads nor reports. Run them while nothing deletes under the prefix, or
run the verify again.

Nothing else needs a sweep. Outbox rows drain as they relay, and idempotency results and
search snapshots expire on their TTL.

### The migration kit: plan, execute, verify

The kit in `forze_kits.aggregates.crypto_migration` puts three governed verbs around those
primitives. `build_crypto_migration_registry` serves `crypto_migration.plan`,
`.start`, `.status` and `.verify` through `forze ops`, HTTP and MCP behind required
authorization:

- **Plan** reads no stored value. It classifies every surface as `rewrite`, `expiry` or
  `no path`, counts rows or objects, reports expiry horizons from configured retention, and
  turns every `no path` surface into a failing finding with an owner. Unbounded retention is
  reclassified `no path`.
- **Execute** runs the sweeps resumably through a durable run: checkpoints and counters are
  updated by CAS in the kit-owned migration record (`crypto_migration_record_spec`), the
  durable run supplies lease, fencing and resume, `on_batch` checkpoints each batch,
  `read_back` is on, and unopenable or contended items are isolated. Surfaces run
  concurrently up to the settled `max_concurrency` (4), while each surface walks its keyset
  sequentially. KMS throttling is retried with patient backoff under the KMS port's
  `RateLimitStrategy`; it never falls back.
- **Verify** is `verify_documents` / `verify_objects` under the envelope census, passing only
  as the conjunction documented below. Each run emits `CryptoEvidence` per rewrite surface
  into RFC 0099's inventory without key ids. Verify before execute is the survey.

Compromise mode refuses a target equal to the compromised key and refuses until a redeploy
has emptied every replica's key cache; it re-encrypts payloads with fresh data keys and
states that earlier captures stay exposed. A rewrap changes no key and is never a compromise
remedy.

A tenant provisioner with `allow_deletion=True` destroys a KEK only on a passing retirement
record read through the core lifecycle-capable `RetirementProof` object; a plain callable
is refused at construction when `allow_deletion=True`. The core `RetirementRecord` and
`retirement_gate_passes` require a passing live verify, a passing independent restore verify
with the old key absent, retention approval accounting every retained backup, no open
`no path` exception and an explicit operator action. `deprovision` reads the provider key
instance and calls the proof with `key_instance`, `provider_created_at` and `present`, so
a proof that only accepts `key_ref` fails at runtime. Without a passing record, `deprovision`
leaves the key, records a pending retirement and lets teardown continue. Provisioning
with `allow_deletion=True` requires the proof's `before_provision` fence and refuses a
supplied proof without it before creating anything; with deletion off, provisioning
does not consult the proof. Vault and GCP destroy only the approved provider key
instance: a version rotated in after approval is refused or left intact. The [crypto migration
runbook](../running-in-prod/crypto-migration.md) covers the procedure.

### Stopping and resuming a sweep

A sweep walks its surface in one fixed order, documents by id and objects by key, so a
run can stop anywhere and the next one can start where it stopped. Store the report
`on_batch` hands you after each batch, and pass its `last` to the next run:

```python
async def checkpoint(report: ReencryptReport) -> None:
    await save_checkpoint("customers", report)

stored = await load_checkpoint("customers")  # the last report saved, or None

await reencrypt_documents(
    docs_q,
    docs_c,
    to_update=lambda d: CustomerUpdate(email=d.email),
    after=stored.last if stored else None,
    on_batch=checkpoint,
    isolate=True,
)
```

| Option | Default | Effect |
| --- | --- | --- |
| `after` (documents), `after_key` (objects) | `None` | start past this id or key: the `last` of a stored report |
| `on_batch` | `None` | awaited with the run's report so far after each batch: the rows one stream chunk returns (`chunk_size`, which the store clamps to its stream bounds, at least 10 rows), or `page_size` objects |
| `isolate` | `False` | go on past an item that does not open, or still conflicts after `max_conflict_retries`, instead of stopping the pass |
| `max_conflict_retries` | `0` documents, `1` objects | re-read and retry an item a concurrent write changed |
| `read_back` | `False` | read each rewritten item back and compare it with what was read |

A run stopped after its writes and before its checkpoint redoes that batch when it
resumes; rewriting an item twice is harmless. A report counts one run only, so add a
stored report's counts to those of the run that resumed from it.

| Report field | Counts |
| --- | --- |
| `rewritten` | items written back |
| `skipped_missing` | items deleted, or no longer matching `filters`, before the sweep reached them |
| `contended` | items still changing after every retry; only with `isolate`, else the conflict stops the pass |
| `unreadable_items` | items that did not open, each with its id and error code (`unreadable` is their number) |
| `superseded` | items rewritten, then changed by another writer before the read-back |
| `unchanged` | documents whose update came back at the revision read: the store wrote nothing, so nothing was re-encrypted |
| `last` | the last id or key the run passed |

Only an item that does not open is ever listed: a failed tag, a malformed envelope, an
unknown suite, a key id the keyring does not serve. A failure of the key backend, the store
or the network stops the pass with its last checkpoint intact, and the item it was on counts
as neither rewritten nor unreadable. Fix the cause and resume. A cloud key backend reports a
key it does not have as `configuration`, which a sweep cannot tell from a disabled key, so
that stops the pass too.

With `read_back`, a document is written only at the revision the sweep read, never merged
onto a newer one; a newer revision is a conflict like any other. It is retried up to
`max_conflict_retries` times, which is none by default for documents, then counted as
`contended` under `isolate` or stops the pass. A stored value that differs
from the one read stops the pass with `core.crypto.readback_mismatch`, naming the item in
its details. An object's read-back compares its content type, metadata and tags. The
overwrite reports no ETag, so an object replaced between the sweep's write and its
read-back also stops the pass.

Every read of a sealed SQLite spec except one by id opens every row of the spec. A row
there that does not open therefore stops that spec's sweep, listed as one unreadable item
with no id. A sweep does not re-seal SQLite rows either: an update that changes nothing
writes nothing there, so the sweep reports those rows as `unchanged`, never `rewritten`
(see [SQLite](../integrations/sqlite.md)).

### Verifying a surface

A rewritten row is not proof that the surface moved. `verify_documents` and
`verify_objects` read every item of one surface once and report whether everything they
opened is under the suites and the key you name:

```python
from forze.application.contracts.crypto import KeyRef
from forze.application.integrations.crypto import verify_documents
from forze.base.crypto import v1_suite

report = await verify_documents(
    docs_q,
    suites={v1_suite("AES-256-GCM", chunked=False).id},
    key=KeyRef(key_id="customers-2027"),
)

if not report.passed:
    raise SystemExit(f"customers: {report.failures}")
```

The report passes only when no check in `failures` failed:

| Failure | When |
| --- | --- |
| `unreadable` | an item did not open (`unreadable_items` lists them) |
| `plaintext` | a sealed field held a plaintext value, or an object was stored in the clear (`plaintext_items` lists each item by id, with `core.crypto.plaintext_rejected`) |
| `off_target` | an envelope names another suite, key id, or key version (when `key` names a version) |
| `unread` | an item present before the pass and after it was never read, or an object replaced again while it was read a second time (`unread` lists the ids) |
| `unobserved` | an object was read but nothing reported what it held |
| `no_census_hook` | items were read but the surface reports nothing it opens: an unencrypted spec, or a store with no cipher |

A verify that reads nothing passes, as one over an offboarded tenant's scope does: nothing on
the surface is under any key. It cannot show whether the surface reports to the census, so
`no_census_hook` is judged only once an item is read.

Rows deleted while it runs count in `gone`, and rows created while it runs count in `new`
when the walk reaches them; neither fails it. A row that leaves `filters` before the walk
reads it still exists, so it counts in `unread`. Its promise covers the rows present when it
starts: a row created behind the walk's position is not read, and a row changed after the
walk read it is judged as it was read. So a writer still sealing under the old key while a
verify runs can leave rows under that key that the report does not show: move every writer
to the new key before the verify that closes a migration.
`synthetic` is set when the key backend's evidence is synthetic, or the searchable fields'
cipher's is, as the mock's are: a pass there says nothing about a real backend. A verify is
not resumable; run it again from the start.

It reads through the same census any code can open: inside `observe_envelopes()`, every
sealed field value and SQLite row a read returns, and every object and series row it opens,
is counted by surface, suite, key id and key version, and every plaintext value by surface,
with the id of each document holding one in `plaintext_ids`.

```python
from forze.application.integrations.crypto import observe_envelopes

with observe_envelopes() as census:
    await ctx.series.admin(spec).reencrypt()

print(census.envelopes, census.plaintext)
```

A searchable value names no suite or key, so a verify says nothing about the key it was
indexed under; it counts only a searchable value left in plaintext. There is no verify for a
series; wrap its `reencrypt` in
`observe_envelopes()` as above. A row that does not open is moved into the store's
quarantine, and no later pass reads it, so a clean census does not show it. Reports cannot
show it either: each `quarantined` count covers only the rows its own pass moved, and the
compaction `append` runs after storing a round returns no report. No call lists the
quarantine. Each row moved logs a warning, `Series row does not open; moved into the
quarantine`, with the series, tier, second and error code, so search the logs for it since
the series began before taking a series as migrated.

## Turning tolerance off

Every encrypting surface reads a value that is not ciphertext as legacy plaintext, so
encryption can be switched on over data that is already stored. Once that data is sealed, the
tolerance is a hole: a ciphertext replaced by chosen plaintext reads as data. One declaration
on `CryptoDepsModule` closes it on every surface:

```python
from datetime import UTC, datetime

from forze.application.contracts.crypto import LegacyPlaintext, PlaintextAcceptance
from forze.application.execution import CryptoDepsModule

CryptoDepsModule(
    kms=kms,
    directory=directory,
    plaintext=PlaintextAcceptance(
        default="reject",
        allow=(
            LegacyPlaintext(
                source="outbox:orders",
                until=datetime(2027, 3, 1, tzinfo=UTC),
                owner="payments team",
                reason="rows staged before the route sealed",
            ),
        ),
    ),
)
```

Under `default="tolerate"`, which is the default, a value that is not ciphertext passes, is
counted in `forze.crypto.legacy_reads`, and the first one of each source logs one warning naming
the source. Under `"reject"` it raises `validation` `core.crypto.plaintext_rejected`, unless an
allowance names the source. Ciphertext a surface recognizes is never governed here: it is
opened or refused in every mode, and a failure to open it, a key backend that is down included,
never returns the stored value.

Each surface is one **source**, named from what it already declares:

| Source | Surface | A refusal |
| --- | --- | --- |
| `fields:<spec>` | sealed fields of a document, search, analytics, graph or procedure spec | raises |
| `storage:<spec>` | object storage | raises |
| `outbox:<spec>` | the outbox relay | the row is poison and never publishes |
| `queue:<spec>`, `stream:<spec>` | the framework's consumers of an `end_to_end` route | the message takes the consumer's poison path; the handler never sees it |
| `pubsub:<spec>` | a pub-sub subscriber you write | pass `accept=plaintext_gate(ctx.deps, "pubsub:<spec>")` to `decrypt_consumed_payload` |
| `cache:<document spec>` | the document cache | a miss: the document is read from its store |
| `snapshot:<search spec>` | search result snapshots | a miss: the page is recomputed |
| `idempotency:<spec>` | idempotency results | raises |
| `durable:run`, `durable:step` | the durable run store and step journal | raises |
| `rotating_credential:store` | the rotating credential store | raises |

The module registers the declaration, as in force at boot, under `PlaintextAcceptanceDepKey`.
A decoder of your own resolves its source's gate with `plaintext_gate(ctx.deps, "<plane>:<name>")`
and calls its `admit()` on a value it recognizes as not ciphertext. With no declaration
registered, every source tolerates.

Temporal payloads always tolerate a value that is not ciphertext; the
declaration does not govern them. Sealed series and sealed
SQLite are strict already, so no allowance names them.

The declaration combines with a field policy's own `reject_plaintext`, and the stricter wins:
`reject_plaintext=True` keeps its fields strict under a tolerant deployment, and an allowance
never loosens it.

### Allowances

An allowance keeps one source tolerant under `reject` until its `until`, which must be
timezone-aware. It needs an `owner` and a `reason`. A source that does not read
`<plane>:<name>`, a name with surrounding whitespace, a naive `until` or a source named twice
refuses at construction. A spec whose name carries such whitespace is still matched by the
allowance for its name without it.

The date is checked when the process boots. An allowance whose `until` has passed is not
honored and is reported as the startup finding `crypto:plaintext:<source>: legacy plaintext
allowance lapsed`: a [production posture](../running-in-prod/production-posture.md) refuses to
boot on it, and no `Exempt` accepts it, so the allowance is where the date moves. Outside
production it is a warning. `Deps` built before the date and booted after it report it too, and
keep the allowance. A running process keeps the allowances it booted with. An allowance
that names no encrypting source, or names series or SQLite, is a finding too, whether
`CryptoDepsModule` is passed to `build_runtime` as a module or as the `Deps` it builds.

A stored value never proves its own age: a timestamp beside it is as writable as the value. So
the allowance is configuration the deployment owns, and a source whose legacy data cannot be
told apart from new data stays allowed until that data is gone.

Sources, and so warnings and findings, are logged as written. A spec named after a tenant puts
that tenant in the logs: rename it first. The counters carry only the plane, such as `outbox`.

### Draining legacy data

| Surface | How legacy data goes away | A fitting `until` |
| --- | --- | --- |
| Fields, object storage | `reencrypt_documents` / `reencrypt_objects`, run while the source still tolerates | after [a verify](#verifying-a-surface) reports no `plaintext` |
| Outbox, queues, streams | messages written before encryption are consumed or expire; or traffic moves to a new queue or topic, which needs no allowance | the oldest such message's retention |
| Document cache, snapshots | they expire: `CacheSpec.ttl` (300 s by default), `SearchResultSnapshotSpec.ttl` (5 minutes) | the time encryption was enabled, plus the longest TTL |
| Idempotency results | they expire: `IdempotencySpec.ttl` (24 h by default) | the time encryption was enabled, plus the TTL |
| Durable runs and steps | runs finish, or are purged past retention (`purge_finished`) | the retention window |
| Rotating credentials | the next write seals a grant: a rotation on use, or a `put`. An idle grant is never rewritten | once `due_for_refresh`, looking back to when every writer sealed, lists no live grant in any tenant; `CredentialSweeper` refreshes what it lists. Never a rotation period alone |

A sweep reads through the decoder it rewrites for, so it must finish **before** its source
moves to `reject`, or it refuses the rows it came to rewrite. `forze.crypto.legacy_reads` no
longer rising for a plane, and a clean verify for a surface, say it is time.

## Declaring a minimum

As with tenant isolation, coverage can be **prescriptive**. Set
`required_encryption` on a deps module and wiring refuses to assemble any surface
whose derived tier is weaker — a fail-closed floor checked once, at startup,
never per request:

```python
PostgresDepsModule(
    client=...,
    required_encryption="field",  # every document route must seal something
)
```

A spec that forgot to mark a field, or a storage route left in the clear, fails
to wire instead of quietly persisting plaintext. Leave it unset (the default)
and nothing is enforced — coverage stays opt-in per spec.

### Coverage, reach and assurance

Three declarations constrain encryption, and none stands in for another:

| Axis | Asks | Declared by | Checked |
|------|------|-------------|---------|
| Coverage | how much of a stored value is sealed: `none`, `field` or `envelope` | `required_encryption` on each integration's deps module | per route, at wiring |
| Reach | who can unwrap a message payload: `none`, `at_rest` or `end_to_end` | `required_reach` on `CryptoDepsModule` | per outbox and transport route, at resolve |
| Assurance | which constructions, key custody and evidence each crypto purpose meets | `required_crypto` on `CryptoDepsModule` | once, when the deps registry freezes |

Coverage and reach are ordered floors. Assurance is not: a requirement on 256-bit keys and one
on key custody are not comparable, so a policy is a set of independent requirements met only
when every one is. Its findings, report and enforce modes, and the refusals it adds are in
[Production posture → Crypto assurance](../running-in-prod/production-posture.md#crypto-assurance).

## Per-tenant keys (BYOK)

Stronger isolation gives each tenant its own KEK, so one tenant's data is
unreadable with another's key — and a tenant can supply or revoke their own.
Swap the static directory for a per-tenant one:

```python
from forze.application.contracts.crypto import TenantTemplateKeyDirectory

directory = TenantTemplateKeyDirectory(
    template="tenant/{tenant_id}/kek",
    default_key_id="shared-kek",  # used when no tenant is bound
)

CryptoDepsModule(kms=VaultTransitKeyManagement(client=vault), directory=directory)
```

The KEK itself is provisioned per tenant through the same
[`TenantProvisionerPort`](multi-tenancy.md#provisioning-per-tenant-infrastructure)
seam onboarding uses for schemas and buckets. `forze_vault` ships
`VaultTransitTenantProvisioner`, which resolves the tenant through that same
directory and creates its Transit key on onboarding (teardown opt-in via
`allow_deletion`, since deleting a KEK is irreversible data loss):

```python
from forze_vault.adapters import VaultTransitTenantProvisioner

TenancyDepsModule(
    tenant_management={"main"},
    authz_route="main",  # detach revokes the roles held in the tenant
    tenant_provisioner=VaultTransitTenantProvisioner(
        client=vault, directory=directory  # same directory the keyring resolves with
    ),
)
```

Compose it with other provisioners (a schema, a bucket, a key) via
`CompositeTenantProvisioner` so onboarding a tenant readies every backend at
once.

The [cloud KMS backends](../integrations/kms.md) ship the same seam —
`AwsKmsTenantProvisioner`, `GcpKmsTenantProvisioner`, and
`YcKmsTenantProvisioner` — so a tenant's KEK is created on onboarding there too.
Yandex Cloud mints its key ids, so it pairs with `YcKmsKeyDirectory` (which looks
a tenant's key up by name) instead of a template directory.

### Replacing a key

Rotating a key *version* needs nothing: the key id does not change, so envelopes written
before the rotation keep decrypting. Replacing the **key itself** is different — the
keyring refuses an envelope whose key id is not the one the directory resolves for that
tenant (the same guard that stops one tenant's key unwrapping another's), so swapping a
live tenant's `key_id` outright would strand everything under the old key: it could not
even be read back in order to migrate it.

Name the outgoing key as the **previous** one instead. Reads then accept both while writes
go only to the new key, so a sweep can move the data across:

```python
directory = TenantTemplateKeyDirectory(
    template="tenant/{tenant_id}/kek-v2",           # new writes land here
    previous_template="tenant/{tenant_id}/kek-v1",  # ...and old reads still work
    default_key_id="shared-kek",
)
```

Run the [sweeps](#re-encrypting-stored-data) and a [verify](#verifying-a-surface) that
passes while the old key is still readable, then drop `previous_template`. Dropping it is
reversible and destroying the key is not, so verify again without it: on the live data, and
on the most recent backup inside the retention window, restored into a separate runtime.
That restore speaks for no other copy. The old key is free to destroy only once every backup
inside the retention window is accounted for: each was taken after the verify that passed
before the drop, or was itself restored and verified without the key. Older backups need the
old key until retention retires them.

The overlap widens the accepted set to exactly that tenant's current and previous key — a
third key is still refused, each tenant's overlap resolves separately, and dropping it
restores the guard.

`StaticKeyDirectory(previous_key_ref=…)` does the same for a single-key deployment. A
store-backed directory — one BYOK customer replacing their own key — implements
`KeyDirectoryWithPrevious` directly.

With the self-hosted `LocalKeyManagement` there is a second half to the overlap: the
outgoing master key must also **stay in the adapter's key map** until the sweep is done —
the directory widens what reads *accept*, but the map is what can actually *unwrap*.
Dropping it early fails closed with an error saying exactly that. See
[Self-hosted keys](../integrations/kms.md#self-hosted-keys-no-cloud) for the full
procedure.

## Post-quantum primitives

Forze implements no primitive itself. ML-KEM (FIPS 203) and ML-DSA (FIPS 204) come from
`cryptography`, built on OpenSSL, and nothing here is a claim of FIPS validation. What
forze adds is a typed surface for ML-DSA signatures and a check of what the installed build
actually runs.

`MlDsaSigningKey` and `MlDsaVerifyingKey` cover ML-DSA-44, 65 and 87:

```python
from forze.base.crypto.mldsa import MlDsaSigningKey

key = MlDsaSigningKey.generate("ml-dsa-65")
signature = key.sign(b"payload", context=b"orders/v1")
key.verifying_key().verify(signature, b"payload", context=b"orders/v1")
seed = key.seed()  # 32 bytes, the only private export: seal it before you store it
```

- Every length is checked before the backend sees it. Any verification failure, a wrong length
  included, is `authentication`/`core.crypto.signature_invalid`.
- Signing a message, signing with a context and signing an external mu are separate methods:
  `sign_mu` takes the 64 bytes from the verifying key's `mu_hasher()`, which reads the message
  in parts. The context defaults to empty, as JOSE requires, and is at most 255 bytes.
- `generate()` draws its seed through the secret-entropy seam. A signing key shows no key bytes
  in its `repr` and refuses to be pickled, so it never crosses `run_cpu(isolated=True)`.
- Signing is hedged: two signatures of one message differ. The keys are synchronous; offload
  them through [`run_cpu`](../recipes/offload-cpu-work.md) where a profile shows the need.

Forze offers no raw ML-KEM API (nothing returns a shared secret), no HashML-DSA or
deterministic signing, and no SLH-DSA in the core.

### Checking the backend

A version is not a capability: a `cryptography` built against an OpenSSL older than 3.5
refuses these operations. `native_self_test()` runs real operations, once per process: key
generation checked against a NIST ACVP known answer, a round trip, a tamper check and, for
ML-DSA, a signature over an external mu. It reports each primitive:

| Status | Meaning |
|--------|---------|
| `passed` | every check gave the expected answer |
| `unsupported` | the build lacks the primitive or refuses to run it |
| `failed` | the build runs the primitive and gets a check wrong |

```python
from forze.base.crypto.selftest import ensure_native, native_self_test

report = native_self_test()
print(report.cryptography_version, report.openssl_version, dict(report.results))
ensure_native("ml-dsa-65")  # raises unless ml-dsa-65 passed
```

The typed keys call `ensure_native()` when they are built and raise
`configuration`/`core.crypto.native_unsupported` on anything but `passed`, naming the primitive
and both versions. Nothing runs at import, so a deployment that never builds a post-quantum
key never pays for the checks. The self-test is a smoke test of the installed backend, not a
validation of it.

## Observability

The keyring exports the same pull-based metrics as the rest of the engine. Pass
your keyrings to `instrument_crypto` by label —
`instrument_crypto({"default": keyring}, meter=meter)` — to see DEK generation,
unwrap calls, cache hits, and cold misses, the signal for whether the keyring's
`DataKeyBudget` is sized right for your traffic. See
[Observability](../running-in-prod/observability.md) for the meter setup.
