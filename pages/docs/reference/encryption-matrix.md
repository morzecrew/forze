---
title: Encryption matrix
icon: lucide/lock
summary: Every encryptable surface — coverage, reach, searchability, AAD binding, per-tenant keys, purpose, strength, suite and leakage, and the fail-closed code
---

The narrative is in [Encryption](../identity-tenancy-enc/encryption.md); this is the
exhaustive surface. Forze uses envelope encryption — a KMS-held KEK wraps short-lived
DEKs; every ciphertext is an `EncryptedEnvelope` bound to associated data (AAD), which
includes the tenant wherever the surface has one. Searchable fields and cursor tokens are the
exceptions; [Constructions](#constructions) names the primitive behind each surface. Coverage is **opt-in per spec**, except on
the [stores that seal by default](#sealed-by-default), and **fail-closed**: a surface that
marks something for encryption but finds no keyring refuses to persist plaintext.

## Field-level surfaces (one shared policy)

A single `FieldEncryption` policy — `encrypted` (randomized AEAD) and `searchable`
(deterministic, equality-only) field sets, plus `binds_record_id` and
`reject_plaintext` — is declared once on the document spec and **carried to search,
analytics, graph, and procedure params** by pointing their spec at the same policy, so
the planes can't drift. Document ciphertext is also bound to the document spec's name: a
search or analytics spec that reads the document's table in place sets `sealed_by` to that
name (otherwise `core.crypto.aead_auth_failed`). An external index and ingested warehouse
rows keep their own label, so Meilisearch, index sync and rebuild, and an `AnalyticsSpec`
with `ingest` refuse it. A hub's `sealed_by` governs its rows; a member's must be unset or
equal to it.
Graph (its own Neo4j store) and procedure params (sealed before the SQL) read no document
table.

| Surface | Backends | `searchable` | `binds_record_id` | Fail-closed code | Purpose | Primitive and strength | Evidence | Acceptance |
|---------|----------|--------------|-------------------|------------------|---------|------------------------|----------|------------|
| Document fields | Postgres, Mongo, Firestore, mock | yes | yes (randomized fields only) | `<backend>.document.encryption_wiring` (`postgres`, `mongo`, `firestore`, `mock`) | `aead_storage`; `deterministic` for `searchable` | [envelope AEAD](#constructions); [field SIV](#constructions) for `searchable` | configured | `fields:<spec>` |
| Search | Postgres, Mongo, Meilisearch, mock | yes (rewrites equality filters) | inherited | `core.search.encryption_wiring` | `aead_storage`; `deterministic` for `searchable` | [envelope AEAD](#constructions); [field SIV](#constructions) for `searchable` | configured | `fields:<spec>` |
| Analytics / warehouse | Postgres, ClickHouse, BigQuery, DuckDB, mock | yes (equality only) | with `sealed_by` only — each query returns the document's `id`; **rejected** otherwise (ingested rows have no id) | `core.analytics.encryption_wiring` | `aead_storage`; `deterministic` for `searchable` | [envelope AEAD](#constructions); [field SIV](#constructions) for `searchable` | configured | `fields:<spec>` |
| Graph | Neo4j, mock | yes | nodes + key-addressed edges; **rejected** for endpoint-identity edges | `core.graph.encryption_wiring` | `aead_storage`; `deterministic` for `searchable` | [envelope AEAD](#constructions); [field SIV](#constructions) for `searchable` | configured | `fields:<spec>` |
| Procedure params | Postgres, mock | yes | **rejected** — params have no stable id | `core.procedures.encryption_wiring` | `aead_storage`; `deterministic` for `searchable` | [envelope AEAD](#constructions); [field SIV](#constructions) for `searchable` | configured | `fields:<spec>` |

- **Reach:** at rest. Fields are sealed on write and decrypted out of *every* read path
  — search results, warehouse offset/cursor/chunked/projection reads, graph
  get/neighbors/walk/shortest-path. A search route's result snapshots (kept for stable
  re-pagination) are sealed at rest too, automatically.
- **Confidential by physics:** an `encrypted` (randomized) field is never
  content-searchable, aggregatable, or matchable in a predicate. Use `searchable`
  (deterministic) for equality lookups — it trades secrecy for queryability (identical
  plaintexts share a ciphertext), so mark a field `searchable` only when you must query
  it by exact value. Declaring a sealed field (either set) as an indexed
  `SearchSpec.fields` member is refused at spec construction — the index would hold
  ciphertext, so every content search over it would silently match nothing.
- **`searchable` needs a stable root** (`deterministic_root` on the crypto module);
  rotate with `deterministic_previous_root` overlap + `reencrypt_documents`.
- **Migration tolerance:** every encrypting surface reads a value that is not ciphertext as
  legacy plaintext by default (zero-downtime backfill), and counts it. Ciphertext it
  recognizes is opened or refused, never passed through; on fields, that includes a searchable
  value shaped like its ciphertext that fails to authenticate. The **Acceptance** column names
  each surface's source: set `CryptoDepsModule(plaintext=PlaintextAcceptance(default="reject"))`
  once the backfill is done, and a value that is not ciphertext raises
  `core.crypto.plaintext_rejected` on every source no dated allowance names. On fields,
  `reject_plaintext=True` on the policy does the same for every plane sharing it, whatever the
  deployment declares. See
  [Encryption → Turning tolerance off](../identity-tenancy-enc/encryption.md#turning-tolerance-off).

## Whole-payload & object surfaces

| Surface | Coverage | Reach | Backends | Purpose | Primitive and strength | Evidence | Acceptance |
|---------|----------|-------|----------|---------|------------------------|----------|------------|
| Object storage | whole object or chunked stream (`encrypt=True`) | client-side — backend stores only the envelope | S3, GCS, local directory, mock | `aead_storage` | [envelope AEAD](#constructions), whole or [chunked](#constructions) | configured | `storage:<spec>` |
| Outbox | whole payload (`OutboxEncryptionTier`) | `none` / `at_rest` (relay decrypts before publish) / `end_to_end` (consumer decrypts after dedup) | Postgres / Mongo store → any transport | `aead_storage` | [envelope AEAD](#constructions) | configured | `outbox:<spec>` at the relay; the consumer's source after it |
| Direct queue / stream / pub-sub | whole payload | `none` / `end_to_end` only (no store, so no `at_rest`) | SQS, RabbitMQ, Redis, Kafka, Inngest | `aead_storage` | [envelope AEAD](#constructions) | configured | `queue:<spec>`, `stream:<spec>` at the framework's consumers; `pubsub:<spec>` is your subscriber's to pass |
| Idempotency result | whole cached result (`encrypt_result=True`) | at rest (sealed on commit, opened on replay; metadata stays plaintext) | Redis, Postgres | `aead_storage` | [envelope AEAD](#constructions) | configured | `idempotency:<spec>` |
| Document cache | the cached body of a document whose spec field-encrypts, automatically | at rest in the cache (the early-refresh metadata stays plaintext; the in-process L1 holds live objects) | Postgres, Mongo, Firestore when a keyring is wired; SQLite always | `aead_storage` | [envelope AEAD](#constructions) | configured | `cache:<document spec>`; a refusal is a miss |
| Durable runs and steps | run input and output (`encrypt=True` on the run config), step results (`encrypt=True` on the step config) | at rest | Postgres, Mongo | `aead_storage` | [envelope AEAD](#constructions) | configured | `durable:run`, `durable:step` |
| Durable events | whole event payload (`DurableFunctionEventSpec(encrypt=True)`); the `_forze` context envelope stays plaintext | sender to handler — Inngest sees only the sealed payload | Inngest | `aead_storage` | [envelope AEAD](#constructions) | configured | not governed: the function cannot tell whether its event's spec seals |
| Temporal payloads | every workflow and activity payload — inputs, outputs, signals, queries (`TemporalConfig(encrypt_payloads=True)`) | client-side — sealed on the wire and in Temporal's datastore | Temporal | `aead_storage` | [envelope AEAD](#constructions) | configured | always tolerates; not governed by the declaration |
| [Portable archives](../running-in-prod/portability.md) | every data file and blob of an export (`export_archive(..., sealer=...)`) | at rest — one data key per archive, wrapped by the KMS; the manifest stays plaintext | local directory | `aead_storage` | [chunked envelope AEAD](#constructions) | configured | none: the manifest says whether the archive is sealed |
| [Cursor tokens](../identity-tenancy-enc/cursor-tokens.md) | the keyset cursor payload (`cursor_token_cipher=CursorTokenCipher(secret=...)`) | client-held — the token is opaque to the client | every keyset-paginated backend | `aead_storage` | [cursor cipher](#constructions) | configured | none: a token that does not open is refused |

- **Object storage caveat:** multipart / presigned uploads are **blocked** when a route
  encrypts — the client would write bytes the app never sees, landing as plaintext. A
  `StorageSpec(direct_transfer=True)` is refused when it resolves on such a route, so
  `check_wiring` catches the stored-file kit's direct operations up front. Use
  a single-shot `upload()` or `upload_stream()` (seals chunk-by-chunk in bounded
  memory). Ranged reads decrypt stream-uploaded objects; whole-payload envelopes
  can't be sliced and must be read back whole.
- **Outbox ↔ direct messaging:** both bind the payload AAD to `(tenant, event/message
  id)` reconstructable from envelope headers, and share a payload domain — so an
  `end_to_end` message decrypts identically whether it was relayed from the outbox or
  published directly, across every transport. Legacy plaintext rows still relay while
  `outbox:<spec>` tolerates them; under `reject` such a row is poison and never publishes.
- **Idempotency AAD:** `(tenant, op:key)` with a length-prefixed id so `(op, key)`
  boundaries can't collide.
- **Document cache:** sealed under the document's tenant and id, by the keyring the document
  uses, so a field-encrypting document is not re-exposed in the cache. Legacy plaintext
  entries still read while `cache:<document spec>` tolerates them; refused, an entry is a miss,
  and the document is read from its store and cached sealed. Search result snapshots
  (`snapshot:<search spec>`) answer a refusal the same way.
- **Durable AAD and wiring:** run payloads bind `(tenant, run:slot)` and step results
  `(tenant, run:step)`; Inngest events bind `(tenant)` only, since an event carries no
  reliable id. Temporal binds a constant domain and no tenant, because the worker decodes
  with no ambient context, through the keyring's counted `decrypt_unscoped`; with
  per-tenant keys, the key recorded in the envelope keeps tenants apart. Each refuses to run without a keyring — `core.configuration` for the run
  and step stores, `core.durable.encryption_wiring` for Inngest,
  `core.temporal.encryption_wiring` for Temporal — and passes a payload it did not seal
  through unchanged while its source tolerates it. Temporal always does.

## Sealed by default

These stores seal without being asked: they hold credentials, or are an app's own embedded
files. Turning sealing off, where it can be turned off at all, takes an explicit statement.

| Surface | Sealed | Off switch | AAD | Fail-closed code | Backends | Purpose | Primitive and strength | Evidence |
|---------|--------|------------|-----|------------------|----------|---------|------------------------|----------|
| Rotating credentials | the credential `payload`; `expires_at` stays readable | `encrypt=False` with `acknowledge_plaintext=True` | `(tenant, ref)` | `core.configuration` | Postgres, Mongo, mock | `aead_storage` | [envelope AEAD](#constructions) | configured |
| TOTP secrets | each enrolled secret | `TotpConfig(acknowledge_plaintext=True)` | the principal, no tenant — enrolment and login run under different tenants | `totp_keyring_missing` | the authn module's credential documents | `aead_storage` | [envelope AEAD](#constructions) | configured |
| SQLite documents and counters | every row, and every cached document body | none | `(file, kind, spec, record)`, no tenant — the rows are deployment-wide | `core.crypto.payload_cipher_missing` | SQLite | `aead_storage`; `deterministic` and `mac` for row refs | [envelope AEAD](#constructions); [SQLite refs](#constructions) | configured |
| Series | every row (`encryption="at_rest"`, the default) | `SeriesSpec(encryption="none")`, refused under a `required_reach` floor | `(series, tier, instant)`, no tenant | `core.crypto.payload_cipher_missing` | SQLite, mock | `aead_storage` | [envelope AEAD](#constructions) | configured |

- **Rotating credentials** need no migration to turn sealing on: an unsealed payload reads
  while `rotating_credential:store` tolerates it, and is sealed on its next write.
- **SQLite and series** are strict by construction: no allowance names them.
- **TOTP, SQLite and series** never pass plaintext through: a sealed TOTP adapter refuses a
  plain row, a SQLite row that does not open is refused and left untouched, and a series
  file that does not open is set aside whole.

## Constructions

Each **Primitive and strength** cell above names one of these. **Evidence** reads `configured`
everywhere: it records what the code builds when you configure the surface, not something
observed at runtime.

| Construction | Purpose | Primitive and strength | Suite | Leakage |
|--------------|---------|------------------------|-------|---------|
| Envelope AEAD | `aead_storage` | AES-256-GCM by default, or ChaCha20-Poly1305 (`CryptoDepsModule(aead=...)`). A 32-byte data key from the KMS backend, a fresh 96-bit random nonce per seal, a 128-bit tag. AES-GCM seals only under a 32-byte key, and still opens values written under a 16- or 24-byte key. | `fzev1/aes-256-gcm` or `fzev1/chacha20-poly1305` | length |
| Chunked envelope AEAD | `aead_storage` | The envelope AEAD per chunk, each chunk bound to its index and to whether it is the last, so reordering and truncation fail to open. | `fzec1/aes-256-gcm` or `fzec1/chacha20-poly1305` | length |
| Envelope AEAD v2 | `aead_storage` | The same AEAD under an authenticated fixed-order header; every header byte is bound with the length-framed caller AAD. A fresh 96-bit nonce per value. | `fzev2/aes-256-gcm` or `fzev2/chacha20-poly1305` | length |
| Chunked envelope AEAD v2 | `aead_storage` | The v2 header bound into every frame's AAD, fixed-length non-final frames with a derived nonce (`stream_nonce ⊕ index`) under a fresh data key per stream, one final frame carrying its plaintext length. Ranged reads open only covering frames plus the terminator. | `fzec2/aes-256-gcm` or `fzec2/chacha20-poly1305` | length |
| Field SIV | `deterministic` | AES-256-SIV under a 64-byte key per tenant and field, derived by HKDF-SHA256 from a `deterministic_root` of at least 32 bytes. | `fzsiv1/aes-256-siv` | equality, length |
| SQLite refs | `deterministic`, `mac` | A row's id is sealed by AES-SIV and a counter's key is an HMAC-SHA256, both under a 32-byte key the file keeps sealed by the keyring. With a 32-byte key, AES-SIV is AES-128-SIV. | none | equality |
| Cursor cipher | `aead_storage`, `kdf` | The envelope AEAD (AES-256-GCM by default) under a 32-byte key derived by HKDF-SHA256 from the static `secret` (at least 32 bytes), with a fixed salt and a label naming the AEAD's algorithm. No KMS is involved. A version 1 token, read only while `accept_v1` is on, is opened under the earlier key, SHA-256 of the secret and a fixed label. | none | length |
| Key wrap | `key_wrap` | The data key is wrapped by the backend's KEK. AWS KMS, Google Cloud KMS, Yandex Cloud KMS and Vault Transit hold the KEK themselves. `LocalKeyManagement` wraps with AES-256-GCM under an HKDF-SHA256 subkey of a 32-byte master key, with a fresh 32-byte salt per wrap. | `kms/local-v2` for `LocalKeyManagement`; none for a remote backend, whose KEK algorithm is the provider's | none |

**Suite** is the catalogued id a construction reports as
[crypto evidence](../running-in-prod/production-posture.md#crypto-assurance); `none` means the
construction has no catalogued suite. **Leakage** is what the
output reveals by construction. Searchable fields reveal which values are equal. A scope that must
not reveal that forbids searchable encryption with a requirement on the `deterministic` purpose
that permits no suite:

```python
CryptoRequirement(
    id="no-equality-leak",
    purpose=CryptoPurpose.DETERMINISTIC,
    permitted_suites=frozenset(),
)
```

- **Server-side encryption** is the storage backend's own, set per route — `S3StorageConfig.sse`
  (SSE-S3 or SSE-KMS) or `GCSStorageConfig.kms_key_name` (CMEK). Forze passes the setting to
  the backend and runs no cipher for it, so it has no construction here and does not count
  toward `required_encryption`. It combines with client-side `encrypt=True`.

## Wire formats and provider context

| Surface | Wire format | Versions readable | Notes |
|---------|-------------|-------------------|-------|
| Document fields, search, analytics, graph, procedure params, outbox, direct transport, idempotency results, caches, durable runs/steps/events, Temporal payloads | `FZEv` whole-value envelope | v1 and v2 | v2 is read and can be issued per policy; v1 stays the default issue format |
| Object storage | `FZEv` for `upload()`; `FZEc` chunked stream for `upload_stream()` / `overwrite_stream()` | v1 and v2 | ranged reads support streamed v1 and v2 objects; a whole envelope cannot be sliced |
| Sealed SQLite documents and counters | own row/file format (its token key and counters are sealed through the keyring) | inner envelope v1 and v2 | the outer row format stays the store's own |
| Sealed series | own file format (rows sealed through the keyring) | inner envelope v1 and v2 | the outer file/row format stays the series store's own |
| Portable archives | `FZEc` frames under a per-archive key | v1 only | RFC 0113 decides whether a future archive format adopts `fzec2` frames |
| Cursor tokens | the cursor cipher, not an envelope | — | see [Cursor cipher](#constructions) |

Provider-side context binding is the `wrap` header byte: `0` is provider default and is what
every KMS adapter emits today; `1` reserves the opt-in context sub-protocol ([Envelope
format](envelope-format.md)), not yet shipped for AWS, GCP, YC, Vault or local keys. Until then
provider-side encryption context is not bound; the caller AAD, header bytes and the
confused-deputy key-id check bind scope and key.

## Not encrypted

| Surface | State | Note |
|---------|-------|------|
| Inbox | dedup records (id + tenant) stored plaintext | dedup keys on the id, not the payload; works across encrypted and plaintext messages |
| General cache | plaintext | the `CachePort` / L1 cache have no encryption flag; the **document cache** of a field-encrypting spec, **idempotency results** and **search result-snapshots** are sealed (above) |

## Keys & enforcement

- **Per-tenant keys (BYOK):** swap `StaticKeyDirectory` for `TenantTemplateKeyDirectory`
  (`template="tenant/{tenant_id}/kek"`) so each tenant's data is unreadable with
  another's key. The KEK is provisioned through the same `TenantProvisionerPort` as
  schemas and buckets — every backend ships one (`VaultTransitTenantProvisioner`,
  `AwsKmsTenantProvisioner`, `GcpKmsTenantProvisioner`, `YcKmsTenantProvisioner`), and
  teardown is opt-in (`allow_deletion`). Yandex Cloud mints its key ids, so it pairs with
  `YcKmsKeyDirectory` (name lookup) rather than a template directory.
- **Replacing a KEK:** rotating a key *version* needs no action (the key id is unchanged, so
  old envelopes still decrypt). Replacing the *key* needs a read overlap —
  `TenantTemplateKeyDirectory(previous_template=…)` / `StaticKeyDirectory(previous_key_ref=…)`,
  or a custom `KeyDirectoryWithPrevious` — then a re-encryption sweep (`reencrypt_documents`
  for field-encrypted rows, `reencrypt_objects` for stored blobs), then drop the previous
  key. Without
  the overlap the confused-deputy guard refuses the old envelopes and the data is stranded.
- **No tenant is the deployment's scope:** a keyring call with `tenant=None` opens only
  values sealed under the key the directory resolves for no tenant — `StaticKeyDirectory`'s
  key, `TenantTemplateKeyDirectory.default_key_id` — or its previous key, and refuses any
  other with `core.crypto.key_id_unauthorized`. A decoder with no scope to name calls
  `Keyring.decrypt_unscoped`, which authorizes no key id and is counted in
  `forze.crypto.unscoped_decrypts`.
- **KMS backends:** every cloud one holds the KEK outside the app, and its wrapped data key is
  decryptable without being told which key version sealed it — so rotation never orphans
  data. (`DataKey.key_version` records the version only where the provider reports one.)
  The self-hosted `LocalKeyManagement` is the exception by design: it wraps under
  operator-supplied 32-byte master keys held **in the process**, so your secret delivery is
  its whole trust model. `PassphraseKeyFile` keeps those keys on disk sealed with AES-256-GCM
  under an Argon2id key derived from an operator passphrase (t=3, p=4, 256 MiB by default).
  `LocalKeyManagement` has no key versions, so rotation is by key replacement, and the
  overlap needs the outgoing key kept in the key map (not just the directory) until the
  sweep finishes.
  A remote backend's data key crosses the network on every generate and unwrap, so the KMS
  leg's TLS key exchange belongs to the at-rest story too: it protects the key that protects
  the data. Each KMS leg's [key-exchange status](../running-in-prod/transport-security.md#post-quantum-key-exchange)
  is reported like any other leg's.

    | Backend | Package | `KeyManagementPort` |
    |---------|---------|---------------------|
    | Vault Transit | `forze[vault]` | `VaultTransitKeyManagement` |
    | AWS KMS | `forze[kms-aws]` | `AwsKmsKeyManagement` |
    | Google Cloud KMS | `forze[kms-gcp]` | `GcpKmsKeyManagement` |
    | Yandex Cloud KMS | `forze[kms-yc]` | `YcKmsKeyManagement` |
    | Self-hosted (in-process master keys) | core, no extra | `LocalKeyManagement` |

    `MockKeyManagement` is **dev/test only**: it protects nothing, and a
    [production posture](../running-in-prod/production-posture.md) refuses it. Any other
    KMS — Azure, an HSM — is a custom `KeyManagementPort`. See
    [KMS backends](../integrations/kms.md).
- **`required_encryption` floor:** set it on a deps module and wiring refuses to assemble
  any surface whose derived coverage is weaker — a fail-closed floor checked once at
  startup. See [Encryption → Declaring a minimum](../identity-tenancy-enc/encryption.md#declaring-a-minimum).
- **Observability:** `instrument_crypto({"default": keyring}, meter=…)` exports DEK
  generation, unwraps, and cache hit/miss.

## Crypto census

Forze keeps a census of every direct cryptographic call in its own source, in
[`tests/unit/crypto_census.toml`](https://github.com/morzecrew/forze/blob/main/tests/unit/crypto_census.toml). A row names a function and the primitives it calls, the purpose
they serve, the algorithm, the key size the code actually uses, and whether an external protocol,
such as TOTP or WebAuthn, fixes the construction. A quality check fails when a call has
no row, a row has no call, or a row's primitives no longer match the code. The census describes
forze's source, not your deployment, and is not part of the installed package.

A row's `findings` are recorded classifications, not vulnerabilities:

| Code | Meaning |
|------|---------|
| `hash-as-kdf` | A key derived with SHA-256 or HMAC rather than HKDF. |
| `short-floor` | A configurable length floor below 32 bytes, where every default is 32. |
| `aes-128-siv` | AES-SIV under a 32-byte key, which is AES-128-SIV, where other SIV sites use AES-256-SIV. |
| `secret-input-fast-hash` | Secret material reaches a cheap one-way function whose output stays in process memory. |
| `guessable-digest` | An unkeyed digest of low-entropy input, used as an id. |
| `verification-substitute` | A cache hit stands in for verifying a token. |
| `unauthenticated-digest` | A digest inside a record that carries no signature. |
| `not-a-commitment` | An additive digest documented as no integrity check, which must never be relied on as one. |
| `no-provider-context` | A KMS adapter that sends the provider no encryption context. |
| `unused-seam` | A cryptographic API with no caller in forze's source. |
| `test-double` | Provides no protection, by design; for tests only. |


## Migration class

The migration kit (`crypto_migration.plan`) classifies each surface as one of exactly three
classes:

| Surface | Migration class | Notes |
| --- | --- | --- |
| Document specs with encrypted fields | rewrite | `reencrypt_documents`; `to_update` supplied per spec (row 14) |
| Storage specs with encryption | rewrite | `reencrypt_objects` per prefix |
| Sealed series | rewrite | `SeriesAdminPort.reencrypt`; quarantined rows count as unreadable |
| Sealed SQLite documents | no path | no `reencrypt` until RFC 0092 P2; keep the old key and report a finding |
| Sealed SQLite token key and counters | no path | keep the old key; failing finding with an owner |
| Outbox, broker messages, idempotency results, caches, snapshots, durable payloads | expiry | horizon from configured retention; unbounded retention becomes `no path` |
| Temporal histories | expiry or no path | no path unless the deployment declares retention |
| Portability archives and backups | no path | operator-held legacy copies needing the old key until retired |

A `no path` surface is a failing finding with a named owner, never a silent gap. A rewrap
changes no key and is not a migration or compromise remedy.
