# RFC 0097 — Storage credentials at runtime, per named storage, and a directory backend

- **Status:** ✅ Complete — P1 shipped (#1063), P2 shipped (#1070), P3 shipped (#1082).
- **Scope:** Three pieces of object storage work, in three phases. **P1** adds an S3 session
  token to every place S3 takes static credentials: the connection options, the client, the
  lifecycle step, the settings and the per-tenant routing credentials. **P2** lets each named
  storage carry its own S3 client, and adds `DeferredS3Client`: a client with a fixed endpoint
  whose credentials come from an app-supplied provider on first use, and again after an explicit
  invalidation, an expiry, or a store response rejecting them. A storage whose provider has
  nothing refuses the call with `core.storage.credentials_unavailable`. Nothing touches the
  network at boot. **P3**, scheduled after P2, un-parks RFC 0012's `forze_localfs` directory
  backend, with three of its decisions replaced where the code proves them wrong. One new error
  code in core storage contracts; no other contract changes.
  GCS, per-tenant runtime credentials (already `RoutedS3Client`'s job), endpoints that change at
  runtime, and two S3 deps modules in one registry are out of scope.
- **Related:** [`pool.py`](../src/forze_s3/execution/lifecycle/pool.py) (`S3StartupHook` :32,
  `s3_lifecycle_step` :88, `S3BucketStartupHook` :127);
  [`client.py`](../src/forze_s3/kernel/client/client.py) (`initialize` :108, `close` :175,
  `__create_client_cm` :224, `client` :253);
  [`value_objects.py`](../src/forze_s3/kernel/client/value_objects.py) (`S3ConnectionOpts` :210);
  [`routed_client.py`](../src/forze_s3/kernel/client/routed_client.py);
  [`routing_credentials.py`](../src/forze_s3/kernel/client/routing_credentials.py);
  [`settings.py`](../src/forze_s3/settings.py);
  [`factories/storage.py`](../src/forze_s3/execution/deps/factories/storage.py) (`_build_adapter`
  :186); [`deps_module.py`](../src/forze/application/integrations/storage/deps_module.py);
  [`adapter.py`](../src/forze/application/integrations/storage/adapter.py);
  [`client.py`](../src/forze/application/integrations/storage/client.py)
  (`ObjectStorageClientPort` :387);
  [`routed_client_base.py`](../src/forze/application/contracts/tenancy/routed_client_base.py);
  [`lru_registry.py`](../src/forze/base/primitives/lru_registry.py) (`GuardedLruRegistry` :473);
  [`key_management.py`](../src/forze_kms/local/adapters/key_management.py)
  (`LockableKeyManagement` :323); [`storage_conformance.py`](../tests/support/storage_conformance.py);
  [RFC 0012](0012-localfs-storage-backend.md); [S3 docs](../pages/docs/integrations/s3.md).
- **Discussion:** GitHub issue #1045.
- **Origin:** An operator-run app keeps its bucket credentials sealed in its own state, so they
  exist only after an operator unlocks it. It writes snapshots to a bucket and to a mirror at
  another provider: two endpoints, two credentials. Its tests and a local mode use a directory
  instead of a bucket. Today it carries its own SigV4 client for all of this.

---

## 1. Summary

P1 is one field. `session_token` joins `access_key_id` and `secret_access_key` wherever S3 takes a
static pair, and is refused without the pair.

P2 is the app's blocker. A storage names its own client, and the client asks the app for
credentials when it first needs them:

```python
async def primary_credentials(ctx: ExecutionContext) -> S3ClientCredentials | None:
    sealed = await read_sealed_settings(ctx)   # the app's own read; raises core.crypto.locked while locked
    return None if sealed.primary is None else S3ClientCredentials(
        access_key_id=sealed.primary.key_id,
        secret_access_key=sealed.primary.secret,
    )

primary = DeferredS3Client(endpoint="https://storage.provider-a.example", credentials=primary_credentials)
mirror = DeferredS3Client(endpoint="https://s3.provider-b.example", credentials=mirror_credentials)

deps = DepsRegistry.from_modules(
    S3DepsModule(storages={
        "snapshots": S3StorageConfig(bucket="snapshots", client=primary),
        "mirror": S3StorageConfig(bucket="snapshots-mirror", client=mirror),
    }),
)
lifecycle = LifecyclePlan.from_steps(
    routed_client_lifecycle_step("s3_primary", client=primary),   # no network, no provider call
    routed_client_lifecycle_step("s3_mirror", client=mirror),
)
kms.on_lock(primary.invalidate)   # a re-lock drops the clients built from unsealed credentials
kms.on_lock(mirror.invalidate)
```

A call on a storage whose provider returns `None` refuses with `unavailable`, code
`core.storage.credentials_unavailable`. A provider that raises, such as `core.crypto.locked`
while the keys are locked, raises through unchanged. Credentials are resolved again after
`invalidate()`, near their `expires_at`, or after the store rejects them. A new set builds a new
inner client, and the old one closes once the calls using it finish.

P3 builds RFC 0012's directory backend, with keys stored as data rather than mapped to paths.

## 2. Motivation

- **Credentials are fixed at boot.** `s3_lifecycle_step` captures the endpoint and the key pair
  when the plan is built, and `S3StartupHook` hands them to `S3Client.initialize` at startup
  ([`pool.py`](../src/forze_s3/execution/lifecycle/pool.py) :60–68, :88–119). An app whose
  credentials exist only after an operator types a passphrase has nothing to pass. It cannot
  initialize later either: `initialize` returns without doing anything while a session exists
  (`client.py:142`), so new credentials need a `close()` first, and calls in flight then fail on
  the closed client (`close` docstring, `client.py:175`).
- **One registry, one S3 endpoint.** `S3DepsModule` registers its client under the plain key
  `s3_client` ([`deps_module.py`](../src/forze/application/integrations/storage/deps_module.py)
  :142), and every storage's adapter is built over that one client
  (`factories/storage.py:191`). A second module for a second endpoint does not work: merging two
  modules raises `core.internal` "Conflicting plain dependencies: s3_client"
  ([`store.py`](../src/forze/application/contracts/deps/store.py) :134; reproduced against
  `main`). A bucket and its mirror at another provider cannot both be wired today.
- **Temporary credentials have no way in.** Providers that hand out scoped credentials (STS
  `AssumeRole`, and S3-compatible stores that copy it) issue a key pair plus a session token.
  `S3ConnectionOpts` has no field for the token
  ([`value_objects.py`](../src/forze_s3/kernel/client/value_objects.py) :210–226), and neither do
  `S3Settings` or `S3RoutingCredentials`. `forze_duckdb` already carries one for the same stores
  ([`credentials.py`](../src/forze_duckdb/kernel/credentials.py) :118).
- **Local mode needs a store that is a directory.** The mock forgets on exit, and mock persistence
  keeps every blob in one pickle in RAM, rewritten whole at each flush
  ([`persistence.py`](../src/forze_mock/persistence.py) :14–21, storage fields :93–98). That is
  fine for an MVP's documents and wrong for snapshot-sized blobs.

## 3. Current state

- **Static client.** `S3Client.initialize(endpoint, access_key_id, secret_access_key, config)`
  opens one long-lived aiobotocore client (`client.py:108`). With no key pair it omits the
  `aws_*` arguments and botocore's default chain resolves credentials (`client.py:238–243`), so a
  session token already reaches the client through the chain: `AWS_SESSION_TOKEN`, a profile, a
  container or instance role. An explicit token cannot be passed. A `client()` scope binds the
  shared client to a context variable so nested calls reuse it (`client.py:253`).
- **Shared storage plane.** `S3StorageAdapter` is a thin subclass of `ObjectStorageAdapter`
  ([`adapter.py`](../src/forze/application/integrations/storage/adapter.py) :179), which does key
  validation, tenant prefixes, client-side encryption and streaming over an
  `ObjectStorageClientPort` (`client.py:387`; `S3ClientPort` is an alias). The adapter opens
  `async with self.client.client():` around each operation and calls the client inside it
  (e.g. `upload` :594–597). `upload_stream` and `overwrite_stream` run through the client's
  multipart primitives (:686, :774, :842).
- **Per-tenant credentials.** `RoutedS3Client` resolves `S3RoutingCredentials` (endpoint, key id,
  secret) from a `SecretsPort` per tenant on first access, pools one `S3Client` per tenant, and
  fingerprints the credentials to detect rotation
  ([`routed_client.py`](../src/forze_s3/kernel/client/routed_client.py) :44–81). It needs a bound
  tenant on every call. Its operations take the pooled client without a lease
  (`routed_client_base.py:233–237`, used at
  [`routed_client.py`](../src/forze/application/integrations/storage/routed_client.py) :189–193 and
  every method after), so P2 does not reuse that access pattern (§8).
- **Rotation doctrine already written down.** `RoutedTenantClientBase` says rotation is
  signal-driven with an optional TTL floor, and that a short-lived token must not be fingerprinted
  when the client re-reads it per request (`routed_client_base.py:42–69`). The hot-reload binder
  turns secret-change events into evictions ([`binder.py`](../src/forze_kits/integrations/secrets/binder.py)
  :54, :92).
- **Tenancy tier per module.** `validate_storage_tenancy_wiring` derives `dedicated` from
  `isinstance(module.client, routed_client_type)` for the whole module
  ([`tenancy.py`](../src/forze/application/integrations/storage/tenancy.py) :38–71;
  `deps_module.py:117`). A per-storage client would make that derivation wrong for the storages
  that bring their own.
- **Locked keys.** `LockableKeyManagement` raises `unavailable`, code `core.crypto.locked` (503 at
  the FastAPI edge) until unlocked, reports `("locked", False)` from `health()`, and runs
  `on_lock` callbacks (sync, bound methods held weakly) after it drops its keys
  ([`key_management.py`](../src/forze_kms/local/adapters/key_management.py) :311–316, :444, :460).
- **Bucket step at boot.** `s3_bucket_lifecycle_step` calls `ensure_bucket` at startup and refuses
  a routed client with `tenant_global_required` (`pool.py:127–142`). Uploads ensure the bucket on
  first write anyway (`adapter.py:595`).
- **Directory storage.** None in `src/`. [RFC 0012](0012-localfs-storage-backend.md) designs
  `forze_localfs` as an `ObjectStorageClientPort` kernel under the shared adapter and parks it
  until a named deployment needs it. The storage conformance plane runs mock, S3 (twice) and GCS
  through one battery ([`storage_conformance.py`](../tests/support/storage_conformance.py) :341;
  `pyproject.toml` `[tool.conformance_manifest.planes.storage]`).

### The issue's claims, checked

| Claim | Verdict |
| --- | --- |
| `s3_lifecycle_step(endpoint, access_key_id, secret_access_key, config=...)`, `S3DepsModule(client=..., storages=...)` | Correct (`pool.py:88`; `deps_module.py:46–54`). |
| Credentials are fixed when the lifecycle step starts, at boot | Correct, and a later `initialize` with new credentials is a silent no-op (`client.py:142`). |
| `S3ConnectionOpts` has no `session_token` | Correct; nor do `S3Settings` and `S3RoutingCredentials`. A token does reach the client today through botocore's default chain when no static pair is set. |
| One client per module, so a second endpoint needs a second module | **Wrong.** A second `S3DepsModule` cannot join the same registry: both register `s3_client` and the merge raises `core.internal`. One registry has one S3 endpoint, or one per tenant through `RoutedS3Client`. |
| Backends are S3, GCS and mock; no local directory | Correct for code. RFC 0012 already designs one, parked until now. |
| `RoutedS3Client` resolves per tenant, not per named storage, after boot | Correct. It also needs a bound tenant on every call. |
| `forze_mock` persistence as the directory backend | **Wrong fit.** It is one pickle of the whole mock state, held in RAM and rewritten whole, one process, no crash durability (`persistence.py:14–21`). |

## 4. Goals / Non-goals

**Goals**

- An app can wire two storages at two endpoints with two sets of credentials in one registry.
- Credentials can arrive after boot, from the app's own sealed state, and be replaced while the
  process runs, without failing calls that are already using the old set.
- A storage with no credentials refuses the call with a code a frontend can act on. It never falls
  back to an ambient identity.
- Boot does nothing on the network for a storage whose credentials are absent.
- A session token can be passed wherever a static pair can.
- A directory backend for local mode that obeys the same storage battery as S3 and GCS.

**Non-goals**

- **Not a credentials store.** forze does not keep the credentials. The app's provider reads them
  from wherever the app seals them; forze holds them only inside the live client.
- **Not per-tenant credentials.** That is `RoutedS3Client` over a `SecretsPort`, and it stays.
- **Not write fan-out.** Writing a snapshot to the bucket and its mirror is the app's two calls.
- **Not a replacement for the mock in tests.** Tests that need storage use the mock; the directory
  backend is for running the app without an object store (RFC 0012 §3).

## 5. Design

### 5.1 P1: the session token

```python
@attrs.define(frozen=True, slots=True, kw_only=True)
class S3ConnectionOpts:
    endpoint: str
    access_key_id: str | None = attrs.field(default=None, repr=False)
    secret_access_key: SecretStr | None = ...
    session_token: SecretStr | None = attrs.field(default=None, repr=False, converter=...)
    config: AioConfig | None = ...
```

The same field goes on `S3Client.initialize`, `S3StartupHook`, `s3_lifecycle_step`, `S3Settings`
and `S3RoutingCredentials`. A token without the key pair is refused (`configuration`, and a
`ValueError` naming the variable in `S3Settings`), because it cannot sign alone and passing it
would let the chain supply a pair it does not belong to. `__create_client_cm` adds
`aws_session_token` when it is set. `RoutedS3Client.credential_fingerprint` adds the token to its
secret parts: the routed client captures it when it builds the inner client, so a new token must
read as a rotation (`routed_client_base.py:344–357`).

A token passed this way is not refreshed. When it expires, calls fail with the store's
`ExpiredToken`. That suits short-lived processes and tests; a long-running process uses the
default chain, which refreshes role credentials itself, or P2's `DeferredS3Client` with
`expires_at`. The docs say so.

### 5.2 P2: a client per storage

`S3StorageConfig` gains `client: S3ClientPort | None = None`. `None` keeps today's behaviour: the
module's client. The module's own `client` becomes optional, and a module where some storage has
no client and the module has none is refused at wiring. `_build_adapter` takes the storage's
client when it has one.

The tier is derived per storage. A storage that names its own client counts as `tagged` or
`namespace` from its own `tenant_aware` and `bucket`, never `dedicated`, even when the module's
client is routed. A routed client (`RoutedS3Client`) named as a storage's own client is refused at
wiring: routing by tenant stays the module client's job, and allowing it per storage would mean
deriving `dedicated` per storage too. The wiring report must not claim isolation a storage does not
have.

Any `S3ClientPort` can be a storage's client. A plain `S3Client` at a second endpoint with
credentials known at boot needs `s3_lifecycle_step` to initialize that instance rather than the
one under `s3_client`, so the step gains `client: S3Client | None = None`.

### 5.3 P2: `DeferredS3Client`

```python
CredentialsProvider = Callable[[ExecutionContext], Awaitable["S3ClientCredentials | None"]]

@attrs.define(frozen=True, slots=True, kw_only=True)
class S3ClientCredentials:
    access_key_id: str = attrs.field(repr=False)
    secret_access_key: SecretStr = attrs.field(repr=False, converter=...)
    session_token: SecretStr | None = attrs.field(default=None, repr=False, converter=...)
    expires_at: datetime | None = None          # aware; None means it does not expire

@attrs.define(slots=True, kw_only=True)
class DeferredS3Client(S3ClientPort):
    endpoint: str
    credentials: CredentialsProvider
    config: S3Config | None = None
    refresh_margin: timedelta = timedelta(minutes=5)
    refresh_after: timedelta | None = None

    def bound(self, ctx: ExecutionContext) -> S3ClientPort: ...   # what _build_adapter hands the adapter
    def invalidate(self) -> None: ...                               # sync, for on_lock and app commands
    async def startup(self) -> None: ...                            # nothing on the network
    async def close(self) -> None: ...                              # live and draining inner clients
```

**Resolution.** A call resolves credentials when the client has none that are fresh. It runs the
provider once, single-flight per client: concurrent first calls wait for the one in progress, and
if it raises they all get the error and nothing is cached. The provider runs under
`ctx.inv_ctx.bind_identity()`, with no principal and no tenant bound. The client keeps what the
provider returned for every later caller in the process, whoever triggered the resolution; with the
identity cleared, a tenant-aware read inside the provider refuses instead of quietly caching the
first caller's tenant.

**Refusal.** A provider returning `None` raises `unavailable` with code
`core.storage.credentials_unavailable`, a constant in
[`value_objects.py`](../src/forze/application/contracts/storage/value_objects.py) beside the other
storage codes. It is a 503 and retryable at the edge, with details hidden. A `CoreException` the
provider raises passes through unchanged, so a locked keyring stays `core.crypto.locked` and an
unlock screen keyed on it keeps working. A deferred client never builds an inner client without an
explicit pair, so it never reaches botocore's default chain.

**What "change" means.** There is no version token from the provider. The resolved credentials'
fingerprint (key id, secret, token) is the version, and a resolution that returns the same
fingerprint rebuilds nothing. Credentials go stale on four triggers:

1. `invalidate()`. Sync, because `LockableKeyManagement.on_lock` callbacks are sync. The app calls
   it when an operator changes the credentials, and wires it to `on_lock` so a re-lock drops
   clients built from unsealed credentials.
2. Expiry: `expires_at` is less than `refresh_margin` away.
3. Rejection: the store answers `ExpiredToken`, `InvalidAccessKeyId`, `InvalidToken` or
   `SignatureDoesNotMatch`. The credentials are marked stale; the failing call still fails and is
   not retried, since a streamed upload cannot be replayed.
4. Age, when `refresh_after` is set: the TTL floor the routed client calls `fingerprint_ttl`.

Once stale, the next call must resolve again or fail. A client never keeps signing with stale
credentials because the provider has stopped answering.

**Clients per credentials.** Each fingerprint gets its own inner `S3Client`, built with the
explicit pair and token, one live at a time. A `client()` scope on the bound facade takes a lease on
the live inner client and binds it to a context variable, as `S3Client.client()` does, so every
call in one adapter operation (ensure the bucket, upload; create, upload parts, complete) uses one
client. A replaced client moves to draining and closes when its last scope exits; new calls go to
the new client without waiting. A long download stream holds its scope and so keeps one client for
its life. `GuardedLruRegistry` already leases and drains; P2 builds on it with one live slot keyed
by fingerprint, unless the test in §6 shows its wait-on-drain gets in the way (row 10).

**Lifecycle.** `DeferredS3Client` has `startup()` and `close()`, so the existing
`routed_client_lifecycle_step` wires it; no new step. Startup builds nothing and calls no provider.
`s3_bucket_lifecycle_step` refuses a deferred client with a `configuration` error, as it refuses a
routed one, because there are no credentials at boot; buckets are created on first write, as today.

**Health.** `health()` never calls the provider and never reports not ready only because nothing
has been resolved yet. With a live inner client it returns that client's answer; otherwise
`("deferred", True)`. A readiness probe that held traffic until the first resolution would hold off
the only path that resolves. Locked keys are already reported by the KMS's own `health()`.

**The endpoint is fixed** (settled by the maintainer, 2026-12-03). The provider returns credentials
only. Endpoints are deployment config, and the issue places them there. An app that later needs a
runtime endpoint reopens row 13; the rebuild path would be the same.

### 5.4 P3: the directory backend

An operator-run app's local mode meets RFC 0012's first trigger, a deployment that cannot run an
object store (settled by the maintainer, 2026-12-03), so P3 is scheduled after P2. RFC 0012's design
stands where the code agrees with it: `forze_localfs`, extra `localfs = []`, stdlib only, one
`ObjectStorageClientPort` kernel under the shared adapter, object semantics only, no path ever
returned, not the mock, not NFS (RFC 0012 rows 1, 2, 5, 6). Three of its decisions are replaced
below. RFC 0012 itself stays untouched until this RFC is accepted; then its key-to-path mapping
and its rows 3 and 4 are marked superseded by this one.

- **Keys never become paths** (replaces RFC 0012 §2 "Keys map to relative paths directly"). The
  shared key check accepts `a/./b`, `a//b`, `a/`, keys that differ only in case, and `*`
  (`adapter.py:385–388`; reproduced). On disk those alias another key, collide on a
  case-insensitive filesystem (macOS by default), turn an object into a directory, or are illegal
  on some filesystems; `a` and `a/b` cannot both exist as files at all. An object is named by the
  SHA-256 of its key instead: its record is `<root>/<bucket>/objects/<hh>/<digest>.json`, its blobs
  `<digest>.<blob id>` beside it, and the key is a field in the record. No key reaches a path
  component, so none can escape the root.
- **Multipart is implemented, not refused** (replaces RFC 0012 row 3). The shared adapter's
  `upload_stream` and `overwrite_stream` run through `create_multipart_upload`,
  `upload_multipart_part` and `complete_multipart_upload`; refusing them refuses streaming writes.
  Parts are files under `<bucket>/uploads/<upload id>/`, and completing concatenates them into a new
  blob, then commits. What is refused is presigning and the upload-session port, whose bytes would
  have to arrive over HTTP: a route resolving a `StorageSpec(direct_transfer=True)` is refused with
  `configuration`, the mechanism encrypting routes already use
  ([`encryption.py`](../src/forze/application/integrations/storage/encryption.py) :61). The
  `StorageCapabilities` RFC 0012 names does not exist. Presign calls on the kernel raise
  `configuration` as the last line.
- **The record is the commit point** (refines RFC 0012 row 4). Each object has an immutable,
  uniquely named blob and a JSON record: key, blob name, size, ETag, content type, user metadata
  (which carries the adapter's encoded filename and description), tags, timestamps. A write
  streams its blob into a temp file it holds an exclusive `flock` on until the write ends, then
  `fsync`s and renames it; the lock stays on the open file. Under the object's exclusive lock it
  then lands the record (temp file, `fsync`, `os.replace`, `fsync` of the directory) and unlinks
  the previous blob. A crash leaves an orphan blob or a temp file, never a torn object.
  - **The startup sweep** reaps a file only after taking its `flock` without waiting, and then
    only if no record names it, read under the object's lock. A writer still alive in any process
    holds its file's lock, so the sweep skips the file; a writer that died released it.
  - **A tag update** rewrites the record only, under the object's lock.
  - **A reader** takes the object's lock shared, reads the record, opens the blob it names and
    releases the lock, keeping the descriptor. A stream serves one version, and no overwrite can
    unlink the blob between the record read and the open. The lock is held for that open only,
    never while a writer streams its blob, so a long upload never blocks reads.
  A ranged read pinned with `if_match` compares the record's ETag and raises the port's
  `read_precondition_failed` on a change. ETag is the quoted SHA-256 of the stored bytes, computed
  while writing.

The rest:

- **Conditional writes** (`if_match`, `create_only`) and overwrites serialize per object on
  `fcntl.flock` over a lock file, compare the record's ETag, then commit. POSIX only: the module is
  refused at wiring elsewhere, as mock persistence refuses.
- **Listing** reads the records under the bucket, keeps keys with the plain string prefix, sorts by
  key and slices by offset and limit. That matches the port's contract and the battery: ordered by
  key, `lake/symbol=BTC/` never lists `lake/symbol=BTCUSDT/…`, Hive keys round-trip. It is one read
  per object per listing, accepted for local mode. A missing bucket directory raises
  `configuration`, as every shipped backend does for a missing bucket, so the adapter's `missing_ok`
  path (`adapter.py:1676`) and the battery's container probes read it as absent; a `head` inside it
  answers `not_found`; an emptied bucket lists empty
  ([`storage.py`](../src/forze_dst/conformance/storage.py) :138).
- **Buckets and root.** A bucket name, static or resolved per tenant, is checked against S3's bucket
  rules before it touches the filesystem. The root must be an absolute, existing, writable
  directory; the lifecycle step checks it at startup, locally.
- **Encryption and tenancy.** `encrypt=True` composes unchanged: the shared adapter writes
  ciphertext. The config has no SSE field. The highest tier is `namespace`, a bucket directory per
  tenant; there is no routed localfs client.
- **Gates.** A new package touches the five package lists in `pyproject.toml` (wheel packages,
  import-linter roots, protected integration subpackages, vulture paths, deptry first-party), the
  conformance manifest (`storage` gains engine `localfs`), `tools/skills_check/coverage.toml` and
  the docs nav. It adds no dep keys, so `contracts.md` gains no row.

### Alternatives considered

- **Endpoint and credentials as fields on `S3StorageConfig`**, as the issue sketches. The module
  would build and own the live clients. It still needs a handle for `invalidate()` and for closing
  at shutdown, so the app would hold the module and call into it by storage name, and a frozen
  config would hide a pool of live clients. The client object is that handle, follows the shape of
  `S3Client` and `RoutedS3Client`, and also gives a plain second endpoint for free.
- **A `SecretRef` resolved through `SecretsPort`**, as `RoutedS3Client` does. It brings versioned
  reads and the hot-reload binder. It costs the app a `SecretsPort` adapter over its sealed state,
  and a secret store has no way to say "nothing yet" except `not_found`. A provider is the
  primitive; a `SecretsPort` read is one line inside one, and the docs show it.
- **botocore refreshable credentials** (`AioDeferredRefreshableCredentials`) inside one client.
  They refresh on expiry inside the signer, but the refresh callback runs deep in botocore without
  forze's context, forcing an explicit refresh means a private attribute, and a rotation that does
  not expire (an operator's edit, a re-lock) still needs a rebuild. Rebuilding per fingerprint
  covers every trigger with one mechanism.
- **A provider version or epoch token.** The app always knows when it changed the credentials, and
  can call `invalidate()`; comparing fingerprints catches the rest. A token would add API for
  nothing.
- **Fixing the two-module collision instead.** Per-route clients make one module enough, and a
  second module would still need its own client dep key per instance.
- **Directory backend inside `forze_mock`**, or mock persistence. The mock is the deterministic
  in-memory substrate; giving it real disk, `ENOSPC` and crash states would break what DST relies
  on (RFC 0012 §3).
- **Base32-hex file names** instead of digests: order-preserving, so listing could read names only.
  Names grow by 60%, and keys past 159 bytes exceed the 255-byte name limit; S3 allows 1024.

## 6. Tests

**P1.** Unit: `S3ConnectionOpts` and `S3Settings` refuse a token without the pair; the client
passes `aws_session_token` only when set; `RoutedS3Client`'s fingerprint changes when only the
token changes, and a signed request carries `X-Amz-Security-Token`. Integration: upload, download
and list with temporary credentials from an STS `AssumeRole` endpoint on one of the S3 test servers
(RustFS, floci), if either answers it; which one does is checked first.

**P2.** Unit, with a recording provider and a fake inner client:

- `None` refuses with `unavailable` and `core.storage.credentials_unavailable`; a provider raising
  `core.crypto.locked` reaches the caller unchanged.
- Ten concurrent first calls run the provider once; a provider that raises caches nothing.
- The provider sees no tenant and no principal, and a tenant-aware read inside it refuses.
- Startup builds no client and calls no provider; `health()` calls no provider and reports ready.
- `invalidate()`, `expires_at` inside the margin, a rejection code and `refresh_after` each cause
  exactly one re-resolution; an equal fingerprint builds no client.
- Stale credentials with a provider now returning `None` refuse; the old client is not used.
- A scope holding the old client survives a rotation and finishes on it; the old client closes
  after the scope exits; a call started after the rotation uses the new client without waiting
  (this settles row 10).
- `s3_bucket_lifecycle_step` refuses a deferred client.
- Wiring: a storage with its own client in a routed module derives below `dedicated` and fails a
  `dedicated` floor; a routed client named per storage is refused; a module with neither client is
  refused.

Integration: two storages at two endpoints with two credentials in one registry (two store
containers, or two users with separate buckets on one), each rotated at runtime. The storage
battery runs through a `DeferredS3Client` leg on the S3 engine.

**P3.** The storage battery as a unit test, engine `localfs`, no Docker. Crash cases in a
subprocess killed between blob and record, and between record and unlink: the object is absent or
whole, never torn, and the sweep reaps the orphan. A sweep in a second process while a writer is
between rename and record skips that writer's blob, and the record then opens. Readers racing
repeated overwrites of one object never find the blob the record names missing. Key cases: `a/./b` and `a/b`, `Report` and
`report`, `a` and `a/b` are distinct objects; no key produces a path outside the root. Two processes
racing a conditional overwrite: one wins, one gets the precondition code.

## 7. Docs

- [S3](../pages/docs/integrations/s3.md): the session token, with the honest line that a static
  token is not refreshed; per-storage clients; `DeferredS3Client` with a provider over sealed state,
  `on_lock` wiring, the refusal code, and why `health()` stays ready.
- [Storage contract](../pages/docs/reference/contracts/stores.md): the new code.
- P3: an `integrations/localfs.md` page and nav entry, with "POSIX only" and "not over NFS" in bold,
  and "tests use the mock".
- `CHANGELOG.md` per phase.

## 8. Out of scope

- **GCS.** The same per-storage client and deferred credentials would fit `GCSStorageConfig`; no app
  has asked. The per-storage tier derivation lands in the shared base, so GCS needs only its config
  field and client when it does.
- **Two `S3DepsModule`s in one registry.** Per-storage clients remove the need; the collision stays.
- **Endpoints that change at runtime.** The endpoint stays in config (row 13).
- **`RoutedS3Client`'s unleased client access.** Raised separately.
- **Write fan-out across storages, and a directory listing or path API.** The app's job, and RFC
  0012 row 2 respectively.

## 9. Risks

- **A provider reading per-request facts.** Its result is cached for the process. Running it with
  no identity bound turns the tenant case into a refusal; a provider that reads a principal-guarded
  port also refuses, which the docs state as the rule: a provider reads as the system.
- **Calls in flight across a re-lock** keep the credentials they started with until their scope
  ends. Accepted and documented, as for any database query in flight.
- **Rejection flapping.** A misconfigured endpoint answering `InvalidAccessKeyId` makes every call
  re-resolve. Provider calls are local reads; each rejection logs a warning so the loop is visible.
- **P1 read as refresh support.** A static token expires; the docs and the field's docstring say so.
- **Digest layout is not browsable by key.** An operator cannot find an object with `ls`. Accepted:
  the records carry the keys, and object semantics are the contract.
- **Listing cost** grows with the bucket. The ceiling is an index file, added when a store
  measurably needs it.

## 10. Unresolved questions

- **Does this issue meet RFC 0012's trigger?** Yes: settled by the maintainer, 2026-12-03 (row 24).
- **Is the endpoint sealed too?** No, it stays in config: settled by the maintainer, 2026-12-03
  (row 13).
- **`refresh_margin`'s default.** Five minutes fits STS's 15-minute minimum duration; settled in P2
  against the shortest token the app's providers issue.
- **`GuardedLruRegistry` as is, or a small holder** (row 10), settled by the P2 rotation test.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | A storage with no credentials refuses the call. A deferred client never signs with botocore's default chain or any ambient identity: a fallback would write to whichever account the host carries. |
| 2 | `ASSUMED` | Each storage may name its own client, `S3StorageConfig.client: S3ClientPort \| None = None`; `None` uses the module's client, which becomes optional. A storage with no client in a module with none is refused at wiring. `s3_lifecycle_step` gains `client=` to initialize a named instance. |
| 3 | `LOCKED` | The tenancy tier is derived per storage. A storage naming its own client is never `dedicated`, even in a routed module, and a routed client named per storage is refused. The wiring report must never claim isolation a storage lacks. |
| 4 | `ASSUMED` | `DeferredS3Client(endpoint, credentials, config, refresh_margin, refresh_after)`, provider `Callable[[ExecutionContext], Awaitable[S3ClientCredentials \| None]]`, `S3ClientCredentials(access_key_id, secret_access_key, session_token=None, expires_at=None)`. `_build_adapter` hands the adapter `client.bound(ctx)`, so the provider reaches the app's ports. Named apart from `forze_duckdb.S3Credentials`, which renders a DuckDB secret. |
| 5 | `ASSUMED` | The provider runs single-flight per client under `ctx.inv_ctx.bind_identity()`, with no principal or tenant, so a tenant-aware read inside it refuses rather than caching the first caller's tenant for the process. A provider that raises caches nothing. |
| 6 | `ASSUMED` | `None` from the provider raises `unavailable`, code `core.storage.credentials_unavailable`, a constant in core storage contracts. A `CoreException` the provider raises passes through unchanged, so `core.crypto.locked` stays the code an unlock screen keys on. **Amended by row 25.** |
| 7 | `ASSUMED` | "Change" has four triggers and no provider version token: sync `invalidate()`; `expires_at` within `refresh_margin` (default 5 minutes); a store rejection (`ExpiredToken`, `InvalidAccessKeyId`, `InvalidToken`, `SignatureDoesNotMatch`), which marks the credentials stale without retrying the failing call; and `refresh_after` when set (default off). An equal fingerprint rebuilds nothing. |
| 8 | `ASSUMED` | Stale credentials are never used again: the next call resolves anew or fails. |
| 9 | `ASSUMED` | One inner `S3Client` per credential fingerprint (key id, secret, token), one live at a time. A `client()` scope leases the live client and binds it to a context variable for the whole adapter operation; a replaced client drains and closes after its last scope, and new calls do not wait for it. |
| 10 | `OPEN` | Whether `GuardedLruRegistry` (one live slot, keyed by fingerprint) gives row 9 as is, or a small dedicated holder is simpler. Settled in P2 by the test where a scope on old credentials outlives a rotation while a new call proceeds. |
| 11 | `ASSUMED` | `DeferredS3Client` implements `startup()` and `close()` and is wired with the existing `routed_client_lifecycle_step`. Startup builds nothing and calls no provider; `s3_bucket_lifecycle_step` refuses a deferred client with `configuration`. |
| 12 | `ASSUMED` | `health()` never calls the provider and reports ready until a live inner client says otherwise, because a probe holding traffic until the first resolution would block the only path that resolves. Locked keys are the KMS's `health()` to report. |
| 13 | `LOCKED` | The endpoint is fixed per client in config and the provider returns credentials only. Settled by the maintainer, 2026-12-03. |
| 14 | `ASSUMED` | P1: `session_token` on `S3ConnectionOpts`, `S3Client.initialize`, `S3StartupHook`, `s3_lifecycle_step`, `S3Settings` and `S3RoutingCredentials`, refused without the key pair, and part of `RoutedS3Client`'s fingerprint secrets because that client captures it at build time. A static token is not refreshed. |
| 15 | `ASSUMED` | P2 is S3 only. The per-storage tier derivation goes in the shared `ObjectStorageDepsModule`, so GCS later needs only a config field and a client. |
| 16 | `ASSUMED` | The directory backend is RFC 0012's `forze_localfs`: new package, extra `localfs = []`, stdlib only, an `ObjectStorageClientPort` kernel under the shared adapter, a fourth engine in the storage conformance plane. RFC 0012 rows 1, 2, 5 and 6 stand. RFC 0012 stays untouched until this RFC is accepted; then its key-to-path mapping and rows 3 and 4 are marked superseded. |
| 17 | `LOCKED` | Keys never become paths: an object is named by the SHA-256 of its key, `<root>/<bucket>/objects/<hh>/<digest>.json` for its record and `<digest>.<blob id>` for its blobs, and its key is a field of the record. Replaces RFC 0012's direct key-to-path mapping, which aliases, collides on case-insensitive filesystems and cannot hold both `a` and `a/b`. Locked because the layout is an on-disk format: changing it means migrating every store. |
| 18 | `ASSUMED` | The record is the commit point. Blobs are immutable and uniquely named; blob and record each land by temp file, `fsync`, rename, then a directory `fsync`; the old blob is unlinked after. A crash leaves an orphan, never a torn object. A writer holds its blob's `flock` until its record commits, and the startup sweep reaps a file only once it takes that lock without waiting and finds no record naming it, so it never reaps a live writer's blob in any process. Record replace and the old blob's unlink run under the object's exclusive lock; a reader reads the record and opens its blob under the shared lock. Tag updates rewrite only the record. |
| 19 | `ASSUMED` | Conditional writes and overwrites serialize per object on `fcntl.flock`; POSIX only, refused at wiring elsewhere. Writers outside forze void the guarantee (RFC 0012 row 5). |
| 20 | `ASSUMED` | The kernel implements the multipart primitives, because the shared adapter streams writes through them. Presigning and upload sessions are refused by refusing to resolve a `direct_transfer=True` spec. Replaces RFC 0012 row 3, whose `StorageCapabilities` does not exist. |
| 21 | `ASSUMED` | Listing reads every record under the bucket, filters by plain string prefix, sorts by key and slices: one read per object per call, accepted for local mode. A missing bucket directory raises `configuration` (the class every shipped backend uses), a `head` in it `not_found`, and an emptied one lists empty, as the battery's container probes expect. |
| 22 | `ASSUMED` | Bucket names, static or resolved, are checked against S3's bucket rules before touching the filesystem; the root is absolute, existing and writable, checked at startup without network. |
| 23 | `ASSUMED` | `encrypt=True` composes unchanged; the localfs config has no SSE field; the highest tenancy tier is `namespace`. ETag is the quoted SHA-256 of the stored bytes. |
| 24 | `LOCKED` | An operator-run app's local mode meets RFC 0012's trigger, so P3 is scheduled after P2. Settled by the maintainer, 2026-12-03. |
| 25 | `ASSUMED` | **`core.storage.credentials_unavailable` means no usable credentials**: the provider returned `None` or a set already expired, or a lease's set ran out before a presign. It does not by itself mean setup is missing, so a setup screen asks the app whether credentials were ever entered. Amends row 6. Accepted by the maintainer on 2026-12-05. (D-578) |

## 12. Phasing

- **P1, one small PR:** §5.1, its tests and the S3 docs paragraph. Unblocks temporary credentials
  for every S3 user.
- **P2, the app's blocker:** §5.2–§5.3, the refusal code, the per-storage tier derivation, the unit
  suite, the two-endpoint integration test, the battery leg and the docs. Needs P1 only for
  `S3ClientCredentials.session_token`.
- **P3, scheduled after P2 (row 24):** §5.4, the battery seat, the crash cases and the localfs
  page. Shipped (#1082); the execution log's Unit 66 records what the build settled, including
  readers that take no lock, a departure from row 18 (D-614).
