# RFC 0116 — Encrypted values in external caches

- **Status:** 📝 Draft — demand-gated. Every value forze itself caches is
  already sealed whenever its source is encrypted (§3), so the decorator waits for an app that
  asks. The stale docs rows are fixed regardless (§7).
- **Scope:** An opt-in `CacheSpec.encrypt_values` that seals every **value** a `CachePort`
  stores in its backend: Redis, Valkey or the mock.
  - **Mechanism.** A decorator under the existing port, applied at the one place every cache
    port is resolved.
  - **What stays visible.** Keys, TTLs, existence, sizes and access patterns. Only values are
    sealed.
  - **What is untouched.** The in-process L1, and `DocumentCache`'s own seal for
    field-encrypted documents, which has shipped.

  Not covered: a `required_encryption`-style floor for caches, and the searchable-leakage
  posture (§8).
- **Related:** [`cache/ports.py`](../src/forze/application/contracts/cache/ports.py)
  (`CacheQueryPort` :11, `CacheCommandPort` :32 with its value contract :40-44, `CachePort`
  :103); [`cache/specs.py`](../src/forze/application/contracts/cache/specs.py) (`L1Spec` :16,
  `CacheSpec` :107); [`cache/deps.py`](../src/forze/application/contracts/cache/deps.py)
  (`CacheDeps`); [`frozen.py`](../src/forze/application/execution/deps/frozen.py)
  (`resolve_configurable` :254, wrap pipeline :327-331);
  [`document/cache.py`](../src/forze/application/integrations/document/cache.py)
  (`CACHE_PAYLOAD_DOMAIN` :41, `cipher` :119-125, the L1 push subscription :206, `_open_doc`
  :411, `_encode_cache_value` :426); [`deps/keys.py`](../src/forze/application/contracts/deps/keys.py)
  (`backend_of` :114, `implements` :142); [`deps/proxy.py`](../src/forze/application/contracts/deps/proxy.py)
  (`PortProxy` :21); [`payload.py`](../src/forze/application/integrations/crypto/payload.py)
  (`payload_aad` :95); [`tenancy/mixins.py`](../src/forze/application/contracts/tenancy/mixins.py)
  (`TenancyMixin` :37); [`hooks/idempotency/plans.py`](../src/forze/application/hooks/idempotency/plans.py)
  (the opt-in sealing precedent :119-136);
  [`grants_cache.py`](../src/forze_identity/authz/services/grants_cache.py) (:320, :410);
  [`encryption-matrix.md`](../pages/docs/reference/encryption-matrix.md) (:83);
  [RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md) (scope
  rules); [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md) (acceptance);
  [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document
  F2 §"Integration-specific decisions" (the "General cache / L1" row) and document F4 §F-13
  ("General external cache encryption optional"), adopted with RFCs 0098–0116.

---

## 1. Summary

```python
SESSION_CACHE = CacheSpec(name="sessions", ttl=timedelta(minutes=15), encrypt_values=True)
```

With `encrypt_values=True` the resolved `CachePort` seals each value before it reaches the
backend and opens it on the way back:

- **Seal.** Under the keyring and an AAD that binds the cache's name, the entry's key and the
  tenant scope.
- **Visible.** Keys, TTLs, existence checks, sizes and the pattern of reads and writes stay
  visible to whoever can see the backend.
- **Untouched.** The in-process L1 keeps live objects, because sealing memory the process
  already trusts buys nothing against a compromised process.
- **Default.** Off.

Nothing is built until an app asks for it. Every value forze itself writes to a general cache
is either sealed whenever its source is encrypted, or is a bare invalidation marker (§3).

## 2. Motivation

The package asks for an "optional external-cache decorator under existing `CachePort`;
encrypt values not keys/TTL/access patterns". The gap it points at is real for app code:

- **What an app can do.** It can call `ctx.cache(spec).set(key, value)` with anything
  JSON-serializable or bytes, for example a session blob, a rendered profile or a token
  response.
- **Where that lands.** In the backend, readable by anyone with access to that Redis.
- **What it costs today.** Sealing it now means calling the keyring in app code and building
  the AAD by hand.

Two things make this demand-gated rather than urgent:

- **Framework values are covered.** The one framework writer of sensitive values,
  `DocumentCache`, has sealed field-encrypted document bodies since 0.4.0.
- **Nobody has asked.** No app has requested the decorator, and keys, which apps often make
  meaningful, would stay visible anyway.

## 3. Current state

- **The contract.** `CachePort` stores JSON-serializable values or pre-encoded `bytes`
  (`ports.py:40-44`). The Redis adapter marks bytes and stores JSON otherwise
  (`forze_redis/adapters/cache.py:60-66`). Versioned entries use a pointer key and a body key.
- **Resolution.** Every port is resolved by `CacheDeps.__call__` through `resolve_configurable`
  (`frozen.py:254-339`), which wraps the factory's result in a fixed order: document hook,
  interceptors, tracing, OTel spans, port policy (:327-331).
- **Framework writers:**
  - *`DocumentCache`*, built by the Postgres, Mongo, Firestore and SQLite factories.
    - It seals the document body with the keyring under `("cache", tenant, pk)` whenever the
      spec field-encrypts and a keyring is wired (`forze_postgres/execution/deps/factories/document.py:45-54`;
      `cache.py:119-125, 426-470`).
    - It always seals on SQLite (`forze_sqlite/execution/deps/module.py:186-198`).
    - Its L1 keeps model objects in memory.
    - CHANGELOG 0.4.0 (:2412): "Cache, search-snapshot, and idempotency encryption — sealed
      when the underlying route encrypts. The in-process L1 cache stays plaintext in memory."
  - *The authz grants cache* uses its `CachePort` only for invalidation markers. The value is
    the marker token itself, and the grants stay in process (`grants_cache.py:320, 410`).
- **Apps.** Whatever they `set`, stored as given.
- **Tenancy.** Cache adapters mix in `TenancyMixin` (`tenancy/mixins.py:37-62`). A
  tenant-aware adapter prefixes its keys with the tenant. One that is not tenant-aware keeps
  one keyspace for the deployment.
- **The docs.** `encryption-matrix.md:83` says the general cache is plaintext with "only
  idempotency results and search result-snapshots" sealed. That understates what ships: it
  omits the document cache's seal.

### The package's claims, checked

| Claim | Verdict |
| --- | --- |
| "Encryption matrix documents … cache gap" (F2) | The row exists, and it is out of date in the safe direction (above). |
| "Optional external-cache decorator under existing `CachePort`" (F2) | No such decorator exists. Designed here. |
| "L1 does not protect against compromised process; avoid gratuitous encrypt/decrypt overhead in trusted memory" (F2) | Agreed, and already the shipped behaviour for `DocumentCache`'s L1. Kept. |

## 4. Goals / Non-goals

**Goals**

- One flag on the spec seals every value the backend stores for that cache, from every
  caller, with no change at call sites.
- A sealed value opens only under the same cache, key and tenant scope it was written under.
- A wiring mistake fails at resolve time, never by writing plaintext.

**Non-goals**

- **Not key, TTL or access-pattern hiding.** The package excludes it, and hiding them would
  need a different store.
- **Not L1 encryption.** In-process memory is inside the trust boundary.
- **Not a default.** Changing what every cache writes is a release decision for nobody's
  request.

## 5. Design

```python
# forze/application/contracts/cache/specs.py
class CacheSpec(BaseSpec):
    encrypt_values: bool = False      # proposed

# forze/application/integrations/cache/encryption.py   (proposed module)
@attrs.define(slots=True, kw_only=True)
class EncryptingCachePort(PortProxy):            # inner: the adapter's CachePort
    cipher: BytesCipherPort
    spec_name: str
    tenant_provider: Callable[[], UUID | None]   # per call; None = deployment scope
    # get, get_many, set, set_many, set_versioned, set_many_versioned: overridden to seal or open.
    # Everything else (exists, delete, subscribe_invalidations, …) forwards through PortProxy.
```

- **Where it is wrapped.** `resolve_configurable` applies one more step, beside
  `maybe_wrap_document_hook`: when `key` is `CacheDepKey` and `spec.encrypt_values` is set,
  the raw adapter is wrapped before any proxy.
  - It is a `PortProxy`, so `backend_of()` unwraps it to the adapter as it does every
    resolution proxy (`keys.py:114-137`), and `implements()` still answers for the backend
    (`:142-151`). That keeps the capabilities consumers ask about: the grants cache's wiring
    check for `SupportsInvalidationPush` (`grants_cache.py:322`) and its tenancy check (`:330`),
    and `DocumentCache`'s L1 invalidation push (`document/cache.py:206`), which subscribes
    through the wrapper's forwarded `subscribe_invalidations`.
  - Sitting under them, it leaves interceptors, tracing and the port policy seeing the same
    calls as today. The resolved port is cached already wrapped, so every call through `ctx.cache` is sealed.
    `backend_of()` still reaches the bare adapter, as through every proxy; it is for reading
    the backend's own report, not for calls (`keys.py:114-125`), and no forze consumer writes
    a cache value through it.
  - With no `KeyringDepKey` wired, resolution refuses with `configuration`
    (`core.crypto.cache_encryption_wiring`, proposed). This is the fail-closed shape of
    `IdempotencySpec.encrypt_result`.
- **Layering.** The decorator lives in `integrations`, and the wrap step in `execution`. That
  respects the `forze.application` layer contract, hooks > execution > integrations >
  contracts (`pyproject.toml:1048-1055`), and nothing imports `forze_kits`.
- **The sealed value.**
  - The plaintext is a one-byte kind tag followed by the body: `0x00` + JSON bytes, or `0x01`
    + raw bytes. A bytes value therefore comes back as bytes and JSON comes back parsed,
    exactly as the value contract promises.
  - The keyring seals it, and the backend stores the one-key payload wrapper
    `{"__fz_enc__": <b64 envelope>}`, the same recognizable shape the message plane uses, so
    [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md) can recognize it.
- **AAD and scope.**
  - The AAD is `payload_aad("cache.value", tenant, f"{len(spec_name)}:{spec_name}:{key}")`.
    The domain `cache.value` is distinct from `DocumentCache`'s `cache`, so the two can never
    open each other's entries. The length prefix keeps a spec name and a key from running
    together.
  - The tenant is the one whose keyspace the entry lands in. The wrapper reads it on every call,
    never at resolve time, from one adapter method, `keyspace_tenant()` (proposed):
    - a tenant-aware adapter gives `require_tenant_if_aware()`, the tenant whose prefix the key
      carries;
    - an adapter whose namespace resolves per tenant gives the tenant it resolves for, with or
      without `tenant_aware`. That is a Redis cache with a dynamic namespace, which resolves it
      for the bound tenant (`forze_redis/adapters/base.py:71-89`, through
      `_tenant_id_for_resolve()`, `tenancy/mixins.py:91-110`);
    - any other adapter gives `None`: the deployment scope of [RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md)
      S2. A deployment-wide key written during one tenant's request therefore still opens in
      another's.

    A cache adapter without `keyspace_tenant()` is refused at resolve under `encrypt_values`, with
    `core.crypto.cache_encryption_wiring`, rather than sealed under a guessed scope.
  - The same value is passed as the keyring scope, so the AAD and the authorization name the
    same tenant (RFC 0102 S3).
- **Operations.**
  - `set`, `set_many`, `set_versioned` and `set_many_versioned` seal each value. `get` and
    `get_many` open each value found.
  - `exists`, `delete` and `delete_many` pass through untouched.
  - The adapter's invalidation stream carries keys, not values, and is unchanged;
    `subscribe_invalidations` forwards to the adapter.
- **The version is not in the AAD.** `get(key)` returns the current body without its
  version, so a reader could not rebuild a version-bound AAD.
  - Within one key, a party who can write the backend can therefore put back an older sealed
    body of the same key, with a fresh TTL, and do it again later. No TTL bounds that replay:
    the AAD binds no time and no version. A value that must be fresh against a backend writer
    carries its own issued-at or version inside the sealed plaintext, and the app checks it.
  - It cannot move a body to another key, cache or tenant.
- **Reads that do not open.**
  - A value that is not a wrapper is legacy plaintext from before the flag was set. [RFC
    0103](0103-strict-ciphertext-acceptance-across-every-decoder.md) decides it under the
    source `cache_value:<spec>`, and a refusal reads as a miss.
  - A wrapper that fails to open raises, under RFC 0103's R1, as `DocumentCache` does today.
  - **A legacy value shaped like the wrapper.** The value contract allows any JSON, so an app may
    have cached a one-key `{"__fz_enc__": …}` object itself. Once the flag is on, a read takes it
    for a wrapper, fails to open it and raises. It never returns as a value or a miss. Enabling
    the flag on a cache that may hold such a value therefore starts from an empty keyspace:
    clear its keys, or move it to a keyspace no earlier writer used. Each adapter states what
    gives it one:
    - Redis builds keys from the configured `namespace`, never the spec name
      ([`factories/cache.py`](../src/forze_redis/execution/deps/factories/cache.py) :36–38;
      [`adapters/cache.py`](../src/forze_redis/adapters/cache.py) :159–160). Two specs on one
      namespace share entries, so only a new `namespace` is a new keyspace.
    - The mock's namespace defaults to the spec name
      ([`factories.py`](../src/forze_mock/execution/factories.py) :879), so there a new spec
      name is one.

    After enabling, an app's value of that shape is sealed like any other and never collides.
  - **Legacy entries drain within the longest TTL any writer set before enabling.** A per-entry
    `ttl` or `CacheSpec.age_ttl.max_ttl` can exceed `CacheSpec.ttl`. The clock starts when the
    last instance without the flag stops writing. To drain sooner, clear the keyspace when
    enabling. The mock accepts a TTL but never expires an entry
    ([`cache.py`](../src/forze_mock/adapters/cache.py) :151–152), so on the mock nothing drains:
    clear its state when enabling.
- **`DocumentCache`.** It keeps its own seal. Under `encrypt_values` a field-encrypted
  document's body is sealed twice. That costs one extra AEAD call on an already-cached data
  key, which is small next to the network round trip, and it keeps the document seal
  independent of how the cache is configured.

### Alternatives considered

- **Seal in `CacheDeps.__call__`.** Shorter, but `CacheDeps` lives in `contracts`, which may
  not import the integration that seals.
- **A wrapper the app applies itself.** No framework change at all. It leaves every
  consumer, `DocumentCache` included, holding the bare port, and leaves the AAD to each app.
  This is what apps do today.
- **Store the raw `FZEv` envelope as a bytes value.** Saves the base64. But it cannot be told
  from an app that legitimately caches a sealed blob, and it bypasses the wrapper shape RFC
  0103 recognizes.
- **Bind the tenant always.** A shared key in a deployment-wide cache would then fail for
  every tenant but the writer's.

## 6. Tests

- **Cache conformance.** `tests/support/cache_conformance.py` runs again with
  `encrypt_values=True` over the Redis and mock adapters:
  - get, get_many, versioned get, TTL, delete and exists keep their semantics;
  - bytes come back as bytes, and JSON parsed.
- **Tenant and purpose** (F4 gate):
  - a body copied to another key, another cache or another tenant's keyspace fails to open;
  - on a Redis cache with a per-tenant dynamic namespace and `tenant_aware=False`, a body copied
    between two tenants' namespaces under the same logical key fails to open;
  - a deployment-wide cache opens across tenants;
  - a `DocumentCache` entry and a general entry under the same pk never open as each other.
- **Downgrade** (F4 gate). Plaintext planted in the backend follows RFC 0103: read under
  `tolerate`, a miss under `reject`. A tampered wrapper raises in both, and so does a legacy
  plaintext value shaped like the wrapper.
- **Replay.** An older sealed body of the same key, put back with a fresh TTL, opens. That pins the
  stated limit, so the docs' wording cannot drift into a freshness claim.
- **Wiring:**
  - `encrypt_values` without a keyring refuses at resolve, and so does a cache adapter without
    `keyspace_tenant()`;
  - the resolved port's proxy chain holds the wrapper, and `backend_of` reaches the adapter;
  - with `encrypt_values` on a Redis cache with invalidation push, the grants cache wires
    (`implements(port, SupportsInvalidationPush)` is true through the wrapper), and
    `DocumentCache`'s L1 receives a pushed invalidation;
  - the tenant is read per call: two tenants through one cached port seal under their own
    scopes.
- **What is visible.** The raw backend holds no plaintext value. Keys and TTLs are unchanged.
- **Benchmark.** A cache get/set A/B in `tests/perf/` against the merge-base, run with the
  flag off and on. The flag-off leg must show no regression.

## 7. Docs

- [`encryption-matrix.md`](../pages/docs/reference/encryption-matrix.md):83. **Fixed
  regardless of this RFC.**
  - The general-cache row states that `DocumentCache` seals field-encrypted bodies (SQLite
    always) and that L1 stays in memory.
  - Once this RFC ships, it adds `encrypt_values`.
- [`caching.md`](../pages/docs/data-events/caching.md): an "Encrypting cached values" section
  covering what is sealed, what stays visible, the scope rule, same-key replay, and enabling:
  clear the keyspace if it may hold a value shaped like the wrapper, and otherwise expect legacy
  entries to drain within the longest TTL any writer set before enabling. It says the mock never
  expires an entry, so its state is cleared instead.
- [`encryption.md`](../pages/docs/identity-tenancy-enc/encryption.md) (:85-86, "Not
  encrypted: … the general **cache**"): corrected in P0 the same way, and linked to the new
  section once it exists.

## 8. Out of scope

- **A coverage floor for caches.** A `required_encryption`-style rule that refuses an
  unsealed cache under a posture is [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)'s
  preset question, if ever.
- **Searchable leakage posture** (F4 F-13's other clause). It concerns deterministic
  searchable fields, not caches, and belongs to RFC 0100's evidence.
- **Hiding keys.** An HMAC-of-key mode would break the adapters' prefix invalidation and
  tenant filtering. It is not offered.
- **The L1.** It stays plaintext in memory by design.

## 9. Risks

- **"Encrypted cache" read as "nothing leaks".** Keys often carry meaning, such as
  `user:42:session`. Mitigation: the docs list what stays visible first.
- **Per-call cost.** One AEAD call per value on a cached data key, and a KMS round trip only
  when the keyring misses. Mitigation: opt-in, and the benchmark in §6.
- **A tenant-aware flag set wrongly on the adapter.** Entries then seal under the wrong
  scope. Accepted: the same flag already decides the keyspace, so the two cannot disagree
  silently.

## 10. Unresolved questions

- **Do `get_many` refusals become misses one by one?** (row 13). Per-entry misses are the
  leaning, matching `DocumentCache`'s per-entry decode. The alternative fails the batch.
  Execution decides from the conformance battery.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `ASSUMED` | Demand-gated. Framework-written values are already sealed (`DocumentCache`) or not sensitive (grants markers), and no app has asked. The design is fixed so a request can be built directly. |
| 2 | `ASSUMED` | One opt-in `CacheSpec.encrypt_values`, default off. Changing what every cache writes is a release decision no one has requested. |
| 3 | `ASSUMED` | The decorator is a `PortProxy` that overrides the value methods and forwards the rest. It wraps the raw adapter inside `resolve_configurable`, before every proxy and before the port is cached, so every consumer gets it, and `backend_of()`/`implements()` still answer for the adapter, so capability checks such as `SupportsInvalidationPush` keep working. `contracts` cannot import the integration that seals, and an app-applied wrapper would miss framework consumers. |
| 4 | `ASSUMED` | Values only. Keys, TTLs, existence, sizes, invalidation messages and access patterns stay visible, as the package scopes it. Hiding keys would break prefix invalidation and tenant filtering. |
| 5 | `ASSUMED` | The AAD binds `cache.value`, the spec name and the key, length-prefixed, plus the tenant scope. The domain is distinct from `DocumentCache`'s `cache` so the two never open each other's entries. |
| 6 | `ASSUMED` | The tenant scope is the tenant whose keyspace the entry lands in, read per call through the adapter's `keyspace_tenant()`: a tenant-aware adapter's tenant, a per-tenant namespace's resolve tenant (with or without `tenant_aware`), otherwise RFC 0102's deployment scope. An adapter that cannot answer is refused at resolve. Binding the tenant always would break shared keys in deployment-wide caches. |
| 7 | `ASSUMED` | The version of a versioned entry is not bound, because a reader cannot learn it to rebuild the AAD. A backend writer can therefore put back an older body of the same key with a fresh TTL, as often as it likes; no TTL bounds that replay. Freshness against a backend writer is the app's, inside the sealed value. |
| 8 | `ASSUMED` | Values are stored as the one-key payload wrapper over a kind-tagged plaintext, so bytes and JSON round-trip as the value contract promises and RFC 0103 recognizes sealed entries. |
| 9 | `ASSUMED` | `DocumentCache` keeps its own seal, accepting a double seal under `encrypt_values`. The extra AEAD call on a cached data key is cheap, and the document seal stays independent of cache configuration. |
| 10 | `ASSUMED` | L1 is not encrypted. It is in-process memory inside the trust boundary, and the package itself advises against the overhead. |
| 11 | `ASSUMED` | Without a keyring, resolution refuses (`core.crypto.cache_encryption_wiring`, proposed), never writing plaintext. This is the same fail-closed shape as `IdempotencySpec.encrypt_result`. |
| 12 | `ASSUMED` | The stale matrix row (`encryption-matrix.md:83`) and its twin in `encryption.md` (:85-86) are corrected now, independent of the decorator, since both understate what already ships. |
| 13 | `OPEN` | Whether a `get_many` entry that RFC 0103 refuses becomes a miss for that entry alone or fails the batch; a wrapper that fails to open raises either way (R1). Per-entry misses are the leaning, matching `DocumentCache`'s per-entry decode. Settled in P1 by the cache conformance battery run under `encrypt_values`. |
| 14 | `ASSUMED` | Enabling the flag recognizes any stored one-key `{"__fz_enc__": …}` object as a wrapper, so a legacy app value of that shape raises on read. Enabling therefore starts from an empty keyspace when the cache may hold one: clear it, or move to a keyspace no earlier writer used, which on Redis means a new `namespace` (the spec name never reaches its keys) and on the mock a new spec name. Otherwise legacy entries drain within the longest TTL any writer set before enabling, counted from the last write without the flag; the mock never expires an entry, so there they stay until cleared. |

## 12. Phasing

- **P0, now, docs only.** Correct the matrix row (§7).
- **P1, on request.** One PR: `encrypt_values`, the decorator, the wrap step, conformance,
  benchmark and docs. It can ship before RFC 0103. Plaintext then reads as legacy under the
  default `tolerate`, and the gate plugs in when RFC 0103 lands.
