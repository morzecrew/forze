# RFC 0102 — Keyring cache scoping, separate budgets and revocation fencing

- **Status:** 🚧 In progress — P1 shipped (#1108). P2 (`DataKeyBudget`) shipped (#1119). The secure-profile budget numbers wait on a
  benchmark and a cryptographic review (§10).
- **Scope:** Hardening of the shipped `Keyring` before any new envelope format, in five parts,
  all inside the keyring and the call sites that hand it a tenant.
  - **Cache identity:** entries are found by the key they were resolved or unwrapped under. The
    encrypt path keys on key id, version and suite, and the decrypt path on scope, key id,
    version, suite and wrapped bytes. Today the keys are key id alone and wrapped bytes alone.
  - **Scope:** every keyring call names a scope. `tenant=None` becomes the deployment's own
    scope and is authorized like a tenant. The one context-free decoder gets an explicit,
    counted `decrypt_unscoped`.
  - **Budgets:** separate encrypt and decrypt limits in a `DataKeyBudget`. `max_dek_messages`
    and `dek_ttl_seconds` stay as aliases, and the defaults do not change.
  - **Fencing:** a generation counter keeps a fill that straddles `purge()` out of the cache.
    A new `revoke()` also stops in-flight streams and frozen snapshots. A forked child revokes.
  - **Authorization inputs:** the tenant-to-key-id map expires with the decrypt bound.

  No wire format change. `BytesCipherPort`, `FieldCipherPort`, `StreamingBytesCipherPort` and
  `KeyRef` keep their signatures. One behaviour change: `tenant=None` stops skipping the
  key-id guard (§5.2). Not covered: AES-GCM-SIV or any other suite (RFC 0104, RFC 0100), the
  presets that require finite budgets (RFC 0100), plaintext acceptance (RFC 0103), and a
  cross-process revocation broadcast (§8).
- **Related:** [`keyring.py`](../src/forze/application/integrations/crypto/keyring.py)
  (`_FrozenFieldCipher` :88, `_ActiveDataKey` :217, `_CachedDek` :247, `_ChunkedStreamOpener`
  :264, `Keyring` :304, `purge` :385, `freeze_decryptor` :981, `_active_data_key` :1008,
  `_unwrap` :1060, `_authorize_key_id_value` :1157);
  [`module.py`](../src/forze/application/execution/crypto/module.py) (`CryptoDepsModule` :35);
  [`ports.py`](../src/forze/application/contracts/crypto/ports.py)
  (`LockableKeyManagementPort` :115, `BytesCipherPort` :140, `FieldCipherPort` :185);
  [`directory.py`](../src/forze/application/contracts/crypto/directory.py)
  (`TenantTemplateKeyDirectory` :160);
  [`value_objects.py`](../src/forze/application/contracts/crypto/value_objects.py)
  (`CryptoKeyringStats` :61);
  [`codec.py`](../src/forze/application/integrations/crypto/codec.py) (capability protocols
  :118-157, `freeze_for_decrypt` :402);
  [`key_management.py`](../src/forze_kms/local/adapters/key_management.py)
  (`LockableKeyManagement`); [`instance.py`](../src/forze/base/primitives/instance.py) (the
  fork-hook precedent :17-18); [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
  (`KeyIdentity`, `CryptoEvidence`, presets, error family);
  [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md);
  [RFC 0104](0104-envelope-v2-an-authenticated-header-and-dispatch-by-suite.md);
  [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md);
  [RFC 0001](0001-dst-production-grade.md) (the DST harness the lifecycle tests run on);
  [KMS docs](../pages/docs/integrations/kms.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document
  F2 §"Keyring hardening (before V2)" and document F4 §F-04 with its "DST/lifecycle" and
  "Tenant and purpose" gates, adopted with RFCs 0098–0116.

---

## 1. Summary

The keyring caches data keys so that a KMS round trip is paid once per key, not once per value.
This RFC makes what it caches answer to what it was resolved under. A decrypt-cache hit then
proves that this exact wrapped key was unwrapped under this key id, for a call authorized in
this scope. A cached decision also stops outliving the event that should end it: a purge, a
revocation, a fork or an expiry.

```python
deps = CryptoDepsModule(
    kms=kms,
    directory=TenantTemplateKeyDirectory(template="tenant/{tenant_id}/kek", default_key_id="app"),
    budget=DataKeyBudget(encrypt_ttl=timedelta(minutes=5), decrypt_ttl=timedelta(minutes=5)),
)

kms.on_lock(keyring.revoke)   # opt in: a lock stops in-flight streams too, not only new fills
```

The defaults keep today's behaviour: 2^20 seals per active data key and no TTL. The package's
provisional numbers (5 minutes and 2^16 seals) wait on the benchmark in §6.

## 2. Motivation

The keyring is the one path every sealed value's data key takes: fields, object storage,
payloads, idempotency results, search snapshots, sealed series, sealed SQLite, TOTP secrets and
Temporal payloads. So its cache decides how far a KMS refusal, a rotation or a revocation
reaches. Three gaps:

- **An entry is not tied to the key it came from.** The encrypt cache is keyed by key id alone
  (`keyring.py:338-344`, lookup at :1024). A directory that starts returning a new
  `KeyRef.version` for the same id keeps sealing under the cached data key until its uses run
  out or its TTL passes. The decrypt cache is keyed by wrapped bytes alone (:346-352). The
  local KMS binds a wrapped blob to its key id in its own AAD (`key_management.py:224-226`), but
  a cache hit never asks it, so the cache cannot carry that binding forward.
- **A cached decision outlives the event that should end it.** No generation counter exists,
  so nothing distinguishes a fill that started before a `purge()` from one that started after
  (`_active_data_key` awaits the KMS at :1037 and publishes at :1051-1054; `_unwrap` likewise
  at :1093-1101). The shipped lockable backend never suspends in its async methods
  (`key_management.py:491-497`), so this concerns any lockable backend that awaits. The
  key-id guard's own input, the tenant-to-key-id map (:354), is a cache too and belongs under
  the same bounds (§5.5). A forked child inherits every cached data key and seal counter.
- **One limit covers two risks.** `max_dek_messages` bounds seals per active data key, which is
  a nonce budget. `dek_ttl_seconds` bounds the live window on both paths at once
  (:329-334). A deployment cannot ask for short decrypt residency and long encrypt reuse, and
  nothing bounds plaintext bytes per key.

## 3. Current state

- **Shipped, and kept:**
  - an opt-in TTL on both paths, `dek_ttl_seconds` (default `None`), forwarded by
    `CryptoDepsModule` (`module.py:50-54`, `:97`) and enforced on the monotonic
    `current_time_source()` (`keyring.py:426-439`), on encrypt hits (:762-766, :1026-1030) and
    decrypt hits (:443-459). It shipped in 0.5.0 (#260, CHANGELOG "Cached data keys honor a
    TTL").
  - the key-id/tenant guard before any cache lookup on the async paths
    (`_unwrap` :1067-1076, `ensure_unwrapped` :734-738, the stream paths :619 and :685), and
    in `ensure_unwrapped_sync` (:857-858). 0.5.0, "Confused-deputy guard on decrypt".
  - `repr` suppression on every cached key (:102, :222-228, :252, :277, :338-352).
  - `purge()` on lock through `LockableKeyManagementPort.on_lock` (:377-381, :385-400;
    0.26.0). Its docstring states the limit this RFC addresses: "It cannot reach what an
    operation already in flight holds: a stream being sealed or opened, or a decrypt snapshot
    taken for one batch, finishes with its key."
  - a fresh data key per stream (`encrypt_stream` :554-556), so stream chunks never share a
    key with other values.
  - 64 bounded fill-lock stripes chosen by CRC32 of the key id (:357-365, :417-422). The sync
    path takes no lock and never awaits (:870-877).
- **What a `None` tenant means.** The ports document `None` as "skips the check (single-key)"
  (`ports.py:173`; `keyring.py:1119`). The guard returns early on `None` (:926-927,
  :1164-1165), and the cache slot for it is `"\x00none"` (:64). `TenantTemplateKeyDirectory`
  resolves `None` to its `default_key_id` (`directory.py:194-195`). Deployment-wide stores
  seal and open with `None` by design: sealed series (`series/codec.py:81`), sealed SQLite and
  TOTP secrets.
- **The sync paths rely on the pre-pass.** `decrypt_sync` and `decrypt_envelope_sync` take no
  tenant and run no guard (:793-820). Their docstrings require a prior `ensure_unwrapped`,
  which authorizes. `freeze_decryptor(envelopes)` takes no tenant either (:981-1004). The
  codec calls it right after its tenant-scoped pre-pass (`codec.py:402-434`), and the
  snapshot carries a plain dict and no scope (:88-147).
- **Counters.** `CryptoKeyringStats` holds generated, unwrapped, encrypt hits, decrypt hits and
  cold misses (`value_objects.py:61-84`), exported by `instrument_crypto`
  (`execution/observability.py:549`).

### The package's claims, checked

| Claim (F2) | Verdict |
| --- | --- |
| "Default max messages 2^20, no TTL" | **Half wrong.** 2^20 is right (`keyring.py:318`, `module.py:47`). A TTL exists on both paths, opt-in, since 0.5.0. Its default is `None`. |
| "Lock purge doesn't remove in-flight frozen snapshots/streams" | Correct, and the keyring says so itself (:394-395). |
| Cache keys are key id / wrapped bytes | Correct (:338-352). Neither provider, version, purpose nor scope appears. |
| "Check tenant/key-directory ownership before every unwrap and on cache hits, including frozen snapshots" | **Partly shipped.** The async paths and the sync pre-pass authorize on hits and misses. `decrypt_sync`, `decrypt_envelope_sync` and the frozen snapshot rely on the pre-pass. |
| "Ensure `tenant=None` is explicit single-key capability" | The ports already call it single-key. It is an argument default, not a declared capability. |
| "Keep striped locks bounded and async I/O out of sync path" | Already true (:357-365, :870-877). Kept. |
| "Protect against stale async fill publishing after revocation" | No generation exists. Not reachable with the shipped lockable backend, which never suspends. |
| "Use a unique DEK per stream/object where practical" | Shipped for streams. A whole-value `upload()` shares the active data key (:486-508). §8 keeps that. |
| "Propagate generation change through existing rotation/lifecycle channels" | The only channel is `on_lock` → `purge` (0.26.0). |

## 4. Goals / Non-goals

**Goals**

- A cache hit implies the authorization a miss would have run. No path returns a data key that
  another scope's call cached.
- `None` is a scope the deployment declared, authorized like a tenant, never a skipped check.
  Unscoped decryption exists only as a named, counted method.
- Encrypt reuse and decrypt residency are bounded separately. Every seal counts.
- A fill that straddles a purge never reaches the cache. A revocation stops in-flight work at
  its next frame. A forked child starts with nothing cached.
- Defaults unchanged. A deployment that sets nothing sees today's numbers.

**Non-goals**

- **Not a new suite.** AES-GCM-SIV and multi-suite reads are RFC 0104's registry over RFC
  0100's suite ids: "a separate suite, not a silent algorithm swap".
- **Not plaintext acceptance.** What a decoder does with a value that is not ciphertext is RFC
  0103's question. This RFC owns which key opens a value that is.
- **Not instant fleet-wide revocation.** No in-process mechanism proves it (§8). The bound is
  the longer cache TTL plus a key disabled at the KMS, and it excludes work in flight (§5.4).
- **Not memory erasure.** `purge` and `revoke` drop references. Python `bytes` and PyCA key
  objects are not zeroed, and copies may persist (§9).

## 5. Design

### 5.1 Cache identity

```python
# Private keys. Once RFC 0100 lands, they are built from its KeyIdentity (the decrypt key adding the call scope), with no behaviour change.
_EncKey = tuple[str, str | None, str]                     # (key_id, key_version, suite); id and version as the directory named them
_DecKey = tuple[str | None, str, str | None, str, bytes]  # (scope, key_id, key_version, suite, wrapped_dek); scope None is S2
```

- **Encrypt path.** The lookup uses the directory's `KeyRef`, id and version, and the suite.
  Repointing a version therefore takes effect at the next seal, not when the old data key wears
  out.
  - Scope is not part of this key. Under a per-tenant directory the key id already names the
    tenant.
  - Under a static directory, tenants share one key because the deployment declared that. The
    AAD still binds the tenant everywhere it does today.
- **Decrypt path.** The lookup uses scope, key id, version, suite and wrapped bytes. A hit
  therefore means three things:
  - this blob was unwrapped by the KMS;
  - it was unwrapped under this key id;
  - the unwrap was for a call authorized in this scope.

  The encrypt-side fill seeds the decrypt cache under the sealing call's scope (today it seeds
  by wrapped bytes, :1054).
- **Deriving `KeyIdentity`.** [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
  leaves to this RFC which component derives a `KeyIdentity` and how caches use it (§5.3 there).
  The keyring derives it at fill time, and it names the KEK, because `key_id` is the directory's
  `KeyRef`: provider namespace from its KMS, key id and version from that `KeyRef`, purpose
  `key_wrap`, algorithm the provider's wrapping algorithm or `None` when the provider does not
  report one, and scope the key's own: the tenant id where the directory gives that tenant its
  own key (an S1 call under a per-tenant directory), `None` for a deployment-wide key (every S2
  call, below, and every call under a static directory). The data keys' AEAD is not the
  identity's algorithm; it enters the cache keys as `suite`. The two cache keys are the
  identity's fields that vary within one keyring, plus `suite`; the decrypt key
  also carries the call scope (the S1 tenant, or `None` for S2), because a hit must carry the
  authorization of the call that filled it (row 2). The two are not in conflict:
  `KeyIdentity.scope` names the key, so a deployment-wide key is `None` even under an S1 call,
  and the decrypt cache key carries that call's tenant separately.
- **Where `suite` comes from.** On encrypt, the wired AEAD's `algorithm`
  ([`aead.py`](../src/forze/base/crypto/aead.py) :38); on decrypt, the label the envelope
  records, which `ensure_algorithm` already checks
  ([`envelope.py`](../src/forze/base/crypto/envelope.py) :157). RFC 0100's suite id replaces the
  label when RFC 0100 P1 lands. One keyring has one AEAD today, so `suite` is constant in P1. It
  is in the keys from P1 so that RFC 0104's multi-suite reader, which puts two AEADs behind one
  keyring, builds on a shipped cache instead of changing it: a data key cached under one suite
  is never returned for another.
- **What stays out of the key.**
  - *Provider namespace and purpose.* One keyring has one KMS and one KEK purpose (`key_wrap`).
    They are constant per cache and add nothing.
  - *Provider namespace.* A KMS that multiplexes providers behind one `KeyManagementPort` would
    need it. None exists (§8).

### 5.2 Every call names a scope

| Rule | Statement |
| --- | --- |
| **S1** | `tenant=TenantIdentity(t)` is tenant scope: the envelope's key id must be `t`'s current or previous key. This is today's guard. |
| **S2** | `tenant=None` is the **deployment scope**. The key id must be `directory.resolve(None)`'s key or its previous key. Under `StaticKeyDirectory` nothing changes. Under `TenantTemplateKeyDirectory` that key is `default_key_id`, so a deployment-scoped call cannot unwrap under a tenant's key. |
| **S3** | A call site that binds a tenant into its AAD passes that same tenant as its scope. The AAD and the authorization cannot name different tenants. A census test enforces it (§6). |
| **S4** | Unscoped decryption is a separate method, `Keyring.decrypt_unscoped(blob, *, aad)`, on no port. A capability protocol discovers it, the way `codec.py:118-157` discovers snapshots. It is counted (`unscoped_decrypts`) and reported as evidence ([RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md) `CryptoEvidence`), so a strict preset can refuse it. |

- **Who uses S4.** Its only caller in `src/` is the Temporal codec. The codec's module
  docstring records context-free decode as its design (`forze_temporal/kernel/crypto.py:8-18`),
  and its `decode` passes no tenant (:83). P1 therefore moves that decode to `decrypt_unscoped`
  in the same change as S2, wherever the cipher offers it.
  - The codec takes any `BytesCipherPort` (`crypto.py:52`, `encrypting_data_converter` :121),
    so it probes a `_SupportsUnscopedDecrypt` capability. A cipher without the method keeps
    today's call, the port's `decrypt` with no tenant, and what `None` means there stays that
    cipher's own contract.
  - Later, [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md)'s bound mode
    carries the tenant with the payload, so new payloads take S1, and the S4 path is left to
    legacy payloads under RFC 0103's declared allowance.
- **How the sync paths learn the scope.** The concrete `Keyring.decrypt_sync`,
  `decrypt_envelope_sync` and `freeze_decryptor` take a keyword `tenant`. The `FieldCipherPort`
  protocol is unchanged.
  - The codec passes `tenant=` when its cipher implements a `_SupportsScopedDecrypt`
    capability, the same pattern as `_SupportsFieldDecryptSnapshot`. Otherwise it calls as
    today.
  - Called without a tenant, the keyring applies S2.
  - `freeze_decryptor(envelopes, *, tenant)` takes the scope. The leaning, still `OPEN` (row
    16), is that it re-authorizes each envelope against the warm map, exactly as
    `_authorize_key_id_sync` does (:916-956), so a cold map raises `cipher_not_warm`. Either
    way, the snapshot records its scope and the fence it was taken under (§5.4).
- **Behaviour change (S2).** In-tree callers are threaded in the same change. An app that calls
  the keyring directly with `None` for envelopes sealed under a tenant key now gets
  `core.crypto.key_id_unauthorized`. The fix is to pass its tenant, or to call
  `decrypt_unscoped` and be counted. The CHANGELOG marks it **behaviour change**.

### 5.3 Separate budgets

```python
@attrs.define(frozen=True, slots=True, kw_only=True)
class DataKeyBudget:  # proposed, forze.application.contracts.crypto
    encrypt_max_uses: int = 1 << 20        # seals per active data key (today's max_dek_messages)
    encrypt_max_bytes: int | None = None   # plaintext bytes sealed per active data key
    encrypt_ttl: timedelta | None = None   # lifetime of a cached active data key
    decrypt_ttl: timedelta | None = None   # lifetime of an unwrapped data key and of a tenant→key resolution
    stream_max_chunks: int = 1 << 32       # chunks sealed under one stream's data key
```

- **Wiring.** `CryptoDepsModule(budget=DataKeyBudget(...))`, forwarded to `Keyring(budget=...)`.
  - The aliases build a budget: `max_dek_messages` sets `encrypt_max_uses`, and
    `dek_ttl_seconds` sets both TTLs.
  - Setting an alias and `budget` together refuses with `configuration`.
  - Values are validated in `__attrs_post_init__`: integers positive, TTLs above zero.
- **What counts.**
  - Every seal on a whole-value path counts, async and sync, and so does the re-seal of a
    retried operation: each attempt draws a nonce.
  - Every stream chunk counts against that stream's own key. `encrypt_stream` refuses past
    `stream_max_chunks`.
  - `warm()` still does not consume (:704-713).
  - Opens are not counted against a use bound, because no nonce is drawn on open. The decrypt
    side is bounded by time. A forgery bound would also need failed-open counts; none is claimed
    (row 12), so opens stay uncounted until a security target asks for it.
- **Retirement.** The check runs before each seal, against the counts that seal would reach. A
  key is used only if one more use stays within `encrypt_max_uses` and its sealed bytes plus
  this plaintext's length stay within `encrypt_max_bytes`. Otherwise it is retired and the seal
  takes a fresh key. The decrypt cache keeps a retired key until `decrypt_ttl` or eviction, so
  a read-after-write still hits.
  - A seal reserves its use and its bytes when it takes the key, so concurrent seals cannot
    share the last of a budget.
  - A single plaintext longer than `encrypt_max_bytes` fits under no key. Its seal refuses
    with `validation`, proposed code `core.crypto.value_over_budget`, before any KMS call. A
    deployment sets the bound above its largest whole value; streams are bounded by
    `stream_max_chunks` instead.
- **Defaults are today's.** [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)'s
  presets may require finite TTLs. The numbers are §10.
- **Arithmetic is illustrative.** The package works out random-nonce collision as roughly
  q(q−1)/2^97: about 2^-57 per key at 2^20 seals, 2^-65 at 2^16. It labels these "illustrative
  only", and they leave out total blocks, tag size, forgery attempts and key count.
  - Docs claim no bound until a security target exists (row 12).
- **Fleet.** Each process generates its own active data keys: a miss calls `generate_data_key`
  (:1037). Two processes never seal under one key unless one forked the other (§5.4), so the
  per-key budget is the fleet budget for that key.

### 5.4 Generations, revocation and fork

```python
class Keyring:
    _generation: int   # bumped by purge() and revoke(): a fill publishes only in the generation it started in
    _fence: int        # bumped by revoke() only: streams, openers and snapshots check it per frame / open

    def purge(self) -> None: ...    # contract unchanged: drop every cache; in-flight work finishes
    def revoke(self) -> None: ...   # purge, then fence: in-flight work stops at its next frame or open
```

- **Straddling fills.** `_active_data_key` and `_unwrap` read both counters before the KMS
  await and compare after.
  - *Generation moved (a purge).* The result serves the call that asked, since in-flight work
    finishes, as `purge` promises. It is not published.
  - *Fence moved (a revoke).* The result is dropped. The resolution runs once more, and meets
    the KMS as it now is: `core.crypto.locked` from a locked backend, the new key after a
    repoint.
  - *Fence moved twice.* It raises `unavailable`, the kind `core.crypto.locked` already uses
    (`key_management.py:311-314`), with the proposed code `core.crypto.key_revoked` (family in
    RFC 0100).
- **Cancellation.** A fill cancelled mid-await publishes nothing. The stripe lock releases
  through `async with`, as today.
- **Stopping in-flight work.** `revoke()` stops `encrypt_stream`, `decrypt_stream`,
  `_ChunkedStreamOpener.open_frame` and the frozen snapshot's `decrypt_envelope_sync`. Each
  captures `_fence` and raises `core.crypto.key_revoked` at its next frame or open once it has
  moved.
  - The streams capture the fence on entry, before any await, never after the data key
    arrives. `encrypt_stream` awaits `generate_data_key` (`keyring.py:555`), and
    `decrypt_stream` and `open_chunked_stream` await the key-id guard and `unwrap_data_key`
    (:619-620, :685-687). Each checks the fence again when the KMS call returns, so a revoke
    during it raises `key_revoked` instead of handing out the old key. `open_chunked_stream`
    gives the opener the value it captured on entry.
  - Plaintext a decrypt stream already yielded was authenticated chunk by chunk.
  - What a half-sealed upload leaves behind is the storage adapter's existing failure path,
    unchanged.
- **Soft and emergency are two calls.**
  - `purge()` is soft rotation: bounded existing work finishes. `on_lock` keeps calling it,
    because the KMS docs promise that an in-flight operation finishes (`kms.md:344-351`).
  - `revoke()` is the emergency path: no new use, and in-flight work stops where it can. An
    app that wants a lock to stop in-flight work registers `kms.on_lock(keyring.revoke)`
    itself. `on_lock` already takes any callback.
  - [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md)'s epoch raises
    and new withdrawals are the other planned caller.
- **Fork.** One module-level `os.register_at_fork(after_in_child=...)` hook walks a
  `weakref.WeakSet` of live keyrings and revokes each in the child: it empties the caches and
  bumps both the generation and the fence. The precedent is the module-level hook at
  `instance.py:17-18`. It is one hook, not one per keyring, because fork hooks cannot be
  unregistered and per-instance hooks would accumulate.
  - A purge alone would not do: a stream open at fork keeps its data key outside the caches,
    and the bumped fence makes it refuse its next chunk in the child.
  - The hook also replaces the 64 fill-lock stripes. A stripe held across a KMS await in the
    parent stays held in the child, where no task exists to release it.
  - A child therefore never seals under its parent's key with a second, independent counter.
    The parent is untouched.
- **Scope of a revocation.** It is per process. Across a fleet, a key disabled at the KMS
  refuses every fill, and the cache lifetimes bound how long a process can go without one:
  - A cached active key keeps sealing until `encrypt_ttl` or `encrypt_max_uses` retires it,
    with no KMS call. A cached unwrapped key keeps opening until `decrypt_ttl`. The bound is
    the longer of the two TTLs (in P1, `dek_ttl_seconds`, which sets both).
  - A path with no TTL has no time bound: only the use bound on encrypt, and eviction on
    decrypt. A fleet-wide bound is claimed only where both TTLs are finite.
  - Work in flight is outside it. A stream or frozen snapshot holds its data key outside the
    caches and makes no further fill, so in another process it runs to its end. Its own length
    bounds it, not time. Only that process's `revoke()` or a restart stops it sooner.

### 5.5 The tenant-to-key-id map

- **Expiry.** `_tenant_key` entries (:354) carry the decrypt-side TTL expiry
  (`dek_ttl_seconds` in P1, `DataKeyBudget.decrypt_ttl` from P2) and the generation they were
  filled in. A stale entry is a miss, and the directory is read again.
- **Without a TTL.** Entries live until purge or eviction, like every other cache entry.
- **The previous-key lookup.** `_previous_key_id` stays uncached, for the reasons its docstring
  gives (:1132-1143).

### 5.6 Counters and evidence

- **New counters.** `CryptoKeyringStats` gains four:
  - `budget_rotations`: active keys retired by a bound, uses or TTL in P1 and bytes too from P2;
  - `fenced_fills`;
  - `unscoped_decrypts`;
  - `revocations`.

  `instrument_crypto` exports them under its existing labels: the keyring label, never a key
  id or tenant id.
- **Evidence.** `Keyring.budget` is readable as an input to RFC 0100's evidence. This RFC adds
  no posture rule. Whether a production deployment must set TTLs is a preset decision, and
  refusing existing posture-checked deployments here would be a silent default change.

### Alternatives considered

- **Scope in the encrypt key too.** This gives one data key per tenant even under a static
  directory: N times the KMS calls, for an isolation the deployment chose not to declare when
  it picked one key.
- **Keep `None` as skip, add a `strict_scope` flag.** `None` would then have two meanings
  forever, and the guard's strength would hang on a flag that nothing in a call site shows.
- **A scope type on the ports (`TenantIdentity | Deployment | Unscoped`).** Every third-party
  implementer of three ports would break, to serve one in-tree caller. A method on the
  concrete keyring serves it without that.
- **A per-entry process id instead of a fork hook.** That is a check on every seal in the hot
  path, against one callback at fork.
- **Lock means revoke.** That contradicts the documented lock semantics. An app that wants it
  registers one line.

## 6. Tests

- **Tenant and purpose** (F4 gate). Extends `tests/unit/test_forze/application/integrations/crypto/test_keyring.py`,
  plus a new `test_keyring_scope.py`:
  - **Two scopes, one wrapped key.** The same wrapped bytes read under two scopes: the second
    call misses and is authorized on its own.
  - **No cross-scope hits.** A data key cached by a tenant-A call is never returned to a
    tenant-B call, on the async, sync and frozen paths alike.
  - **S2.** Deployment scope refuses a tenant key under `TenantTemplateKeyDirectory` and passes
    under `StaticKeyDirectory`.
  - **Rotation overlap.** The previous key authorizes during an overlap and is never cached as
    the active one.
  - **Versions.** The same key id with two versions gives two encrypt entries. A version
    repoint takes effect on the next seal.
  - **Suites.** An envelope whose recorded suite differs from a cached entry's misses that
    entry.
  - **Regressions.** A cold sync call raises `cipher_not_warm`. A wrong AAD fails.
  - **Two providers, one key id.** Two keyrings over two KMS doubles share nothing, because the
    caches are per instance.
  - **Census.** An AST test in the shape of `tests/unit/test_determinism_guard.py`. Every
    keyring `decrypt`, `ensure_unwrapped`, `decrypt_stream` and `open_chunked_stream` call in
    `src/` passes a scope. Literal `None` is allowed only at the allowlisted deployment-wide
    stores (series, SQLite, TOTP). `decrypt_unscoped` is allowed only in the Temporal codec.
  - **Temporal fallback.** A `BytesCipherPort` double without `decrypt_unscoped` still
    decodes a legacy Temporal payload through its port `decrypt`.
  - **Not here.** "Wrong signed purpose" belongs to RFC 0107 and "unknown suite" to RFC 0104.
- **DST/lifecycle** (F4 gate). Runs on the RFC 0001 harness, with an awaiting lockable KMS
  double:
  - **Straddling fills.** A purge while a fill awaits: the result serves its call and is not
    cached. A revoke at the same point: the result is dropped, and the re-resolution raises
    `core.crypto.locked`.
  - **Cancellation.** A fill cancelled mid-await publishes nothing and frees its stripe.
  - **Clocks.** TTL expiry on the virtual monotonic clock. A wall-clock rollback does not
    extend a TTL.
  - **Budgets.** Uses and bytes overflow. The next seal regenerates the key, and `warm` does
    not consume. A seal that would cross the byte bound takes a fresh key, so no key ever
    seals past it, and a value longer than the bound refuses with `value_over_budget`.
  - **Fork.** A subprocess forks after `warm`. The child's first seal costs a KMS call, and the
    parent's counter is untouched. A stream open at fork refuses its next chunk in the child
    with `key_revoked`, and a child forked while a fill held a stripe fills that key without
    hanging.
  - **In-flight work.** A stream and a frozen snapshot in flight finish across `purge()` and
    stop with `key_revoked` across `revoke()`. A revoke while `encrypt_stream`,
    `decrypt_stream` or `open_chunked_stream` awaits the KMS raises `key_revoked` once the
    call returns, and no opener is returned.
  - **Concurrent rotation.** A directory repoint during concurrent fills publishes nothing
    stale.
  - **Not tested here.** "Lease expiry" belongs to the durable plane, and "concurrent
    migration" to RFC 0105. "Rotation fanout" across processes does not exist, because there
    is no broadcast (§8).
- **Benchmark.** A new `tests/perf/test_forze_keyring_perf.py`, measured with the repository's
  interleaved A/B gate against the merge-base:
  - the seal/open hot path with tuple keys;
  - 1k- and 10k-row field batch decrypt;
  - KMS request counts at 2^16 and 2^20 uses, and at a 5-minute TTL against none, under a
    steady load.

  It records p50/p95/p99 and the KMS request count. §10's numbers come from it, not from the
  package.
- **Mock.** `MockDepsModule`'s keyring, which takes the sync fill path, passes the same
  scope battery.

## 7. Docs

- [`encryption.md`](../pages/docs/identity-tenancy-enc/encryption.md): the data-key caching
  paragraph (around :29) gains budgets, the scope rule, and the difference between soft and
  emergency.
- [`kms.md`](../pages/docs/integrations/kms.md): the locking section (:344-351) gains
  `revoke()`, `kms.on_lock(keyring.revoke)`, and the sentence that neither call erases memory.
- [`metrics.md`](../pages/docs/reference/metrics.md) (:141-150): the four new counters.
- [`encryption-matrix.md`](../pages/docs/reference/encryption-matrix.md), "Keys & enforcement":
  `None` is the deployment scope.
- CHANGELOG: S2 as a **behaviour change**.
- Wording: "drops", never "erases". No nonce-collision bound is stated anywhere. A revocation
  is described as per-process.

## 8. Out of scope

- **New suites, including AES-GCM-SIV.** That is RFC 0104's registry and RFC 0100's suite ids.
  Swapping the AEAD under an existing label is exactly what both forbid.
- **A fresh data key per whole-value upload.** It costs a KMS call per upload, and the budgets
  already bound reuse. Revisit if the benchmark or a review says so.
- **A cross-process revocation broadcast.** No broadcast proves instant revocation, so the
  cache TTLs and a key disabled at the KMS remain the bound (§5.4). If one is asked for, the
  existing secrets hot-reload binder is the channel to accelerate, not a new one.
- **Provider namespace in cache keys.** Only a KMS that multiplexes providers needs it, and
  none exists. [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)'s
  `KeyIdentity` carries the field when one does.
- **The security epoch.** [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md)
  owns it. This RFC gives it `revoke()` to call.
- **Plaintext acceptance and Temporal binding.** Both are [RFC 0103](0103-strict-ciphertext-acceptance-across-every-decoder.md)'s,
  which uses S1 and S4.

## 9. Risks

- **S2 breaks an app that decrypts tenant-keyed data with `None` directly.** Mitigation: the
  CHANGELOG behaviour-change entry, an error that names the key-id guard, and
  `decrypt_unscoped` for a call that honestly has no scope.
- **Duplicate decrypt entries.** A data key read under two scopes is cached twice. Accepted: a
  data key belongs to one key, and any other scope is refused before the cache.
- **Short TTLs.** They multiply KMS calls and bring KMS outages forward. Mitigation: the
  defaults are unchanged, and the numbers come from the benchmark.
- **`revoke()` mid-download.** It leaves the client a partial body, the same failure shape as
  a truncated stream. Accepted for an emergency control.
- **"Revoke" read as fleet-wide.** The docs and the method docstring say "this process".
- **Memory.** Neither call zeroes memory. A key compromise still needs a process restart and a
  key disabled at the KMS. The docs say so instead of implying otherwise.

## 10. Unresolved questions

- **Secure-profile numbers.** The package proposes 5-minute TTLs and 2^16 seals per key,
  explicitly "pending benchmark and cryptographic review". The §6 benchmark settles the cost
  side, and a review settles the target. RFC 0100's presets consume the result. Execution may
  not pick them.
- **`encrypt_max_bytes` default.** It is suite-specific: AES-256-GCM and ChaCha20-Poly1305
  differ. Settled with the review above.
- **`stream_max_chunks` default.** 2^32 is a placeholder of the same kind.
- **Frozen snapshot authorization.** Should the snapshot re-authorize synchronously against
  the warm map (§5.2) or inherit the pre-pass result? Re-authorizing is the leaning. It is
  cheap, but a cold map now raises where the pre-pass would have warmed it. Execution decides
  on the codec's call order.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | `tenant=None` is the deployment scope, authorized against `directory.resolve(None)` and its previous key, never a skipped check. Unscoped decryption is a separate, counted method on the concrete keyring (`decrypt_unscoped`), on no port. Locked because RFC 0103's Temporal mode and RFC 0100's evidence both build on it: every keyring call carries a scope that was authorized. |
| 2 | `ASSUMED` | The decrypt cache is keyed by scope, key id, version and wrapped bytes, so a hit carries the KMS's binding of blob to key and the authorization of the call that filled it. The cost is duplicate entries for a data key read under two scopes, which the guard already makes rare. **Amended by row 17.** |
| 3 | `ASSUMED` | The encrypt cache is keyed by the directory's key id and version, without scope. Under a per-tenant directory the key id names the tenant. Under a static one, sharing the active data key is what the deployment declared, and per-tenant keys would multiply KMS calls for undeclared isolation. |
| 4 | `ASSUMED` | `suite` is in both cache keys from P1, constant until RFC 0104 P1 puts two AEADs behind one keyring, so a data key cached under one suite is never returned for another and RFC 0104 P1 builds on a shipped key. Provider namespace and purpose stay out while one keyring has one KMS and one purpose. |
| 5 | `ASSUMED` | The sync paths learn the scope through a `tenant` keyword on the concrete `Keyring` methods and a `_SupportsScopedDecrypt` capability the codec probes. `FieldCipherPort` is unchanged, so third-party ciphers keep working. **Amended by rows 18, 19, 20 and 21.** |
| 6 | `ASSUMED` | `DataKeyBudget` separates encrypt uses, encrypt bytes, encrypt TTL, decrypt TTL and stream chunks. `max_dek_messages` and `dek_ttl_seconds` remain as aliases, and setting an alias together with `budget` refuses with `configuration`. **Amended by rows 22 and 23.** |
| 7 | `ASSUMED` | Defaults stay at today's values: 2^20 seals, no TTL, no byte bound. Changing a default is a release decision, and RFC 0100's presets are where a profile demands finite numbers. **Amended by row 24.** |
| 8 | `OPEN` | The secure-profile numbers: TTLs, uses per key, bytes per key and stream chunks. The package's 5 minutes and 2^16 are provisional. Settled by the §6 benchmark and an external cryptographic review, and consumed by RFC 0100's presets. Execution does not choose them. |
| 9 | `ASSUMED` | A fill that straddles `purge()` serves its own call and is not cached, keeping `purge`'s "in-flight finishes" contract. A fill that straddles `revoke()` is dropped and re-resolved once. A second straddle raises `unavailable` `core.crypto.key_revoked`, a proposed code in RFC 0100's family. **Amended by rows 25, 26, 27 and 28.** |
| 10 | `ASSUMED` | `purge()` keeps its soft contract and `on_lock` keeps calling it, because the KMS docs promise in-flight work finishes. `revoke()` is the emergency path that also stops streams, openers and frozen snapshots at their next frame or open. An app opts a lock into it with `kms.on_lock(keyring.revoke)`. **Amended by rows 27 and 29.** |
| 11 | `ASSUMED` | A forked child revokes each keyring (caches emptied, generation and fence bumped, so a stream open at fork refuses its next chunk) and gets fresh fill-lock stripes, through one module-level `os.register_at_fork` hook over a `WeakSet` of keyrings. A per-seal process-id check would cost the hot path for an event that happens once. **Amended by row 30.** |
| 12 | `ASSUMED` | No nonce-collision or forgery bound is claimed in docs or docstrings until a security target exists. The package's arithmetic is quoted as illustrative only, because it leaves out total blocks, tag size, forgery attempts and key count. |
| 13 | `ASSUMED` | Revocation is per process. The fleet-wide bound is the longer of the two cache TTLs plus a key disabled at the KMS, claimed only where both TTLs are finite. Streams and snapshots already in flight in another process run to their end. A broadcast cannot prove instant revocation, so none is built (§8). |
| 14 | `ASSUMED` | Tenant-to-key-id resolutions expire with the decrypt-side TTL (`dek_ttl_seconds` until P2's `decrypt_ttl`) and the generation. The previous-key lookup stays uncached for the reasons its docstring gives. **Amended by row 31.** |
| 15 | `ASSUMED` | The keyring exposes its budget and four new counters (`budget_rotations`, `fenced_fills`, `unscoped_decrypts`, `revocations`) under existing labels, with no key or tenant ids. It adds no posture rule: whether production must set TTLs is RFC 0100's preset decision. **Amended by rows 32 and 33.** |
| 16 | `OPEN` | Whether `freeze_decryptor` re-authorizes each envelope synchronously or inherits the pre-pass's authorization (§10). Execution decides from the codec's call order and logs it. **Settled by row 34.** |
| 17 | `ASSUMED` | **On the sync paths the scope-keyed hit is the authorization.** `decrypt_sync` and `decrypt_envelope_sync` take `tenant=None`, look up that scope's entry and raise `cipher_not_warm` on a miss, with no key-id check of their own; the async `decrypt` still authorizes before its lookup. A sync open must name the tenant its `ensure_unwrapped` warmed, so a tenantless open after a tenant's pre-pass misses, a change the release notes mark breaking. Folds into row 2. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-702 (Unit 69). |
| 18 | `ASSUMED` | **The scope capability is a public `SupportsScopedDecrypt` protocol, and the codec detects it with a signature probe, `takes_decrypt_scope`.** A runtime-checkable protocol's `isinstance` sees method names, not keywords, so the probe reads `inspect.signature` for a `tenant` parameter, once per codec instance. Both live in `codec.py` and are not re-exported; the search snapshot imports the same probe. Amends row 5's `_SupportsScopedDecrypt`. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-703 (Unit 69). |
| 19 | `ASSUMED` | **The codec snapshots a scoped cipher only if its `freeze_decryptor` takes the scope too, and otherwise decodes the batch inline through the scoped open.** `takes_decrypt_scope` reads the open's signature only, so `freeze_for_decrypt` reads the snapshot's as well and returns `None` when it has no `tenant`. Amends row 5. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-712 (Unit 69). |
| 20 | `ASSUMED` | **`FieldCipherPort` documents the `tenant` keyword it does not declare.** Its sync signatures stay tenantless. Its docstring says a cipher with a scoped decrypt cache takes `tenant=` on `decrypt_sync`, `decrypt_envelope_sync` and `freeze_decryptor`, finds a key only under the tenant `ensure_unwrapped` ran under, and with no tenant looks in the deployment's scope. Amends row 5. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-722 (Unit 69). |
| 21 | `ASSUMED` | **The signature probe counts a `tenant` parameter only when the call can pass it by keyword.** A positional-or-keyword or keyword-only `tenant` qualifies, for the open and the snapshot alike. A cipher whose `tenant` is positional-only is called without the keyword, as before scoping. Amends row 5. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-725 (Unit 69). |
| 22 | `ASSUMED` | **The aliases refuse no value they took before, and `DataKeyBudget` validates what it is given.** A budget refuses a count that is not an `int` of at least one (a `bool` included) and a TTL that is not a `timedelta` above zero, with `configuration` `core.crypto.bad_data_key_budget`. A use alias maps any number to its ceiling, NaN and anything under one to one, and infinity or anything at or past `sys.maxsize` to `sys.maxsize`; a TTL alias at or under zero expires a key at once, one under a microsecond becomes a microsecond, and one past any deadline becomes none. Validating the aliases too is a breaking release's decision. Amends row 6 and §5.3's validation. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-960, D-973 and D-977 (Unit 78). |
| 23 | `ASSUMED` | **An alias counts as set when it is passed or assigned, and one set beside a `budget` raises `configuration` `core.crypto.budget_and_alias`.** `Keyring`'s aliases default to `None` and read back from the budget in force: `max_dek_messages` as `encrypt_max_uses`, and `dek_ttl_seconds` as the longer of the two TTLs, `None` when either path has none. Assigning an alias rebuilds the budget through the alias mapping and keeps the other alias. `CryptoDepsModule.max_dek_messages` keeps its `2**20` default, which stands beside a budget and is not forwarded, so only another value conflicts. Folds into row 6. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-961 and D-975 (Unit 78). |
| 24 | `ASSUMED` | **`stream_max_chunks` defaults to no bound.** Nothing bounds a stream's chunks today, and a `2**32` default would refuse a stream that passes now; set, the bound is validated like the others. `2**32` stays a §10 placeholder for P3. Amends row 7 and §5.3's default. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-962 (Unit 78). |
| 25 | `ASSUMED` | **The fence is read before the key lookup, so a revoke anywhere in a fill drops it.** A seal reads it before it resolves its key, and an open before it checks the envelope's key id, on `encrypt`, `warm`, `decrypt` and `ensure_unwrapped`; `decrypt_unscoped` checks no key id and reads it at its fill. The fill compares it again once it holds its stripe, before its cache lookup and any KMS call, so an open that waited for its stripe through a revoke checks its key once more and requests no unwrap on the earlier check. A dropped fill counts in `fenced_fills` and resolves or checks its key again against the directory as it now is. Amends row 9. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-713 and D-716 (Unit 69). |
| 26 | `ASSUMED` | **A pre-pass that a purge straddles serves its call by running again, so what it fills is cached in the current generation.** The call of `warm` and `ensure_unwrapped` is the cache fill for the sync call after them, so a batch read whose pre-pass a purge straddled does not fail with `cipher_not_warm`. A lock that refuses the KMS surfaces from the pre-pass as `core.crypto.locked`. Row 27 sets when a pre-pass runs again and how often. Amends row 9. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-710 (Unit 69). |
| 27 | `ASSUMED` | **A pre-pass runs at most twice: it runs again while the sync call it prepares would miss, and raises `unavailable` `core.crypto.cache_purged` if the second run still leaves a miss.** `warm` checks the scope's remembered key and a usable active key for it, and `ensure_unwrapped` every envelope's key under the scope, so a key lookup whose TTL ran out during a slow KMS call runs again too, with a fresh lookup. Amends rows 9 and 10: row 10's soft `purge()` contract names `cache_purged` as what a pre-pass raises. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-714 and D-721 (Unit 69). |
| 28 | `ASSUMED` | **A KMS call that answers or fails across a revoke is fenced.** `_active_data_key` and `_fill_dek` treat a failed call as a fenced fill, counted in `fenced_fills`, and resolve once more; `encrypt_stream`, `decrypt_stream` and `open_chunked_stream` raise `core.crypto.key_revoked` in place of the backend's error. With no revoke the error propagates as before, and a directory or key-check failure keeps its own error. Amends row 9. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-726 (Unit 69). |
| 29 | `ASSUMED` | **`freeze_decryptor` reads the fence before it iterates its envelopes, and the snapshot records that value.** A revoke while a lazy iterable runs stops the snapshot at its first open with `core.crypto.key_revoked`; a purge still lets it finish. Folds into row 10. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-717 (Unit 69). |
| 30 | `ASSUMED` | **`Keyring` compares by identity (`attrs.define(eq=False)`), so it is hashable and the fork hook's `WeakSet` can hold it.** The `__eq__` that attrs generates left it unhashable. Two keyrings never compared equal before either, since each holds its own lock objects. Folds into row 11. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-708 (Unit 69). |
| 31 | `ASSUMED` | **A tenant-to-key resolution is not published across a generation change, so an entry carries its expiry only.** A resolution is published only when no purge or revoke ran while the directory answered, and `purge()` empties the map, so no entry from an earlier generation exists to compare. A stale entry is a miss, and the directory is read again. Folds into row 14 in place of §5.5's stored generation. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-705 (Unit 69). |
| 32 | `ASSUMED` | **Each new counter counts one event, and `instrument_crypto` exports all four as observable counters labelled `forze.keyring` only.** `budget_rotations` counts an active key retired by its use bound or TTL on either seal path, and a warm spends no use; `fenced_fills` counts every fill kept out of the cache after a purge or a revoke; `unscoped_decrypts` counts each call on entry, whether or not it opens; `revocations` counts each `revoke()`, a forked child's included. Folds into row 15. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-706 (Unit 69). |
| 33 | `ASSUMED` | **`Keyring.budget` returns the budget in force, given or built from the aliases, and the keyring's evidence records do not carry it.** A budget in the `crypto.keyring/*` records would give a requirement something to judge, the posture rule this RFC leaves to RFC 0100's presets, so it stays out until a preset reads it. Folds into row 15. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-968 (Unit 78). |
| 34 | `ASSUMED` | **`freeze_decryptor` inherits the pre-pass's authorization through its scope-keyed lookup, and records the fence it was frozen under.** It copies only the entries cached under its scope, and a snapshot open raises `cipher_not_warm` on a miss without running the key-id check again. The codec awaits the async pre-pass with the tenant just before it freezes, and a sync re-check would fail overlap envelopes under a directory whose previous-key lookup is async only. Settles row 16. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-701 (Unit 69). |
| 35 | `ASSUMED` | **S2's "nothing changes" under `StaticKeyDirectory` holds only for values under the directory's current key.** A `tenant=None` read of a value sealed under a replaced key refuses with `core.crypto.key_id_unauthorized` before any KMS call unless the directory declares that key as `previous_key_ref`. The release notes say to declare it. Narrows §5.2 S2. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-700 (Unit 69). |
| 36 | `ASSUMED` | **`decrypt_unscoped` caches under a scope of its own, so it shares no entry with a scoped call.** That scope is the sentinel `"\x00unscoped"`, which no tenant id can equal, and the call still checks the suite and the AAD as every decrypt does. Fills in §5.2 S4. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-704 (Unit 69). |
| 37 | `ASSUMED` | **A series store treats `core.crypto.key_id_unauthorized` as a configuration fault, not an unopenable row: the error reaches the caller and nothing is set aside.** The series codec's `unopenable` returns `False` for that code. A row naming a key id the directory does not declare blocks reads until the key is declared, while a lost key or a damaged row is still set aside. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-707 (Unit 69). |

## 12. Phasing

- **P1, execution-ready.** One PR, carrying the S2 behaviour change:
  - cache identity (§5.1), the `suite` key included;
  - scope rules S1–S4 and the call-site census (§5.2), with the Temporal codec's decode moved
    to `decrypt_unscoped` for a cipher that offers it;
  - generations, `revoke()` and the fork hook (§5.4);
  - map expiry (§5.5);
  - the counters (§5.6).
- **P2.** The `DataKeyBudget` type and its aliases (§5.3), and the benchmark (§6). Defaults are
  unchanged.
- **P3, gated on the numbers in row 8.** RFC 0100's presets name minimum budgets.

P1 and P2 do not depend on RFC 0100. RFC 0104 P1 depends on P1's `suite` key. RFC 0103's
Temporal bound mode uses S1 and S4. RFC 0108 calls `revoke()`.
