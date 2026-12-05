---
title: Cache, counter, series & storage
icon: lucide/database
summary: The cache, counter, series and object-storage contracts — their specs and methods
---

Four small contracts. The **cache** is read-through key/value with TTLs
([Caching](../../data-events/caching.md)); the **counter** is an atomic monotonic
sequence; a **series** is an app's own numbers over time, sealed and rolled up;
**object storage** holds blobs by key. The ports-and-adapters model behind them
is in [Contracts](../../core-concepts/contracts.md).

## Cache

`ctx.cache(spec)` returns a combined read/write `CachePort`. Keys are strings
within the spec's namespace. **Values must be JSON-serializable, or
pre-encoded `bytes`.** JSON values come back parsed; `bytes` come back as the
same bytes on every adapter, for the caller to decode (for example with
`TypeAdapter.validate_json`) — don't rely on key ordering or non-JSON types
surviving a round trip.

`CacheSpec` — most fields tune document read-through; the deep behavior is in
[Caching](../../data-events/caching.md):

| Field | Type | Default | Meaning |
|-------|------|---------|---------|
| `name` | `str \| StrEnum` | required | namespace for the keys |
| `ttl` | `timedelta` | `300s` | default entry lifetime |
| `ttl_pointer` | `timedelta` | `60s` | TTL for versioned-cache pointers |
| `early_refresh_beta` | `float \| None` | `None` | probabilistic [early refresh](../../data-events/caching.md#stampede-protection) (XFetch) |
| `early_refresh_background` | `bool` | `False` | run elected refreshes detached, off the read path |
| `l1` | `L1Spec \| None` | `None` | opt-in [in-process L1](../../data-events/caching.md) ahead of the backend |
| `sliding_ttl` | `timedelta \| None` | `None` | expire-after-access for versioned entries (capped by `ttl`) |
| `age_ttl` | `AgeBasedTtl \| None` | `None` | age-proportional [per-entry lifetime](../../data-events/caching.md#adaptive-lifetimes) |

| Method | Signature | Notes |
|--------|-----------|-------|
| `get` | `get(key)` | value or `None` on miss |
| `get_many` | `get_many(keys)` | `(found_mapping, missing_keys)` |
| `exists` | `exists(key)` | presence check without payload transfer |
| `set` | `set(key, value, *, ttl=None)` | store |
| `set_many` | `set_many(mapping, *, ttl=None)` | bulk store |
| `set_versioned` | `set_versioned(key, version, value, *, ttl=None)` | store tagged with a version |
| `set_many_versioned` | `set_many_versioned(mapping, *, ttl=None)` | keyed by `(key, version)` |
| `delete` | `delete(key, *, hard)` | `hard` is required |
| `delete_many` | `delete_many(keys, *, hard)` | `hard` is required |

TTLs default from the `CacheSpec`; the per-entry `ttl=` overrides that entry's
lifetime alone (the seam the
[adaptive lifetimes](../../data-events/caching.md#adaptive-lifetimes)
write through). See
[Cache reads with Redis](../../recipes/cache-reads-with-redis.md).

## Counter

`ctx.counter(spec)` returns a `CounterPort` — an atomic sequence within the spec's
namespace (`CounterSpec` carries only a name). `suffix` partitions counters under one spec.

| Method | Signature | Notes |
|--------|-----------|-------|
| `incr` | `incr(by=1, *, suffix=None, ttl=None)` | increment, return the new value |
| `incr_batch` | `incr_batch(size=2, *, suffix=None, ttl=None)` | allocate `size` sequential values at once |
| `decr` | `decr(by=1, *, suffix=None, ttl=None)` | decrement, return the new value |
| `reset` | `reset(value=1, *, suffix=None, ttl=None)` | reset, return `value` |

There is **no read verb**, deliberately: a counter's value is only meaningful at the
instant it is allocated, so a handler that read one would be holding a number another
allocation has already moved past. Allocate and use the value you were given.

### What every backend guarantees

These hold identically on Postgres, MongoDB, Redis, Firestore and the in-memory mock,
because one shared conformance battery asserts them against each:

- an untouched counter reads as **0**, so the first `incr()` returns 1;
- values are **signed 64-bit**. An allocation or reset that would leave that range is
  refused and the stored value is unchanged — never wrapped, never clamped. A `reset`
  is checked before it is stored, so it cannot succeed and break the *next* allocation.
  A step (`by`, `size`) outside the range is refused too, even when the sum would land
  inside. A value or step must be a Python `int`, so a `bool`, a `float` or a numpy
  integer, such as `reset(True)`, `incr(by=1.5)` or `decr(by=True)`, is refused
  (`precondition`) on every backend (convert a numpy value with `int(...)` first);
- counters are **not** required to be non-negative: `decr` below zero is legal, and a
  negative `by` is an ordinary decrease;
- `incr(by=0)` returns the current value without moving it — the one read the port offers.
  It does **not** create the counter: reading an absent one returns 0 and leaves nothing
  behind, so a guard that reads on every request does not grow the key space.

The value domain is the reason the mock enforces a bound it could easily exceed: a mock
that accepts allocations no real store can hold certifies bugs instead of catching them.
One residue is deliberate and worth knowing — when an *allocation* (not a reset) crosses
the boundary, the refusal comes from the store itself, so its error kind is the backend's
own. What is uniform is that it refuses and changes nothing. A second residue is a known
gap, not a choice: Postgres, Redis and Mongo leave a step out of range to the store, which
refuses it with its own kind. The mock, Firestore and SQLite refuse it with
`counter_value_out_of_range`.

Allocations also **never join the caller's transaction** — on every backend (Redis,
Postgres, Mongo, Firestore, SQLite) the statement runs on its own connection, so a rolled-back
transaction does not hand the number back. A sequence that could roll back would
reissue a number already given out; gaps are the correct trade. Implementers of the
Postgres, Mongo and Firestore client ports must preserve this.

Backends: Redis, Postgres, Mongo, Firestore, SQLite, mock. Postgres needs an app-migrated
counter table.

### Lifetimes (`ttl`)

A counter keyed by period — a lockout window, a daily quota (`quota:{user}:{date}`), a
monthly sequence — is dead once its period ends. Pass `ttl` and it expires on its own
instead of staying in the store forever:

```python
from datetime import timedelta

used = await ctx.counter(QUOTA).incr(suffix=f"{user_id}:{today}", ttl=timedelta(days=1))
```

The lifetime is a **fixed window**, set when the counter is created:

- an increment (`incr`, `incr_batch`, `decr`) that **creates** the counter starts its
  lifetime: it expires `ttl` later. A counter whose lifetime has ended counts as absent, so
  the next increment creates it again;
- no later increment moves the lifetime, with or without a `ttl`. A busy window still ends
  when it was created to end, and a counter created without a `ttl` never gains one;
- `reset` replaces the counter whole, value **and** lifetime: `reset(v, ttl=t)` expires `t`
  after the reset, and `reset(v)` leaves a counter that never expires;
- a lapsed counter reads as 0, restarts from 0, and is not listed by `list_counters`;
- a zero or negative `ttl`, or one longer than `COUNTER_MAX_TTL` (about a century), is
  refused (`precondition`). A counter meant to outlive that takes no `ttl`.

Expiry is a capability. `counter_capabilities(port).expiry` says whether a backend honours a
`ttl`; one that cannot refuses it with `configuration` (code `counter_ttl_unsupported`)
rather than storing a counter that outlives what you asked for. Every shipped backend
reports it. Postgres reports `False` only for a table it has just found without the
`expires_at` column; until then a `ttl` call there can still be refused. Reclaiming lapsed
storage is the backend's own business, and on Postgres, Mongo, Firestore and SQLite it needs a
step from you:

| Backend | How a lapsed counter is reclaimed | Clock |
|---------|-----------------------------------|-------|
| Redis | native key expiry | Redis server |
| Postgres | `postgres_counter_purge_lifecycle_step`, or a scheduled `DELETE` | database `clock_timestamp()` |
| Mongo | a TTL index on `expires_at` | application `utcnow()` |
| Firestore | a TTL policy on `expires_at` | application `utcnow()` |
| SQLite | each write deletes up to 100 lapsed counters of its spec; `sqlite_counter_purge_lifecycle_step`, or a scheduled `SqliteCounter.purge_expired()`, deletes those of every spec | application `utcnow()` |
| mock | dropped when next touched | bound time source |

Postgres and Mongo need a schema step; see [Postgres](../../integrations/postgres.md) and
[Mongo](../../integrations/mongo.md). The SQLite step's wiring is on
[SQLite](../../integrations/sqlite.md#lapsed-counters). The mock reads the bound time source, so a frozen or
simulated clock drives its expiry.

### Enumerating counters (admin)

`ctx.counter.admin(spec)` returns a `CounterAdminPort`. It exists because the missing read
verb, correct as it is for handlers, left counters as the one plane that is **durable state
nothing can read** — so a migration that faithfully rebuilt every other plane would restart
the counters at zero and reissue invoice numbers already in customers' hands, with no error
anywhere to say so.

| Method | Signature | Notes |
|--------|-----------|-------|
| `list_counters` | `list_counters()` | every counter under the spec, one `CounterEntry(suffix, value)` per partition |

Both properties hold at once: handlers still cannot read a counter (the admin port is a
separate acquisition, and it cannot allocate), while operators and a portable export can.
`suffix=None` is a real partition — the unsuffixed counter — not an absent one.

Carrying counters to another deployment needs no new write verb; `reset` is already it:

```python
for entry in await source.counter.admin(INVOICES).list_counters():
    await target.counter(INVOICES).reset(entry.value, suffix=entry.suffix)
```

The value is the last number **handed out**, so the target's next `incr` continues the
sequence rather than repeating its final number. A lapsed counter is not listed, and an
entry carries no lifetime: a carried counter that had a `ttl` never expires on the target
unless you `reset` it with one. Enumerate a counter you intend to carry only
when nothing is allocating from it (a stopped fleet) — a value read while the source is live
is stale the moment it is read. The whole set is returned at once, so a spec partitioned into
millions of suffixes is not yet in scope.

## Series

A series holds rounds of numbers, `{key: value}` at a second, and reads them back as one
summary per step. Three ports: `ctx.series.command(spec)` appends,
`ctx.series.query(spec)` reads, `ctx.series.admin(spec)` compacts and re-encrypts. The
command and admin ports refuse use in a read-only (`QUERY`) operation.

| Port | Method | Signature | Notes |
|------|--------|-----------|-------|
| command | `append` | `append(at, points)` | store one round at `at` (aware, truncated to the second), then roll up finished buckets, at most `catch_up` per tier |
| query | `range` | `range(select, start, end, step)` | `{name: [Bucket, …]}`; `select` maps each key to a series name or `None` |
| admin | `compact` | `compact(now)` | roll up what is finished by `now`, drop what is past each tier's keep |
| admin | `reencrypt` | `reencrypt(*, chunk_size=500)` | re-seal every row under the keyring's current key |

`SeriesSpec` sets the retention: `raw_keep` for raw rounds, then `rollups`, coarser tiers
such as one hour kept 90 days. Each rollup step is a whole multiple of the one before, at
least twice it. The steps, `relative_accuracy` and `encryption` are the store's **shape**, fixed when it is
created: a spec of another shape is refused (`core.series.shape_changed`), while `raw_keep`, the
keeps and the caps may change. A `Bucket` carries `at`, `n`, `mean`, `max`, the spec's
`quantiles`, and `missing`, the rows of its step moved into the quarantine. Every
quantile comes from a mergeable sketch, so it stays within `relative_accuracy` (default
0.05, at least 0.01) when hours, tiers or grouped keys merge. The bound fails only for the lowest quantiles
of a bucket whose values span a ratio of about 10^89.

Sealing is declared: `encryption="at_rest"`, the default, seals every row through the
keyring under associated data naming the series, tier and second. A port built for a sealing
spec with no keyring wired is refused (`core.crypto.payload_cipher_missing`).
`encryption="none"` is the explicit opt-out.

### What every backend guarantees

One shared conformance battery asserts these against the mock and SQLite:

- a round's keys are non-empty strings of at most 256 characters, its values finite and
  non-negative, and it holds at most 10,000 points; anything else is refused before it is
  stored (`core.series.points_invalid`);
- a second holds one round (`conflict`, `core.series.point_exists`), and a round in a bucket
  already rolled up is refused (`core.series.point_late`);
- a stored round is kept even when the compaction after it fails: that failure is logged and
  left for the next call. An append compacts with the earlier of its round's time and the
  process clock, so a round stamped in the future cannot advance retention;
- a coarser bucket rolls up only once the finer tier has rolled all of it;
- a raw row past `raw_keep` is dropped only once the next tier has rolled it up, and a
  tier is cut at a bucket boundary of the next, so it can keep up to one of those buckets
  longer than its keep. The coarsest tier drops by its own keep;
- a read's `start` and `end` are multiples of its `step`, it spans at most `max_steps`
  steps (`core.series.range_invalid`), and a step that no tier serves over the whole range
  is refused (`core.series.step_unserved`) rather than answered in part. A range reaching
  into a gap longer than `raw_keep` is answered from the rounds since: only a tier holding
  rows the serving tiers have dropped refuses it. Buckets with no values are left out;
- a row that does not open is never skipped: a read raises `core.series.row_unreadable`.
  Compaction moves such a row into the store's quarantine, and so does `reencrypt` for the
  coarsest tier, which compaction never opens. The step's rollup counts it, and every read of
  that step reports the count in `Bucket.missing`; a step whose every row was lost reads as a
  gap;
- with sealing on, every call refuses with `core.crypto.locked` while the keys are locked, and
  a store that does not open under the unlocked keys is set aside and started anew.

## Storage

Object storage splits into query and command ports —
`ctx.storage.query(spec)` / `ctx.storage.command(spec)`. `StorageSpec` carries a name and
`direct_transfer`: set it when the ports hand the client the store directly (presigned URLs,
upload sessions), and a client-side-encrypting route refuses to resolve the spec with a
`configuration` error (`storage_direct_transfer_encrypted`). Objects are addressed by string
`key`.

A key or `prefix` may hold only `A–Z a–z 0–9 ! - _ . * ' ( ) / =`. Any other character, a
`..` segment, or a key that starts with `/` is refused with `precondition`. A `list`
prefix is a plain string prefix, but one that ends in `/` lists exactly that folder:
`symbol=BTC/` never returns `symbol=BTCUSDT/…`.
The `=` allows Hive-style `key=value` partition segments
(`lake/bars/symbol=BTCUSDT/data.parquet`), so a Parquet lake written through the port is one
[DuckDB](../../integrations/duckdb.md#the-lake-source) reads with partition pruning.

| Port | Method | Signature | Notes |
|------|--------|-----------|-------|
| query | `download` | `download(key)` | the whole object, buffered — a `DownloadedObject` (bytes + metadata) |
| query | `download_stream` | `download_stream(key)` | a `StreamedDownload` — single-use async chunk iterator, never buffers the whole object; encrypted objects decrypt chunk by chunk. An object replaced mid-stream fails the next read with `conflict` (`READ_PRECONDITION_FAILED_CODE`), never mixing two versions |
| query | `download_range` | `download_range(key, *, start, end=None)` | inclusive byte range as a `RangedDownload` (HTTP `Range` semantics); a `start` beyond the object is a precondition error (the 416 equivalent) |
| query | `download_if_changed` | `download_if_changed(key, *, if_none_match=None, if_modified_since=None)` | `None` when unchanged (the 304 equivalent); at least one condition required |
| query | `head` | `head(key, *, include_tags=False)` | an `ObjectHead` — size, content type, ETag, last-modified — without the body; works for raw presigned uploads too |
| query | `presign_download` | `presign_download(key, *, expires_in, response_filename=None)` | time-limited direct-`GET` URL — a bearer credential, never log it. `response_filename` signs in a `Content-Disposition` override, so the download saves under that name |
| query | `list` | `list(limit, offset, *, prefix=None, include_tags=False, missing_ok=False)` | a `StoredObjectPage` — `objects`, `total`, `container_missing`. A missing bucket raises; `missing_ok=True` reads it as an empty page flagged `container_missing` instead, so an unprovisioned container stays distinguishable from an empty one |
| command | `upload` | `upload(obj)` | takes an `UploadedObject`, returns `StoredObject` metadata |
| command | `upload_stream` | `upload_stream(chunks, *, filename, ...)` | bounded-memory multipart upload from an async chunk iterator; an encrypting route seals it chunk by chunk |
| command | `overwrite_stream` | `overwrite_stream(key, chunks, *, ...)` | replace an existing key in place, in bounded memory (the re-encryption seam) |
| command | `presign_upload` | `presign_upload(key, *, expires_in, content_type=None, create_only=False)` | time-limited direct-`PUT` URL — a **write grant**, so it lives on the command port. `create_only` signs in a precondition that no object holds the key, so the URL can never replace one |
| command | `delete` | `delete(key)` | remove by key |
| command | `copy` / `move` | `copy(src_key, dst_key)` | server-side, same-bucket; `move` is copy-then-delete (non-atomic) |
| command | `put_object_tags` | `put_object_tags(key, tags)` | full tag replacement |

A third port, `StorageUploadSessionPort`, drives resumable multipart uploads
(begin / presign part / list parts / complete / abort). `list_uploads(key)` finds the
sessions still open at a key, so a cleanup that lost their handles can abort them. Its HTTP
projection is
on the [FastAPI route generators](../fastapi-routes.md#direct-resumable-uploads)
page. Ranged reads work over chunked-AEAD encrypted objects (only the covering
chunks are fetched and decrypted); a legacy whole-payload envelope cannot be
sliced and refuses with `core.storage.range_whole_payload_unsupported`.

A storage whose credentials arrive at runtime and has none it can use refuses the call with
`unavailable` (503, retryable), code `core.storage.credentials_unavailable`
(`CREDENTIALS_UNAVAILABLE_CODE`); it never falls back to an ambient identity. That covers
credentials not entered yet, credentials handed over already expired, and an operation whose
credentials run out before it presigns a URL. The code alone cannot tell these apart, so it is
no proof that setup is missing. See
[credentials at runtime](../../integrations/s3.md#credentials-at-runtime).

## Implemented by

| Contract | Backend | Integration |
|----------|---------|-------------|
| Cache | Redis | [Redis](../../integrations/redis.md) |
| Counter | Redis, Postgres, Mongo, Firestore, SQLite | [Redis](../../integrations/redis.md) · [Postgres](../../integrations/postgres.md) · [Mongo](../../integrations/mongo.md) · [Firestore](../../integrations/firestore.md) · [SQLite](../../integrations/sqlite.md#documents-and-counters) |
| Series | SQLite | [SQLite](../../integrations/sqlite.md) |
| Object storage | S3, GCS, local directory | [S3](../../integrations/s3.md) · [GCS](../../integrations/gcs.md) · [Local directory](../../integrations/localfs.md) |

The in-memory mock implements all four for tests.
