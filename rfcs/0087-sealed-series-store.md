# RFC 0087 — Sealed series: an embedded time-series store with retention tiers and rollups

- **Status:** 🚧 In progress — P1 shipped (#1029). P2 and P3 are demand-gated (§12).
- **Scope:** A new `series` contract in core, for numbers over time that an app keeps beside its
  own state: latencies, ratios and counts, read back as per-step summaries for charts and trend
  checks.
  - **The contract:** a spec, three ports (command, query and admin), value objects and dep keys,
    in `forze.application.contracts.series`.
  - **The lifecycle inside it:** retention tiers, rollups that keep a mergeable quantile sketch,
    bounded compaction, and per-row sealing through the existing keyring, with an AAD that binds
    each row to its series, tier and time.
  - **Adapters:** an in-memory adapter in `forze_mock` and a SQLite adapter in a new `forze_sqlite`
    package, which needs nothing outside the standard library. Both run one shared conformance
    battery.

  Additive: no existing contract changes, and `forze_kms` and the keyring are used as they are.
  Not covered: metrics export (OTLP, Prometheus), alerting, queries beyond step summaries,
  tenant-scoped series, and a Postgres adapter, which is P3 and demand-gated (§8).
- **Related:**
  - [`src/forze/application/contracts/crypto/ports.py`](../src/forze/application/contracts/crypto/ports.py):
    `KeyManagementPort` `:14` (its docstring, `:22-40`, explains why it has no rewrap),
    `LockableKeyManagementPort` `:118`, `BytesCipherPort` `:140`, `KeyringPort` `:359`;
  - [`src/forze/application/integrations/crypto/keyring.py`](../src/forze/application/integrations/crypto/keyring.py)
    (`Keyring` `:306`, which registers its purge on a lockable backend at `:380`) and
    [`maintenance.py`](../src/forze/application/integrations/crypto/maintenance.py)
    (`ReencryptReport` `:23`, `reencrypt_documents` `:104`);
  - [`src/forze_kms/local/adapters/key_management.py`](../src/forze_kms/local/adapters/key_management.py)
    (`core.crypto.locked` `:311-315`, `LockableKeyManagement` `:323`) and
    [`key_file.py`](../src/forze_kms/local/key_file.py) (`change_passphrase` `:266`, `add_key`);
  - [`src/forze/base/primitives/sketch.py`](../src/forze/base/primitives/sketch.py)
    (`DDSketch` `:44`, its non-negative `observe` `:90-116`, `merge` `:194`);
  - [`src/forze/application/contracts/counter/`](../src/forze/application/contracts/counter/deps.py)
    (the shape copied: spec, port, admin port, `ConvenientDeps` resolved by `spec.name`) and
    [`execution.py:232`](../src/forze/application/execution/context/execution.py) (`ctx.counter`);
  - [`src/forze/application/contracts/analytics/ports.py`](../src/forze/application/contracts/analytics/ports.py)
    (`AnalyticsQueryPort` `:53`, `AnalyticsIngestPort` `:211`);
  - [`src/forze/application/contracts/base/specs.py:12`](../src/forze/application/contracts/base/specs.py)
    (`EncryptionReach`), [`crypto/wiring.py:126`](../src/forze/application/contracts/crypto/wiring.py)
    (`validate_required_reach`), and
    [`outbox/staging.py:66-75`](../src/forze/application/integrations/outbox/staging.py) (the
    fail-closed refusal copied here);
  - [RFC 0085](0085-assistant-kit.md) (another store an app keeps beside its state, as a kit).
- **Discussion:** [#1026](https://github.com/morzecrew/forze/issues/1026).
- **Origin:** A local-first operator app on forze keeps its own history store, about 230 lines over
  `sqlite3`. A row is a round's time in clear and its points sealed by forze's keyring. Rounds
  are kept 7 days and hourly summaries 90. It was written to move into forze whole, and it asks
  of the keyring only `encrypt` and `decrypt`.

---

## 1. Summary

An app records a round of points, `{key: number}` at a time, with
`ctx.series.command(spec).append(at, points)`. It reads them back with
`ctx.series.query(spec).range(select, start, end, step)`, which gives each selected series one
`Bucket` per step: count, mean, max and the quantiles the spec names.

**Tiers.** Each round is stored as one raw row, kept `raw_keep`. Finished buckets roll up into
coarser tiers, by default one hour kept 90 days. A rollup keeps each key's count, sum, max and a
DDSketch, so quantiles merge soundly across hours, tiers and keys.

**Sealing.** Every row is sealed by the keyring by default, under an AAD naming the series, the
tier and the row's time. Only the times are in clear. A spec that declares sealing and has no
keyring is refused when the port is built.

**Lifecycle.** Compaction runs a bounded amount of work inside each append, and on demand
through the admin port. A store that does not open under the current keys is the adapter's to
handle: the SQLite adapter sets the file aside and starts a new one, so unlock is never blocked
on history.

**What ships.** P1 is the contract, the mock adapter, the SQLite adapter and the conformance
battery.

## 2. Motivation

A local-first app on forze seals its state under a master key: a `LockableKeyManagement`
backend, a `Keyring` over it, and sealed documents. It has nowhere sealed to keep history.

- **The analytics ports fit a warehouse, not this.** `AnalyticsQueryPort` runs named queries over
  plaintext on a server, and `AnalyticsIngestPort.append` has no notion of data that ages out.
- **A document or aggregate is the wrong shape.** History grows every round, and the app's
  sealed state is rewritten whole on each save.
- **A metrics backend is a server of its own.** OTLP or Prometheus holds plaintext, and cannot
  run inside a single process that stays locked until an operator unlocks it.

So the one app that needed this wrote its own. The parts it had to get right are the parts
every copy would have to get right:

- an AAD that stops a row passing for another time or table;
- rollup and retention, with bounded catch-up after a long gap;
- setting aside a store that no longer opens, so unlock is never blocked;
- moving rows to a new key.

**Its own code shows how subtle these are:**

- It merges hourly medians and p90s by count weight, an approximation its own comment flags.
- It writes rows with `INSERT OR REPLACE`, so two rounds in the same second keep one.
- Its retention drops raw rows by age, whether or not they were rolled up.

**Size.** Its author measured a worst-case round of about 700 points at about 3 KB. The fixture
in §5.4 gives 2.5 KB a round compressed.

## 3. Current state

Verified against `main` at the commit this RFC lands on.

- **Keyring.** It is the one cipher every sealed path uses.
  - `KeyringPort` (`ports.py:359`) is `BytesCipherPort` plus the sync field path plus streaming.
    `BytesCipherPort.encrypt(plaintext, *, tenant, aad)` returns a packed envelope.
  - `decrypt(blob, *, aad, tenant=None)` resolves the key from the envelope itself
    (`ports.py:140-178`).
  - Envelope encryption, data-key caching and the per-tenant key directory are already there. A
    series store needs nothing new from crypto.
- **Locking.** `LockableKeyManagement` starts locked, and raises `unavailable` with code
  `core.crypto.locked` until `unlock` (`key_management.py:311-345`).
  - The FastAPI edge renders that error as 503.
  - A `Keyring` over a lockable backend registers its `purge` through `on_lock`
    (`keyring.py:380`), so no cached data key outlives a lock.
  - There is no unlock callback.
- **No rewrap, by design.**
  - `KeyManagementPort` has two methods, and its docstring (`ports.py:22-40`) rules out `rewrap`:
    rotating a backend version needs no sweep, and retiring key material is a re-encryption
    through `reencrypt_documents` (`maintenance.py:104`).
  - `PassphraseKeyFile.change_passphrase` (`key_file.py:266`) re-seals the same master keys, so
    envelopes stay valid.
  - The origin app's `reseal()` exists only because its key model differs. Under forze's, a
    passphrase change touches no history row.
- **DDSketch.** `DDSketch` (`sketch.py:44`) is a mergeable relative-error quantile sketch, already
  shared by the Redis latency digest and the load kit.
  - `observe` refuses non-finite and negative values (`:97-101`).
  - `merge` needs the same `relative_accuracy`.
  - It has no serialized form yet. Its bins are a `{key: count}` map plus a zero count.
- **Declaring encryption.** Specs declare it explicitly and fail closed.
  - `OutboxSpec.encryption: EncryptionReach = "none"`, and staging refuses a route that declares
    encryption with no keyring, code `core.crypto.payload_cipher_missing`
    (`staging.py:66-75`).
  - A deployment floor is checked by `validate_required_reach` (`wiring.py:126`).
- **Contract shape.** The counter contract is the nearest one.
  - It has a `BaseSpec` subclass, a port and an admin port, `ConfigurableDepPort` keys, and a
    `ConvenientDeps` resolved by `spec.name` (`counter/deps.py`).
  - It hangs off the context as `ctx.counter` (`execution.py:232`).
- **SQLite.** forze has no SQLite integration, and nothing in `src/` imports `sqlite3`. A new
  `forze_sqlite` package is listed in five places in `pyproject.toml`, as `forze_duckdb` is:
  wheel packages (`:239`), import-linter root packages (`:967`), two contract lists (`:1104`,
  `:1209`) and coverage sources (`:1161`).

## 4. Goals / Non-goals

**Goals**

- One contract an app can hold its own history in, sealed by default, with retention and rollups
  built in, so it writes none of §2's list.
- Quantiles that stay sound when buckets merge: across hours, across tiers, and across keys a
  selector groups.
- A store that refuses while the keys are locked, and never blocks unlock.
- A SQLite adapter with no third-party dependency, for single-process apps.

**Non-goals**

- **Not a metrics pipeline.** No scraping, export, labels or cardinality management. Those
  belong to the observability stack: OTel, and RFC 0083's scrape.
- **Not a query language.** A read is one selector, one range and one step. Rates, joins and
  arithmetic across series belong to the caller.
- **Not analytics.** `analytics` stays the warehouse contract. Neither borrows the other's
  model (§5.10).
- **Not high-frequency ingest.** It is sized for rounds a second or more apart, holding
  hundreds of keys. Per-event writes belong to a metrics backend.

## 5. Design

### 5.1 Where it lives

| Piece | Location |
| --- | --- |
| Spec, ports, value objects, dep keys, `SeriesDeps` | `forze/application/contracts/series/` |
| Rollup, read planning, row codec (backend-neutral) | `forze/application/integrations/series/` |
| `ctx.series` | `ExecutionContext`, beside `counter` |
| In-memory adapter | `forze_mock/adapters/series.py` |
| SQLite adapter and deps module | `forze_sqlite/` (new; standard library only) |
| Conformance battery | `tests/support/series_conformance.py` |

The backend-neutral half is most of the code. An adapter only stores rows `(tier, at, blob)`,
reads a time range of one tier, deletes below a time, and reports the newest row per tier.
Everything else is shared, so every adapter seals, rolls up and plans reads the same way.

### 5.2 Value objects and spec

```python
# forze/application/contracts/series/value_objects.py
@final
@attrs.define(slots=True, frozen=True)
class Bucket:
    at: datetime                      # bucket start, UTC, aligned to a multiple of the step
    n: int
    mean: float
    max: float
    quantiles: Mapping[float, float]  # the spec's quantiles, each within relative_accuracy
    missing: int = 0                  # rows of this step moved into the quarantine (§5.5)

@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SeriesTier:
    step: timedelta
    keep: timedelta

# forze/application/contracts/series/specs.py
@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SeriesSpec(BaseSpec):
    raw_keep: timedelta = timedelta(days=7)
    rollups: tuple[SeriesTier, ...] = (SeriesTier(step=timedelta(hours=1), keep=timedelta(days=90)),)
    quantiles: tuple[float, ...] = (0.5, 0.9)
    relative_accuracy: float = 0.05
    encryption: EncryptionReach = "at_rest"
    max_steps: int = 5_000            # (end - start) / step allowed in one read
    catch_up: int = 24                # buckets rolled per tier per compaction call
```

`__attrs_post_init__` refuses, with `configuration`:

- a rollup step under one second, or not a whole number of seconds;
- a rollup step that is not a whole multiple of the one before it, at least twice it: the step is
  the tier's id in every row (§5.4), so two tiers with one step would share their rows;
- keeps that do not grow tier by tier, and a `raw_keep` shorter than the first rollup step;
- quantiles outside `(0, 1)`, and `relative_accuracy` outside `(0, 1)`;
- `encryption="end_to_end"`: no consumer exists past the store, so the reach would be a
  false claim.

A point's key is a non-empty string of at most 256 characters, and its value a finite,
non-negative float. `append` refuses anything else with `validation`, naming the key. The
non-negative rule comes from `DDSketch.observe` and covers the series this targets. A signed
store is §8.

### 5.3 Ports

```python
class SeriesCommandPort(Protocol):
    def append(self, at: datetime, points: Mapping[str, float]) -> Awaitable[None]: ...

class SeriesQueryPort(Protocol):
    def range(
        self,
        select: Callable[[str], str | None],
        start: datetime,
        end: datetime,
        step: timedelta,
    ) -> Awaitable[dict[str, list[Bucket]]]: ...

class SeriesAdminPort(Protocol):
    def compact(self, now: datetime) -> Awaitable[CompactReport]: ...
    def reencrypt(self, *, chunk_size: int = 500) -> Awaitable[ReencryptReport]: ...
```

They resolve as `ctx.series.command(spec)`, `ctx.series.query(spec)` and
`ctx.series.admin(spec)`, routed by `spec.name`, as the counter is. The command/query split
follows `document` and `storage`. `command` and `admin` resolve through
`ConvenientDeps._resolve_command` (`deps/keys.py:316`), so a query operation that appends or
compacts is refused, as a document write is.

- **`append`:**
  - It takes `at` as an aware datetime, truncated to the second, and refuses a naive one.
  - It writes one raw row, then runs one bounded compaction step with the earlier of `at` and
    the process clock as `now` (§5.5).
  - It refuses with `conflict`, code `core.series.point_exists`, when the series already holds a
    raw row at that second. Two rounds never silently become one.
  - It refuses with code `core.series.point_late` when `at` falls in a bucket already rolled up,
    since the rollup would never see it.
  - It caps one round at 10,000 points.
- **`range`:**
  - `select` maps each stored key to the name of the series it belongs to, or `None` to leave it
    out. An exact key, a prefix and a grouping are all one lambda.
  - Keys mapped to one name merge their distributions, which the sketch keeps sound (§5.4).
  - It refuses a range of more than `max_steps` steps, an `end` not after `start`, a step not a
    whole number of seconds, and a `start` or `end` that is not a multiple of `step` since the
    epoch. A rollup row cannot be clipped, so an unaligned bound would take in observations
    outside the range, or leave some out.
  - It refuses a step no tier can serve over the whole range (`step_unserved`, §5.6).
  - Buckets with no data are left out, never filled with zeros.
- **`compact` and `reencrypt`:** §5.5 and §5.8.

### 5.4 Rows, sealing and the sketch

**Rows.** A row is `(tier, at, blob)`, with `tier` 0 for raw and otherwise the rollup step in
seconds.

- **Raw blob:** the round, `{key: value}`.
- **Rollup blob:** one bucket, `{"m": missing, "s": {key: [n, sum, max, zero_count, {bin: count}]}}`,
  where `missing` counts the rows of the bucket moved into the quarantine (§5.5).

Either is encoded as compact JSON and compressed with `zlib`, then sealed.

**AAD.** `forze/series/v1/{spec.name}/{tier}/{at}` binds a blob to its series, tier and second:

- a row copied to another time, tier or series fails authentication;
- a store file renamed to another spec's name fails too.

`v1` versions the layout. A later `v2` adds a tenant segment when tenant-scoped series exist
(§8).

**Sealing.**

- With `encryption="at_rest"`, the default, the codec seals through `KeyringPort.encrypt` with
  `tenant=None`, and opens through `decrypt`.
- A port built for a sealing spec with no `KeyringDepKey` registered is refused with
  `configuration`, code `core.crypto.payload_cipher_missing`, as the outbox does.
  `validate_required_reach` checks the spec against a deployment floor.
- `encryption="none"` stores the compressed JSON as it is, for a deployment that seals at
  another layer.

**Canary.** Each store holds one canary row, tier `-1` at `0`, written on creation and sealed
like any other. §5.7 opens it to tell a store that opens from one that does not, even when the
store holds no data yet.

The canary also records the store's **shape**: its rollup steps, its `relative_accuracy` and
whether it is sealed. A store sealed under the keyring and read by an unsealed spec, or the
reverse, is sound and would otherwise look unreadable.
A spec whose shape differs is refused with `configuration`, code `core.series.shape_changed`.
The store is not set aside, because its rows are sound. A stored sketch's bins mean nothing
under another accuracy, so reading them would give wrong quantiles without an error. The
rows of a dropped tier would never be read or expire. `raw_keep`, the keeps and the caps may
change freely.

**Sketches and sizes.** Every quantile in a `Bucket` comes from a `DDSketch` at the spec's
`relative_accuracy`. A rollup bucket loads its sketch, and raw values in a bucket still open
are observed into one. One code path then answers every read, and merging hours, tiers or the
keys a selector groups is `DDSketch.merge`, with its relative-error bound intact.

Measured on a 700-key fixture (a third lognormal latencies, a third 0/1 ratios, a third small
counts):

| Hourly rollup, compressed | 40 rounds/h | 720 rounds/h |
| --- | --- | --- |
| Five-number summary, the origin's | 5.9 KB | 5.5 KB |
| Sketch, `relative_accuracy=0.02` | 20.7 KB | 60.8 KB |
| Sketch, `relative_accuracy=0.05` | 15.5 KB | 33.1 KB |

At 40 rounds an hour, raw rows of 2.5 KB come to about 17 MB per 7 days. Ninety days of hourly
rollups are about 33 MB with sketches at 0.05, against about 12 MB with five-number summaries.
The default is 0.05: a reported p90 of 100 ms means 95–105 ms, which a chart cannot show
anyway.

The sketch's `max_bins` stays at its default, 2048. Past it, the sketch folds its lowest bins
together, and the low quantiles lose their bound while the tail keeps it. At 0.05, 2048 bins span
a ratio of about 10^89 between a bucket's smallest and largest positive values, so no measured
quantity reaches it. The docs state the condition anyway.

The sketch needs a serialized form, so P1 adds `DDSketch.to_bins()` and
`DDSketch.from_bins(...)` beside `merge`.

### 5.5 Compaction and retention

`compact(now)` works through the tiers from finest to coarsest. For each tier it rolls up at most
`catch_up` finished buckets of the tier below. A bucket is finished when its end is at or before
`now`. It then drops what is past that tier's `keep`.

- **Rollup.** It reads the finer tier's rows in the bucket, opens them, folds them per key into
  `n`, `sum`, `max` and a merged sketch, and writes one sealed row. A rollup of the same bucket is
  deterministic, so a second compactor writes the same row, and the adapter's insert ignores the
  duplicate.
- **Readiness.** A raw bucket is finished when its end is at or before `now`. A coarser bucket
  is rolled only once the finer tier's watermark covers all of it. After a backlog, the daily
  tier then never rolls a day whose hours are still being caught up.
- **Watermark.** Each tier's watermark is the end of its newest row. Compaction rolls each tier
  oldest bucket first, never rolls a bucket below the tier's own watermark, and `append`
  refuses `at` below the first rollup tier's watermark (`point_late`). Nothing older than a
  watermark can therefore arrive or be skipped, so a watermark is the end of the tier's
  contiguous coverage.
- **Drop.** A row past `keep` is deleted only once the next tier's watermark is past it. A store
  offline longer than `raw_keep` then loses no hour the rollup has not taken. The coarsest tier
  has no next tier, and drops by its own `keep` alone.
- **A finer row that does not open.**
  - Compaction moves it, unchanged, into the store's quarantine: a `series_quarantine` table in
    SQLite, holding the row with the error code and the time it was moved.
  - It logs a warning naming the tier and second, counts the row in the report, and rolls the
    bucket up without it.
  - Left in place, the row would fail every later compaction, and so every later `append`.
    Moved aside, it stays readable for an operator and stops blocking the store.
  - The rollup records how many rows went aside as its `missing`. The count is summed into
    every coarser rollup, and every read of that step reports it in `Bucket.missing`, so a
    partial summary is never silent.
  - A bucket whose every row went aside still gets a rollup row, holding no keys and its
    `missing` count, so the loss travels up the tiers. A read then shows that step as a gap,
    not as a wrong number. That gap looks the same as a step that held no data: the loss is
    visible in the quarantine, the warning and `CompactReport`, not in the read.
  - A row that `reencrypt` moves aside (§5.8) leaves no `missing` count either, because no
    rollup is rewritten for it. Its loss is visible in the same three places.
  - Compaction never opens a row of the coarsest tier, since no tier rolls it up. Such a row is
    moved aside by `reencrypt`, which opens every row (§5.8). Until then, a read over it raises
    `row_unreadable`, and the message names `reencrypt`.
- **Bounds.** The work is bounded by `catch_up` per tier per call. An app returning from a long
  gap catches up over its next appends, not in one call that stalls the write.
- **Report.** `CompactReport(rolled, dropped, quarantined)` counts, per tier, the rows each
  gained, lost and moved aside.

`append` runs `compact(now=at)` itself, which is all a single-process app needs. An app that
writes rarely, or wants retention applied on a schedule, calls `compact` through the admin port.

**The clock.** `append` compacts with the earlier of its round's time and the process clock
(`utcnow()`). A round stamped in the future then cannot advance retention and delete
history that is still within `keep`. Explicit `compact(now)` calls take the caller's `now`.

**Cost.** One call reads at most `catch_up` buckets per tier. A raw bucket holds one row per
round, so a call reads at most `catch_up × first step ÷ round interval` raw rows. With
per-second rounds and an hourly first tier, that is up to 86,400 rows. The spec author
chooses `catch_up` and the first step against the round rate. Drops are one indexed
range delete per tier.

`append` commits its raw row first, and runs the compaction step in a transaction of its own
after it. If that step fails for any other reason, such as the keys locking mid-step or an I/O
error, it is logged and left for the next call, and `append` still returns: its row is stored,
and a raised error would tell the caller otherwise.

### 5.6 Reads

`range(select, start, end, step)` is planned from coarse to fine:

1. Take the coarsest tier whose step divides `step` (raw divides every step), and read its rows
   in `[start, min(end, watermark))`.
2. Read the remainder, `[watermark, end)`, from the next finer tier the same way, down to raw.
   The current hour is then always answered from raw rows.
3. Open the rows, apply `select` to each key once, and fold each `(name, step bucket)` into a
   sketch with `n`, `sum` and `max`.
4. Return `{name: [Bucket, …]}`, sorted by `at`.

Buckets align to multiples of `step` since the Unix epoch, in UTC. A range older than a tier's
`keep` returns what the coarser serving tiers still hold, and nothing finer is invented.

Only a tier whose step divides `step` can serve a read. Take a 90-minute step over 30 days with a
1-hour tier: only raw rows serve it, and they reach back `raw_keep`. Such a read is refused with
`validation`, code `core.series.step_unserved`, naming the steps that would serve the whole range.
It is refused when `start` is older than every serving tier's oldest row while another tier holds
rows there. Answering from raw rows alone would leave the older buckets out without a word. Data
older than every tier's oldest row is simply gone, and the read returns what remains.

The opening and folding run on a worker thread (`asyncio.to_thread`), as the origin's does.

A row that does not open is never skipped. `range` raises `internal`, code
`core.series.row_unreadable`, naming the tier and second. A chart that silently loses an hour
hides the damage that §5.7's set-aside exists to surface. A read stays read-only: it leaves the
row for compaction, or for `reencrypt` on the coarsest tier, to quarantine (§5.5).

### 5.7 Locked keys, and a store that does not open

**Probe.** An adapter for a sealing spec probes the store before its first call, and again after
each lock:

- **The probe opens the canary.** If the backend is lockable, the adapter registers on `on_lock`
  to forget the probe, as the keyring does to purge its cache.
- **While the keys are locked,** opening the canary raises `core.crypto.locked` from the keyring
  itself. Every call then refuses with that existing error, empty store or not, and nothing new
  is invented for the locked state.
- **A store that does not open** is one whose canary fails authentication, or whose file the
  backend reports damaged (`PRAGMA quick_check` on SQLite). It was damaged, or sealed under keys
  that no longer exist, such as a key file recreated after a lost passphrase.

**What an adapter does with such a store:**

- **SQLite:**
  - It renames the file to `<name>.db.unreadable-<unix time>`, logs a warning naming both files,
    and starts a new store with a new canary.
  - It never deletes the old file, so restoring the right key file and renaming it back
    recovers it.
  - If even that fails, every call raises `unavailable`, code `core.series.store_unavailable`,
    until the next unlock retries. Unlock itself never fails on history.
- **Mock:** it starts empty.
- **Postgres (P3):** it refuses with `core.series.store_unavailable` and moves nothing. A server
  store is shared, and setting it aside is an operator's call.

### 5.8 Changing keys

There is no `rekey` and no rewrap. This follows `KeyManagementPort`'s rule, and it covers every
key change an app makes:

- **Passphrase change:** nothing to do. `change_passphrase` re-seals the same master keys.
- **Backend key-version rotation:** nothing to do. Envelopes name the version that wrapped them.
- **Retiring a master key** (`add_key`, the directory's `previous_key_ref`, then removal):
  `SeriesAdminPort.reencrypt` re-seals every row under the current key.
  - It works in chunks of `chunk_size`, and returns the existing `ReencryptReport`.
  - A row deleted by compaction meanwhile counts as `skipped_missing`, as
    `reencrypt_documents` counts one.
  - Raw rows age out within `raw_keep` anyway, so most of the work is the rollups.
  - A row that fails to authenticate or is damaged is moved into the quarantine, as compaction
    moves one, and logged. One bad row then cannot abort every pass. `reencrypt` is also how a
    damaged row of the coarsest tier leaves the store (§5.5).
  - Locked keys (`core.crypto.locked`) or an unreachable key backend stop the pass. They are
    never read as a row that does not open.

### 5.9 The SQLite adapter

`forze_sqlite` keeps the shape forze's integration packages share: `kernel/` (a client),
`adapters/`, `execution/` (deps module and lifecycle), and `__init__` exporting the public API.
Its extra is empty, because `sqlite3` is in the standard library.

- **Files.** One file per spec, `<directory>/<spec.name>.db`, so setting one series aside leaves
  the others. The file is created `0600` before SQLite opens it.
  - `BaseSpec.name` is not validated as a path component.
  - The adapter therefore refuses, with `configuration`, a name with a character outside
    `[A-Za-z0-9_.-]`, one longer than 128 characters, and one starting with `.`.
  - No name then reaches outside `<directory>`, or names another series' file.
  ```sql
  CREATE TABLE IF NOT EXISTS series_rows (
      tier INTEGER NOT NULL,
      at   INTEGER NOT NULL,
      blob BLOB    NOT NULL,
      PRIMARY KEY (tier, at)
  ) WITHOUT ROWID;
  ```
- **Writes.** A raw row goes in with a plain `INSERT`, whose primary-key conflict becomes
  `point_exists`. A rollup goes in with `INSERT … ON CONFLICT DO NOTHING`.
- **Threading.** One connection per file runs on a single-thread executor that the deps
  lifecycle owns. That keeps `sqlite3`'s same-thread rule and forze's single-connection rule, and
  every blocking call stays off the event loop.
- **Transactions.** `append` commits its raw row, then runs its compaction step in a second
  transaction (§5.5).

### 5.10 Alternatives considered

- **One encrypted file instead of sealed rows** (DuckDB database encryption, SQLCipher):
  - **For it:** simpler and faster for long scans.
  - **Against it:**
    - One key covers the whole file, with no per-row AAD, so a row moved in time goes undetected.
    - A damaged page can take everything with it.
    - Retiring the key re-encrypts the whole file.
    - SQLCipher is a native dependency to package.
  - **Where it stays:** either could be an adapter behind these ports. That needs a port-level
    flag saying the adapter seals the whole file, and nothing asks for one yet (§8).
- **Extending `analytics`:**
  - Its model is named queries against warehouse targets, with no lifecycle.
  - A retention tier on `AnalyticsSpec` would mean nothing to BigQuery or ClickHouse, and a named
    query means nothing to a sealed embedded store.
  - Mixing them blurs both contracts.
- **One row per key and time, instead of per round:**
  - Rows would multiply by the key count, up to 700 times in the origin's worst case.
  - Each key name would sit in clear, or behind a deterministic token.
  - The selector could push down to SQL, but sealed values have to be opened in process anyway.
  - Per-round rows keep only times in clear, as the origin does.
- **Fixed quantiles merged by count weight**, the origin's summary:
  - About a third the size at 40 rounds an hour (§5.4).
  - But the p90 of two hours is not the weighted mean of their p90s. The error is unbounded
    exactly when hours differ, which is when someone looks at the chart.
  - Grouping keys under one name compounds it.
- **A `compact_on_append` flag:** compaction inside `append` is bounded and costs one finished
  bucket per tier per hour. No caller is harmed by it, so there is nothing to switch off.

## 6. Tests

- **`tests/support/series_conformance.py`** runs against the mock and SQLite adapters, sealed and
  unsealed:
  - append and read across a rollup boundary;
  - `point_exists` and `point_late`;
  - compaction bounded by `catch_up` after a long gap;
  - retention that never drops a row the next tier has not rolled up;
  - reads answered from a rollup plus the open raw bucket;
  - a selector that groups keys;
  - `max_steps`, and empty buckets left out.
- **Sealing:**
  - A row moved to another `at`, tier or series fails to open (the AAD), and so does a file
    copied under another spec name.
  - `range` raises `row_unreadable` and never skips the row.
  - A sealing spec with no keyring is refused when the port is built.
- **Lock lifecycle,** over `LockableKeyManagement`:
  - Every call refuses `core.crypto.locked` before unlock and after a lock, on an empty store
    too.
  - A store sealed under a recreated key file is set aside and a new one serves. The old file
    keeps its bytes.
- **Sketch:**
  - `to_bins`/`from_bins` round-trip.
  - The p90 of a merged rollup stays within `relative_accuracy` of the exact p90 of the raw
    values, on hours with very different distributions. The same case fails against the
    count-weighted merge.
- **Re-encryption:** after `add_key` and `reencrypt`, every row opens with the old key removed.
- **Damaged rows:**
  - A raw row whose blob is altered makes `range` raise `row_unreadable`.
  - The next compaction moves that row into quarantine, and the report counts it.
  - `append` keeps succeeding throughout.
- **Read bounds:**
  - An unaligned `start` or `end` is refused.
  - A 90-minute step over a range older than `raw_keep` is refused with `step_unserved`.
  - The coarsest tier drops by its own `keep`.
- **File names:** a spec name containing `/`, `..` or a leading `.` is refused by the SQLite
  adapter.
- **Unit:** the spec's validation table, and the read plan (which tier serves which part of a
  range) as a pure function.

## 7. Docs

- **A how-to page under the integrations docs:** keep history beside sealed state. It covers
  spec, append, a chart read and the lock lifecycle, with a runnable example under `examples/`
  backed by a test.
- **A reference section for `SeriesSpec`:** the tier rules, the sketch's error bound in plain
  terms, and the size table from §5.4.
- **Two honest sentences,** worded carefully:
  - Only round times are in clear, which still reveals when the app ran.
  - A set-aside file is kept, not deleted, so it is the operator's to remove.
- **A `CHANGELOG.md` Added entry** for the contract and `forze_sqlite`.

## 8. Out of scope

- **A Postgres adapter.** Shown as P3 and demand-gated. The shared half is already
  backend-neutral, so it is an adapter, a migration through `forze schema sql` (RFC 0080) and a
  conformance run.
- **Tenant-scoped series.** P1 seals under `tenant=None`, a deployment-wide store. Tenant scoping
  needs a tenant column, AAD `v2` and the tenant passed to the keyring. It belongs with
  Postgres, where multi-tenant deployments live.
- **DuckDB, and whole-file encryption.** It needs the flag §5.10 names. An adapter, not a
  contract change, once someone needs long scans an embedded SQLite cannot serve.
- **Negative values.** `DDSketch` would need a negative store. Add it when a series of signed
  deltas shows up.
- **Rates, counters-to-rates and arithmetic across series.** The caller's job, and a query
  language once it is not.
- **Export to OTLP or Prometheus.** The observability stack owns export, and this store is its
  local, sealed opposite.

## 9. Risks

- **Times in clear are a side channel.** They say when the app ran and how often. Sealing them
  too would need a sealed index or one blob per day, and would cost every range read its
  pushdown. Accepted and documented (§7).
- **`point_late` after a clock step.** An NTP step backwards across an hour boundary refuses the
  rounds that land in the rolled hour. The caller sees a `conflict` and can drop the round. If
  that shows up in practice, a spec `settle` delay before rolling a bucket closes it.
- **Sketch size at high frequency.** At 720 rounds an hour, an hourly rollup is about 33 KB
  (§5.4), and raw rows dominate anyway, at about 300 MB per 7 days. The spec's `raw_keep` and
  round rate are the knobs. The docs carry the table, so the cost is chosen, not found.
- **A large bucket stalls one append.** Rolling a bucket reads all of its rows (§5.5), and
  `catch_up` bounds buckets, not rows. A spec with a coarse first step over frequent rounds
  makes the append that finishes a bucket pay for all of it. A row budget per call, with a
  partial fold carried across calls, waits for demand (P2).
- **Read as an encrypted database.** Per-row sealing protects values at rest and binds rows to
  their place. It does not hide row counts, sizes or times, and the docs say so.
- **A set-aside that hides a recoverable store.** A wrong key file installed by mistake sets
  history aside. The file is kept and the log line names it, and renaming it back with the right
  key restores it.

## 10. Unresolved questions

None blocks P1. Each item below is delegated to its implementation with a lean recorded. P1
settles and logs rows 11, 19 and 20. Row 21 stays demand-gated for P2.

- **The caps (row 11).** *Lean:*
  - 10,000 points per round, 14 times the origin's worst case of 700;
  - keys of at most 256 characters;
  - `max_steps=5_000`, which covers 3 days at 1-minute steps or 90 days at 30-minute steps.

  Raise a cap only if the conformance fixture or a real store hits it.
- **How long a quarantined row is kept (row 19).** *Lean:* it drops with its tier's `keep`, as
  the row itself would have. The warning and the report count are how an operator learns of
  it, and by then nothing would read it.
- **Where a tier's coverage starts, for `step_unserved` (row 20).** *Lean:* at the tier's oldest
  row, which the adapter reports beside its newest. Wall-clock `now - keep` is not used: a store
  that was offline past `keep` still holds what it holds.
- **A `settle` delay before a bucket rolls up (row 21, P2).** *Lean:* none until `point_late`
  shows up after a clock step. Then add a spec `settle`, defaulting to one minute, which covers
  an NTP step without delaying charts noticeably.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | **`series` is a core contract** (`forze.application.contracts.series`, `ctx.series`), not a kit and not part of `analytics`. It has backends, which is what a contract is for. Folding it into `analytics` later would mean a breaking move of both. |
| 2 | `LOCKED` | **Sealing is declared and fails closed.** `SeriesSpec.encryption: EncryptionReach = "at_rest"`. A sealing spec with no keyring is refused when its port is built (`core.crypto.payload_cipher_missing`), it is checked against `validate_required_reach`, and `"none"` is the explicit opt-out. Sealing that follows whether a keyring happens to be wired was rejected: unwiring crypto would turn history into plaintext silently. Changing the default later is breaking. **Narrowed by row 31** for the reach floor. |
| 3 | `LOCKED` | **The SQLite adapter lives in a new `forze_sqlite` integration package with an empty extra**, shaped like the others, not inside core or `forze_kits`. Owner's decision, 2026-12-02. |
| 4 | `ASSUMED` | **One row per round per tier, `(tier, at, blob)`, with only times in clear.** Per-key rows would multiply rows and expose key names (§5.10). |
| 5 | `LOCKED` | **The AAD is `forze/series/v1/{spec.name}/{tier}/{at}`, plus a sealed canary row.** Every stored row depends on this layout. A change needs `v2` and a read path for `v1`. |
| 6 | `ASSUMED` | **Every quantile comes from a `DDSketch`, raw reads included, at `relative_accuracy=0.05` by default.** Merges stay within the bound across hours, tiers and grouped keys, at about 2.6 times the size of a five-number summary at 40 rounds an hour (§5.4). P1 adds `to_bins` and `from_bins`. |
| 7 | `ASSUMED` | **Values are finite and non-negative**, from `DDSketch.observe`. A negative store is added when a signed series appears (§8). |
| 8 | `ASSUMED` | **`append` refuses a second round in the same second (`point_exists`) and a round in an already-rolled bucket (`point_late`).** Neither is merged silently. |
| 9 | `ASSUMED` | **Compaction runs bounded inside `append` (`catch_up` buckets per tier) and on demand through `SeriesAdminPort.compact`, with no flag.** A row past `keep` is dropped only once the next tier has rolled it up. The coarsest tier drops by its own `keep`. |
| 10 | `ASSUMED` | **`range` takes a `select` callable mapping each key to a series name or `None`,** reads coarse to fine, leaves empty buckets out, and raises `row_unreadable` rather than skipping a row. It refuses a `start` or `end` not aligned to `step`, and a step no tier serves over the whole range (`step_unserved`). It never answers part of a range and drops the rest without saying so. |
| 11 | `OPEN` | **The caps:** points per round, key length, and `max_steps`'s default. Settle them from the conformance fixture and the §5.4 workload, and log the numbers. The lean is 10,000 points, 256 characters and 5,000 steps (§10). **Superseded by row 30.** |
| 12 | `LOCKED` | **No `rekey` and no rewrap.** A passphrase change and a backend rotation need nothing, and retiring a key is `SeriesAdminPort.reencrypt` returning `ReencryptReport`. It follows `KeyManagementPort`'s two-method rule. Adding a rewrap here would reopen that rule for every store. **Row 27 overrides its return type.** |
| 13 | `ASSUMED` | **Locked keys surface as the keyring's own `core.crypto.locked`, through a canary probe re-armed by `on_lock`.** No new locked error and no unlock callback on the KMS. |
| 14 | `ASSUMED` | **A store that does not open is the adapter's to handle.** SQLite renames the file aside and starts anew, never deleting it. The mock starts empty. Postgres (P3) refuses with `store_unavailable` and moves nothing. **Filled in by row 29.** |
| 15 | `ASSUMED` | **P1 is deployment-wide (`tenant=None`).** Tenant-scoped series come with the Postgres adapter, under AAD `v2` (§8). |
| 16 | `ASSUMED` | **The SQLite adapter runs one connection per file on a single-thread executor owned by its lifecycle,** with one file per spec. |
| 17 | `ASSUMED` | **Compaction never blocks `append`.** `append` commits its raw row before its compaction step. A finer row that does not open is moved into the store's quarantine, logged and counted, and the bucket rolls up without it. Any other failure of the step is logged and left for the next call. A row left in place would fail every later `append`. A coarsest-tier row, which compaction never opens, is moved aside by `reencrypt`. |
| 18 | `ASSUMED` | **The SQLite adapter refuses a spec name that is not a safe file name** (`[A-Za-z0-9_.-]`, at most 128 characters, not starting with `.`), since `BaseSpec.name` is not validated as a path component. |
| 19 | `OPEN` | **How long a quarantined row is kept.** The lean is that it drops with its tier's `keep` (§10). **Superseded by row 30.** |
| 20 | `OPEN` | **Where a tier's coverage starts, for `step_unserved`.** The lean is the tier's oldest row, not `now - keep` (§10). **Superseded by row 30.** |
| 21 | `OPEN` | **A `settle` delay before a bucket rolls up (P2).** The lean is none until `point_late` is seen after a clock step, then one minute by default (§10). |
| 22 | `ASSUMED` | **Rollup steps grow strictly**: each is a whole multiple of the one before, at least twice it. The step is the tier's id in every row and in the AAD, so two tiers with one step would share rows. |
| 23 | `ASSUMED` | **A store's shape is fixed at creation.** The canary records the rollup steps, `relative_accuracy` and whether the store is sealed, and a spec that differs is refused (`core.series.shape_changed`), not set aside. Stored bins mean nothing under another accuracy, and a dropped tier's rows would never expire. |
| 24 | `ASSUMED` | **A coarser bucket rolls only once the finer tier's watermark covers it.** A backlog can then never roll a day from half its hours. |
| 25 | `ASSUMED` | **A rollup carries `missing`**, the rows of its bucket moved into the quarantine, summed up the tiers and reported per step in `Bucket.missing`. A bucket whose every row went aside still gets a keyless rollup row. |
| 26 | `ASSUMED` | **`append` compacts with the earlier of its round's time and `utcnow()`.** A future-stamped round cannot advance retention. |
| 27 | `ASSUMED` | **`reencrypt` returns `SeriesReencryptReport`**, which adds `quarantined` to `ReencryptReport`'s two counts. A contract cannot import the integrations-layer type, which also has no field for the rows `reencrypt` moves aside. Overrides row 12's return type only. Accepted by the maintainer on 2026-12-02. (D-434) |
| 28 | `ASSUMED` | **Each row operation is its own transaction, and none spans a compaction step.** Rollup inserts ignore a duplicate and drops are bounded by the next tier's watermark, so a step cut short is redone by the next call. An in-process lock per store serializes appends, compactions and a read's planning and fetching. Overrides §5.5's and §5.9's transaction wording. Accepted by the maintainer on 2026-12-02. (D-435) |
| 29 | `ASSUMED` | **A store is set aside, and a row quarantined, only when opening it raises `validation`, the local KMS's `core.crypto.master_key_unknown`, or SQLite reports the file damaged or not a database.** Every other failure, locked keys and a backend's own `not_found` included, propagates and moves nothing. Fills in §5.7 and row 14. Accepted by the maintainer on 2026-12-02. (D-436, narrowed by D-438) |
| 30 | `ASSUMED` | **The open rows, settled as leaned**: at most 10,000 points per round, keys of at most 256 characters, a default `max_steps` of 5,000, a quarantined row expiring with its tier's rows, and a tier's coverage starting at its oldest row. A bad round raises `core.series.points_invalid`, and a bad read `core.series.range_invalid`. Supersedes rows 11, 19 and 20. Accepted by the maintainer on 2026-12-02. (D-437) |
| 31 | `ASSUMED` | **The `required_reach` floor refuses only an unsealed series.** Sealing at rest meets any floor, since a series has no consumer past its store. Narrows row 2. Accepted by the maintainer on 2026-12-02. (D-439) |
| 32 | `ASSUMED` | **A row in the quarantine counts toward `missing` once, wherever its step is read or rolled up**, and a bucket holding only quarantined rows still rolls up. `reencrypt` opens and decodes every row, sealed or not, and moves any that fails aside, so it sweeps the rows compaction has passed. Overrides §5.5's sentence on rows `reencrypt` moves aside. Accepted by the maintainer on 2026-12-02. (D-440) |
| 33 | `ASSUMED` | **`relative_accuracy` lies in `[0.01, 1)`**: below 0.01, 2,048 sketch buckets span too narrow a range for realistic values. Narrows §5.2 and row 6. Accepted by the maintainer on 2026-12-02. (D-441) |

## 12. Phasing

- **P1, one PR:**
  - the contract and `ctx.series`;
  - the backend-neutral codec, rollup and read plan;
  - `DDSketch.to_bins` and `from_bins`;
  - the mock adapter, `forze_sqlite`, the conformance battery, docs and the example.

  Rows 11, 19 and 20 are settled in it.
- **P2, demand-gated:**
  - a `settle` delay before rolling a bucket, if `point_late` shows up after clock steps (§9);
  - a row budget per compaction call, if a store's buckets make one append stall (§9).
- **P3, demand-gated:**
  - the Postgres adapter, with tenant-scoped series and AAD `v2`;
  - its migration through `forze schema sql`;
  - the conformance run against Postgres.
