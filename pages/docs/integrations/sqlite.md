---
title: SQLite
icon: lucide/hard-drive
summary: An app's own sealed state and history in local files — documents, counters and series under one master key, no server
---

`forze[sqlite]` keeps an app's own state in SQLite files on the machine it runs on, sealed under
a master key:

- **series**: numbers over time, such as latencies, ratios and counts, read back as per-step
  summaries for charts and trend checks; sealed unless the spec sets `encryption="none"`;
- **documents and counters**: the document and counter contracts, with transactions, for state
  such as the identity plane's accounts, sessions and lockout counters.

It is for a single-process app, such as a local-first tool or an operator console, that keeps
its state sealed and has no database server to run.

The extra installs nothing, because `sqlite3` is in Python's standard library. What a series is,
and what every backend guarantees, is on the [series contract](../reference/contracts/stores.md#series)
page.

## Install

```bash
uv add 'forze[sqlite]'
```

## Wiring

One client holds every series file under a directory. Each series route the module names is
one file, `<directory>/<name>.db`, created `0600`, or narrowed to `0600` if it exists:

```python
from datetime import timedelta

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.series import SeriesSpec, SeriesTier
from forze.application.execution import CryptoDepsModule, DepsRegistry, LifecyclePlan
from forze_kms.local import LockableKeyManagement
from forze_sqlite import SqliteClient, SqliteDepsModule, sqlite_lifecycle_step

HEALTH = SeriesSpec(
    name="health",
    raw_keep=timedelta(days=7),
    rollups=(SeriesTier(step=timedelta(hours=1), keep=timedelta(days=90)),),
)

kms = LockableKeyManagement()
sqlite = SqliteClient(directory="/var/lib/app/history")

deps = DepsRegistry.from_modules(
    CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))),
    SqliteDepsModule(client=sqlite, series=["health"]),
)
lifecycle = LifecyclePlan.from_steps(sqlite_lifecycle_step())
```

A route name must be a safe file name, using 1–128 characters from `[A-Za-z0-9_.-]` and not
starting with a `.`, and no two may differ only in case. The module refuses any other name,
so none reaches outside the directory or shares a file on a case-insensitive filesystem; a
store also refuses to open beside a file of the same name in another case. A
store file that is a symlink is refused, and so is a directory another user can write to: they
could swap a store file between its check and SQLite's open. The lifecycle step closes the files on shutdown; they open on first use.

Every statement runs on one worker thread that the client owns, which keeps `sqlite3`'s
same-thread rule and keeps blocking I/O off the event loop. One process writes a store.

## Recording and reading

```python
from datetime import UTC, datetime, timedelta


async def record(ctx, latency_ms: float, ok: bool) -> None:
    await ctx.series.command(HEALTH).append(
        datetime.now(UTC),
        {"api.latency_ms": latency_ms, "api.ok": 1.0 if ok else 0.0},
    )


async def last_day(ctx) -> dict:
    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)

    return await ctx.series.query(HEALTH).range(
        lambda key: key if key.startswith("api.") else None,
        end - timedelta(days=1),
        end,
        timedelta(hours=1),
    )
```

Each `append` stores one round, then rolls up any finished hours, a bounded number per call.
`range` returns `{name: [Bucket, …]}`, each bucket carrying `n`, `mean`, `max`, the spec's
quantiles and `missing`, the rows of its step that were damaged and moved aside. A read's
bounds are multiples of its step.

A store keeps the rollup steps, `relative_accuracy` and encryption it was created with. A spec
that changes any of them is refused with `core.series.shape_changed`; to change them, start a
new series.
The keeps may change at any time.

## Locked keys

With the default `encryption="at_rest"` every row is sealed by the keyring. Over a
`LockableKeyManagement`, every series call fails with `core.crypto.locked` (503) until the
operator unlocks the keys, and again after a lock, even on a store that holds nothing yet.

When the keys are unlocked, the store opens a sealed canary row. A store that does not open
is **set aside**: the file, and any journal beside it, is renamed to a unique
`<name>.db.unreadable-<unix time>-<random>`, a warning names both files, and a new store
starts. That happens when the file is damaged, is not a database, holds rows without its
canary, or was sealed under keys that no longer exist, such as a key file recreated after a
lost passphrase.
Unlock never blocks on history.

The renamed file is kept, never deleted, so removing it is the operator's call. Restoring the
right key file and renaming it back recovers it.

## Changing keys

- **Passphrase change:** nothing to do. `PassphraseKeyFile.change_passphrase` re-seals the same
  master keys.
- **Retiring a master key:** add the new key, wire it as the directory's current key with the
  old one as previous, then run `ctx.series.admin(HEALTH).reencrypt()`. It re-seals every
  row under the current key, then the old key can go.

## What is in clear

Each row's blob is sealed under associated data that names the series, the tier and the
row's second, so a row copied to another time or series does not open. The row's tier and
time are stored in clear. That tells a reader of the file when the app ran and how often,
but nothing about what it recorded.

## Size

Measured on a round of 700 keys (a third latencies, a third 0/1 ratios, a third small counts):

| Stored | 40 rounds an hour | 720 rounds an hour |
| --- | --- | --- |
| One raw round | 2.5 KB | 2.5 KB |
| One hourly rollup, `relative_accuracy=0.05` | 15.5 KB | 33.1 KB |

At 40 rounds an hour, 7 days of raw rounds take about 17 MB and 90 days of hourly rollups
about 33 MB. `raw_keep`, the tiers and the round rate are the knobs.

## Documents and counters

A **store** is two files beside the series files: `<store>.db` holds the documents of every
spec routed to it, so one transaction spans them, and `<store>.counters.db` holds their
counters. The default store is `state`:

```python
from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.execution import CryptoDepsModule, DepsRegistry
from forze.application.integrations.authn import LOCKOUT_COUNTER_ROUTE
from forze_identity.authn.application.specs import password_account_spec, session_spec
from forze_identity.authz.application.specs import policy_principal_spec
from forze_sqlite import SqliteClient, SqliteDepsModule

deps = DepsRegistry.from_modules(
    CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))),
    SqliteDepsModule(
        client=SqliteClient(directory="/var/lib/app/state"),
        documents=[password_account_spec.name, session_spec.name, policy_principal_spec.name],
        counters=[LOCKOUT_COUNTER_ROUTE],
        tx=["identity"],
    ),
)
```

`documents`, `counters` and `tx` are route names, as for `series`; `tx` routes get the store's
transaction manager. The identity stack over such a store is a recipe:
[keep identity on one machine](../recipes/identity-on-one-machine.md).

- **Transactions run one at a time.** A scope on a `tx` route begins once the store's previous
  transaction has committed, so every isolation level holds; a nested scope is a savepoint. The
  manager offers no transaction-scoped lock (`tx_lock_unsupported`).
- **Write from one task at a time inside a transaction.** A task writing while another task's
  write is still open in the same transaction is refused (`sqlite_transaction_concurrent_write`).
  A call still running when its transaction ends is refused (`sqlite_transaction_ended`), and
  the transaction keeps none of it.
- **A full disk ends the transaction.** SQLite rolls the whole transaction back, not just the
  failed write: the write raises `sqlite_store_failed`, and every later statement in that
  transaction, its commit included, is refused (`sqlite_transaction_ended`).
- **Counters never join a transaction.** They run on their own file, so a rolled-back
  transaction does not hand a number back, as on every backend. A counter's `ttl` runs on the
  application clock, and each write deletes up to 100 lapsed counters of its spec. A spec no
  longer written keeps its lapsed counters until a purge deletes them: see
  [lapsed counters](#lapsed-counters).
- **Unique `required_indexes` hold.** A write that gives a second row a unique tuple is refused
  with `conflict`, as on Postgres and the mock, so a test that passes on the mock passes here.
- **A query reads every row of its spec.** Filters, sorts and pages run in the process, over
  the opened rows; only a lookup by id reads one row. The store suits an app's own state, not a
  large table.

Refused when the port is built: a spec with history, with field encryption (each row is
sealed whole already), or with a storage guarantee, and a context with no keyring
(`core.crypto.payload_cipher_missing`). Refused when called: aggregates
(`query_feature_unsupported`) and `update_matching`. Every route is deployment-wide: there are
no tenant-aware routes.

### Lapsed counters

`SqliteCounter.purge_expired()`, on any counter route's admin port, deletes the lapsed counters
of every spec in the store. `sqlite_counter_purge_lifecycle_step` calls it on an interval:

```python
from datetime import timedelta

from forze.application.contracts.counter import CounterSpec
from forze.application.execution import LifecyclePlan
from forze.application.integrations.authn import LOCKOUT_COUNTER_ROUTE
from forze_sqlite import sqlite_counter_purge_lifecycle_step, sqlite_lifecycle_step

lifecycle = LifecyclePlan.from_steps(
    sqlite_lifecycle_step(),
    sqlite_counter_purge_lifecycle_step(
        specs=[CounterSpec(name=LOCKOUT_COUNTER_ROUTE)],
        interval=timedelta(minutes=10),  # the default
    ),
)
```

One route per store is enough; routes on the same store share one purge per tick. Each route
must be wired in `counters=`, or startup fails with `configuration`. The step starts after
`sqlite_lifecycle_step` and stops before the client closes, and a plan without that step is
refused. A tick that finds the keys locked skips the store; any other failure is logged, and
the next tick runs on time.

### What is in clear, for documents and counters

Each document row is one sealed blob of the whole stored document. Its key in the file is a
token of its id under a key sealed inside the file, so the file shows neither ids nor when rows
were created. A counter's key is a token of its suffix, and its value and suffix are sealed;
its expiry is in clear, so lapsed counters are deleted without being opened. A reader of the
files learns the spec names, how many rows each holds, their sizes and the counters' expiries.

A blob copied to another row, spec or file does not open, and a row that does not open fails
the read (`sqlite_row_unreadable`); it is never skipped.

Sealing does not stop a rollback: an older copy of the files restores spent recovery codes and
revoked sessions as valid rows. Keep the files where nobody can put an old copy back.

Every refresh adds a session row, and on this store every refresh then reads one more row.
[`authn_session_purge_lifecycle_step`](authn.md#purge-expired-sessions) deletes a session a
retention (30 days) after it expires, here as on the other document stores: add it to the
lifecycle plan beside `sqlite_lifecycle_step`.

### A store that does not open

Unlike a series file, a store is never set aside. Setting it aside would erase every account
and enrolled factor. A store that does not open under the current keys, such as one sealed
under a key file recreated after a lost passphrase, or a damaged file, is refused with
`unavailable` (`sqlite_store_unopenable`) and left as it is. Restoring the right key file opens
it again.

Locked keys refuse every document and counter call with `core.crypto.locked`, as for series.
Never remove a master key a store was sealed under: there is no re-encryption for documents
and counters yet.

### One process

The process that opens a store holds it until it closes: a second process, or a second
client in the same process, is refused with `unavailable` (`sqlite_store_busy`). The lock goes
with the process, `kill -9` included. Each commit is on disk when it returns; a transaction cut
short by a crash is rolled back by the next open.

### Upgrades

Each file records its format. A later forze release that changes the format migrates a file
when it opens, in one transaction, so a crash midway leaves the file as it was. A file written
by a newer release is refused with `configuration` (`sqlite_store_newer`) and left as it is:
downgrades are not supported.
