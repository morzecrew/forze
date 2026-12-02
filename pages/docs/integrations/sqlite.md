---
title: SQLite
icon: lucide/hard-drive
summary: An app's own sealed history in one local file per series — numbers over time beside sealed state, no server
---

`forze[sqlite]` stores an app's own **series** in SQLite: numbers over time, such as
latencies, ratios and counts, read back as per-step summaries for charts and trend checks.
It is for a single-process app, such as a local-first tool or an operator console, that keeps
its state sealed under a master key and needs its history sealed beside it.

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
