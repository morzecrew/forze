---
title: Cloud Firestore
icon: lucide/flame
summary: Document storage and transactions on Google Cloud Firestore
---

`forze[firestore]` implements document storage and transaction coordination on
Google Cloud Firestore, behind the document contracts.

## Install

```bash
uv add 'forze[firestore]'
```

Needs a Firestore database (or the emulator via the `FIRESTORE_EMULATOR_HOST`
environment variable).

## The client

```python
from forze_firestore import FirestoreClient

fs = FirestoreClient()
```

`RoutedFirestoreClient` resolves a per-tenant project/database.

### Settings

`FirestoreSettings` holds the project and the database name — see
[connection settings](index.md#connection-settings).

## Wire it

Relations are `(database, collection)` tuples, keyed by spec name:

```python
from forze.application.execution import DepsRegistry, LifecyclePlan
from forze_firestore import FirestoreClient, FirestoreDepsModule, FirestoreDocumentConfig, firestore_lifecycle_step

orders_fs = FirestoreDocumentConfig(read=("(default)", "orders"), write=("(default)", "orders"))

deps = DepsRegistry.from_modules(
    FirestoreDepsModule(client=fs, rw_documents={"orders": orders_fs}, tx={"orders"}),
)
lifecycle = LifecyclePlan.from_steps(
    firestore_lifecycle_step(project_id="my-project", database="(default)"),
)
```

## What it provides

| Contract | Keyed by | Module arg |
|----------|----------|------------|
| Document query / command | `DocumentSpec.name` | `rw_documents` / `ro_documents` |
| Transactions | route in `tx` | `tx` |
| Counter | `CounterSpec.name` | `counters` |

## Notes

- **Transport floor.** Each client and tenant client is judged from `FIRESTORE_EMULATOR_HOST` before it connects; [Firestore](../running-in-prod/transport-security.md#firestore) lists what passes.
- **You own collections and indexes.** Forze reads existing collections; it
  doesn't create them.
- Relations are `(database, collection)`; the emulator is selected by the
  `FIRESTORE_EMULATOR_HOST` env var.
- **A `FIRESTORE_EMULATOR_HOST` that is not loopback is refused.** The SDK reaches
  the emulator without TLS or credentials. For an emulator on another host, such
  as a compose service, construct `FirestoreClient(allow_insecure_emulator=True)`
  (or pass the flag to `RoutedFirestoreClient`); startup then logs a warning, and a
  [production posture](../running-in-prod/production-posture.md) refuses it unless
  it exempts `firestore_client`.
- Routed clients vary the project/database per tenant (using Application Default
  Credentials).
- **Counters are transactional read-modify-write**, and Firestore sustains roughly
  one write per second per document — a hot counter contends and retries. Allocate
  blocks with `incr_batch` to amortize the ceiling, or route high-rate counters to
  a Redis-backed adapter.
- **Counter lifetimes** store an `expires_at` timestamp, and a counter past it reads as
  absent. To reclaim the documents, enable a TTL policy on that field for the counters
  collection group (`gcloud firestore fields ttls update expires_at
  --collection-group=<collection> --enable-ttl`); Firestore deletes expired documents
  typically within a day. See [Lifetimes](../reference/contracts/stores.md#lifetimes-ttl).
- **`Decimal` fields are stored as doubles** — Firestore has no decimal type, so a
  `Decimal` is written as a `double` (numeric ordering in range filters, at the cost
  of binary-float precision). A non-finite value (`NaN`/`±Infinity`) or a `Decimal`
  outside the double range is refused with `precondition` instead of being written —
  a stored non-finite double could never be matched by a filter. Keep exact-precision
  decimals on Postgres or Mongo.
- No graph support — Firestore is documents only.
- No aggregations in the MVP adapter — an `aggregate_*` query (grouped or aggregate
  rows) is rejected up front with a clean `precondition` naming the backend, not a
  500 deep in the gateway. Use Postgres or Mongo where you need them.
