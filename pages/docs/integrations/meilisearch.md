---
title: Meilisearch
icon: lucide/search
summary: Full-text and federated search on Meilisearch
---

`forze[meilisearch]` implements the search contracts on Meilisearch — querying an
external index plus the command side that maintains it. The index holds a **read
model**, maintained explicitly (not auto-synced from your document store).

## Install

```bash
uv add 'forze[meilisearch]'
```

Needs a Meilisearch server.

## The client

```python
from forze_meilisearch import MeilisearchClient

meili = MeilisearchClient()
```

`RoutedMeilisearchClient` resolves a per-tenant instance/key.

### Settings

`MeilisearchSettings` holds the endpoint, the API key and the client timeout, and builds
the base URL — see [connection settings](index.md#connection-settings).

## Wire it

Each search route names an index, keyed by `SearchSpec.name`:

```python
from forze.application.execution import DepsRegistry, LifecyclePlan
from forze_meilisearch import MeilisearchClient, MeilisearchDepsModule, MeilisearchSearchConfig, meilisearch_lifecycle_step

orders_search = MeilisearchSearchConfig(
    index_uid="orders",
    filterable_attributes=("status",),
    sortable_attributes=("created_at",),
)

deps = DepsRegistry.from_modules(MeilisearchDepsModule(client=meili, searches={"orders": orders_search}))
lifecycle = LifecyclePlan.from_steps(meilisearch_lifecycle_step(url="http://localhost:7700", api_key="…"))
```

## What it provides

| Contract | Keyed by |
|----------|----------|
| Search query | `SearchSpec.name` (`searches`) |
| Search command (document writes: `upsert`, `delete`) | `SearchSpec.name` |
| Search management (index provisioning: `ensure_index`, `delete_all`) | `SearchSpec.name` |
| Federated search | federated route (`federated_searches`) |

## Notes

- **The index is yours to maintain.** There's no auto-sync from
  `DocumentCommandPort` — call `ctx.search.command(spec).upsert(...)` (e.g. via
  the outbox) when documents change. Provisioning lives on the separate
  management surface: `ctx.search.management(spec).ensure_index()` applies the
  searchable/filterable/sortable attributes and the `max_total_hits` ceiling, and
  `delete_all()` wipes the route's documents (scoped to the current tenant when
  `tenant_aware`) — neither is reachable from the command port. Both are
  repeatable, and `delete_all()` on an index that does not exist yet is a no-op,
  so a wipe-then-rebuild works on a fresh deployment.
- **A rejected request is a `precondition`, not `infrastructure`.** Meilisearch
  reports a missing index, an unfilterable attribute or a refused document as
  `invalid_request`; those raise `precondition` carrying the engine's message, so
  resilience does not retry something that will fail identically forever.
- **Sorting needs sortable attributes.** Left unset, `sortable_attributes` covers the
  primary key, the searchable fields and the spec's `default_sort`. If you pin it, list the
  `default_sort` fields too: the search port refuses to build without them. Leave out the id
  and ties keep the engine's order instead of the id's. A sort on `id` sorts by the primary
  key.
- **What orders a page.** A blank query sorts by the request's `sorts`, else the spec's
  `default_sort`, then the id. A query with search text sorts by the request's `sorts`
  only: the `sort` ranking rule runs before `exactness`, so anything more would settle
  relevance ties early, and those ties keep the engine's order. An explicit null placement
  is refused.
- **After changing `default_sort`, re-run `ensure_index`.** Until the index declares the
  new fields sortable, an unsorted browse fails with a configuration error naming them.
  Readiness checks the server, not each index's settings, which only a built search port
  knows to ask about.
- **Transport floor.** Each client and tenant client is judged from its URL's scheme before it connects; [Meilisearch](../running-in-prod/transport-security.md#meilisearch) lists what passes.
- Cursor pagination and hub search aren't supported here; the filter language is
  a subset of the [Query DSL](../reference/query-syntax.md).
- Federated routes merge ≥2 member indexes (`federation` or in-process RRF).
  A blank native `federation` browse follows the members' `default_sort`, then the id, only
  when every member resolves to the same order: the same sort fields and directions and the
  same primary key. Meilisearch refuses a federation whose queries sort differently, so
  otherwise each member sends the request's `sorts` alone and the merged order is the
  engine's. RRF re-reads only the page by id unless a member cannot filter by its `id`
  attribute or sort by its primary key, which keeps that federation on the full merge.
