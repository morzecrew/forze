# RFC 0090 — Durable run admin routes

- **Status:** 📝 Draft (execution-ready — one PR)
- **Scope:** HTTP routes over `DurableRunAdminPort`, so an operator can list durable runs, inspect
  one, cancel it, and requeue failed or quarantined runs without writing handlers. A kit registry in
  `forze_kits` holds the operations, DTOs and handlers; `forze_fastapi` attaches them, as it does the
  tenancy admin routes. The registry refuses to build without guards that decide authorization,
  because these routes change runs. Run input and output are left out of every response unless the
  app opts in. One port change: `DurableRunAdminPort` gains `get_run`, which is breaking for
  implementers outside forze. Purging finished runs stays with the retention lifecycle step and gets
  no route. No cross-tenant view: the routes act within the bound tenant, and refuse a call with
  none bound unless the deployment declares itself single-tenant, because the port with no tenant
  bound acts on every tenant's runs.
- **Related:** [`run_admin.py`](../src/forze/application/contracts/durable/function/run_admin.py)
  (`DurableRunAdminPort` :241); [`run_store.py`](../src/forze/application/contracts/durable/function/run_store.py)
  (`DurableRunRecord` :201, `load` :529); [tenancy admin registry](../src/forze_kits/aggregates/tenancy_admin/factories.py)
  and [routes](../src/forze_fastapi/routes/tenancy_admin.py); the [authn registry's admin
  guards](../src/forze_kits/aggregates/authn/factories.py); [`_attach.py`](../src/forze_fastapi/routes/_attach.py);
  [durable execution](../pages/docs/data-events/durable-execution.md);
  [RFC 0036](0036-engine-tier-run-control.md) (run control stays on the admin port).
- **Origin:** An application team asked for HTTP routes over `DurableRunAdminPort` for its operator
  console.

---

## 1. Summary

```python
registry = build_durable_admin_registry(
    ns,
    guards=[
        AuthnRequired().to_step(),
        AuthzBeforeAuthorize(spec=spec, action="durable:admin").to_step(),
    ],
)
attach_durable_admin_routes(router, registry=registry.freeze(), ns=ns, ctx_dep=ctx_dep)
```

| Route | Operation | Port call |
| --- | --- | --- |
| `GET /durable/runs` | `list_runs` | `list_runs(status, name, limit, cursor)` |
| `GET /durable/runs/{id}` | `get_run` | `get_run(id)` |
| `POST /durable/runs/{id}/cancel` | `cancel_run` | `request_cancel(id)` |
| `POST /durable/runs/requeue-failed` | `requeue_failed` | `requeue_failed(run_ids, name)` |
| `POST /durable/runs/requeue-quarantined` | `requeue_quarantined` | `requeue_quarantined(run_ids)` |

A run comes back without its input and output unless the registry is built with
`payloads="included"`.

## 2. Motivation

- **The port exists; an operator cannot reach it.** `DurableRunAdminPort` lists runs, requests a
  cancel, requeues failed and quarantined runs, and purges finished ones (`run_admin.py:241-421`).
  Postgres, Mongo and the mock implement it. But nothing serves it: there is no operation registry,
  no DTOs and no routes over it (`forze_kits/integrations/durable/` holds a resolver, the runner's
  cancel, the retention step and quiesce). Every app with an operator console writes the same five
  handlers and their DTOs.
- **Doing it by hand gets two things wrong easily.** The routes change runs, and the port says so:
  its config docstrings warn it grants run control to anyone who can resolve it
  (`forze_postgres/execution/deps/configs/durable.py:80`). And `list_runs` returns each run's input
  and output decrypted (`run_admin.py:252` docstring), which a console then shows to whoever can open
  it. A shipped registry can refuse the first and default the second.

## 3. Current state

- **The port** (`run_admin.py`): `list_runs(*, status, name, limit=50, cursor)` returns a
  `DurableRunPage(records, next_cursor)` newest first, over an opaque forward cursor, and lists a run
  whose payloads cannot be decrypted without them, flagged `payloads_unreadable`.
  `request_cancel(run_id)` is cooperative and returns `False` for a terminal, unknown or other
  tenant's run; a backend that cannot cancel raises `configuration`, and
  `durable_run_control_capabilities(port).supports_cancel` says which (`:196`).
  `requeue_quarantined(*, run_ids)` and `requeue_failed(*, run_ids, name)` return how many they
  requeued; the second refuses a call naming neither. `purge_finished` deletes. There is **no
  single-run read**: `load(run_id)` exists only on the data-plane `DurableRunStorePort`
  (`run_store.py:529`).
- **The record** (`run_store.py:201`): `run_id`, `name`, `status`, `idempotency_key`, `input_json`,
  `output_json`, `error`, `tenant_id`, `attempts`, `available_at`, `created_at`,
  `cancel_requested_at`, `cancel_refused_at`, `payloads_unreadable`.
- **The dep key** is `DurableRunAdminDepKey` (`deps.py:48`); `resolve_durable_run_admin(ctx)`
  resolves it (`forze_kits/integrations/durable/_resolve.py:65`). Postgres and Mongo register it only
  with `admin=True` on their run config; the mock always does.
- **The closest route precedent** is tenancy admin: an op enum, pydantic DTOs, attrs handlers holding
  the port, `build_tenancy_admin_registry(ns)` returning an unfrozen registry
  (`tenancy_admin/factories.py:27`), and `attach_tenancy_admin_routes` binding them through
  `attach_operation_routes` (`routes/tenancy_admin.py:74`). It ships unguarded: the app binds guards.
- **The stricter precedent** is authn: admin operations register only when `admin_guards` are given,
  the build refuses unless a guard declares authorization (`_declares_authorization`,
  `authn/factories.py:107`), and the handlers refuse delegated callers (`require_admin_identity`,
  `handlers/_utils.py:144`).
- **Routing** (`_attach.py`): `query_endpoint` (`:832`) serves a GET with the DTO as query
  parameters, scalars and lists only; `attach_operation_routes` (`:880`) refuses a `sensitive`
  operation (`:1021`).

## 4. Goals / Non-goals

**Goals**

- Five routes an operator console can call as they ship.
- Run control over HTTP is never unguarded by accident.
- Run payloads are not exposed by default.

**Non-goals**

- **No purge route.** Deleting finished runs in bulk is the retention lifecycle step's job
  (`durable_run_retention_lifecycle_step`); a route would put a destructive bulk call one request away.
- **No cross-tenant view.** The port acts within the bound tenant; an operator of many tenants binds
  each in turn.
- **No new run control.** Cancel stays cooperative and on the admin port (RFC 0036).
- **No UI.**

## 5. Design

### 5.1 The port gains `get_run`

```python
def get_run(self, run_id: str) -> Awaitable[DurableRunRecord | None]:
    """The run, or ``None`` when it is unknown or another tenant's.

    Its payloads are decrypted as ``list_runs`` decrypts them: a run whose key is gone comes back
    without them, flagged ``payloads_unreadable``.
    """
```

Postgres, Mongo and the mock implement it next to `list_runs`, under the same tenant filter. A
handler could reach `DurableRunStorePort.load` instead, but that is the data plane, which an admin
surface should not need to resolve, and it does not promise `list_runs`'s handling of unreadable
payloads.

### 5.2 The registry

```python
class DurableAdminKernelOp(StrEnum):
    LIST_RUNS = "list_runs"
    GET_RUN = "get_run"
    CANCEL_RUN = "cancel_run"
    REQUEUE_FAILED = "requeue_failed"
    REQUEUE_QUARANTINED = "requeue_quarantined"

def build_durable_admin_registry(
    ns: StrKeyNamespace,
    *,
    guards: Iterable[BeforeStep],
    trust_guards: bool = False,
    payloads: Literal["redacted", "included"] = "redacted",
    tenant_required: bool = True,
) -> OperationRegistry: ...
```

- `guards` are bound before every operation. The build refuses with `configuration` and code
  `durable_admin_guards_unauthorized` unless some guard declares authorization, as the authn
  registry does; `trust_guards=True` accepts guards forze cannot inspect.
- With `tenant_required` (the default), every handler refuses a call with no tenant bound, with
  `authentication` and code `tenant_required`, before it reaches the port: the Postgres store lists
  every tenant's runs when none is bound (`run_store.py`, `list_runs`), and a misrouted request must
  not become a cross-tenant console. A single-tenant deployment passes `tenant_required=False`.
- `list_runs` and `get_run` are classified as queries; the rest are commands.
- `cancel_run` raises `precondition` with code `durable_cancel_unsupported` when the port reports no
  cancel support, rather than the port's `configuration`, which would read as a server fault.

### 5.3 The DTOs

```python
class DurableRunListRequestDTO(BaseDTO):
    status: DurableRunStatus | None = None
    name: str | None = None
    limit: int = Field(50, ge=1, le=200)
    cursor: str | None = None

class DurableRunDTO(BaseDTO):
    run_id: str
    name: str
    status: DurableRunStatus
    attempts: int
    error: str | None
    created_at: datetime | None
    available_at: datetime | None
    cancel_requested_at: datetime | None
    cancel_refused_at: datetime | None
    payloads_unreadable: bool
    input: JsonDict | None = None    # only with payloads="included"
    output: JsonDict | None = None   # only with payloads="included"

class DurableRunPageDTO(BaseDTO):
    runs: list[DurableRunDTO]
    next_cursor: str | None

class DurableRunRefDTO(BaseDTO):
    id: str                          # filled from the path's {id}

class DurableRequeueFailedRequestDTO(BaseDTO):
    run_ids: list[str] | None = None
    name: str | None = None
    # A model validator refuses neither being given.

class DurableRequeueQuarantinedRequestDTO(BaseDTO):
    run_ids: list[str] | None = None # None requeues every quarantined run in the current scope, as the port does

class DurableRequeueResultDTO(BaseDTO):
    requeued: int

class DurableCancelResultDTO(BaseDTO):
    requested: bool
```

- `idempotency_key` and `tenant_id` are left out: the first can carry caller data, the second is the
  bound tenant's.
- `DurableRequeueFailedRequestDTO` refuses a body naming neither `run_ids` nor `name` with a model
  validator, before the port's own refusal.

### 5.4 The routes

`attach_durable_admin_routes(router, *, registry, ns, ctx_dep, include=None, path_overrides=None)`
binds the table in §1 through `attach_operation_routes`, `list_runs` by `query_endpoint` (flat
filters and a forward cursor fit query parameters), `get_run` and `cancel_run` by `id_endpoint`, the
requeues by `body_endpoint`. `get_run` and `cancel_run` take `DurableRunRefDTO`, whose `id` comes from
the path's `{id}` placeholder as `id_endpoint` requires. The routes sit under `/durable/runs`, which
`path_overrides` can change. `include` attaches a subset, as for tenancy admin.

### Alternatives considered

- **Ship unguarded, as tenancy admin does.** Consistent with that registry, and lets an app bind
  guards per operation. But an app that forgets serves cancel and requeue to anyone who reaches the
  router, and nothing refuses. Rejected for these operations; the authn precedent fits them.
- **Return payloads by default.** Saves a flag for consoles that show input. But input and output
  are often personal data, decrypted on the way out, and a console page is easy to over-share.
  Rejected; one keyword opts in.
- **A purge route behind its own flag.** Possible, but the retention step already does it on a
  schedule with limits, and a route would add a second, manual path to deleting history. Rejected
  until a deployment needs a manual purge.

## 6. Tests

- **Conformance:** `get_run` across Postgres, Mongo and the mock: a known run, an unknown one,
  another tenant's (`None`), and one whose payloads cannot be decrypted (flagged, without payloads).
- **Kit handlers** over the mock: each operation, redaction on and off, the requeue DTO refusal,
  `durable_cancel_unsupported` on a backend without cancel, and the build refusal without an
  authorization guard.
- **Routes:** the surface, the operation ids, `include`, and a request through each route.

## 7. Docs

- `pages/docs/data-events/durable-execution.md`: a section on the admin routes, the guards and the
  payload flag.
- `pages/docs/reference/fastapi-routes.md`: the route table.
- The changelog's **Breaking** note for `get_run`.

## 8. Out of scope

- **MCP tools over these operations.** The operation-tool bridge can expose registry operations
  already; whether it should for run control is a separate call.
- **A cross-tenant operator listing.** Needs a port that crosses tenants by design, with its own
  guard model.

## 9. Risks

- **`error` can carry data.** A run's error text is whatever its code raised. It stays in the
  response because an operator needs it; the docs say so.
- **A breaking port change for outside implementers.** `get_run` is one method beside `list_runs`,
  noted as **Breaking** for implementers.

## 10. Unresolved questions

None: the path prefix is settled as `/durable/runs` (row 9).

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | The registry refuses to build unless a guard declares authorization (`durable_admin_guards_unauthorized`), with `trust_guards=True` for guards forze cannot inspect. These routes change runs; an unguarded build must not be possible by accident. |
| 2 | `ASSUMED` | Five operations: `list_runs`, `get_run`, `cancel_run`, `requeue_failed`, `requeue_quarantined`. No purge route; the retention step deletes finished runs. |
| 3 | `ASSUMED` | `DurableRunAdminPort` gains `get_run(run_id) -> DurableRunRecord \| None`, tenant-scoped and decrypting as `list_runs` does. **Breaking** for implementers outside forze. |
| 4 | `LOCKED` | Responses leave out run input and output unless the registry is built with `payloads="included"`. They are often personal data, decrypted on the way out. |
| 5 | `ASSUMED` | `idempotency_key` and `tenant_id` are never in a response; `error` always is. |
| 6 | `ASSUMED` | `list_runs` is a GET with query parameters, `limit` capped at 200; the cursor is the port's, forward only. |
| 7 | `ASSUMED` | `cancel_run` on a backend without cancel raises `precondition`, code `durable_cancel_unsupported`. |
| 8 | `LOCKED` | The routes act within the bound tenant. With `tenant_required=True`, the default, a call with no tenant bound is refused (`tenant_required`) before the port, which would otherwise act on every tenant's runs; a single-tenant deployment passes `False`. |
| 9 | `ASSUMED` | The routes sit under `/durable/runs`; `path_overrides` changes them. Single-run routes use `{id}`, as `id_endpoint` requires. |

## 12. Phasing

One PR: the port method and its three implementations, the registry, the DTOs, the routes, the
tests and the docs.
