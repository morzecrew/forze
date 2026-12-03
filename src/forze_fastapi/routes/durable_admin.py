"""Generated FastAPI routes for durable run admin (list, inspect, cancel and requeue runs).

Projects the durable run admin operations of a frozen registry (built with
:func:`forze_kits.aggregates.durable_admin.build_durable_admin_registry`) onto a user-owned
:class:`fastapi.APIRouter`:

- ``GET /durable/runs`` → ``list_runs`` (query parameters: ``status``, ``name``, ``limit``,
  ``cursor``)
- ``GET /durable/runs/{id}`` → ``get_run``
- ``POST /durable/runs/{id}/cancel`` → ``cancel_run``
- ``POST /durable/runs/requeue-failed`` → ``requeue_failed`` (body: ``run_ids`` or ``name``)
- ``POST /durable/runs/requeue-quarantined`` → ``requeue_quarantined`` (body: ``run_ids``)

The registry is guarded at build: it refuses to build unless a guard declares authorization.
"""

from forze_fastapi._compat import require_fastapi

require_fastapi()

# ....................... #

from collections.abc import Mapping
from collections.abc import Set as AbstractSet

from fastapi import APIRouter

from forze.application.execution.context import ExecutionContextFactory
from forze.application.execution.operations import FrozenOperationRegistry
from forze.base.primitives import StrKeyNamespace
from forze_kits.aggregates.durable_admin import DurableAdminKernelOp

from ._attach import (
    RouteBinding,
    attach_operation_routes,
    body_endpoint,
    id_endpoint,
    query_endpoint,
    resolve_namespace,
)

# ----------------------- #

_DURABLE_ADMIN_BINDINGS: Mapping[str, RouteBinding] = {
    DurableAdminKernelOp.LIST_RUNS: RouteBinding(
        method="GET", path="/durable/runs", build=query_endpoint
    ),
    DurableAdminKernelOp.GET_RUN: RouteBinding(
        method="GET",
        path="/durable/runs/{id}",
        build=id_endpoint,
        param_descriptions={"id": "The run to inspect."},
    ),
    DurableAdminKernelOp.CANCEL_RUN: RouteBinding(
        method="POST",
        path="/durable/runs/{id}/cancel",
        build=id_endpoint,
        param_descriptions={"id": "The run to stop."},
    ),
    DurableAdminKernelOp.REQUEUE_FAILED: RouteBinding(
        method="POST", path="/durable/runs/requeue-failed", build=body_endpoint
    ),
    DurableAdminKernelOp.REQUEUE_QUARANTINED: RouteBinding(
        method="POST", path="/durable/runs/requeue-quarantined", build=body_endpoint
    ),
}


# ....................... #


def attach_durable_admin_routes(
    router: APIRouter,
    *,
    registry: FrozenOperationRegistry,
    ns: StrKeyNamespace | None = None,
    ctx_dep: ExecutionContextFactory,
    include: AbstractSet[DurableAdminKernelOp | str] | None = None,
    resource: str | None = None,
    path_overrides: Mapping[DurableAdminKernelOp | str, str] | None = None,
    exclude_none: bool = True,
) -> APIRouter:
    """Attach the durable run admin operations under *ns* to *router*.

    - ``GET /durable/runs`` → ``list_runs``
    - ``GET /durable/runs/{id}`` → ``get_run``
    - ``POST /durable/runs/{id}/cancel`` → ``cancel_run``
    - ``POST /durable/runs/requeue-failed`` → ``requeue_failed``
    - ``POST /durable/runs/requeue-quarantined`` → ``requeue_quarantined``

    Each route's ``operation_id`` is the operation key verbatim; every call dispatches through
    ``run_operation``, so the guards the registry was built with run first.

    Args:
        router (APIRouter): A plain FastAPI router the caller owns.
        registry (FrozenOperationRegistry): Frozen registry holding the durable run admin
            operations.
        ns (StrKeyNamespace | None): Namespace the operations were registered under.
            Mutually exclusive with *resource* — provide exactly one.
        ctx_dep (ExecutionContextFactory): Factory yielding the current execution
            context per request.
        include (AbstractSet | None): Optional narrowing to a subset of operations.
        resource (str | None): Convenience alternative to *ns* — a prefix string the
            namespace is built from. Mutually exclusive with *ns* — provide exactly one.
        path_overrides (Mapping | None): Optional per-operation route-path replacements
            (keyed like *include*); only the path changes, the ``operation_id`` stays
            verbatim. An override must bind exactly the ``{id}`` placeholder the default
            path binds.

    Returns:
        APIRouter: The same *router*, for chaining.

    Raises:
        CoreException: On a configuration error — an unknown *include*/override
            operation, both or neither of *ns*/*resource*, or a path override that
            drops or adds a placeholder.
    """

    return attach_operation_routes(
        router,
        registry=registry,
        ns=resolve_namespace(ns, resource),
        ctx_dep=ctx_dep,
        bindings=_DURABLE_ADMIN_BINDINGS,
        include=include,
        path_overrides=path_overrides,
        exclude_none=exclude_none,
        skip_unregistered=True,
    )
