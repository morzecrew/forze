"""Factory for the durable run admin registry (list, inspect, cancel and requeue runs)."""

from collections.abc import Iterable

from forze.application.contracts.execution import BeforeStep
from forze.application.execution import ExecutionContext
from forze.application.execution.operations import OperationDescriptor
from forze.application.execution.operations.registry import OperationRegistry
from forze.base.exceptions import exc
from forze.base.primitives import StrKeyNamespace
from forze.base.validators import require_bool_args
from forze_kits.integrations.durable import resolve_durable_run_admin

from .._guards import declares_authorization
from .dto import (
    DurableCancelResultDTO,
    DurableRequeueFailedRequestDTO,
    DurableRequeueQuarantinedRequestDTO,
    DurableRequeueResultDTO,
    DurableRunDTO,
    DurableRunListRequestDTO,
    DurableRunPageDTO,
    DurableRunRefDTO,
)
from .handlers import (
    CancelDurableRun,
    GetDurableRun,
    ListDurableRuns,
    PayloadExposure,
    RequeueFailedRuns,
    RequeueQuarantinedRuns,
)
from .operations import DurableAdminKernelOp

# ----------------------- #


def build_durable_admin_registry(
    ns: StrKeyNamespace,
    *,
    guards: Iterable[BeforeStep],
    trust_guards: bool = False,
    payloads: PayloadExposure = "redacted",
    tenant_required: bool = True,
) -> OperationRegistry:
    """Build the durable run admin registry: list, get, cancel and requeue runs.

    These operations change runs, so *guards* are bound before every one of them, and the build
    refuses unless a guard declares the authorization it enforces::

        reg = build_durable_admin_registry(
            ns,
            guards=[
                AuthnRequired().to_step(),
                AuthzBeforeAuthorize(spec=AUTHZ, action="durable:admin").to_step(),
            ],
        )
        attach_durable_admin_routes(router, registry=reg.freeze(), ns=ns, ctx_dep=ctx_dep)

    Returned **unfrozen**, so the app can layer more hooks; ``list_runs`` and ``get_run`` are
    classified as queries. Requires a deps module wiring the durable run admin port (Postgres or
    Mongo with ``admin=True``, or the mock).

    :param guards: Before-steps that decide who may administer durable runs.
    :param trust_guards: Skip the authorization check, for a guard that authorizes without
        declaring its keys; the app then answers for *guards* admitting only operators.
    :param payloads: ``"included"`` puts a run's input and output in responses; they are left
        out by default, being often personal data, decrypted on the way out.
    :param tenant_required: Refuse a call with no tenant bound (``tenant_required``), since the
        port with none bound acts on every tenant's runs. ``False`` for a single-tenant
        deployment.
    :raises CoreException: ``configuration`` (``durable_admin_guards_unauthorized``) when no
        guard declares authorization and *trust_guards* is not set; ``configuration`` when
        *trust_guards* or *tenant_required* is not ``True`` or ``False``.
    """

    require_bool_args(
        "build_durable_admin_registry",
        trust_guards=trust_guards,
        tenant_required=tenant_required,
    )

    guards = tuple(guards)

    if not trust_guards and not any(declares_authorization(step) for step in guards):
        raise exc.configuration(
            "Durable run admin guards declare no authorization: without one, anyone who reaches "
            "these routes can cancel and requeue runs. Add an AuthzBeforeAuthorize step, or pass "
            "trust_guards=True if one of the guards authorizes without declaring it.",
            code="durable_admin_guards_unauthorized",
        )

    def _list_runs(ctx: ExecutionContext) -> ListDurableRuns:
        return ListDurableRuns(
            admin=resolve_durable_run_admin(ctx),
            tenant=ctx.inv_ctx.get_tenant,
            tenant_required=tenant_required,
            payloads=payloads,
        )

    def _get_run(ctx: ExecutionContext) -> GetDurableRun:
        return GetDurableRun(
            admin=resolve_durable_run_admin(ctx),
            tenant=ctx.inv_ctx.get_tenant,
            tenant_required=tenant_required,
            payloads=payloads,
        )

    def _cancel_run(ctx: ExecutionContext) -> CancelDurableRun:
        return CancelDurableRun(
            admin=resolve_durable_run_admin(ctx),
            tenant=ctx.inv_ctx.get_tenant,
            tenant_required=tenant_required,
        )

    def _requeue_failed(ctx: ExecutionContext) -> RequeueFailedRuns:
        return RequeueFailedRuns(
            admin=resolve_durable_run_admin(ctx),
            tenant=ctx.inv_ctx.get_tenant,
            tenant_required=tenant_required,
        )

    def _requeue_quarantined(ctx: ExecutionContext) -> RequeueQuarantinedRuns:
        return RequeueQuarantinedRuns(
            admin=resolve_durable_run_admin(ctx),
            tenant=ctx.inv_ctx.get_tenant,
            tenant_required=tenant_required,
        )

    reg = OperationRegistry(
        handlers={
            ns.key(DurableAdminKernelOp.LIST_RUNS): _list_runs,
            ns.key(DurableAdminKernelOp.GET_RUN): _get_run,
            ns.key(DurableAdminKernelOp.CANCEL_RUN): _cancel_run,
            ns.key(DurableAdminKernelOp.REQUEUE_FAILED): _requeue_failed,
            ns.key(DurableAdminKernelOp.REQUEUE_QUARANTINED): _requeue_quarantined,
        },
    )

    reg = reg.set_descriptors(
        {
            DurableAdminKernelOp.LIST_RUNS: OperationDescriptor(
                input_type=DurableRunListRequestDTO,
                output_type=DurableRunPageDTO,
                description="List the bound tenant's durable runs, newest first.",
            ),
            DurableAdminKernelOp.GET_RUN: OperationDescriptor(
                input_type=DurableRunRefDTO,
                output_type=DurableRunDTO,
                description="Inspect one durable run.",
            ),
            DurableAdminKernelOp.CANCEL_RUN: OperationDescriptor(
                input_type=DurableRunRefDTO,
                output_type=DurableCancelResultDTO,
                description="Ask a durable run to stop; the run decides when.",
            ),
            DurableAdminKernelOp.REQUEUE_FAILED: OperationDescriptor(
                input_type=DurableRequeueFailedRequestDTO,
                output_type=DurableRequeueResultDTO,
                description="Requeue failed durable runs, by id or by function name.",
            ),
            DurableAdminKernelOp.REQUEUE_QUARANTINED: OperationDescriptor(
                input_type=DurableRequeueQuarantinedRequestDTO,
                output_type=DurableRequeueResultDTO,
                description="Requeue durable runs recovery gave up on.",
            ),
        },
        namespace=ns,
    )

    reads = (ns.key(DurableAdminKernelOp.LIST_RUNS), ns.key(DurableAdminKernelOp.GET_RUN))
    reg = reg.bind(*reads).as_query().finish()

    return (
        reg.bind(*(ns.key(op) for op in DurableAdminKernelOp))
        .bind_outer()
        .before(*guards)
        .finish(deep=True)
    )
