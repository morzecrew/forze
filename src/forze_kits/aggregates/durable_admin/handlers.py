"""Handlers over the durable run admin port.

They act within the bound tenant. With ``tenant_required`` they refuse a call with none bound
before it reaches the port, which with no tenant bound acts on every tenant's runs.
"""

from collections.abc import Callable
from typing import Literal

import attrs

from forze.application.contracts.durable.function import (
    DurableRunAdminPort,
    DurableRunRecord,
    durable_run_control_capabilities,
)
from forze.application.contracts.execution import Handler
from forze.application.contracts.tenancy import TenantIdentity
from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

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

# ----------------------- #

PayloadExposure = Literal["redacted", "included"]
"""Whether a run's input and output appear in a response."""

# ....................... #


def run_dto(record: DurableRunRecord, payloads: PayloadExposure) -> DurableRunDTO:
    """*record* as an operator sees it; its payloads only when *payloads* is ``"included"``."""

    included = payloads == "included"

    return DurableRunDTO(
        run_id=record.run_id,
        name=record.name,
        status=record.status,
        attempts=record.attempts,
        error=record.error,
        created_at=record.created_at,
        available_at=record.available_at,
        cancel_requested_at=record.cancel_requested_at,
        cancel_refused_at=record.cancel_refused_at,
        payloads_unreadable=record.payloads_unreadable,
        input=record.input_json if included else None,
        output=record.output_json if included else None,
    )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class _DurableAdminHandler:
    admin: DurableRunAdminPort
    """The durable run admin port."""

    tenant: Callable[[], TenantIdentity | None]
    """The bound tenant, read per call."""

    tenant_required: bool = True
    """Refuse a call with no tenant bound."""

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "tenant_required")

    # ....................... #

    def _require_tenant(self) -> None:
        if self.tenant_required and self.tenant() is None:
            raise exc.authentication("Tenant ID is required", code="tenant_required")


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class ListDurableRuns(_DurableAdminHandler, Handler[DurableRunListRequestDTO, DurableRunPageDTO]):
    """A page of the bound tenant's runs, newest first."""

    payloads: PayloadExposure = "redacted"

    async def __call__(self, args: DurableRunListRequestDTO) -> DurableRunPageDTO:
        self._require_tenant()
        page = await self.admin.list_runs(
            status=args.status, name=args.name, limit=args.limit, cursor=args.cursor
        )

        return DurableRunPageDTO(
            runs=[run_dto(record, self.payloads) for record in page.records],
            next_cursor=page.next_cursor,
        )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class GetDurableRun(_DurableAdminHandler, Handler[DurableRunRefDTO, DurableRunDTO]):
    """One run of the bound tenant."""

    payloads: PayloadExposure = "redacted"

    async def __call__(self, args: DurableRunRefDTO) -> DurableRunDTO:
        self._require_tenant()
        record = await self.admin.get_run(args.id)

        if record is None:
            raise exc.not_found("Durable run not found", code="durable_run_not_found")

        return run_dto(record, self.payloads)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class CancelDurableRun(_DurableAdminHandler, Handler[DurableRunRefDTO, DurableCancelResultDTO]):
    """Ask a run to stop; cooperative, as the port's ``request_cancel`` is."""

    async def __call__(self, args: DurableRunRefDTO) -> DurableCancelResultDTO:
        self._require_tenant()

        # A backend without cancel answers `configuration`, which reads as a server fault; the
        # caller asked for something this deployment cannot do.
        if not durable_run_control_capabilities(self.admin).supports_cancel:
            raise exc.precondition(
                "This deployment's durable runs cannot be cancelled",
                code="durable_cancel_unsupported",
            )

        return DurableCancelResultDTO(requested=await self.admin.request_cancel(args.id))


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class RequeueFailedRuns(
    _DurableAdminHandler, Handler[DurableRequeueFailedRequestDTO, DurableRequeueResultDTO]
):
    """Requeue failed runs, by id or by function name."""

    async def __call__(self, args: DurableRequeueFailedRequestDTO) -> DurableRequeueResultDTO:
        self._require_tenant()
        requeued = await self.admin.requeue_failed(run_ids=args.run_ids, name=args.name)

        return DurableRequeueResultDTO(requeued=requeued)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class RequeueQuarantinedRuns(
    _DurableAdminHandler, Handler[DurableRequeueQuarantinedRequestDTO, DurableRequeueResultDTO]
):
    """Requeue runs recovery gave up on."""

    async def __call__(self, args: DurableRequeueQuarantinedRequestDTO) -> DurableRequeueResultDTO:
        self._require_tenant()
        requeued = await self.admin.requeue_quarantined(run_ids=args.run_ids)

        return DurableRequeueResultDTO(requeued=requeued)
