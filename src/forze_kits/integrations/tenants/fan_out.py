"""Run one piece of work for each tenant, so that one tenant's failure leaves the rest to run."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Mapping
from typing import final
from uuid import UUID

import attrs

from forze.application.contracts.tenancy import TenantIdentity, TenantManagementPort
from forze.application.execution.context import ExecutionContext
from forze.base.exceptions import exc
from forze_kits.integrations._logger import logger
from forze_kits.integrations._wiring import is_wiring_error

# ----------------------- #

type TenantSource = Iterable[UUID | TenantIdentity] | AsyncIterable[UUID | TenantIdentity]
"""The tenants to visit: ids or identities, from a list or an async walk such as
:func:`each_tenant`."""


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TenantFanOut[T]:
    """What a :func:`for_each_tenant` pass did: each tenant's result, or the error it raised."""

    results: Mapping[UUID, T]
    """The value the work returned, per tenant that finished."""

    failures: Mapping[UUID, Exception]
    """The error the work raised, per tenant that failed. Each was logged."""


# ....................... #


async def each_tenant(
    manager: TenantManagementPort,
    *,
    active_only: bool = False,
    page_size: int = 100,
) -> AsyncIterator[TenantIdentity]:
    """Every tenant *manager* lists, in id order, a page at a time.

    Pages by the last id seen (``list_tenants(after=...)``), so each tenant that existed when
    the walk began is visited once, whatever is provisioned meanwhile; a tenant provisioned
    during the walk is visited only if its id sorts past the page reached. The walk ends at
    its first short page, and a tenant added after that read is left to the next walk.
    Deactivated tenants are included unless *active_only*, as
    :meth:`TenantManagementPort.list_tenants` explains.
    """

    if page_size < 1:
        raise exc.configuration("page_size must be at least 1")

    after: UUID | None = None

    while True:
        page, _ = await manager.list_tenants(limit=page_size, active_only=active_only, after=after)

        for tenant in page:
            yield tenant

        if len(page) < page_size:
            return

        after = page[-1].tenant_id


# ....................... #


class _WorkCancelled(Exception):
    """A tenant's work raised :class:`asyncio.CancelledError` in a concurrent pass."""


async def _identities(tenants: TenantSource) -> AsyncIterator[TenantIdentity]:
    def identity(tenant: UUID | TenantIdentity) -> TenantIdentity:
        return tenant if isinstance(tenant, TenantIdentity) else TenantIdentity(tenant_id=tenant)

    if isinstance(tenants, AsyncIterable):
        async for tenant in tenants:
            yield identity(tenant)

    else:
        for tenant in tenants:
            yield identity(tenant)


async def for_each_tenant[T](
    ctx: ExecutionContext,
    tenants: TenantSource,
    work: Callable[[TenantIdentity], Awaitable[T]],
    *,
    concurrency: int = 1,
    what: str = "Per-tenant work",
) -> TenantFanOut[T]:
    """Await ``work(tenant)`` for each of *tenants*, with that tenant bound on *ctx*.

    A tenant whose work raises is logged as "*what* failed for tenant" and recorded in
    :attr:`TenantFanOut.failures`, and the pass goes on to the next. Two errors stop it
    instead: cancellation, and a wiring error that no tenant can clear (a missing global
    binding, a misconfigured relay). With *concurrency* above 1, up to that many tenants run
    at once, each in a task of its own; their work must not share a transaction.

    :returns: The results and the failures, by tenant id.
    """

    if concurrency < 1:
        raise exc.configuration("concurrency must be at least 1")

    results: dict[UUID, T] = {}
    failures: dict[UUID, Exception] = {}

    async def _one(tenant: TenantIdentity) -> None:
        try:
            with ctx.inv_ctx.bind_identity(tenant=tenant):
                results[tenant.tenant_id] = await work(tenant)

        except asyncio.CancelledError:
            raise

        except Exception as error:
            # Wiring is every tenant's; any other error, a configuration one such as this
            # tenant's key state included, must not skip the rest.
            if is_wiring_error(error):
                raise

            logger.exception("%s failed for tenant", what, tenant=str(tenant.tenant_id))
            failures[tenant.tenant_id] = error

    if concurrency == 1:
        async for tenant in _identities(tenants):
            await _one(tenant)

    else:
        slots = asyncio.Semaphore(concurrency)

        async def _slotted(tenant: TenantIdentity) -> None:
            try:
                await _one(tenant)

            except asyncio.CancelledError:
                task = asyncio.current_task()

                # Cancelled by the group or the caller: the group already stops the pass.
                if task is not None and task.cancelling():
                    raise

                # The work itself was cancelled. A task group takes a cancelled task for a
                # finished one, so it is raised as an error that stops the group instead.
                raise _WorkCancelled from None

            finally:
                slots.release()

        try:
            async with asyncio.TaskGroup() as group:
                async for tenant in _identities(tenants):
                    # Acquired before the task starts, so the walk reads no further ahead
                    # than the tenants it can run.
                    await slots.acquire()
                    group.create_task(_slotted(tenant))

        except BaseExceptionGroup as errors:
            # Only a wiring error or a cancelled work escapes `_slotted`; the first is the
            # one to report.
            first = errors.exceptions[0]

            if isinstance(first, _WorkCancelled):
                raise asyncio.CancelledError from None

            raise first from None

    return TenantFanOut(results=results, failures=failures)
