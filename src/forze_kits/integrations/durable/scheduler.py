"""Durable scheduler: fire recurring durable-function runs from cron schedules."""

from __future__ import annotations

from collections.abc import Sequence
from contextlib import nullcontext
from datetime import datetime
from typing import TYPE_CHECKING, Any, final
from uuid import UUID

import attrs

from forze.application.contracts.durable.function import (
    DurableFunctionCronTrigger,
    DurableFunctionSpec,
    DurableScheduleRecord,
)
from forze.application.contracts.tenancy import TenantIdentity, effective_tenant
from forze.application.integrations.durable import next_cron_fire, validate_cron
from forze.base.primitives import current_time_source

from .._logger import logger
from ._resolve import resolve_durable_run_store, resolve_durable_schedule_store
from .telemetry import DurableTelemetry

if TYPE_CHECKING:
    from forze.application.execution.context import ExecutionContext
    from forze.base.primitives import JsonDict

# ----------------------- #


def cron_schedule_id(spec: DurableFunctionSpec[Any, Any], index: int) -> str:
    """Return the schedule id the cron trigger at *index* on *spec* is registered under.

    The convention ``{spec.name}:cron:{index}`` is shared by
    :meth:`DurableScheduler.ensure_cron_schedules` (which registers the schedules) and any
    control plane that later enables/disables or otherwise targets one — call this instead of
    re-deriving the string, so the registrar and the caller never drift apart.

    *index* is required (no default): the registrar keys each schedule by the trigger's real
    position in ``spec.triggers``, so a caller targeting a second cron trigger must pass its
    index rather than silently defaulting to the first.
    """

    return f"{spec.name}:cron:{index}"


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class DurableScheduler:
    """Fire recurring durable-function runs from cron schedules (fire-once, skip-missed).

    ``put`` registers/updates a schedule; ``tick`` claims the schedules that are due,
    enqueues one run per schedule (keyed by ``{schedule_id}:{fire_epoch}`` so a double-tick
    fires once), then advances each to its next occurrence. Skip-missed: a scheduler that
    wakes late jumps straight to the next future occurrence rather than backfilling every
    missed one. The enqueued runs are executed by the recovery scanner / runner, so run the
    scheduler step alongside ``durable_recovery_background_lifecycle_step``.

    Which schedules are due is the store's call, on its own clock where it has one, so
    schedulers on hosts whose clocks disagree fire the same schedules. The next occurrence is
    counted from the instant the store found the schedule due, or from the ambient
    :class:`~forze.base.primitives.TimeSource` for a store that does not report one, and never
    from before the instant that fired, so schedules are deterministic under simulation (pass
    *now* to pin both in a test).
    """

    telemetry: DurableTelemetry | None = None
    """Optional OpenTelemetry metrics (counts each schedule fire)."""

    async def put(
        self,
        ctx: ExecutionContext,
        schedule_id: str,
        name: str,
        cron: str,
        *,
        input_json: JsonDict | None = None,
        tz: str | None = None,
        tenant_id: UUID | None = None,
        enabled: bool = True,
        now: datetime | None = None,
    ) -> DurableScheduleRecord:
        """Register or replace a schedule; returns the stored record with its first fire."""

        validate_cron(cron, tz=tz)
        base = now or current_time_source().now()

        record = DurableScheduleRecord(
            schedule_id=schedule_id,
            name=name,
            cron=cron,
            next_fire_at=next_cron_fire(cron, after=base, tz=tz),
            tz=tz,
            input_json=input_json,
            enabled=enabled,
            tenant_id=tenant_id,
        )

        await resolve_durable_schedule_store(ctx).put(record)

        return record

    # ....................... #

    async def remove(self, ctx: ExecutionContext, schedule_id: str) -> bool:
        """Unregister a schedule so it never fires again; return whether one was removed.

        Deletes the row (scoped to the bound tenant) — unlike :meth:`put` with
        ``enabled=False``, which pauses but keeps it. Idempotent: removing an unknown
        schedule returns ``False``.
        """

        return await resolve_durable_schedule_store(ctx).delete(schedule_id)

    # ....................... #

    async def tick(
        self,
        ctx: ExecutionContext,
        *,
        now: datetime | None = None,
        limit: int = 100,
    ) -> int:
        """Fire every schedule due at *now*, by default the store's; return how many were due."""

        schedules = resolve_durable_schedule_store(ctx)
        runs = resolve_durable_run_store(ctx)
        moment = now or current_time_source().now()

        due = await schedules.claim_due(now=now, limit=limit)

        for schedule in due:
            # Bind the schedule's tenant so the schedule/run stores resolve the right tenant.
            # Essential when the sweep runs unbound over a tagged shared table (claim_due
            # returns every tenant's schedules, but advance scopes its id from the bound
            # tenant); a no-op under a namespace shard already bound to this tenant.
            binding = (
                ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=schedule.tenant_id))
                if schedule.tenant_id is not None
                else nullcontext()
            )

            try:
                with binding:
                    # Enqueue first (idempotent on the fired instant), then advance (CAS): a
                    # crash between the two re-fires the same instant on the next tick without
                    # a duplicate run, and concurrent schedulers converge on one run + one
                    # advance.
                    fire_epoch = int(schedule.next_fire_at.timestamp())
                    await runs.enqueue(
                        schedule.name,
                        input_json=schedule.input_json,
                        idempotency_key=f"{schedule.schedule_id}:{fire_epoch}",
                        tenant_id=schedule.tenant_id,
                    )

                    # Counted on from the instant the store found it due: on this process's
                    # clock, one running ahead would skip occurrences still to come, and one
                    # lagging would fire each missed one on its own tick. Never from before
                    # the fired instant, for a store that does not report one.
                    advanced = await schedules.advance(
                        schedule.schedule_id,
                        from_fire_at=schedule.next_fire_at,
                        to_fire_at=next_cron_fire(
                            schedule.cron,
                            after=max(schedule.claimed_at or moment, schedule.next_fire_at),
                            tz=schedule.tz,
                        ),
                    )

                    # A lost compare-and-set leaves a row another scheduler moved on; a row
                    # that answers to no id this store composes stays due every tick, ahead
                    # of the schedules behind it, so it is worth a warning.
                    if not advanced and await schedules.load(schedule.schedule_id) is None:
                        logger.warning(
                            "Durable schedule %s (%s) fired but no row answers to its id, "
                            "so it never advances",
                            schedule.schedule_id,
                            schedule.name,
                        )

                    if self.telemetry is not None:
                        self.telemetry.record_fire(schedule.name)

            except Exception:
                # A schedule whose stored cron/tz no longer parses (deploy skew, a hand-edited
                # row) or whose enqueue hit a store error stays due — it never advances, so
                # ``claim_due`` returns it first every tick. Letting it escape would strand
                # every co-due schedule behind it forever; log it and keep firing the rest
                # (this one is retried on the next tick).
                logger.exception(
                    "Durable schedule %s (%s) failed to fire; "
                    "continuing with the rest of the due batch",
                    schedule.schedule_id,
                    schedule.name,
                )

        return len(due)

    # ....................... #

    async def ensure_schedule(
        self,
        ctx: ExecutionContext,
        schedule_id: str,
        name: str,
        cron: str,
        *,
        input_json: JsonDict | None = None,
        tz: str | None = None,
        tenant_id: UUID | None = None,
        enabled: bool = True,
        now: datetime | None = None,
    ) -> DurableScheduleRecord:
        """Idempotently register a schedule.

        Creates it if absent, re-registers it if its cron/timezone changed, replaces only its
        input if that alone changed, and otherwise leaves the existing schedule untouched — so
        calling this on every startup does **not** reset ``next_fire_at`` (which would skip a
        due fire) or un-pause a disabled schedule.

        An explicit *tenant_id* is bound for both halves **when nothing is bound already**.
        The store scopes a schedule's key by its tenant, so reading unbound and writing for a
        named tenant would look up a key the write never used: the read misses every time,
        the write re-puts, and the schedule resets its own ``next_fire_at`` on every call —
        skipping the fire it was registered for, silently. Binding once makes the read and
        the write agree, which is what the scheduler's own fire loop already does per tenant.

        An existing binding is never replaced, and the contradiction is settled *before*
        either half runs — by the same rule the stores apply, called here rather than
        re-implemented. Both halves need it. Binding the named tenant over a caller bound to
        another one would make the store's own check compare a tenant against itself, so
        asking for a tenant would become a way to write as it; and leaving the check to the
        write alone would miss the path below that returns early, handing back the *bound*
        tenant's schedule as the answer to a question about another one. The store still
        refuses independently — this is the same rule reaching the caller sooner, not a
        second copy of it.
        """

        bound = ctx.inv_ctx.get_tenant()
        bound_id = None if bound is None else bound.tenant_id
        effective_tenant(bound=bound_id, requested=tenant_id)

        binding = (
            ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant_id))
            if tenant_id is not None and bound_id is None
            else nullcontext()
        )

        with binding:
            existing = await resolve_durable_schedule_store(ctx).load(schedule_id)

            if existing is not None and existing.cron == cron and existing.tz == tz:
                if existing.input_json == input_json:
                    return existing

                # Only the input changed: write the input alone, so a fire or a pause that
                # lands meanwhile is kept rather than overwritten with what was just read.
                # A schedule removed, or re-registered under another cron or tz, since the read
                # fails the match, so it is put whole below.
                if await resolve_durable_schedule_store(ctx).set_input(
                    schedule_id, expected_cron=cron, expected_tz=tz, input_json=input_json
                ):
                    return attrs.evolve(existing, input_json=input_json)

            return await self.put(
                ctx,
                schedule_id,
                name,
                cron,
                input_json=input_json,
                tz=tz,
                tenant_id=tenant_id,
                enabled=enabled,
                now=now,
            )

    # ....................... #

    async def ensure_cron_schedules(
        self,
        ctx: ExecutionContext,
        specs: Sequence[DurableFunctionSpec[Any, Any]],
        *,
        now: datetime | None = None,
    ) -> int:
        """Register a schedule for every ``DurableFunctionCronTrigger`` on *specs*.

        Each cron trigger becomes a schedule keyed ``{spec.name}:cron:{index}`` that fires the
        function ``spec.name`` in the trigger's ``tz`` with its ``input``. Idempotent via
        :meth:`ensure_schedule`; event triggers are ignored. Returns the number ensured.
        """

        ensured = 0

        for spec in specs:
            for index, trigger in enumerate(spec.triggers):
                if not isinstance(trigger, DurableFunctionCronTrigger):
                    continue

                await self.ensure_schedule(
                    ctx,
                    cron_schedule_id(spec, index),
                    str(spec.name),
                    trigger.expression,
                    input_json=trigger.encode_input(spec.run.args_type),
                    tz=trigger.tz,
                    now=now,
                )
                ensured += 1

        return ensured
