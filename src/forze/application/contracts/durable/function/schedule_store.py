"""Durable-schedule store contract: recurring cron triggers for durable functions.

A schedule fires a run on a cadence. The store persists schedule instances and hands out
**due** ones to the scheduler, which enqueues a run and advances the next fire. Cron math
lives in the scheduler (``forze_kits``), so the store is backend-agnostic and engine-free —
it only stores ``next_fire_at`` and does the claim/advance.
"""

from __future__ import annotations

from collections.abc import Awaitable, Sequence
from datetime import datetime
from typing import Protocol, final, runtime_checkable
from uuid import UUID

import attrs

from forze.base.primitives import JsonDict

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class DurableScheduleRecord:
    """A persisted recurring schedule for a durable function."""

    schedule_id: str
    """Stable schedule identifier (the natural key; re-putting it updates in place)."""

    name: str
    """Registered durable-function name a fire enqueues a run for."""

    cron: str
    """Cron expression driving the cadence."""

    next_fire_at: datetime
    """Next instant the schedule is due (tz-aware UTC)."""

    tz: str | None = None
    """IANA timezone the cron is evaluated in (``None`` = UTC)."""

    input_json: JsonDict | None = None
    """Encoded input handed to each enqueued run."""

    enabled: bool = True
    """When ``False`` the schedule is never claimed (paused)."""

    tenant_id: UUID | None = None
    """Owning tenant (tagged tier); ``None`` for single-tenant deployments."""

    claimed_at: datetime | None = None
    """The instant :meth:`DurableScheduleStorePort.claim_due` found the schedule due at; ``None``
    on a record read any other way."""


# ....................... #


@runtime_checkable
class DurableScheduleStorePort(Protocol):
    """Persist recurring schedules and hand out due ones to the scheduler.

    Single-relation, tagged-tier tenancy. Firing is made exactly-once by the enqueued run's
    idempotency key (``{schedule_id}:{fire_epoch}``) plus a compare-and-set on
    :meth:`advance`, so concurrent schedulers converge without a lease.

    **Tenancy lives in the key here, not in a predicate.** The stored id is the schedule id
    scoped by its tenant, so :meth:`advance`, :meth:`load` and :meth:`delete` compose the key
    from the bound tenant and reach exactly that tenant's schedules — there is no untagged
    allowance of the kind the run store's worker verbs carry, because a fallback lookup would
    let two keys answer one :meth:`load` and the compare-and-set that makes firing
    exactly-once depends on the key being exact.

    A record carrying a *tenant_id* that contradicts a bound tenant is refused
    (``authentication`` / ``tenant_mismatch``); one carrying a tenant where nothing is bound
    is honoured, relation included, so the schedule lands where that tenant will look — on a
    store that is not ``tenant_aware``. A ``tenant_aware`` store reads its binding first and
    refuses the unbound call outright (``tenant_required``), so naming a tenant there does
    not stand in for being bound to one.
    """

    def put(self, record: DurableScheduleRecord) -> Awaitable[None]:
        """Insert or replace a schedule (keyed by ``schedule_id``, scoped per tenant).

        The key is scoped to the tenant, so two tenants may register the same
        ``schedule_id`` without one overwriting the other.
        """
        ...  # pragma: no cover

    def claim_due(
        self,
        *,
        now: datetime | None = None,
        limit: int,
    ) -> Awaitable[Sequence[DurableScheduleRecord]]:
        """Return up to *limit* enabled schedules due at *now* (``next_fire_at <= now``).

        Without *now*, it is the store's own clock where it has one, so schedulers on hosts
        whose clocks disagree agree on what is due. Pass *now* to pin the instant. Each record
        carries the instant it was found due at as ``claimed_at``, which the scheduler counts
        the next occurrence from.

        Uses ``FOR UPDATE SKIP LOCKED`` to reduce cross-scanner contention; correctness does
        not depend on it (the run idempotency key + :meth:`advance` CAS make firing
        exactly-once regardless).
        """
        ...  # pragma: no cover

    def advance(
        self,
        schedule_id: str,
        *,
        from_fire_at: datetime,
        to_fire_at: datetime,
    ) -> Awaitable[bool]:
        """Compare-and-set the next fire: move ``next_fire_at`` *from_fire_at* → *to_fire_at*.

        Returns ``True`` iff this call advanced it — so if two schedulers fired the same due
        instant, only one advances and the schedule fires once.
        """
        ...  # pragma: no cover

    def set_input(
        self,
        schedule_id: str,
        *,
        expected_cron: str,
        expected_tz: str | None,
        input_json: JsonDict | None,
    ) -> Awaitable[bool]:
        """Replace only the schedule's input; return ``True`` iff a schedule was updated.

        Leaves ``next_fire_at`` and ``enabled`` as they are, so a fire or a pause that lands
        while the caller decided on the new input is kept, where a :meth:`put` of the record
        it read would write the old values back. Scoped to the tenant like :meth:`advance`.

        Updates only while the stored ``cron`` and ``tz`` still equal *expected_cron* and
        *expected_tz* (``None`` matching an unset ``tz``), checked in the same atomic write.
        A :meth:`put` under another cadence landing since the caller's read makes it return
        ``False``, so the new input never fires on a cadence the caller did not see.
        """
        ...  # pragma: no cover

    def load(self, schedule_id: str) -> Awaitable[DurableScheduleRecord | None]:
        """Return the schedule record, or ``None`` if unknown."""
        ...  # pragma: no cover

    def delete(self, schedule_id: str) -> Awaitable[bool]:
        """Remove a schedule (idempotent); return ``True`` iff a row was removed.

        Unregisters the schedule so it never fires again — unlike pausing it (``put`` with
        ``enabled=False``), which keeps the row. Scoped to the tenant, like the other
        operations. To only pause, put it back with ``enabled=False`` instead.
        """
        ...  # pragma: no cover
