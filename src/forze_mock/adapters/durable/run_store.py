"""In-memory durable-run store (tests and deterministic simulation)."""

from __future__ import annotations

from collections.abc import Collection, Sequence
from datetime import datetime, timedelta
from typing import Any, final
from uuid import UUID

import attrs

from forze.application.contracts.durable.function import (
    PURGEABLE_STATUSES,
    DurableCoalesceDue,
    DurableLeaseRenewal,
    DurableRunAdminPort,
    DurableRunControlAware,
    DurableRunControlCapabilities,
    DurableRunDueAware,
    DurableRunPage,
    DurableRunRecord,
    DurableRunStatus,
    DurableRunStorePort,
    build_run_page,
    check_enqueue_due,
    check_enqueue_keys,
    check_purge,
    decode_run_cursor,
    requeue_failed_unnamed_error,
    requeue_unscoped_error,
)
from forze.application.contracts.tenancy import TenantProviderPort, effective_tenant
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict, utcnow, uuid7
from forze_mock.state import MockState

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class MockDurableRunStore(
    DurableRunStorePort,
    DurableRunAdminPort,
    DurableRunControlAware,
    DurableRunDueAware,
):
    """Back durable runs with :attr:`MockState.durable_runs`.

    Same lifecycle and lease/claim semantics as the Postgres store (``PENDING`` →
    ``RUNNING`` under a lease, abandoned reclaim, idempotency-key convergence, the cancel
    ask/land split), in memory. A bound tenant scopes ``enqueue``/``claim_abandoned``/
    ``request_cancel``/``requeue_quarantined``/``requeue_failed`` to that tenant (per-tenant
    recovery and control); unbound, the scan spans every tenant. It never seals, so it never
    quarantines a run itself.

    The verbs reached with a run id — ``begin``, ``renew``, ``load``, ``mark_retry`` and every
    terminal write — reach the bound tenant's runs and the untagged ones (see :meth:`_reaches`);
    unbound they reach everything, which is the recovery and single-tenant role.
    """

    state: MockState
    tenant_provider: TenantProviderPort | None = None

    # ....................... #

    def _bound_tenant(self) -> UUID | None:
        if self.tenant_provider is None:
            return None

        tenant = self.tenant_provider()

        return tenant.tenant_id if tenant is not None else None

    # ....................... #

    def _reaches(self, data: dict[str, Any]) -> bool:
        """Whether a run is reachable by the verbs that take a run id.

        Bound, that is this tenant's runs plus the untagged ones; unbound, everything. The
        untagged arm is load-bearing: a run tagged with no tenant belongs to none, and the
        runner leaves the ambient binding alone for such a run, so an exact match would make
        its terminal write hit nothing and leave it re-running forever.
        """

        bound = self._bound_tenant()

        return bound is None or data["tenant_id"] in (bound, None)

    # ....................... #

    async def enqueue(
        self,
        name: str,
        *,
        input_json: JsonDict | None,
        idempotency_key: str | None = None,
        tenant_id: UUID | None = None,
        available_at: datetime | None = None,
        coalesce_key: str | None = None,
        available_in: timedelta | None = None,
        coalesce_due: DurableCoalesceDue = DurableCoalesceDue.KEEP,
        wake: bool = True,
    ) -> DurableRunRecord:
        check_enqueue_keys(idempotency_key, coalesce_key)
        coalesce_due = check_enqueue_due(
            available_at=available_at,
            available_in=available_in,
            coalesce_key=coalesce_key,
            coalesce_due=coalesce_due,
        )

        if available_in is not None:
            available_at = utcnow() + available_in

        # One effective tenant for the stored tag and for convergence — the same rule the
        # relational stores apply to their relation, tag and scoped key together.
        tenant_id = effective_tenant(bound=self._bound_tenant(), requested=tenant_id)

        with self.state.lock:
            if idempotency_key is not None:
                # Convergence is scoped to the tenant: two tenants reusing one key (e.g. a
                # scheduler's ``{schedule_id}:{fire_epoch}``) stay distinct runs, matching the
                # tenant-scoped stored key on the Postgres tagged table.
                for data in self.state.durable_runs.values():
                    if (
                        data["idempotency_key"] == idempotency_key
                        and data["tenant_id"] == tenant_id
                    ):
                        return _to_record(data)

            if coalesce_key is not None:
                # Joins only a run nothing has claimed yet, like the Postgres partial index.
                for data in self.state.durable_runs.values():
                    if (
                        data.get("coalesce_key") == coalesce_key
                        and data["tenant_id"] == tenant_id
                        and data["status"] == DurableRunStatus.PENDING.value
                        and data["attempts"] == 0
                    ):
                        if coalesce_due is not DurableCoalesceDue.KEEP and _moves_due(
                            data["available_at"], available_at, coalesce_due
                        ):
                            data["available_at"] = available_at
                            data["updated_at"] = utcnow()

                            if wake:
                                self.state.durable_wakes.notify(data["name"])

                        return _to_record(data)

            run_id = str(uuid7())
            now = utcnow()
            data = {
                "run_id": run_id,
                "name": name,
                "status": DurableRunStatus.PENDING.value,
                "idempotency_key": idempotency_key,
                "coalesce_key": coalesce_key,
                "input": input_json,
                "output": None,
                "error": None,
                "tenant_id": tenant_id,
                "attempts": 0,
                "leased_until": None,
                "available_at": available_at,
                "created_at": now,
                "updated_at": now,
                "cancel_requested_at": None,
                "cancel_refused_at": None,
            }
            self.state.durable_runs[run_id] = data

            if wake:
                self.state.durable_wakes.notify(name)

            return _to_record(data)

    # ....................... #

    async def begin(
        self,
        run_id: str,
        *,
        lease_for: timedelta,
    ) -> DurableRunRecord | None:
        with self.state.lock:
            data = self.state.durable_runs.get(run_id)

            if data is None or not self._reaches(data):
                return None

            if data["status"] != DurableRunStatus.PENDING.value:
                return None

            self._lease(data, lease_for)

            return _to_record(data)

    # ....................... #

    async def renew(
        self,
        run_id: str,
        *,
        lease_for: timedelta,
        fence: int,
    ) -> DurableLeaseRenewal:
        with self.state.lock:
            data = self.state.durable_runs.get(run_id)

            # Fenced like ``_finish``: extend the lease only while this worker is still the
            # current claim holder (``attempts == fence``) and the run is still RUNNING. A
            # reclaim advanced ``attempts``, so the fence no longer matches and the caller is
            # told to stop.
            if data is None or not self._reaches(data):
                return DurableLeaseRenewal(held=False)

            if data["status"] != DurableRunStatus.RUNNING.value:
                return DurableLeaseRenewal(held=False)

            if data["attempts"] != fence:
                return DurableLeaseRenewal(held=False)

            data["leased_until"] = utcnow() + lease_for

            # The cancel stamp rides back on the renewal the holder was making anyway, so
            # observation costs no extra round trip and no second polling loop.
            return DurableLeaseRenewal(
                held=True,
                cancel_requested=data["cancel_requested_at"] is not None,
            )

    # ....................... #

    async def claim_abandoned(
        self,
        *,
        limit: int,
        lease_for: timedelta,
        functions: frozenset[str] | None = None,
    ) -> Sequence[DurableRunRecord]:
        now = utcnow()
        bound_tenant = self._bound_tenant()
        claimed: list[DurableRunRecord] = []

        with self.state.lock:
            for data in self.state.durable_runs.values():
                if len(claimed) >= limit:
                    break

                # Bound → recover only that tenant's runs (per-tenant recovery).
                if bound_tenant is not None and data["tenant_id"] != bound_tenant:
                    continue

                if functions is not None and data["name"] not in functions:
                    continue

                if not _is_abandoned(data, now):
                    continue

                self._lease(data, lease_for)
                claimed.append(_to_record(data))

        return claimed

    # ....................... #

    async def next_due_in(
        self,
        *,
        functions: frozenset[str] | None = None,
    ) -> timedelta | None:
        now = utcnow()
        bound_tenant = self._bound_tenant()

        with self.state.lock:
            delayed = [
                data["available_at"]
                for data in self.state.durable_runs.values()
                if data["status"] == DurableRunStatus.PENDING.value
                and data["available_at"] is not None
                and data["available_at"] > now
                and (bound_tenant is None or data["tenant_id"] == bound_tenant)
                and (functions is None or data["name"] in functions)
            ]

        return min(delayed) - now if delayed else None

    # ....................... #

    async def complete(
        self,
        run_id: str,
        *,
        output_json: JsonDict | None,
        fence: int | None = None,
    ) -> None:
        self._finish(run_id, status=DurableRunStatus.COMPLETED, output=output_json, fence=fence)

    # ....................... #

    async def fail(self, run_id: str, *, error: str, fence: int | None = None) -> None:
        self._finish(run_id, status=DurableRunStatus.FAILED, error=error, fence=fence)

    # ....................... #

    async def mark_retry(
        self,
        run_id: str,
        *,
        error: str,
        available_at: datetime,
        fence: int | None = None,
    ) -> None:
        self._finish(
            run_id,
            status=DurableRunStatus.PENDING,
            error=error,
            fence=fence,
            available_at=available_at,
        )

    # ....................... #

    async def mark_forward_incomplete(
        self, run_id: str, *, error: str, fence: int | None = None
    ) -> None:
        self._finish(
            run_id,
            status=DurableRunStatus.FORWARD_INCOMPLETE,
            error=error,
            fence=fence,
        )

    # ....................... #

    async def mark_cancelled(
        self, run_id: str, *, error: str | None = None, fence: int | None = None
    ) -> None:
        self._finish(
            run_id,
            status=DurableRunStatus.CANCELLED,
            error=error,
            fence=fence,
        )

    # ....................... #

    async def mark_timed_out(self, run_id: str, *, error: str, fence: int | None = None) -> None:
        self._finish(
            run_id,
            status=DurableRunStatus.TIMED_OUT,
            error=error,
            fence=fence,
        )

    # ....................... #

    async def refuse_cancel(self, run_id: str, *, fence: int | None = None) -> None:
        bound_tenant = self._bound_tenant()

        with self.state.lock:
            data = self.state.durable_runs.get(run_id)

            # Fenced but NOT guarded on RUNNING (unlike ``_finish``): a refusal records what
            # happened to the ask, and the run it describes may already have landed by the
            # time the holder gets to write it down.
            if data is None or (fence is not None and data["attempts"] != fence):
                return

            # Tenant-scoped like ``request_cancel``: losing the RUNNING guard makes this the
            # widest write on the port, and ``attempts`` collides freely across tenants.
            if bound_tenant is not None and data["tenant_id"] != bound_tenant:
                return

            if data["cancel_refused_at"] is None:
                data["cancel_refused_at"] = utcnow()

            data["updated_at"] = utcnow()

    # ....................... #

    async def request_cancel(self, run_id: str) -> bool:
        bound_tenant = self._bound_tenant()

        with self.state.lock:
            data = self.state.durable_runs.get(run_id)

            if data is None:
                return False

            # Scoped like ``list_runs``: an operator bound to one tenant must not stop a run
            # it could not have listed.
            if bound_tenant is not None and data["tenant_id"] != bound_tenant:
                return False

            status = data["status"]

            if status not in _LIVE:
                return False  # terminal: nothing to stop, and nothing to overwrite

            # ``COALESCE``-style: asking twice keeps the first ask's instant, so a repeated
            # request is a genuine no-op rather than a moving timestamp.
            if data["cancel_requested_at"] is None:
                data["cancel_requested_at"] = utcnow()

            # Never claimed, nothing has executed: there is no holder to wait for and no
            # journal to decide by, so land it here and the recovery scan never picks it up.
            # A quarantined run, or one requeued from quarantine, may be a saga past its
            # pivot, and keeps only the stamp until a claim can decide it.
            if status == DurableRunStatus.PENDING.value and data["attempts"] == 0:
                data["status"] = DurableRunStatus.CANCELLED.value
                data["leased_until"] = None

            data["updated_at"] = utcnow()

            return True

    # ....................... #

    async def requeue_quarantined(self, *, run_ids: Sequence[str] | None = None) -> int:
        # The mock never seals, so it never quarantines a run itself; it requeues the ones
        # a test or a restored state put there, as an engine does.
        bound_tenant = self._bound_tenant()
        named = None if run_ids is None else set(run_ids)

        with self.state.lock:
            quarantined = [
                data
                for data in self.state.durable_runs.values()
                if data["status"] == DurableRunStatus.QUARANTINED.value
                and (bound_tenant is None or data["tenant_id"] == bound_tenant)
                and (named is None or data["run_id"] in named)
            ]

            # Unbound and unnamed, every tenant's runs would come back ahead of the fresh
            # ones, those whose key is gone for good among them: refused while any is tagged.
            unscoped = bound_tenant is None and named is None

            if unscoped and any(data["tenant_id"] is not None for data in quarantined):
                raise requeue_unscoped_error()

            # Due at once: ``begin`` takes a run before its ``available_at``, so one can
            # reach quarantine still delayed.
            _requeue(quarantined, self.state)

        return len(quarantined)

    # ....................... #

    async def requeue_failed(
        self,
        *,
        run_ids: Sequence[str] | None = None,
        name: str | None = None,
    ) -> int:
        if run_ids is None and name is None:
            raise requeue_failed_unnamed_error()

        bound_tenant = self._bound_tenant()
        named = None if run_ids is None else set(run_ids)

        with self.state.lock:
            # Scoped like ``list_runs``; a landed run has no lease and no holder to fence. An
            # unanswered cancel ask is honoured: such a run stays where it landed.
            failed = [
                data
                for data in self.state.durable_runs.values()
                if data["status"] in _REQUEUEABLE
                and (data["cancel_requested_at"] is None or data["cancel_refused_at"] is not None)
                and (bound_tenant is None or data["tenant_id"] == bound_tenant)
                and (named is None or data["run_id"] in named)
                and (name is None or data["name"] == name)
            ]
            _requeue(failed, self.state)

        return len(failed)

    # ....................... #

    async def purge_finished(
        self,
        older_than: timedelta,
        *,
        statuses: Collection[DurableRunStatus] = PURGEABLE_STATUSES,
        name: str | None = None,
        limit: int = 1000,
    ) -> int:
        check_purge(older_than, statuses, limit)

        bound_tenant = self._bound_tenant()
        cutoff = utcnow() - older_than
        wanted = {str(status) for status in statuses}

        with self.state.lock:
            # Scoped like ``list_runs``, oldest landing first like the Postgres ``ORDER BY``:
            # the window starts when the run finished, not when it was submitted.
            doomed = sorted(
                (
                    data
                    for data in self.state.durable_runs.values()
                    if data["status"] in wanted
                    and _updated_at(data) < cutoff
                    and (bound_tenant is None or data["tenant_id"] == bound_tenant)
                    and (name is None or data["name"] == name)
                ),
                key=lambda data: (_updated_at(data), data["run_id"]),
            )[:limit]

            for data in doomed:
                del self.state.durable_runs[data["run_id"]]

            # The step memo is keyed ``{run_id}:{step_id}``; a uuid7 run id holds no colon.
            prefixes = tuple(f"{data['run_id']}:" for data in doomed)
            memo = self.state.durable_step_memo

            for key in [key for key in memo if key.startswith(prefixes)]:
                del memo[key]

        return len(doomed)

    # ....................... #

    def control_capabilities(self) -> DurableRunControlCapabilities:
        return DurableRunControlCapabilities(supports_cancel=True)

    # ....................... #

    async def load(self, run_id: str) -> DurableRunRecord | None:
        with self.state.lock:
            data = self.state.durable_runs.get(run_id)

            if data is None or not self._reaches(data):
                return None

            return _to_record(data)

    # ....................... #

    async def list_runs(
        self,
        *,
        status: DurableRunStatus | None = None,
        name: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> DurableRunPage:
        if limit < 1:
            raise exc.validation("Durable run list limit must be >= 1.")

        bound_tenant = self._bound_tenant()
        after = decode_run_cursor(cursor) if cursor is not None else None

        # Hold the lock across the whole read path — filter, sort, cursor-seek, and convert —
        # so a concurrent begin / renew / _finish / claim_abandoned cannot mutate a run dict
        # mid-read (a torn record). Matches load() and the mutating methods.
        with self.state.lock:
            matched = [
                data
                for data in self.state.durable_runs.values()
                if (bound_tenant is None or data["tenant_id"] == bound_tenant)
                and (status is None or data["status"] == status.value)
                and (name is None or data["name"] == name)
            ]

            # Newest first on (created_at, run_id) — run_id is a uuid7, so it breaks a
            # same-instant tie in creation order, matching the Postgres ORDER BY.
            matched.sort(key=lambda data: (data["created_at"], data["run_id"]), reverse=True)

            if after is not None:
                matched = [data for data in matched if (data["created_at"], data["run_id"]) < after]

            # Over-fetch one so build_run_page can seed next_cursor (mirrors Postgres).
            records = [_to_record(data) for data in matched[: limit + 1]]

        return build_run_page(records, limit)

    # ....................... #

    async def get_run(self, run_id: str) -> DurableRunRecord | None:
        bound_tenant = self._bound_tenant()

        with self.state.lock:
            data = self.state.durable_runs.get(run_id)

            # Scoped as list_runs is: a bound tenant sees only its own runs.
            if data is None or (bound_tenant is not None and data["tenant_id"] != bound_tenant):
                return None

            return _to_record(data)

    # ....................... #

    def _lease(self, data: dict[str, Any], lease_for: timedelta) -> None:
        data["status"] = DurableRunStatus.RUNNING.value
        data["attempts"] += 1
        data["leased_until"] = utcnow() + lease_for
        data["updated_at"] = utcnow()

    # ....................... #

    def _finish(
        self,
        run_id: str,
        *,
        status: DurableRunStatus,
        output: JsonDict | None = None,
        error: str | None = None,
        fence: int | None = None,
        available_at: datetime | None = None,
    ) -> None:
        with self.state.lock:
            data = self.state.durable_runs.get(run_id)

            # Guarded on RUNNING so a terminal state is not overwritten (idempotent finish);
            # when *fence* is given it must match ``attempts`` so a stale worker whose lease
            # was reclaimed cannot finish the run.
            if data is None or not self._reaches(data):
                return

            if data["status"] != DurableRunStatus.RUNNING.value:
                return

            if fence is not None and data["attempts"] != fence:
                return

            data["status"] = status.value
            data["output"] = output
            data["error"] = error
            data["leased_until"] = None
            data["updated_at"] = utcnow()

            # A retry goes back to PENDING due at *available_at*; a terminal write leaves
            # ``available_at`` as it is. A retry is announced, due now or not, like a run
            # recorded.
            if status is DurableRunStatus.PENDING:
                data["available_at"] = available_at
                self.state.durable_wakes.notify(data["name"])


# ....................... #

_LIVE = (
    DurableRunStatus.PENDING.value,
    DurableRunStatus.RUNNING.value,
    DurableRunStatus.QUARANTINED.value,
)
"""The states a cancel can still be asked of."""

_REQUEUEABLE = (DurableRunStatus.FAILED.value, DurableRunStatus.TIMED_OUT.value)
"""The landed states :meth:`MockDurableRunStore.requeue_failed` returns to ``PENDING``."""


def _requeue(runs: list[dict[str, Any]], state: MockState) -> None:
    # Due at once, keeping attempts (the fence), payloads and cancel stamps, and announced.
    for data in runs:
        data["status"] = DurableRunStatus.PENDING.value
        data["available_at"] = None
        data["updated_at"] = utcnow()
        state.durable_wakes.notify(data["name"])


def _updated_at(data: dict[str, Any]) -> Any:
    # A run put into the state by hand (a test, a restored snapshot) may carry no stamp.
    return data.get("updated_at") or data["created_at"]


def _is_abandoned(data: dict[str, Any], now: Any) -> bool:
    status = data["status"]

    if status == DurableRunStatus.PENDING.value:
        available_at = data["available_at"]
        return available_at is None or available_at <= now  # due?

    if status != DurableRunStatus.RUNNING.value:
        return False

    leased_until = data["leased_until"]

    return leased_until is None or leased_until <= now


def _moves_due(
    waiting: datetime | None,
    asked: datetime | None,
    coalesce_due: DurableCoalesceDue,
) -> bool:
    """Whether a joining submit due at *asked* moves the run waiting due at *waiting*.

    ``None`` is due now, the soonest there is: ``SOONER`` takes it over any instant and
    moves a ``None`` nowhere.
    """

    if coalesce_due is DurableCoalesceDue.REPLACE:
        return True

    if waiting is None:
        return False

    return asked is None or asked < waiting


# ....................... #


def _to_record(data: dict[str, Any]) -> DurableRunRecord:
    return DurableRunRecord(
        run_id=data["run_id"],
        name=data["name"],
        status=DurableRunStatus(data["status"]),
        idempotency_key=data["idempotency_key"],
        input_json=data["input"],
        output_json=data["output"],
        error=data["error"],
        tenant_id=data["tenant_id"],
        attempts=data["attempts"],
        available_at=data["available_at"],
        created_at=data["created_at"],
        cancel_requested_at=data["cancel_requested_at"],
        cancel_refused_at=data["cancel_refused_at"],
    )
