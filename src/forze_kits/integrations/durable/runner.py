"""Durable-function runner: enqueue, execute-in-process, and recover abandoned runs."""

from __future__ import annotations

import asyncio
from contextlib import nullcontext, suppress
from datetime import datetime, timedelta
from time import perf_counter
from typing import TYPE_CHECKING, Final, final
from uuid import UUID, uuid5

import attrs

from forze.application.contracts.durable.function import (
    DurableCancelSignal,
    DurableCoalesceDue,
    DurableRunContext,
    DurableRunRecord,
    DurableRunStatus,
    DurableRunStorePort,
    bind_durable_cancel_signal,
    bind_durable_run,
    durable_run_control_capabilities,
    reset_durable_cancel_signal,
    reset_durable_run,
)
from forze.application.contracts.resilience import RetryStrategy
from forze.application.contracts.saga import SAGA_CANCELLED_CODE, SAGA_STEP_AMBIGUOUS_CODE
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution.context import InvocationSurface
from forze.application.execution.ingress import mint_invocation_metadata
from forze.application.execution.resilience.backoff import compute_delay, retry_after
from forze.base.exceptions import CoreException, exc, exception_egress_policy
from forze.base.primitives import current_entropy_source, utcnow

from .._logger import logger
from ._resolve import resolve_durable_run_admin, resolve_durable_run_store
from .registry import DurableFunctionRegistry, check_run_retry, decides_its_own_cancel
from .telemetry import DurableTelemetry

if TYPE_CHECKING:
    from opentelemetry.trace import Span

    from forze.application.execution.context import ExecutionContext
    from forze.base.primitives import JsonDict

    from .registry import DurableFunctionHandler

# ----------------------- #

_FORWARD_INCOMPLETE_CODE = "saga.forward_incomplete"
"""A saga that committed at its pivot but could not complete forward — a distinct terminal
state from an ordinary failure (no compensation happened; manual completion is required)."""

_COMPENSATION_FAILED_CODE = "saga.compensation_failed"
"""A saga whose rollback failed: an operator must reconcile it, and the saga executor has
already retried its compensations in place."""

_NEVER_RETRIED = frozenset({SAGA_STEP_AMBIGUOUS_CODE, _COMPENSATION_FAILED_CODE})
"""Infrastructure-kind codes a retry strategy never retries: each leaves a saga for an
operator to reconcile, and running it again could repeat an effect that may have committed."""

_RUN_CORRELATION_NAMESPACE: Final[UUID] = UUID("0b6f1c1e-5d0e-4a8e-9b0c-2f4e6d7a8c91")
"""Derives a correlation id from a run id that is not a UUID (a custom run store's)."""

_RUN_TIMED_OUT_CODE = "durable.run_timed_out"
"""A run cancelled by the deadline watchdog. Distinct from an ordinary failure: it sends an
operator to the cap or the workload's size, not to the body's code."""

_INTERRUPTED_OUTCOME = "interrupted"
"""Telemetry outcome for an execution stopped before its body finished.

A drain, a shutdown, an external cancellation — no terminal state was written because the
body had no result to write yet (the lease was still being renewed underneath it, which is
not a record of how the run ended). Kept apart from :data:`_UNRECORDED_OUTCOME` because that
one means the store could not be reached, and folding a routine restart into it would page
someone for an outage that is really a deploy."""

_UNRECORDED_OUTCOME = "unrecorded"
"""Telemetry outcome for an execution whose terminal write never landed.

Not a state a *run* can be in. It marks the **attempt**: the body finished, and the store
could not be told, so the row is normally still ``RUNNING`` and recovery will re-claim it.
"Normally", because a write that committed and then lost its acknowledgement looks identical
from here — which is the point. The label reports what this worker *knows was recorded*, not
what it hopes happened, and its whole purpose is to stop a store outage from being drawn as
a wave of completions on the one dashboard someone is watching during the outage."""


@final
class _LeaseLost(Exception):
    """Raised inside ``_execute_bound`` when a heartbeat renewal reports the lease was
    reclaimed (another worker advanced ``attempts``). It aborts the body so the run does not
    keep double-executing the new owner's work; the new owner records the terminal state."""


@final
class _CancelRequested(Exception):
    """Raised inside ``_execute_bound`` when the body stopped because an operator asked it to.

    Cancellation is delivered to the body as an ordinary ``CancelledError``; this is the
    runner's translation of "that cancel was the one *we* caused" into the terminal write.
    Not an error — no ``reraise`` and no span error mark — so ``run_now`` returns the
    ``CANCELLED`` record rather than raising at its caller."""


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class _Landing:
    """A run's terminal state, decided *before* it is written.

    Splitting the decision from the write is what lets the runner say which of two very
    different things happened when a drain cancels a run: no terminal write was attempted, or
    one was attempted and never acknowledged. Producing a :class:`_Landing` touches no
    terminal state; once it exists, every remaining step writes one.

    The run's row is not otherwise untouched while a landing is decided — the heartbeat is
    renewing the lease alongside the body, and may be stamping a refusal. Those are
    bookkeeping: they are retried, they are idempotent, and none of them decides how the run
    ended, which is the only thing this type and its outcome label are about.
    """

    outcome: str
    """The telemetry outcome this landing will report *if* its write lands."""

    output: JsonDict | None = None
    """The body's encoded result, for the ``completed`` landing only."""

    error: BaseException | None = None
    """What to record on the row. ``None`` only for a run stopped by an operator's ask, which
    is not a fault and has nothing to report."""

    surface: BaseException | None = None
    """What a ``reraise`` caller should see, or ``None`` when the caller caused nothing. Kept
    apart from :attr:`error` because a cancelled run records a note but raises at nobody."""

    retry_at: datetime | None = None
    """When the run is due again, for the ``retrying`` landing only: it goes back to
    ``PENDING`` rather than to a terminal state."""


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class DurableFunctionRunner:
    """Drive durable functions over a :class:`DurableRunStorePort` and the step journal.

    ``enqueue`` records a run; ``run_now`` records and executes it in-process; ``recover``
    re-claims abandoned runs (crashed mid-flight) and re-invokes them — completed steps
    replay from the journal rather than re-running (exactly-once for the recorded result; a
    body may still re-run if a worker is reclaimed / crashes before it journals, so keep step
    bodies idempotent). With :attr:`retry`, a run whose body fails with a retryable error goes
    back to ``PENDING`` and ``recover`` claims it again once its backoff has passed, replaying
    its journal the same way.

    Every attempt binds invocation metadata of its own, surface ``durable``: a fresh
    execution id, the run id as the correlation id, and the in-process caller's execution id
    as the causation. The execution id owns the idempotency claims the attempt takes, so a
    claim begun in one attempt cannot be committed by a later one (``conflict``).
    """

    registry: DurableFunctionRegistry
    """Name → durable-function body (must contain a run's ``name`` to execute/recover it)."""

    lease_for: timedelta = timedelta(minutes=5)
    """How long a claim leases a run before the recovery scanner may reclaim it."""

    heartbeat_divisor: int = 3
    """Renew the lease every ``lease_for / heartbeat_divisor`` while a body runs, so a body
    that legitimately outlives one lease is not reclaimed mid-flight. Must be ``>= 2`` so a
    renewal lands before the lease expires (a single missed heartbeat still leaves headroom)."""

    max_run_duration: timedelta | None = timedelta(hours=1)
    """Cap on how long a single body may execute before the runner stops treating it as
    live: the body task is cancelled, heartbeat renewal stops, and the run lands
    ``TIMED_OUT`` with the deadline reason. Without a cap a body hung on a dead peer
    heartbeats its lease alive forever — never reclaimed, pinning a recovery slot on this
    replica. The body is cancelled while the lease is still held, so nothing
    double-executes. A timeout is not retried: requeue the run with
    :meth:`~forze.application.contracts.durable.function.DurableRunAdminPort.requeue_failed`
    to run it again. Must comfortably exceed the longest legitimate body; ``None`` removes
    the cap (and restores the hang hazard).

    The cap composes with cancellation rather than competing with it: a body that ignores an
    operator's stop is still bounded here, and because the *ask* was recorded first such a
    run lands ``CANCELLED`` — the operator's reason outranks the watchdog's."""

    telemetry: DurableTelemetry | None = None
    """Optional OpenTelemetry spans + metrics for run execution and recovery."""

    retry: RetryStrategy | None = None
    """Retry a run whose body raises a ``CoreException`` of a kind in ``retry_on``, until the
    run has been claimed ``max_attempts`` times. Instead of landing ``FAILED``, the run goes
    back to ``PENDING``, due after the strategy's ``backoff``; the worker is freed meanwhile,
    and the next claim, on any replica, replays the steps the run journaled.

    The count is the run's ``attempts``: every claim spends one, a recovery claim after a
    crash included, and nothing resets it, so a run requeued by an operator after its
    retries ran out gets one attempt per requeue. An exception that is not a
    ``CoreException`` is never retried (map vendor errors to kinds with an exception
    interceptor), nor is a failure while an operator's cancel is pending, a timeout, or a
    saga that rolled back (``domain``: it journals its failed step, so running it again fails
    the same way), whose rollback failed, or whose step's outcome is unknown (both need an
    operator). ``budget`` is refused: a process-local token bucket cannot count claims spread
    across replicas. ``None`` (the default) lands every failure ``FAILED``. A function
    registered with its own ``retry`` uses that instead."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.max_run_duration is not None and self.max_run_duration.total_seconds() <= 0:
            raise exc.configuration("Max run duration must be positive (None disables the cap)")

        check_run_retry(self.retry)

    # ....................... #

    async def enqueue(
        self,
        ctx: ExecutionContext,
        name: str,
        input_json: JsonDict | None = None,
        *,
        idempotency_key: str | None = None,
        tenant_id: UUID | None = None,
        run_at: datetime | None = None,
        coalesce_key: str | None = None,
        run_in: timedelta | None = None,
        coalesce_due: DurableCoalesceDue = DurableCoalesceDue.KEEP,
    ) -> DurableRunRecord:
        """Record a new ``PENDING`` run (idempotency-key re-submits converge on one run).

        *run_at* delays when the recovery scan may claim it (a scheduled/delayed run);
        *run_in* delays it by a duration counted on the store's clock instead, the one the
        scan compares against. *coalesce_key* joins the run already waiting unclaimed under
        that key and records a new one once that run is claimed — "recompute after a
        change", where a burst of changes causes one run and none is missed. A joined
        submit's *input_json* is discarded: the record returned is the joined run, with its
        own. So is its due time, unless *coalesce_due* moves the waiting run's: ``SOONER``
        pulls it forward to this submit's, ``REPLACE`` re-arms it there, a debounce.
        """

        store = resolve_durable_run_store(ctx)

        return await store.enqueue(
            name,
            input_json=input_json,
            idempotency_key=idempotency_key,
            tenant_id=tenant_id,
            available_at=run_at,
            coalesce_key=coalesce_key,
            available_in=run_in,
            coalesce_due=coalesce_due,
        )

    # ....................... #

    async def request_cancel(self, ctx: ExecutionContext, run_id: str) -> bool:
        """Ask a run to stop; return whether the ask was recorded.

        The operator entry point for the "Stop" button, over the control-plane admin port.
        **Cooperative**: a ``PENDING`` run never claimed stops at once (nothing has
        executed), while a ``RUNNING`` one keeps going until its holder observes the stamp on
        the next lease heartbeat — so observation latency is ``lease_for / heartbeat_divisor`` (100 s at
        stock settings), and a body that never awaits is bounded only by
        :attr:`max_run_duration`. A ``QUARANTINED`` run, or one requeued from quarantine, is
        only stamped, and decided once a claim can decrypt it. So is a run waiting for its
        :attr:`retry`: it lands once its retry comes due, without running the body unless it
        is a saga, and that claim spends an attempt. A terminal run returns
        ``False``.

        Fails **closed** rather than silently: a backend that does not advertise
        ``supports_cancel`` cannot deliver the request to a running body, and accepting it
        anyway would make the button a lie.

        :raises CoreException: ``configuration`` when the wired backend cannot cancel.
        """

        admin = resolve_durable_run_admin(ctx)

        if not durable_run_control_capabilities(admin).supports_cancel:
            raise exc.configuration(
                f"The wired durable-run admin port ({type(admin).__name__}) does not "
                "support cancellation, so a cancel request would be accepted and dropped. "
                "Use a tier that reports supports_cancel (the self-hosted run store does), "
                "or stop the run through the engine's own controls.",
            )

        return await admin.request_cancel(run_id)

    # ....................... #

    async def run_now(
        self,
        ctx: ExecutionContext,
        name: str,
        input_json: JsonDict | None = None,
        *,
        idempotency_key: str | None = None,
        tenant_id: UUID | None = None,
    ) -> DurableRunRecord:
        """Enqueue and execute a run in-process; return its final record.

        An idempotent re-submit that already completed returns immediately; a run already
        claimed elsewhere is returned as-is (not double-executed). A run whose body failed
        with an error :attr:`retry` retries comes back ``PENDING``, due for its retry, with
        the failure in ``error``, rather than raising; a re-submit before it is due returns
        it as-is, so a client retrying under its key cannot cut the backoff short. A run
        enqueued with ``run_at`` and not due yet still executes at once.
        """

        store = resolve_durable_run_store(ctx)
        # Announced to nobody: this caller claims the run next, and a woken recovery loop
        # would race it for the claim.
        record = await store.enqueue(
            name,
            input_json=input_json,
            idempotency_key=idempotency_key,
            tenant_id=tenant_id,
            wake=False,
        )

        if record.status is DurableRunStatus.COMPLETED:
            return record

        # Waiting out a retry backoff: only ``mark_retry`` leaves a pending run failed and not
        # due. A requeued run keeps its ``error`` but is due at once, so it gets through.
        if (
            record.error is not None
            and record.available_at is not None
            and record.available_at > utcnow()
        ):
            return record

        claimed = await store.begin(record.run_id, lease_for=self.lease_for)

        if claimed is None:
            return await store.load(record.run_id) or record

        await self._execute(ctx, claimed, reraise=True)

        return await store.load(claimed.run_id) or claimed

    # ....................... #

    async def recover(
        self,
        ctx: ExecutionContext,
        *,
        limit: int = 10,
        max_concurrency: int | None = None,
        functions: frozenset[str] | None = None,
    ) -> int:
        """Claim up to *limit* abandoned runs and re-invoke them; return how many it re-invoked.

        A claimed run the store could not open (its tenant's key is gone) is held out of the
        scan by the store, or quarantined once the hold has doubled to its cap, and not
        counted, so a batch with one can come back short. A body failure during recovery is
        recorded on the run and swallowed (the scanner keeps draining), never propagated. With *max_concurrency* set the claimed runs are
        recovered concurrently up to that bound (each run executes in its own task, so its
        ambient run binding stays isolated); ``None`` recovers them sequentially.
        *functions* claims only runs of those names (``None`` claims any).
        """

        store = resolve_durable_run_store(ctx)
        claimed = await store.claim_abandoned(
            limit=limit, lease_for=self.lease_for, functions=functions
        )

        if not claimed:
            return 0

        if self.telemetry is not None:
            self.telemetry.record_recovered(len(claimed))

        if max_concurrency is None or max_concurrency <= 1:
            for record in claimed:
                await self._recover_one(ctx, record)

            return len(claimed)

        semaphore = asyncio.Semaphore(max_concurrency)

        async def _bounded(record: DurableRunRecord) -> None:
            async with semaphore:
                await self._recover_one(ctx, record)

        await asyncio.gather(*(_bounded(record) for record in claimed))

        return len(claimed)

    # ....................... #

    async def _recover_one(
        self,
        ctx: ExecutionContext,
        record: DurableRunRecord,
    ) -> None:
        try:
            await self._execute(ctx, record, reraise=False)

        except Exception:
            # ``_execute`` records body failures itself; anything reaching here escaped
            # that path (a terminal write against the store errored, tenant binding
            # failed, ...). Swallow it so the co-claimed runs still drain — the run
            # stays leased RUNNING and a later sweep re-claims it after lease expiry.
            logger.exception(
                "Durable run %s (%s) escaped its failure path during recovery; "
                "continuing with the rest of the claimed batch",
                record.run_id,
                record.name,
            )

    # ....................... #

    async def _execute(
        self,
        ctx: ExecutionContext,
        record: DurableRunRecord,
        *,
        reraise: bool,
    ) -> None:
        # Execute under the run's tenant so the step journal + terminal writes resolve the
        # right tenant (essential when recovery ran unbound over a tagged table; a no-op
        # under a namespace shard already bound to this tenant). An untagged run keeps the
        # ambient tenant. Either way no principal is bound: a body runs as no one unless it
        # binds a service identity, the same under ``run_now`` in a request as in recovery.
        tenant = (
            TenantIdentity(tenant_id=record.tenant_id)
            if record.tenant_id is not None
            else ctx.inv_ctx.get_tenant()
        )

        # Each attempt is an invocation of its own. Its execution id owns the idempotency
        # claims it takes, so a claim must begin and end within one attempt, and a
        # superseded attempt cannot complete its successor's claim. The run id is every
        # attempt's correlation id; whatever started this attempt in-process, the causation.
        # A caller's idempotency key is the caller's: the attempt binds none of its own.
        ambient = ctx.inv_ctx.get_metadata()
        metadata = mint_invocation_metadata(
            surface=InvocationSurface.DURABLE,
            correlation_id=_run_correlation_id(record.run_id),
            causation_id=ambient.execution_id if ambient is not None else None,
        )

        with (
            ctx.inv_ctx.bind(metadata=metadata, tenant=tenant),
            ctx.inv_ctx.bind_idempotency(None),
        ):
            await self._execute_bound(ctx, record, reraise=reraise)

    # ....................... #

    async def _execute_bound(
        self,
        ctx: ExecutionContext,
        record: DurableRunRecord,
        *,
        reraise: bool,
    ) -> None:
        store = resolve_durable_run_store(ctx)

        # The claim's attempt count is this execution's fence token: a stale worker whose
        # lease was reclaimed (attempts advanced) cannot finish the run out from under the
        # new owner.
        fence = record.attempts

        token = bind_durable_run(
            DurableRunContext(
                run_id=record.run_id,
                name=record.name,
                attempt=record.attempts,
            )
        )

        # One signal per execution, shared by reference with the body's task: the heartbeat
        # writes to it, the saga executor reads it to tell an operator's cancel apart from a
        # drain, and this method reads back whatever the run decided.
        #
        # A record that already carries a refusal starts the signal **spent**: the ask is
        # still on the row, so the heartbeat would otherwise read it back and cancel the
        # body all over again on every recovery attempt.
        #
        # An ask that reached a dead holder is decided here, or by a body that decides its
        # own: such a body runs again with the ask undelivered, and takes it where it can.
        asked = record.cancel_requested_at is not None and record.cancel_refused_at is None
        decides = (
            asked
            and self.registry.registered(record.name)
            and decides_its_own_cancel(self.registry.get(record.name))
        )

        if record.cancel_refused_at is not None:
            cancel = DurableCancelSignal.already_refused()

        elif decides:
            cancel = DurableCancelSignal.asked_before_start()

        else:
            cancel = DurableCancelSignal()
        cancel_token = bind_durable_cancel_signal(cancel)

        started = perf_counter()

        # Assigned only once a terminal write has *landed*. A store outage is exactly when
        # the dashboard is being read, so an outcome recorded ahead of its write would count
        # a completion that never happened during the incident that stopped it — the run is
        # in fact still RUNNING and will be reclaimed. ``reclaimed`` is the one outcome set
        # without a write, because deciding not to write is what it means.
        #
        # The default stands for "a write was attempted and we never heard back", so every
        # path that leaves it in place must be one that got as far as trying. That is why the
        # execution below is in two halves: nothing before ``_land`` writes a *terminal*
        # state, so a cancellation there is ``interrupted`` rather than this.
        outcome = _UNRECORDED_OUTCOME
        span_cm = self.telemetry.run_span(record) if self.telemetry is not None else nullcontext()

        try:
            with span_cm as span:
                if asked and not decides:
                    # The ask was already on the record when this claim took it: either the
                    # previous holder died with the stamp down, or the run was cancelled
                    # between enqueue and pickup. Land it without invoking the body —
                    # re-running work an operator already stopped is the one thing recovery
                    # must not do. A saga is the exception (``decides``): it runs again, and
                    # its journal decides.
                    #
                    # A **refused** ask is excluded, and the exclusion is load-bearing: only a
                    # saga past its pivot refuses, so short-circuiting one would mark a run
                    # that committed at its point of no return as "cancelled, nothing wrong"
                    # and abandon it there. Past the pivot the run must be re-invoked and
                    # completed forward — replaying its journal — or land
                    # ``FORWARD_INCOMPLETE`` on its own merits.
                    await store.mark_cancelled(record.run_id, fence=fence)
                    outcome = "cancelled"

                    return

                try:
                    landing = await self._invoke(ctx, store, record, fence, cancel, span)

                except asyncio.CancelledError:
                    # Shutdown reached us before the body finished. ``_invoke`` writes no
                    # terminal state, so none was attempted — a different fact from
                    # ``unrecorded``, which says one *was* attempted and went unacknowledged.
                    # Since that label is read as "the run store is unreachable", letting an
                    # ordinary drain fall through to it would report every graceful shutdown
                    # as an outage on the dashboard used to decide whether there is one.
                    outcome = _INTERRUPTED_OUTCOME

                    raise

                # Past here every step is a write, so an escape — a store error, a drain
                # landing mid-write — leaves the ``unrecorded`` default in place, which is
                # exactly the ambiguity: this worker cannot tell whether the row moved.
                outcome = await self._land(store, record, fence, landing)

                if landing.surface is not None and reraise:
                    raise landing.surface

        finally:
            reset_durable_cancel_signal(cancel_token)
            reset_durable_run(token)

            if cancel.refused and not cancel.refusal_persisted:
                # The backstop for a refusal the heartbeat did not get to write — it beats us
                # on any run that lived past another beat, and a run recovered with the stamp
                # already on its row starts persisted, which is why the two writers share one
                # flag instead of both paying for the stamp. Two runs still reach here: one
                # that refused and finished inside a single interval, and one that finished
                # while the heartbeat's own write was in flight — the watcher drain above
                # tears that write down before it can set the flag. In the second case the
                # write may already have landed, making this a redundant (idempotent) stamp;
                # it is written anyway because the alternative reading — assuming a torn-down
                # write landed — loses the stamp outright when it did not, and a lost refusal
                # makes recovery run the saga again only to refuse the same ask.
                #
                # Recorded at the end rather than at observation time: the refusing code is
                # the saga executor, which holds no run store and no fence. Until this
                # lands, the run reads as "asked, still running" — the truth in the interval.
                #
                # Swallowed on failure, like the heartbeat's renewal and the recovery
                # scanner's escape hatch: this runs in a ``finally``, so an error here would
                # replace whatever outcome is propagating (a body's real exception, for a
                # ``reraise`` caller) and skip the telemetry below — destroying the run's
                # actual result to report a stamp that is only advisory.
                try:
                    await store.refuse_cancel(record.run_id, fence=fence)

                except Exception:
                    logger.warning(
                        "Durable run %s refused a cancel request but the refusal could not "
                        "be recorded; the run's outcome stands and is reported normally",
                        record.run_id,
                        exc_info=True,
                    )

            if self.telemetry is not None:
                self.telemetry.record_run(record.name, outcome, (perf_counter() - started) * 1000.0)

    # ....................... #

    async def _invoke(
        self,
        ctx: ExecutionContext,
        store: DurableRunStorePort,
        record: DurableRunRecord,
        fence: int,
        cancel: DurableCancelSignal,
        span: Span | None,
    ) -> _Landing:
        """Run the body and decide its terminal state, **without writing that state**.

        Every exit is a :class:`_Landing` rather than an exception, which keeps one rule
        intact: the outcome label is assigned by whoever knows the write landed, so a caller
        cannot re-raise past the recording of what happened. Deciding without writing is the
        other half of that rule — it is what makes a cancellation reaching this method
        provably free of a *terminal* write, and so reportable as ``interrupted`` rather than
        as an unreachable store.

        Not free of store traffic, though: the heartbeat renews the lease throughout the
        body's execution and may stamp a refusal (see :meth:`_heartbeat`). Neither records how
        the run ended, so neither can be mistaken for the write this method is careful not to
        make.
        """

        try:
            # Resolved inside the failure-handled region: a run whose name is no longer
            # registered (deploy skew, a renamed function, a stale schedule) must land in
            # FAILED like any other failing run — the scanner claims oldest-first, so letting
            # it escape would strand every run co-claimed with it as leased RUNNING, sweep
            # after sweep.
            handler = self.registry.get(record.name)
            output = await self._run_body_with_heartbeat(ctx, store, handler, record, fence, cancel)

        except _LeaseLost:
            # A heartbeat found the lease reclaimed mid-body: another worker owns the run
            # now. Stop without a terminal write (a fenced write would be a no-op anyway) and
            # let the new owner record the outcome — this is the whole point of the
            # heartbeat: not double-executing the body to completion.
            return _Landing(outcome="reclaimed")

        except _CancelRequested:
            # The body stopped because an operator asked. Not an error: no span error mark,
            # and never surfaced, so ``run_now`` hands its caller the CANCELLED record
            # instead of an exception it did not cause.
            return _Landing(outcome="cancelled")

        except CoreException as error:
            landed = self._core_outcome(error)

            # A cancelled saga rides in on an exception because that is how the executor
            # unwinds after compensating — but it is still an operator's ask, so it is
            # neither marked on the span nor surfaced at the caller.
            if landed != "cancelled":
                self._mark_span_error(span, error)

            # An operator's pending ask outranks a retry: the run lands as it would have.
            retry_at = (
                self._retry_at(record, error)
                if landed == "failed" and not cancel.requested
                else None
            )

            # An ask recorded since the last heartbeat is on the row only: read it back, as the
            # deadline path does, before sending the run back.
            if retry_at is not None and not await self._cancel_pending_on_record(
                store, record.run_id
            ):
                return _Landing(outcome="retrying", error=error, retry_at=retry_at)

            return _Landing(
                outcome=landed,
                error=error,
                surface=None if landed == "cancelled" else error,
            )

        except Exception as error:
            self._mark_span_error(span, error)

            return _Landing(outcome="failed", error=error, surface=error)

        return _Landing(outcome="completed", output=output)

    # ....................... #

    async def _land(
        self,
        store: DurableRunStorePort,
        record: DurableRunRecord,
        fence: int,
        landing: _Landing,
    ) -> str:
        """Write *landing* to the run's row and report the outcome now known recorded.

        The return value is the point of the split: it is produced *after* the write, so an
        exception on the way through — including a drain arriving mid-write — leaves the
        caller's ``unrecorded`` default standing rather than claiming an outcome the store
        may never have seen.
        """

        if landing.outcome == "reclaimed":
            # The one outcome with no write. The lease is gone, so nothing we send lands;
            # saying so is the record.
            return "reclaimed"

        if landing.outcome == "completed":
            await store.complete(record.run_id, output_json=landing.output, fence=fence)

        elif landing.retry_at is not None:
            await store.mark_retry(
                record.run_id,
                error=str(landing.error),
                available_at=landing.retry_at,
                fence=fence,
            )

        elif landing.error is None:
            # Only an operator's ask lands without a message — it is not a fault, and there
            # is nothing about it to report beyond the fact of it.
            await store.mark_cancelled(record.run_id, fence=fence)

        else:
            await self._record_terminal(store, record.run_id, fence, landing.outcome, landing.error)

        return landing.outcome

    # ....................... #

    def _core_outcome(self, error: CoreException) -> str:
        """Classify a ``CoreException`` escaping a body into its terminal outcome.

        Three codes buy their own terminal state, because each sends an operator somewhere
        different: to the saga's committed pivot, to the deadline cap, or to nobody at all
        (they asked for it). Everything else is a failure.
        """

        return {
            _FORWARD_INCOMPLETE_CODE: "forward_incomplete",
            _RUN_TIMED_OUT_CODE: "timed_out",
            SAGA_CANCELLED_CODE: "cancelled",
        }.get(error.code or "", "failed")

    # ....................... #

    def _retry_at(self, record: DurableRunRecord, error: CoreException) -> datetime | None:
        """When *record*'s run is due again after *error*, or ``None`` to land it ``FAILED``."""

        strategy = self.registry.retry_for(record.name) or self.retry

        if (
            strategy is None
            or record.attempts >= strategy.max_attempts
            or error.code in _NEVER_RETRIED
            or error.kind not in strategy.retry_on
            or not exception_egress_policy(error.kind).retryable
        ):
            return None

        rng = current_entropy_source().as_random()

        # The previous delay is not stored, so decorrelated jitter grows from the schedule's
        # un-jittered step before this one instead.
        previous = (
            compute_delay(
                attrs.evolve(strategy.backoff, jitter="none"), record.attempts - 1, 0.0, rng
            )
            if record.attempts > 1
            else 0.0
        )
        delay = compute_delay(strategy.backoff, record.attempts, previous, rng)

        # A throttled upstream named the soonest a retry can succeed; the run waits in the
        # store, not in a worker, so no backoff cap applies to that wait.
        try:
            return utcnow() + timedelta(seconds=max(delay, retry_after(error) or 0.0))

        except OverflowError:
            # A hint no datetime can hold means never: the run lands FAILED.
            return None

    # ....................... #

    async def _record_terminal(
        self,
        store: DurableRunStorePort,
        run_id: str,
        fence: int,
        outcome: str,
        error: BaseException,
    ) -> None:
        if outcome == "forward_incomplete":
            await store.mark_forward_incomplete(run_id, error=str(error), fence=fence)

        elif outcome == "timed_out":
            await store.mark_timed_out(run_id, error=str(error), fence=fence)

        elif outcome == "cancelled":
            await store.mark_cancelled(run_id, error=str(error), fence=fence)

        else:
            await store.fail(run_id, error=str(error), fence=fence)

    # ....................... #

    async def _run_body_with_heartbeat(
        self,
        ctx: ExecutionContext,
        store: DurableRunStorePort,
        handler: DurableFunctionHandler,
        record: DurableRunRecord,
        fence: int,
        cancel: DurableCancelSignal,
    ) -> JsonDict | None:
        # Run the body as its own task and renew the lease alongside it, so a body that
        # legitimately outlives one lease keeps the run leased instead of being reclaimed
        # mid-flight (which would double-execute its side effects). If a renewal reports the
        # lease was reclaimed, the heartbeat cancels the body and we surface ``_LeaseLost``.
        # The same renewal carries an operator's cancel request, which tears the body down
        # the same way. A deadline watchdog bounds the whole execution: a hung body must not
        # heartbeat its lease alive forever, pinning a recovery slot on this replica.
        body = asyncio.ensure_future(handler(ctx, record.input_json))
        reclaimed = asyncio.Event()
        expired = asyncio.Event()
        watchers = [
            asyncio.ensure_future(
                self._heartbeat(
                    store,
                    record.run_id,
                    fence,
                    body,
                    reclaimed,
                    cancel,
                )
            )
        ]

        if self.max_run_duration is not None:
            watchers.append(
                asyncio.ensure_future(self._expire_body_after(self.max_run_duration, body, expired))
            )

        try:
            return await body

        except Exception:
            # A body may convert the cancellation we delivered into an exception of its own —
            # the saga executor turns an interrupted rollback into ``saga.compensation_failed``
            # so a partial rollback is not reported as a clean stop. That conversion must not
            # outrank a lease loss: if the heartbeat says we no longer hold the run, the
            # outcome is not ours to record. Writing it anyway is a no-op when another worker
            # already claimed the run, but a renewal *error* leaves the fence valid — and then
            # a transient blip during a rollback would terminally FAIL a run that recovery
            # should have replayed.
            if reclaimed.is_set():
                raise _LeaseLost from None

            raise

        except asyncio.CancelledError:
            # Four causes arrive as one exception, so they are told apart by which watcher
            # fired. A reclaim wins outright: without the lease nothing we write lands. An
            # operator's ask outranks the deadline — the two watchdogs compose, and a body
            # that ignored the ask until the cap ran out was still stopped because somebody
            # asked. An external cancel (no flag set) propagates untouched.
            if reclaimed.is_set():
                raise _LeaseLost from None

            if cancel.requested and not cancel.refused and not cancel.undelivered:
                raise _CancelRequested from None

            if expired.is_set():
                # ``cancel`` only learns about an ask on a heartbeat *tick*, so an ask
                # recorded since the last one is invisible here — a window of up to one
                # interval (100 s at stock settings). The contract orders these two causes by
                # when the ask was **recorded**, not by when this process noticed, so confirm
                # against the row before calling an earlier ask a timeout.
                #
                # Skipped once this run has already refused: that decision lives only in the
                # in-memory signal until the ``finally`` persists it, so the row would still
                # read as an unanswered ask and turn a genuine deadline into a cancellation.
                #
                # Skipped too while the ask is undelivered: it is on the row, but nothing has
                # decided it yet, so the cap is what stopped the body.
                if (
                    not cancel.refused
                    and not cancel.undelivered
                    and await self._cancel_pending_on_record(store, record.run_id)
                ):
                    raise _CancelRequested from None

                # The body was cancelled while the lease was still held (no lapse, so no
                # double-execution) and the run lands TIMED_OUT — distinct from FAILED
                # because it sends you to the cap, not to the body's code. A timeout is
                # never retried; an operator requeues the run.
                raise exc.timeout(
                    f"Durable run {record.run_id} ({record.name}) exceeded "
                    f"max_run_duration ({self.max_run_duration}); the body was cancelled "
                    "before its lease could lapse — requeue it to run it again",
                    code=_RUN_TIMED_OUT_CODE,
                ) from None

            raise

        finally:
            for watcher in watchers:
                watcher.cancel()

            for watcher in watchers:
                with suppress(asyncio.CancelledError):
                    await watcher

            if not body.done():  # pragma: no cover — _must_cancel timing edge
                # Only reachable when the awaiter's cancellation was delivered at the
                # exact await boundary without cancelling the body first (an asyncio
                # ``_must_cancel`` edge; the normal path cancels the body through the
                # awaiter's own cancellation): tear the body down and wait for its
                # unwind, or it keeps executing — and heartbeating — detached.
                body.cancel()

                with suppress(asyncio.CancelledError):
                    await body

    # ....................... #

    def _heartbeat_seconds(self) -> float:
        """The lease-renewal cadence, and the bound on any store call made alongside a body.

        ``heartbeat_divisor`` is floored at 2 so a renewal always lands before the lease
        expires; a single missed beat still leaves headroom.
        """

        return (self.lease_for / max(self.heartbeat_divisor, 2)).total_seconds()

    # ....................... #

    async def _cancel_pending_on_record(
        self,
        store: DurableRunStorePort,
        run_id: str,
    ) -> bool:
        """Whether the row carries an ask this execution has not already settled.

        One read, on the deadline path and before a retry, to close the gap between an ask
        being recorded and the next heartbeat reading it back. A refused ask does not count:
        the run decided to keep going, so a later deadline or failure is its own.
        """

        try:
            # Bounded like the heartbeat's own renewal, and for the same reason turned
            # inside out: this read runs *after* the deadline fired, on the path whose entire
            # job is to free the recovery slot. Left unbounded, a hung connection would hold
            # the run ``RUNNING`` indefinitely — the deadline's guarantee defeated by the
            # check that decides what to call the deadline.
            async with asyncio.timeout(self._heartbeat_seconds()):
                record = await store.load(run_id)

        except Exception:
            # Best effort — a read failure here must not turn a real deadline or failure into
            # an error. A retry that misses an ask still lands it: the next claim reads it.
            logger.warning(
                "Durable run %s could not be re-read for a possible cancel request; "
                "landing it as its execution ended",
                run_id,
                exc_info=True,
            )

            return False

        return (
            record is not None
            and record.cancel_requested_at is not None
            and record.cancel_refused_at is None
        )

    # ....................... #

    async def _heartbeat(
        self,
        store: DurableRunStorePort,
        run_id: str,
        fence: int,
        body: asyncio.Future[JsonDict | None],
        reclaimed: asyncio.Event,
        cancel: DurableCancelSignal,
    ) -> None:
        seconds = self._heartbeat_seconds()

        # Time until the *next* renewal. Normally one interval; shortened when extra work in
        # this loop has already eaten into it, so a renewal never drifts past the lease.
        delay = seconds

        while True:
            await asyncio.sleep(delay)
            delay = seconds

            try:
                # Bounded by the heartbeat interval: a renewal that cannot complete
                # within one interval has already failed its purpose, and left
                # unbounded a hung connection would wedge this loop silently while
                # the lease lapsed server-side — the exact double-execution window
                # the heartbeat exists to close.
                async with asyncio.timeout(seconds):
                    renewal = await store.renew(run_id, lease_for=self.lease_for, fence=fence)

            except Exception:
                # A renewal that errors (DB/network blip) or times out means we can no
                # longer prove we hold the lease; another worker may reclaim it. Treat it
                # as lease loss — stop the body before it double-executes and surface the
                # lease-loss path — rather than letting the raw error escape the heartbeat
                # task and override the body result. (``Exception`` leaves a genuine task
                # cancellation — ``CancelledError`` — to propagate so the ``finally``
                # cancel path still works.)
                logger.warning(
                    "Durable run %s heartbeat renewal errored; treating as lease loss",
                    run_id,
                    exc_info=True,
                )
                reclaimed.set()
                body.cancel()

                return

            if not renewal.held:
                # Another worker reclaimed the run; stop the body before it double-executes.
                reclaimed.set()
                body.cancel()

                return

            if renewal.cancel_requested and not cancel.requested:
                # An operator asked this run to stop. Flag it *before* the cancel so the body
                # (and the saga executor inside it) can classify the CancelledError it is
                # about to see, then tear the body down the same way lease loss and the
                # deadline do — cancel is the third consumer of one teardown path, not a
                # fourth mechanism.
                #
                # The loop deliberately keeps going. A saga past its pivot refuses the ask
                # and completes forward, which can take minutes; stopping renewal here would
                # let the lease lapse under a run that is still executing and hand a second
                # worker the same body.
                logger.info("Durable run %s was asked to stop; cancelling its body", run_id)
                cancel.request()
                body.cancel()

            if cancel.refused and not cancel.refusal_persisted:
                # Persist the refusal here rather than waiting for the run to finish. A saga
                # past its pivot refuses in memory and can then spend minutes completing
                # forward; if the worker dies in that window the row would carry an ask with
                # no refusal, and recovery would run the saga again to decide it once more.
                # Writing on the next beat shrinks that window from the whole
                # forward-completion to a single interval.
                #
                # Failure is not fatal: the write is retried on the next beat and the
                # runner's own ``finally`` is the backstop (the stamp is idempotent).
                #
                # Charged to the *sleep*, never to the lease. The renewal cadence has no
                # spare capacity: at ``heartbeat_divisor=2`` one sleep plus one renewal
                # already spend the whole lease, so a slow write left to run on top of that
                # would push the next renewal past expiry and hand a still-executing saga to
                # a second worker — the exact double-execution the heartbeat exists to
                # prevent, caused by the bookkeeping meant to make cancellation safer.
                started = perf_counter()

                try:
                    async with asyncio.timeout(seconds):
                        await store.refuse_cancel(run_id, fence=fence)

                    cancel.mark_refusal_persisted()

                except Exception:
                    logger.warning(
                        "Durable run %s could not record its cancel refusal on this "
                        "heartbeat; retrying on the next one",
                        run_id,
                        exc_info=True,
                    )

                delay = max(0.0, seconds - (perf_counter() - started))

    # ....................... #

    async def _expire_body_after(
        self,
        cap: timedelta,
        body: asyncio.Future[JsonDict | None],
        expired: asyncio.Event,
    ) -> None:
        await asyncio.sleep(cap.total_seconds())

        # Past the cap the body is no longer treated as live: cancel it (the same teardown
        # the heartbeat uses on lease loss) so the run frees its recovery slot instead of
        # renewing its lease forever.
        expired.set()
        body.cancel()

    # ....................... #

    def _mark_span_error(self, span: Span | None, error: BaseException) -> None:
        if self.telemetry is not None and span is not None:
            self.telemetry.mark_error(span, error)


# ....................... #


def _run_correlation_id(run_id: str) -> UUID:
    """The run id as a correlation id: itself when it is a UUID, as every shipped store
    mints it, otherwise one derived from it, so every attempt of one run shares it."""

    try:
        return UUID(run_id)

    except ValueError:
        return uuid5(_RUN_CORRELATION_NAMESPACE, run_id)
