"""Shared outbox claim, decode, and mark logic for transport relays.

Failure model
=============

Errors during a relay pass are classified by **where** they arise:

- **Poison** — the payload cannot be decoded into the codec model (the error is
  raised while *building* the message, before any broker call). The row can
  never publish, so it is marked ``failed`` immediately with its ``attempts``
  counter untouched; an operator fixes the cause and calls ``requeue_failed``.
- **Transient** — the broker *publish* call raised. The row is rescheduled via
  ``mark_retry`` with exponential backoff + jitter
  (``retry_base_delay * 2**attempts``, capped at ``retry_max_backoff``) until
  ``max_attempts`` is exhausted, then marked ``failed`` (terminal).
- **Deployment fault** — an encrypted row met a ``None`` keyring (no keyring
  wired), so ``decrypt_outbox_payload`` raises
  ``core.crypto.payload_cipher_missing``. This is a misconfiguration, never row
  poison: the rows are perfectly good, the process just cannot decrypt them.
  The pass **aborts** (re-raising, logging loudly) and leaves the rows for
  reclaim/redelivery once a keyring is wired — the same handling both consumer
  runners give this code — rather than dead-lettering the whole encrypted
  backlog at claim-batch rate.

One row's failure never aborts the rest of the claimed batch. Delivery is
at-least-once and ordering is **not** preserved across failures/retries —
consumers must key on ``event_id`` and tolerate reordering as well as
redelivery.

In order
========

An ``in_order`` pass keeps a route in claim order instead, at the cost of
head-of-line blocking. Its scope holds the route, so a second in-order pass
waits for it rather than claiming past rows it holds. A transient publish
error counts an attempt and ends the pass: the refused row stays claimable at
once, with no backoff, the rest of the batch is left as the claim found it,
and the next pass starts from the refused row. A row that reaches
``max_attempts`` is parked ``failed`` and logged, the pass ends there so the
parking commits, and the next pass goes on past it: the one gap in the route's
order. Poison is parked at once, as before, and ends the pass the same way: a
decode can fail for a reason that passes, and a parking rolled back with its
pass would put the row back behind rows already sent. It
needs a store whose passes run in one transaction, so that a relay that dies
leaves nothing claimed for a later pass to relay out of order.

Pass scope
==========

Each pass runs inside the query port's pass scope (``outbox_pass_scope``): a
transaction for a store whose claim only locks its rows, and a no-op for one
whose claims and marks commit one by one, or that does not implement
``TransactionalOutboxPasses`` at all. When the scope
yields an :class:`~forze.application.contracts.outbox.OutboxPassBudget`, the
relay starts no publish once its deadline has passed — the rows it did not
reach are left exactly as they were — and caps each decode and each publish at
the time left. A publish cut short by that cap, or by ``publish_timeout``, is a
transient failure; a decode cut short leaves its row as it was. A transactional
pass that raises rolls back whole: every row it claimed is pending again,
including the ones it already published.

Batched marking
===============

Marks are batched to amortize round-trips (per-row marks dominate relay cost:
each standalone ``UPDATE`` is BEGIN/UPDATE/COMMIT plus a pool checkout):

- ``mark_published`` — published ids are flushed in chunks of
  :data:`_MARK_CHUNK` during the pass plus one final flush. A crash between a
  publish and its mark now redelivers at most one chunk (vs one row before);
  delivery is already at-least-once and consumers must dedup on ``event_id``
  (the documented contract), so the chunk merely bounds the duplicate window.
- ``mark_retry`` — transiently-failed rows are grouped by their new
  ``attempts`` value and flushed at the end of the pass, one call per group
  with one jittered ``available_at`` shared by the group. Rows in a group
  share a retry slot — acceptable: they already shared a claim batch, and a
  single pass spans at most a few attempts buckets. The grouped error string
  keeps the first row's error and appends ``"(+N more)"`` when others differ
  (errors are operator diagnostics, not semantics).
- ``mark_failed`` — stays per-row: it is the rare terminal path and per-row
  error fidelity matters more than round-trips there.

If a mark flush raises it **propagates immediately** and aborts the pass:
rows already published but not yet marked stay ``processing`` and are later
reclaimed and redelivered (or, in a transactional pass, return to ``pending``
with the rollback) — at-least-once holds, nothing is lost or silently
swallowed.
"""

import asyncio
import random
from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager, nullcontext
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID

from forze.application.contracts.crypto import TOLERATE, KeyringDepKey, plaintext_gate
from forze.application.contracts.outbox import (
    OutboxPassBudget,
    OutboxQueryPort,
    OutboxRelayResult,
    OutboxSpec,
    outbox_pass_scope,
)
from forze.application.contracts.resilience import BackoffStrategy
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution.resilience.backoff import compute_delay
from forze.application.integrations.crypto import is_payload_cipher_missing
from forze.application.integrations.outbox import (
    decrypt_outbox_payload,
    is_encrypted_payload,
)
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import current_entropy_source
from forze_kits.integrations._logger import logger

if TYPE_CHECKING:
    from forze.application.contracts.outbox import OutboxClaim
    from forze.application.execution.context import ExecutionContext

# ----------------------- #

PublishOne = Callable[["OutboxClaim", Any], Awaitable[None]]

# Same taxonomy as the two consumer runners (see
# ``forze_kits.integrations.consumer``): a decrypt config error (an encrypted row
# with no keyring wired) is a deployment fault, not a poison row.


def _under_claim_tenant(
    ctx: "ExecutionContext", tenant_id: UUID | None
) -> AbstractContextManager[None]:
    """Bind a claim's staging tenant while it is forwarded to its destination.

    The relay runs as a tenant-less background process, so a tenant-aware destination —
    e.g. a per-tenant realtime stream key ``tenant:{id}:stream:…`` — would
    otherwise be written under no tenant, landing on the global key (and silently missed
    by a per-tenant consumer). ``claim.tenant_id`` is the trusted tenant the row was staged
    under (already used for at-rest decryption and the ``forze_tenant_id`` header), so
    binding it routes the forward to the right tenant. A tenant-global destination ignores
    the binding, so this is a no-op there.
    """

    if tenant_id is None:
        return nullcontext()

    return ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant_id))


def _outbox_tenant_unbound(outbox_spec: OutboxSpec[Any]) -> CoreException:
    """Actionable error when a tenant-aware outbox is relayed with no bound tenant.

    The background relay drains every tenant in one pass and has no ambient tenant, so it
    cannot read a ``tenant_aware`` (partitioned, fail-closed) outbox. Keep the outbox
    **tenant-global / tagged** — rows still carry their ``tenant_id`` and the relay forwards
    under it, routing correctly to a tenant-aware destination — or run the relay under a
    bound tenant per tenant. A per-tenant sharded relay is not yet available.
    """

    return exc.configuration(
        f"The outbox relay cannot read tenant-aware outbox route "
        f"{str(outbox_spec.name)!r} without a bound tenant: the background relay drains "
        "all tenants in one pass. Keep the outbox tenant-global (tagged — rows still carry "
        "their tenant_id and the relay forwards under it, so a tenant-aware destination "
        "still routes per-tenant), or run the relay under a bound tenant per tenant.",
        code="outbox_relay_tenant_unbound",
    )


# Published ids are marked in chunks of this size (one UPDATE per chunk
# instead of one per row). Bounds the redelivery window after a crash to one
# chunk — see "Batched marking" in the module docstring.
_MARK_CHUNK = 32

# ....................... #


def validate_retry_options(
    *,
    max_attempts: int,
    retry_base_delay: timedelta,
    retry_max_backoff: timedelta,
    publish_timeout: timedelta | None = None,
) -> None:
    """Validate relay retry options shared by relay entry points."""

    if max_attempts < 1:
        raise exc.precondition("max_attempts must be >= 1")

    if retry_base_delay.total_seconds() <= 0:
        raise exc.precondition("retry_base_delay must be positive")

    if retry_max_backoff < retry_base_delay:
        raise exc.precondition("retry_max_backoff must be >= retry_base_delay")

    if publish_timeout is not None and publish_timeout.total_seconds() <= 0:
        raise exc.precondition("publish_timeout must be positive")


# ....................... #


# ....................... #


def compute_retry_delay(
    attempts: int,
    *,
    retry_base_delay: timedelta,
    retry_max_backoff: timedelta,
    rng: random.Random | None = None,
) -> timedelta:
    """Return the backoff delay before retry number *attempts* (1-based).

    Exponential growth (``retry_base_delay * 2**(attempts - 1)``) capped at
    *retry_max_backoff*, with equal jitter (the result lies in
    ``[raw / 2, raw]``).
    """

    strategy = BackoffStrategy(
        base=retry_base_delay,
        max=retry_max_backoff,
        multiplier=2.0,
        jitter="equal",
    )
    seconds = compute_delay(strategy, attempts, 0.0, rng or current_entropy_source().as_random())

    return timedelta(seconds=seconds)


# ....................... #


async def relay_outbox_claims(
    ctx: "ExecutionContext",
    *,
    outbox_spec: OutboxSpec[Any],
    publish_one: PublishOne,
    limit: int | None = None,
    reclaim_stale_after: timedelta | None = timedelta(minutes=5),
    max_attempts: int = 5,
    retry_base_delay: timedelta = timedelta(seconds=1),
    retry_max_backoff: timedelta = timedelta(minutes=5),
    publish_timeout: timedelta | None = None,
    publish_until: float | None = None,
    in_order: bool = False,
) -> OutboxRelayResult:
    """Claim pending rows, decode payloads, invoke *publish_one*, and mark outcomes.

    Per-row outcome: published on success; ``failed`` immediately on decode
    (poison) errors; rescheduled with backoff via ``mark_retry`` on publish
    (transient) errors until *max_attempts* is exhausted, then ``failed``.
    A publish that outlasts *publish_timeout* is a transient error. See the
    module docstring for the full failure model. Ordering is not preserved
    across failures/retries.

    Marks are batched (see "Batched marking" in the module docstring):
    ``mark_published`` flushes in chunks of :data:`_MARK_CHUNK`, ``mark_retry``
    flushes once per ``attempts`` group at the end of the pass with a shared
    jittered ``available_at``, and ``mark_failed`` stays per-row. *publish_one*
    failures remain isolated per-row, but a failing mark flush propagates
    immediately and aborts the pass: published-but-unmarked rows stay
    ``processing`` and are reclaimed and redelivered later, so at-least-once
    delivery holds and no failure is swallowed.

    The whole pass, reclaim included, runs inside the query port's pass scope
    (see "Pass scope" in the module docstring). *publish_until* (a ``loop.time()``
    value) ends publishing like the scope's budget does, whichever comes first.
    *in_order* holds the route for the pass and ends it at the first transient publish
    error (see "In order" in the module docstring).
    """

    if reclaim_stale_after is not None and reclaim_stale_after.total_seconds() <= 0:
        raise exc.internal("Reclaim stale after must be positive")

    validate_retry_options(
        max_attempts=max_attempts,
        retry_base_delay=retry_base_delay,
        retry_max_backoff=retry_max_backoff,
        publish_timeout=publish_timeout,
    )

    query = ctx.outbox.query(outbox_spec)

    async with outbox_pass_scope(query, in_order=in_order) as scoped:
        # Only a real budget bounds the pass; a test double's stand-in bounds nothing.
        deadline = scoped.deadline if isinstance(scoped, OutboxPassBudget) else None
        stops = [at for at in (deadline, publish_until) if at is not None]

        return await _relay_pass(
            ctx,
            query,
            min(stops) if stops else None,
            outbox_spec=outbox_spec,
            publish_one=publish_one,
            limit=limit,
            reclaim_stale_after=reclaim_stale_after,
            max_attempts=max_attempts,
            retry_base_delay=retry_base_delay,
            retry_max_backoff=retry_max_backoff,
            publish_timeout=publish_timeout,
            in_order=in_order,
        )


# ....................... #


async def _relay_pass(
    ctx: "ExecutionContext",
    query: OutboxQueryPort,
    stop_at: float | None,
    *,
    outbox_spec: OutboxSpec[Any],
    publish_one: PublishOne,
    limit: int | None,
    reclaim_stale_after: timedelta | None,
    max_attempts: int,
    retry_base_delay: timedelta,
    retry_max_backoff: timedelta,
    publish_timeout: timedelta | None,
    in_order: bool,
) -> OutboxRelayResult:
    """One pass of :func:`relay_outbox_claims`; it starts no publish after *stop_at*."""

    reclaimed = 0

    try:
        if reclaim_stale_after is not None:
            # The window, not an instant: Postgres measures it on the database clock every
            # relay shares, where this process's could run ahead and take a live claim. Mongo
            # and the in-memory store still measure it on this process's clock.
            reclaimed = await query.reclaim_stale_processing(stale_after=reclaim_stale_after)

        claims = await query.claim_pending(limit=limit)

    except CoreException as read_error:
        # A tenant-aware outbox fail-closes when read with no bound tenant. The relay is a
        # tenant-less background drain, so name the contract instead of leaking the opaque
        # tenant_required from deep in the adapter.
        if read_error.code == "tenant_required":
            raise _outbox_tenant_unbound(outbox_spec) from read_error
        raise

    if not claims:
        return OutboxRelayResult(reclaimed=reclaimed)

    # Encryption tier decides what the relay publishes: ``at_rest`` decrypts here (the
    # broker/consumer see plaintext); ``end_to_end`` forwards the ciphertext opaquely for
    # the consumer to decrypt; ``none`` is plaintext. A ``None`` keyring + plaintext rows
    # is the unencrypted path; an encrypted row needing a key with none wired fails loud.
    cipher = ctx.deps.provide(KeyringDepKey) if ctx.deps.exists(KeyringDepKey) else None
    end_to_end = outbox_spec.encryption == "end_to_end"
    # A route that seals judges a row that is not ciphertext by its source's gate; a refused
    # row is poison below, like one that does not decrypt.
    accept = (
        plaintext_gate(ctx.deps, f"outbox:{outbox_spec.name}") if outbox_spec.encrypts else TOLERATE
    )
    loop = asyncio.get_running_loop()
    publish_seconds = publish_timeout.total_seconds() if publish_timeout is not None else None

    published = 0
    failed = 0
    retried = 0

    # Published ids awaiting a chunked mark_published flush.
    publish_buffer: list[UUID] = []
    # Transient failures grouped by NEW attempts value: ids + error strings.
    retry_groups: dict[int, tuple[list[UUID], list[str]]] = {}

    for claim in claims:
        if stop_at is not None and loop.time() >= stop_at:
            # The pass has spent its budget: publish nothing more and mark what it did. The
            # rows it did not reach are left as the claim left them.
            break

        # Decrypting can wait on a KMS. Bound it too, so a slow one cannot hold the pass's
        # transaction idle past the server's idle timeout; a row cut here is left as it was.
        decode_bound = asyncio.timeout_at(stop_at)

        try:
            async with decode_bound:
                if end_to_end and is_encrypted_payload(claim.payload):
                    # Forward the ciphertext envelope unchanged; the consumer decrypts it.
                    payload = claim.payload

                else:
                    # ``at_rest`` decrypts here; ``none`` passes plaintext through, and a legacy
                    # plaintext row on a sealing route passes only if its gate tolerates it.
                    # Decode then publish so the codec gets a model, not a raw dict.
                    # Decode/decrypt errors and refusals are poison — the row can't publish.
                    decrypted = await decrypt_outbox_payload(
                        cipher,
                        claim.payload,
                        tenant_id=claim.tenant_id,
                        event_id=claim.event_id,
                        accept=accept,
                    )
                    payload = outbox_spec.codec.decode_mapping(decrypted)

        except CoreException as decode_error:
            if decode_bound.expired():
                break

            if is_payload_cipher_missing(decode_error):
                # A deployment fault, not row poison: encrypted rows met a ``None``
                # keyring (no CryptoDepsModule wired). Marking failed here would
                # dead-letter the whole encrypted backlog at claim-batch rate. Abort
                # the pass instead — leave the rows to be reclaimed/redelivered — and
                # log loudly, mirroring what both consumer runners do for this code.
                logger.error(
                    "Outbox relay for %r hit an encrypted row with no keyring wired "
                    "(%s); aborting the pass and leaving rows for redelivery — wire a "
                    "CryptoDepsModule or disable encryption for this route.",
                    str(outbox_spec.name),
                    decode_error.code,
                )
                raise

            # Genuine poison (a decode error with the keyring present). Terminal path
            # stays per-row: rare, and error fidelity matters.
            await query.mark_failed([claim.id], error=str(decode_error))
            failed += 1

            if in_order:
                break  # the parking commits before a row behind it is published

            continue

        except Exception as e:
            if decode_bound.expired():
                break

            # Terminal path stays per-row: rare, and error fidelity matters.
            await query.mark_failed([claim.id], error=str(e))
            failed += 1

            if in_order:
                break  # the parking commits before a row behind it is published

            continue

        if stop_at is not None and loop.time() >= stop_at:
            break  # the decode outlasted the budget without being cut: leave the row

        # Bounded by the shorter of the publish timeout and what is left of the budget.
        started = loop.time()
        bound_at = started + publish_seconds if publish_seconds is not None else None

        if stop_at is not None:
            bound_at = stop_at if bound_at is None else min(bound_at, stop_at)

        bound = asyncio.timeout_at(bound_at)

        try:
            # Publish step: broker errors are transient — retry with backoff. Forward
            # under the claim's staging tenant so a tenant-aware destination routes to the
            # right tenant (no-op for a tenant-global destination).
            with _under_claim_tenant(ctx, claim.tenant_id):
                async with bound:
                    await publish_one(claim, payload)

        except Exception as e:
            attempts = claim.attempts + 1
            error = (
                f"publish timed out after {max(bound_at - started, 0.0):.3f}s"
                if bound_at is not None and bound.expired()
                else str(e)
            )

            if attempts >= max_attempts:
                await query.mark_failed([claim.id], error=error)
                failed += 1

                if not in_order:
                    continue

                # The one gap in-order relaying leaves. The pass ends here, so the parking
                # commits before any row behind it is published: a pass that published one
                # and then rolled back would put the parked row back behind it.
                logger.error(
                    "In-order outbox relay for %r parked event %s (ordering key %r) after "
                    "%d refused publishes (%s); later rows of the route go out without it "
                    "until it is requeued",
                    str(outbox_spec.name),
                    claim.event_id,
                    claim.ordering_key,
                    attempts,
                    error,
                )
                break

            if in_order:
                # A backoff would let the next pass relay the rows after it first: the row is
                # claimable again at once, and it and the rest of the batch wait for that pass.
                await query.mark_retry(
                    [claim.id], attempts=attempts, available_at=None, error=error
                )
                logger.warning(
                    "In-order outbox relay for %r stopped at a refused publish (%s); the row "
                    "and the rest of its batch wait for the next pass",
                    str(outbox_spec.name),
                    error,
                )
                retried += 1
                break

            ids, errors = retry_groups.setdefault(attempts, ([], []))
            ids.append(claim.id)
            errors.append(error)
            retried += 1
            continue

        publish_buffer.append(claim.id)

        if len(publish_buffer) >= _MARK_CHUNK:
            # A flush failure propagates: unmarked published rows stay
            # processing and are reclaimed/redelivered (at-least-once).
            await query.mark_published(publish_buffer)
            published += len(publish_buffer)
            publish_buffer = []

    if publish_buffer:
        await query.mark_published(publish_buffer)
        published += len(publish_buffer)

    for attempts, (ids, errors) in retry_groups.items():
        # One jittered slot per attempts group: rows in a group already
        # shared a claim batch, so sharing a retry slot is acceptable.
        delay = compute_retry_delay(
            attempts,
            retry_base_delay=retry_base_delay,
            retry_max_backoff=retry_max_backoff,
        )
        error = errors[0]
        differing = sum(1 for other in errors[1:] if other != error)

        if differing:
            error = f"{error} (+{differing} more)"

        # A delay, not an instant: the store counts it on the clock its claims compare.
        await query.mark_retry(ids, attempts=attempts, available_in=delay, error=error)

    return OutboxRelayResult(
        claimed=len(claims),
        published=published,
        failed=failed,
        retried=retried,
        reclaimed=reclaimed,
    )
