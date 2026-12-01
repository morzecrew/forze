"""Outbox command and query port protocols."""

import inspect
from collections.abc import Awaitable, Sequence
from contextlib import AbstractAsyncContextManager, nullcontext
from datetime import datetime, timedelta
from typing import Any, Protocol, cast, runtime_checkable
from uuid import UUID

from pydantic import BaseModel

from forze.base.exceptions import exc

from ..deps.keys import implements
from .specs import OutboxSpec
from .value_objects import IntegrationEvent, OutboxClaim, OutboxPassBudget, StagedOutboxEntry

# ----------------------- #


@runtime_checkable
class OutboxRowPersistPort(Protocol):
    """Narrow store surface used when wiring flush into staging."""

    def persist_rows(self, rows: Sequence[StagedOutboxEntry]) -> Awaitable[int]:
        """Insert staged rows; return count of new rows."""
        ...


# ....................... #


@runtime_checkable
class OutboxCommandPort[M: BaseModel](Protocol):
    """Stage integration events and flush them durably (typically in the active transaction)."""

    spec: OutboxSpec[M]
    """Outbox specification for this port instance."""

    def stage(
        self,
        event_type: str,
        payload: M,
        *,
        event_id: UUID | None = None,
        occurred_at: datetime | None = None,
        ordering_key: str | None = None,
    ) -> Awaitable[None]:
        """Buffer an integration event for a later :meth:`flush`.

        *ordering_key* partitions delivery on capable transports (SQS FIFO
        ``MessageGroupId``, stream partition key): same-key events relay in
        ``created_at`` order on the happy path. It does **not** guarantee
        ordering — a retrying/failed row never stalls later rows of its key.
        """
        ...  # pragma: no cover

    def stage_many(
        self,
        events: Sequence[tuple[str, M]],
        *,
        event_ids: Sequence[UUID] | None = None,
    ) -> Awaitable[None]:
        """Buffer multiple integration events for a later :meth:`flush`."""
        ...  # pragma: no cover

    def stage_event(self, event: IntegrationEvent[M]) -> Awaitable[None]:
        """Buffer a fully built :class:`~.IntegrationEvent`."""
        ...  # pragma: no cover

    def flush(self) -> Awaitable[int]:
        """Persist buffered events and return the number of new rows inserted."""
        ...  # pragma: no cover


# ....................... #


@runtime_checkable
class OutboxQueryPort(Protocol):
    """Claim and update staged outbox rows for relay workers.

    Delivery through the outbox is **at-least-once**, and ordering is **not**
    preserved across failures and retries: a row rescheduled with
    :meth:`mark_retry` (or parked with :meth:`mark_failed`) does not stall
    later rows of the same route or aggregate — deliberately, so one poison
    row never head-of-line blocks its key. ``claim_pending`` returns rows in
    ``created_at`` order, which preserves same-``ordering_key`` order on the
    happy path. Consumers must dedup on ``event_id`` and tolerate both
    redelivery and reordering.
    """

    spec: OutboxSpec[Any]
    """Outbox specification for this port instance."""

    def claim_pending(
        self,
        *,
        limit: int | None = None,
    ) -> Awaitable[Sequence[OutboxClaim]]:
        """Claim a batch of pending rows for relay.

        Rows scheduled for a future retry (``available_at`` in the future) are
        invisible to claims; rows with a ``NULL`` ``available_at`` are always
        eligible.
        """
        ...  # pragma: no cover

    def mark_published(self, ids: Sequence[UUID]) -> Awaitable[int]:
        """Mark claimed rows as published; returns rows updated.

        A store may delete them instead, when it keeps no published history.
        """
        ...  # pragma: no cover

    def mark_failed(
        self,
        ids: Sequence[UUID],
        *,
        error: str | None = None,
    ) -> Awaitable[int]:
        """Mark rows as terminally failed; returns rows updated.

        Failed rows stay parked until an operator calls :meth:`requeue_failed`.
        For transient publish errors prefer :meth:`mark_retry`.
        """
        ...  # pragma: no cover

    def mark_retry(
        self,
        ids: Sequence[UUID],
        *,
        attempts: int,
        available_at: datetime | None = None,
        available_in: timedelta | None = None,
        error: str | None = None,
    ) -> Awaitable[int]:
        """Reschedule claimed rows for a future retry; returns rows updated.

        Returns claimed rows to ``pending`` with the durable retry counter set
        to *attempts* and the row invisible to :meth:`claim_pending` until
        *available_at*, or for *available_in* on the store's own clock where it
        has one. Given neither, they are claimable at once; never give both (see
        :func:`check_retry_due`).
        """
        ...  # pragma: no cover

    def reclaim_stale_processing(
        self,
        *,
        older_than: datetime | None = None,
        stale_after: timedelta | None = None,
    ) -> Awaitable[int]:
        """Reset stuck processing rows to pending; returns rows updated.

        Given *stale_after*, a row is stuck once it was claimed longer ago than that, on the
        store's own clock where it has one, so relays on hosts whose clocks disagree still
        agree on which claims are stale. Given *older_than*, it is stuck when it was claimed
        before that instant. Pass exactly one (see :func:`reclaim_bound`).
        """
        ...  # pragma: no cover

    def requeue_failed(self, ids: Sequence[UUID]) -> Awaitable[int]:
        """Reset failed rows to pending for manual or automated re-drive.

        Resets the retry counter (``attempts``) to ``0`` and clears any retry
        schedule — operator intent is a fresh start.
        """
        ...  # pragma: no cover


# ....................... #


def reclaim_bound(
    *, older_than: datetime | None, stale_after: timedelta | None
) -> datetime | timedelta:
    """The one bound a :meth:`OutboxQueryPort.reclaim_stale_processing` call was given.

    :param older_than: The instant before which a claim is stale.
    :param stale_after: How long ago a claim must have been made to be stale.
    :returns: *older_than* or *stale_after*, whichever was given.
    :raises CoreException: ``precondition`` (``outbox_reclaim_bound``) when given neither
        or both, or a *stale_after* that is not positive.
    """

    if older_than is not None and stale_after is None:
        return older_than

    if stale_after is not None and older_than is None:
        # A zero or negative window would take every live claim.
        if stale_after <= timedelta(0):
            raise exc.precondition(
                "Reclaim stale outbox claims after a positive stale_after",
                code="outbox_reclaim_bound",
            )

        return stale_after

    raise exc.precondition(
        "Reclaim stale outbox claims by exactly one of older_than and stale_after",
        code="outbox_reclaim_bound",
    )


def check_retry_due(*, available_at: datetime | None, available_in: timedelta | None) -> None:
    """Refuse a :meth:`OutboxQueryPort.mark_retry` due time that cannot be honoured as asked.

    :param available_at: The instant the rows are claimable again.
    :param available_in: How long they wait, on the store's clock.
    :raises CoreException: ``validation`` when given both, or a negative *available_in*.
    """

    if available_at is not None and available_in is not None:
        raise exc.validation(
            "Outbox rows are retried at available_at or after available_in, not both."
        )

    if available_in is not None and available_in < timedelta(0):
        raise exc.validation("An outbox retry's available_in must not be negative.")


# ....................... #


@runtime_checkable
class TransactionalOutboxPasses(Protocol):
    """Opt-in extension for an outbox query port that can run a relay pass in one transaction.

    Kept off :class:`OutboxQueryPort`, so a store written against that port's surface still
    satisfies it: a port without this extension relays as one whose claims and marks each
    commit on their own. Detect it with :func:`~forze.application.contracts.deps.implements`,
    or enter :func:`outbox_pass_scope`, which does.
    """

    @property
    def transactional_passes(self) -> bool:
        """Whether :meth:`pass_scope` runs a relay pass in one transaction.

        When ``True``, a pass that fails rolls back: every row it claimed is claimable again
        at once, including rows it already published, so a caller retrying in a loop must
        back off rather than start the next pass straight away.
        """
        ...  # pragma: no cover

    def pass_scope(
        self, *, in_order: bool = False
    ) -> AbstractAsyncContextManager[OutboxPassBudget | None]:
        """Scope one relay pass: its claim, publishes and marks.

        A store whose claim only locks its rows runs the pass in a transaction here and yields
        the :class:`~.OutboxPassBudget` that bounds it; otherwise the scope does nothing.

        With *in_order*, the pass also holds its route until it ends: another in-order pass of
        the route waits for it to commit or roll back before it claims, so it never claims
        past rows this one still holds. A store with no in-order passes need not accept the
        argument; :func:`outbox_pass_scope` passes it only when it is set.
        """
        ...  # pragma: no cover


# ....................... #


def _takes_in_order(scope: object) -> bool:
    """Whether a ``pass_scope`` accepts ``in_order=``: by keyword, or through ``**kwargs``."""

    try:
        parameters = inspect.signature(scope).parameters.values()  # type: ignore[arg-type]

    except (TypeError, ValueError):  # no signature to read: let the call decide
        return True

    keyword = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)

    return any(
        p.kind is p.VAR_KEYWORD or (p.name == "in_order" and p.kind in keyword) for p in parameters
    )


# ....................... #


def require_in_order_passes(port: object) -> None:
    """Refuse *port* for in-order relaying unless it runs each pass in one transaction.

    :raises CoreException: ``configuration`` (``outbox_in_order_unsupported``) for a port
        whose passes do not run in one transaction: its claims commit, so a relay that dies
        leaves rows claimed that are relayed after newer ones. Also for one whose
        ``pass_scope`` takes no ``in_order``, which therefore holds no route.
    """

    passes = cast(TransactionalOutboxPasses, port)

    if (
        not implements(port, TransactionalOutboxPasses)
        or passes.transactional_passes is not True
        or not _takes_in_order(passes.pass_scope)
    ):
        raise exc.configuration(
            "An in-order outbox relay needs a store that runs each pass in one "
            "transaction and holds its route for the pass, such as Postgres with "
            "storage='consume'",
            code="outbox_in_order_unsupported",
        )


# ....................... #


def outbox_pass_scope(
    port: object, *, in_order: bool = False
) -> AbstractAsyncContextManager[OutboxPassBudget | None]:
    """*port*'s pass scope when its backend implements :class:`TransactionalOutboxPasses`.

    Any other port gets a scope that does nothing and yields ``None``. The scope is taken
    from *port* itself, so the wrappers resolution put around it still apply.

    :raises CoreException: ``configuration`` (``outbox_in_order_unsupported``) for an
        *in_order* pass on a port :func:`require_in_order_passes` refuses.
    """

    passes = cast(TransactionalOutboxPasses, port)

    if in_order:
        require_in_order_passes(port)

        return passes.pass_scope(in_order=True)

    if implements(port, TransactionalOutboxPasses):
        return passes.pass_scope()

    return nullcontext(None)
