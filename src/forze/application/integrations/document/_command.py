"""Document command port methods."""

import asyncio
from collections.abc import Awaitable, Mapping, Sequence
from typing import Any, Final, Generic, Literal, TypeVar, overload
from uuid import UUID

from forze.application.contracts.document import (
    DocumentSpec,
    KeyedCreate,
    KeyedUpdate,
    UpsertItem,
)
from forze.application.contracts.document.specs import require_hold_in_transaction
from forze.application.contracts.domain import drain_domain_events
from forze.application.contracts.guarantees import GUARANTEE_UNSUPPORTED
from forze.application.contracts.querying import QueryFilterExpression
from forze.application.contracts.transaction import TransactionallyEnlistable
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict
from forze.domain.constants import ID_FIELD, REV_FIELD

from ..._logger import logger
from ._base import DocumentAdapterMixinBase, DocumentQueryDelegateMixin, as_uuid_pk, as_uuid_pks
from ._limits import check_page_limit
from ._types import C, D, R, U
from .cache import DocumentCache, defer_cache_fill

# ----------------------- #

_INVALIDATE_WAIT_SECONDS: Final[float] = 1.0
"""How long ``update`` waits for cache invalidation before leaving it running."""


def _log_invalidation(finished: asyncio.Task[None], document_name: str) -> None:
    if finished.cancelled():
        logger.error("Cache invalidation was cancelled for document '%s'", document_name)
        return

    error = finished.exception()

    if error is not None:
        logger.error("Cache invalidation failed for document '%s'", document_name, exc_info=error)


def _detach_invalidation(task: asyncio.Task[None], document_name: str) -> None:
    def _done(finished: asyncio.Task[None]) -> None:
        _log_invalidation(finished, document_name)

    task.add_done_callback(_done)


# ....................... #


_WriteResult = TypeVar("_WriteResult")


async def _write_with_invalidation(
    write: Awaitable[_WriteResult],
    *,
    cache: DocumentCache[Any],
    keys: Sequence[UUID],
    document_name: str,
    hard_delete: bool = False,
) -> _WriteResult:
    """Await *write* in the caller's task while invalidating *keys* concurrently.

    The write stays in the current task so a savepoint the caller owns accepts it and port
    interceptors/tracing observe the caller; invalidation runs as its own task, tracked by
    the cache for its read-side guard and shutdown drain, and is awaited for at most
    :data:`_INVALIDATE_WAIT_SECONDS` without ever being cancelled.
    """

    fill_sequence = getattr(cache, "fill_sequence", None)
    fill_since = fill_sequence() if hard_delete and fill_sequence is not None else None
    invalidate = asyncio.create_task(cache.invalidate_keys_now(*keys))
    track_eviction = getattr(cache, "track_eviction", None)

    if track_eviction is not None:
        track_eviction(invalidate)
    else:
        cache.track_invalidation(invalidate)

    write_failed = False

    try:
        result = await write
        return result

    except BaseException:
        write_failed = True
        raise

    finally:
        # Track from the start so shutdown cannot miss an eviction whose write is still
        # in flight; a failed write is demoted back to a generic invalidation (cancelled
        # at close) before this command returns.
        if write_failed:
            demote_eviction = getattr(cache, "demote_eviction", None)

            if demote_eviction is not None:
                demote_eviction(invalidate)

        try:
            if hard_delete and fill_since is not None and not write_failed:
                await _re_evict_after_commit(
                    cache,
                    keys,
                    fill_since=fill_since,
                    document_name=document_name,
                )

        finally:
            # Keep invalidation concurrent with the write, but bound the wait so a cancelled
            # or overrun deadline does not hold transaction locks; never cancel it, as a write
            # that still commits needs its keys cleared.
            try:
                await asyncio.wait({invalidate}, timeout=_INVALIDATE_WAIT_SECONDS)
            except asyncio.CancelledError:
                _detach_invalidation(invalidate, document_name)
                raise

            if invalidate.done():
                _log_invalidation(invalidate, document_name)
            else:
                logger.error(
                    "Cache invalidation for document '%s' still running after %.1fs; "
                    "leaving it to complete",
                    document_name,
                    _INVALIDATE_WAIT_SECONDS,
                )
                _detach_invalidation(invalidate, document_name)


async def _re_evict_after_commit(
    cache: DocumentCache[Any],
    keys: Sequence[UUID],
    *,
    fill_since: int,
    document_name: str,
) -> None:
    """Evict a hard delete's keys again after commit if a fill began in the meantime.

    A reader starting after the concurrent eviction and before the commit can still see the
    old row and fill it. Once the write commits, any fill queued since this delete began is
    superseded and the keys are evicted again; fills that already wrote are removed, and
    fills still writing re-check their ticket after the write and evict themselves.
    """

    async def _evict_if_fills_began() -> None:
        current_sequence = getattr(cache, "fill_sequence", None)

        if current_sequence is None or current_sequence() == fill_since:
            return

        task = asyncio.create_task(cache.invalidate_keys_now(*keys))
        track_eviction = getattr(cache, "track_eviction", None)

        if track_eviction is not None:
            track_eviction(task)
        else:
            cache.track_invalidation(task)

        try:
            await asyncio.wait({task}, timeout=_INVALIDATE_WAIT_SECONDS)
        except asyncio.CancelledError:
            _detach_invalidation(task, document_name)
            raise

        if task.done():
            _log_invalidation(task, document_name)
        else:
            logger.error(
                "Cache invalidation for document '%s' still running after %.1fs; "
                "leaving it to complete",
                document_name,
                _INVALIDATE_WAIT_SECONDS,
            )
            _detach_invalidation(task, document_name)

    await cache.after_commit_or_now(_evict_if_fills_began)


# ....................... #


def _require_distinct_ids(ids: Sequence[UUID]) -> None:
    """Reject duplicate ids within a bulk ensure/upsert batch."""

    if len(set(ids)) != len(ids):
        raise exc.precondition(
            "ensure_many and upsert_many require distinct id values in the batch"
        )


def _require_set_based(
    spec: DocumentSpec[Any, Any, Any, Any],
    items: Sequence[UpsertItem[Any, Any]],
    *,
    return_new: bool,
) -> None:
    """Refuse a set-based ``upsert_many`` that asks for rows back or whose spec needs the
    domain path for the updates *items* write."""

    if return_new:
        raise exc.precondition(
            "A set-based upsert_many reads nothing back; pass return_new=False.",
            code="set_based_upsert_unsupported",
        )

    spec.require_set_based_upsert({type(it.update) for it in items} or None)


# ....................... #


class DocumentCommandMixin(
    DocumentQueryDelegateMixin[R],
    DocumentAdapterMixinBase[R, D, C, U],
    Generic[R, D, C, U],
):
    """Command operations mixin for :class:`~.adapter.DocumentAdapter`.

    Composed with :class:`~._query.DocumentQueryMixin` on
    :class:`~.adapter.DocumentAdapter` (query mixin first in the MRO) so
    :meth:`project_many` is available to :meth:`update_matching_strict`.
    """

    @overload
    async def create(
        self, payload: C, *, id: UUID | None = None, return_new: Literal[True] = True
    ) -> R: ...

    @overload
    async def create(
        self, payload: C, *, id: UUID | None = None, return_new: Literal[False]
    ) -> None: ...

    async def create(
        self, payload: C, *, id: UUID | None = None, return_new: bool = True
    ) -> R | None:
        """Create a new document and populate the cache.

        :param payload: Creation payload (domain fields only).
        :param id: Optional caller-chosen primary key; server-generated when omitted.
        :returns: The created document as the read model.
        """

        w = self._require_write()

        domain = await w.create(payload, id=None if id is None else as_uuid_pk(id))
        await self.document_cache.invalidate_keys_now(domain.id)
        return await self._finalize_single_write(domain, return_new=return_new)

    # ....................... #

    @overload
    async def create_many(
        self,
        payloads: Sequence[C],
        *,
        return_new: Literal[True] = True,
    ) -> Sequence[R]: ...

    @overload
    async def create_many(
        self,
        payloads: Sequence[C],
        *,
        return_new: Literal[False],
    ) -> None: ...

    async def create_many(
        self,
        payloads: Sequence[C],
        *,
        return_new: bool = True,
    ) -> Sequence[R] | None:
        """Bulk-create documents and populate the cache.

        :param payloads: Creation payloads (server-assigned ids).
        """

        w = self._require_write()

        if not payloads:
            if not return_new:
                return None

            return []

        domains = await w.create_many(payloads, batch_size=self.eff_batch_size)
        pks_new = [x.id for x in domains]
        await self.document_cache.invalidate_keys_now(*pks_new)
        return await self._finalize_bulk_write(domains, return_new=return_new)

    # ....................... #

    @overload
    async def ensure(
        self,
        id: UUID,
        payload: C,
        *,
        return_new: Literal[True] = True,
    ) -> R: ...

    @overload
    async def ensure(
        self,
        id: UUID,
        payload: C,
        *,
        return_new: Literal[False],
    ) -> None: ...

    async def ensure(self, id: UUID, payload: C, *, return_new: bool = True) -> R | None:
        w = self._require_write()

        domain = await w.ensure(as_uuid_pk(id), payload)
        await self.document_cache.invalidate_keys_now(domain.id)
        return await self._finalize_single_write(domain, return_new=return_new)

    # ....................... #

    @overload
    async def ensure_many(
        self,
        items: Sequence[KeyedCreate[C]],
        *,
        return_new: Literal[True] = True,
    ) -> Sequence[R]: ...

    @overload
    async def ensure_many(
        self,
        items: Sequence[KeyedCreate[C]],
        *,
        return_new: Literal[False],
    ) -> None: ...

    async def ensure_many(
        self,
        items: Sequence[KeyedCreate[C]],
        *,
        return_new: bool = True,
    ) -> Sequence[R] | None:
        w = self._require_write()

        if not items:
            if not return_new:
                return None

            return []

        ids = as_uuid_pks(it.id for it in items)
        _require_distinct_ids(ids)
        payloads = [it.payload for it in items]

        domains = await w.ensure_many(ids, payloads, batch_size=self.eff_batch_size)
        pks = [x.id for x in domains]
        await self.document_cache.invalidate_keys_now(*pks)
        return await self._finalize_bulk_write(domains, return_new=return_new)

    # ....................... #

    @overload
    async def upsert(
        self,
        id: UUID,
        create: C,
        update: U,
        *,
        return_new: Literal[True] = True,
    ) -> R: ...

    @overload
    async def upsert(
        self,
        id: UUID,
        create: C,
        update: U,
        *,
        return_new: Literal[False],
    ) -> None: ...

    async def upsert(
        self,
        id: UUID,
        create: C,
        update: U,
        *,
        return_new: bool = True,
    ) -> R | None:
        w = self._require_write()

        domain = await w.upsert(as_uuid_pk(id), create, update)
        await self.document_cache.invalidate_keys_now(domain.id)
        return await self._finalize_single_write(domain, return_new=return_new)

    # ....................... #

    @overload
    async def upsert_many(
        self,
        items: Sequence[UpsertItem[C, U]],
        *,
        return_new: Literal[True] = True,
        set_based: Literal[False] = False,
    ) -> Sequence[R]: ...

    @overload
    async def upsert_many(
        self,
        items: Sequence[UpsertItem[C, U]],
        *,
        return_new: Literal[False],
        set_based: bool = False,
    ) -> None: ...

    async def upsert_many(
        self,
        items: Sequence[UpsertItem[C, U]],
        *,
        return_new: bool = True,
        set_based: bool = False,
    ) -> Sequence[R] | None:
        w = self._require_write()

        if set_based:
            _require_set_based(self.spec, items, return_new=return_new)

        if not items:
            if not return_new:
                return None
            return []

        ids = as_uuid_pks(it.id for it in items)
        _require_distinct_ids(ids)
        creates = [it.create for it in items]
        updates = [it.update for it in items]

        # A gateway with a set-based statement writes without reading back; any other takes
        # its usual path, which writes the same rows for a spec that allows set-based.
        write_set_based = getattr(w, "upsert_many_set_based", None) if set_based else None

        if write_set_based is not None:
            await write_set_based(
                ids,
                creates,
                updates,
                batch_size=self.eff_batch_size,
                set_based_batch_size=self.set_based_batch_size,
            )
            await self.document_cache.invalidate_keys_now(*ids)
            return None

        domains = await w.upsert_many(ids, creates, updates, batch_size=self.eff_batch_size)
        pks = [x.id for x in domains]
        await self.document_cache.invalidate_keys_now(*pks)
        return await self._finalize_bulk_write(domains, return_new=return_new)

    # ....................... #

    @overload
    async def update(
        self,
        pk: UUID,
        rev: int,
        dto: U,
        *,
        return_new: Literal[True] = True,
        return_diff: Literal[False] = False,
        merge: bool = True,
    ) -> R: ...

    @overload
    async def update(
        self,
        pk: UUID,
        rev: int,
        dto: U,
        *,
        return_new: Literal[True] = True,
        return_diff: Literal[True],
        merge: bool = True,
    ) -> tuple[R, JsonDict]: ...

    @overload
    async def update(
        self,
        pk: UUID,
        rev: int,
        dto: U,
        *,
        return_new: Literal[False],
        return_diff: Literal[False] = False,
        merge: bool = True,
    ) -> None: ...

    @overload
    async def update(
        self,
        pk: UUID,
        rev: int,
        dto: U,
        *,
        return_new: Literal[False],
        return_diff: Literal[True],
        merge: bool = True,
    ) -> JsonDict: ...

    async def update(
        self,
        pk: UUID,
        rev: int,
        dto: U,
        *,
        return_new: bool = True,
        return_diff: bool = False,
        merge: bool = True,
    ) -> R | JsonDict | tuple[R, JsonDict] | None:
        """Update a document and refresh the cache.

        :param pk: Document primary key.
        :param dto: Update payload.
        :param rev: Expected revision for historical consistency validation.
        :param merge: Whether a stale *rev* is merged through history; when ``False``, any
            revision but the stored one is refused (``revision_mismatch``).
        """

        w = self._require_write()
        pk = as_uuid_pk(pk)

        # The flag goes only where it is asked for, so a gateway that predates it still serves
        # every other call, and refuses a strict one rather than merging it.
        write = w.update(pk, dto, rev=rev) if merge else w.update(pk, dto, rev=rev, merge=False)

        domain, diff = await _write_with_invalidation(
            write,
            cache=self.document_cache,
            keys=(pk,),
            document_name=self.spec.name,
        )

        await drain_domain_events(
            [domain],
            dispatcher_provider=lambda: self.dispatcher_provider(),
            document_name=self.spec.name,
        )

        if not return_new:
            if return_diff:
                return diff

            return None

        res = await self._to_read(domain, pk=pk)
        await defer_cache_fill(
            self.document_cache,
            (pk,),
            lambda _kept: self.document_cache.set_one(res),
        )

        if return_diff:
            return res, diff

        return res

    # ....................... #

    @overload
    async def update_many(
        self,
        updates: Sequence[KeyedUpdate[U]],
        *,
        return_new: Literal[True] = True,
        return_diff: Literal[False] = False,
        merge: bool = True,
    ) -> Sequence[R]: ...

    @overload
    async def update_many(
        self,
        updates: Sequence[KeyedUpdate[U]],
        *,
        return_new: Literal[True] = True,
        return_diff: Literal[True],
        merge: bool = True,
    ) -> Sequence[tuple[R, JsonDict]]: ...

    @overload
    async def update_many(
        self,
        updates: Sequence[KeyedUpdate[U]],
        *,
        return_new: Literal[False],
        return_diff: Literal[False] = False,
        merge: bool = True,
    ) -> None: ...

    @overload
    async def update_many(
        self,
        updates: Sequence[KeyedUpdate[U]],
        *,
        return_new: Literal[False],
        return_diff: Literal[True],
        merge: bool = True,
    ) -> Sequence[JsonDict]: ...

    async def update_many(
        self,
        updates: Sequence[KeyedUpdate[U]],
        *,
        return_new: bool = True,
        return_diff: bool = False,
        merge: bool = True,
    ) -> Sequence[R] | Sequence[JsonDict] | Sequence[tuple[R, JsonDict]] | None:
        """Bulk-update documents and refresh the cache.

        :param updates: One :class:`KeyedUpdate` per document (id, expected rev, patch);
            ids must be unique.
        :param merge: As for :meth:`update`, for every row.
        """

        w = self._require_write()

        if not updates:
            logger.debug(
                "Empty list of updates, skipping update for '%s'",
                self.spec.name,
            )

            if not return_new:
                return [] if return_diff else None

            return []

        pks = as_uuid_pks(u.id for u in updates)

        if len(set(pks)) != len(pks):
            raise exc.precondition("update_many requires distinct id values in the batch")

        revs = [u.rev for u in updates]
        dtos = [u.dto for u in updates]

        write = (
            w.update_many(pks, dtos, revs=revs, batch_size=self.eff_batch_size)
            if merge
            else w.update_many(pks, dtos, revs=revs, merge=False, batch_size=self.eff_batch_size)
        )

        domains, diffs = await _write_with_invalidation(
            write,
            cache=self.document_cache,
            keys=pks,
            document_name=self.spec.name,
        )

        await drain_domain_events(
            domains,
            dispatcher_provider=lambda: self.dispatcher_provider(),
            document_name=self.spec.name,
        )

        if not return_new:
            if return_diff:
                return diffs

            return None

        res = await self._to_read_many(domains, pks=pks)
        await defer_cache_fill(
            self.document_cache,
            pks,
            lambda kept: self.document_cache.set_many([res[i] for i in kept]),
        )

        if return_diff:
            return list(zip(res, diffs, strict=True))

        return res

    # ....................... #

    @overload
    async def update_matching(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        dto: U,
        *,
        return_new: Literal[True] = True,
    ) -> Sequence[R]: ...

    @overload
    async def update_matching(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        dto: U,
        *,
        return_new: Literal[False],
    ) -> int: ...

    async def update_matching(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        dto: U,
        *,
        return_new: bool = True,
    ) -> Sequence[R] | int:
        w = self._require_write()

        logger.debug("update_matching (fast) on '%s'", self.spec.name)

        count, domains = await w.update_matching(
            filters,
            dto,
            batch_size=self.eff_batch_size,
        )
        pks = [d.id for d in domains]

        if pks:
            await self.document_cache.invalidate_keys_now(*pks)

        if not return_new:
            return count

        res = await self._finalize_bulk_write(domains, return_new=True)

        if res is None:
            raise exc.internal("Failed to finalize bulk write")

        return res

    # ....................... #

    @overload
    async def update_matching_strict(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        dto: U,
        *,
        return_new: Literal[True] = True,
        chunk_size: int | None = ...,
    ) -> Sequence[R]: ...

    @overload
    async def update_matching_strict(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        dto: U,
        *,
        return_new: Literal[False],
        chunk_size: int | None = ...,
    ) -> int: ...

    async def update_matching_strict(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        dto: U,
        *,
        return_new: bool = True,
        chunk_size: int | None = None,
    ) -> Sequence[R] | int:
        self._require_write()

        eff_chunk = self.eff_batch_size if chunk_size is None else chunk_size

        if eff_chunk < 1:
            raise exc.precondition("chunk_size must be positive")

        logger.debug(
            "update_matching_strict on '%s' (chunk=%s)",
            self.spec.name,
            eff_chunk,
        )

        n_total = 0
        out: list[R] = []
        last_id: UUID | None = None
        page_num = 0

        while True:
            check_page_limit(
                pages=page_num,
                max_pages=self.max_chunked_command_pages,
                label="update_matching_strict",
            )

            chunk_filter: QueryFilterExpression = (  # type: ignore[valid-type]
                filters
                if last_id is None
                else {
                    "$and": [
                        filters,
                        {"$values": {ID_FIELD: {"$gt": last_id}}},
                    ]
                }
            )

            page = (
                await self.project_many(
                    [ID_FIELD, REV_FIELD],
                    filters=chunk_filter,
                    pagination={"limit": eff_chunk},
                    sorts={ID_FIELD: "asc"},
                )
            ).hits

            if not page:
                break

            page_ids = [UUID(str(r[ID_FIELD])) for r in page]
            page_revs = [int(r[REV_FIELD]) for r in page]

            updates = [
                KeyedUpdate(id=pk, rev=rev, dto=dto)
                for pk, rev in zip(page_ids, page_revs, strict=True)
            ]

            if return_new:
                got = await self.update_many(
                    updates,
                    return_new=True,
                )

                out.extend(got)

            else:
                await self.update_many(updates, return_new=False)

            n_total += len(page)
            last_id = page_ids[-1]

            if len(page) < eff_chunk:
                break

            page_num += 1

        if return_new:
            return out

        return n_total

    # ....................... #

    @overload
    async def touch(
        self, pk: UUID, *, rev: int | None = None, return_new: Literal[True] = True
    ) -> R: ...

    @overload
    async def touch(
        self, pk: UUID, *, rev: int | None = None, return_new: Literal[False]
    ) -> None: ...

    async def touch(self, pk: UUID, *, rev: int | None = None, return_new: bool = True) -> R | None:
        """Touch a document (bump revision) and refresh the cache.

        :param pk: Document primary key.
        :param rev: When given, touch only a document still at this revision; any other is
            refused (``revision_mismatch``).
        """

        w = self._require_write()
        pk = as_uuid_pk(pk)

        write = w.touch(pk) if rev is None else w.touch(pk, rev=rev)
        domain = await _write_with_invalidation(
            write,
            cache=self.document_cache,
            keys=(pk,),
            document_name=self.spec.name,
        )

        return await self._finalize_single_write(domain, return_new=return_new, pk=pk)

    # ....................... #

    @overload
    async def touch_many(
        self,
        pks: Sequence[UUID],
        *,
        revs: Sequence[int] | None = None,
        return_new: Literal[True] = True,
    ) -> Sequence[R]: ...

    @overload
    async def touch_many(
        self,
        pks: Sequence[UUID],
        *,
        revs: Sequence[int] | None = None,
        return_new: Literal[False],
    ) -> None: ...

    async def touch_many(
        self,
        pks: Sequence[UUID],
        *,
        revs: Sequence[int] | None = None,
        return_new: bool = True,
    ) -> Sequence[R] | None:
        """Touch multiple documents and refresh the cache.

        :param pks: Document primary keys.
        :param revs: When given, the revision each document must still be at, by position.
        """

        w = self._require_write()

        if revs is not None and len(revs) != len(pks):
            raise exc.precondition("touch_many requires one revision per id")

        if not pks:
            if not return_new:
                return None

            return []

        pks = as_uuid_pks(pks)
        write = (
            w.touch_many(pks, batch_size=self.eff_batch_size)
            if revs is None
            else w.touch_many(pks, revs=revs, batch_size=self.eff_batch_size)
        )
        domains = await _write_with_invalidation(
            write,
            cache=self.document_cache,
            keys=pks,
            document_name=self.spec.name,
        )

        return await self._finalize_bulk_write(domains, return_new=return_new)

    # ....................... #

    async def hold(self, *owners: Mapping[str, Any]) -> None:
        """Hold the write lock of each of *owners* until the transaction ends.

        :raises CoreException: ``precondition`` (``storage_guarantee_unsupported``) when the
            store serializes no writes; ``precondition`` (``document_hold_outside_transaction``)
            unless this port reports its writes enlisted in an open transaction; otherwise as
            the store's own ``hold``.
        """

        # A store without the method keeps no write lock, and its wiring already refuses a
        # spec declaring SerializedBy: there is nothing to hold.
        hold = getattr(self._require_write(), "hold", None)

        if hold is None:
            raise exc.precondition(
                f"The store behind {self.spec.name!r} serializes no writes, so it has no write "
                "lock to hold.",
                code=GUARANTEE_UNSUPPORTED,
            )

        # Here as well as in the store, so a store that forgets the check is still refused; a
        # port that cannot say whether it is in a transaction is refused too.
        require_hold_in_transaction(
            isinstance(self, TransactionallyEnlistable) and self.is_transactionally_enlisted()
        )
        await hold(*owners)

    # ....................... #

    async def kill(self, pk: UUID) -> None:
        """Hard-delete a document and evict it from the cache.

        :param pk: Document primary key.
        :raises CoreException: ``hard_delete_forbidden`` when the spec declares
            ``hard_delete=False``.
        """

        self.spec.require_hard_delete()
        w = self._require_write()
        pk = as_uuid_pk(pk)

        await _write_with_invalidation(
            w.kill(pk),
            cache=self.document_cache,
            keys=(pk,),
            document_name=self.spec.name,
            hard_delete=True,
        )

    # ....................... #

    async def kill_many(self, pks: Sequence[UUID]) -> None:
        """Hard-delete multiple documents and evict them from the cache.

        :param pks: Document primary keys.
        :raises CoreException: ``hard_delete_forbidden`` when the spec declares
            ``hard_delete=False``.
        """

        self.spec.require_hard_delete()
        w = self._require_write()

        if not pks:
            return

        pks = as_uuid_pks(pks)
        await _write_with_invalidation(
            w.kill_many(pks, batch_size=self.eff_batch_size),
            cache=self.document_cache,
            keys=pks,
            document_name=self.spec.name,
            hard_delete=True,
        )
