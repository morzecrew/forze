"""Firestore gateway for read operations."""

from forze_firestore._compat import require_firestore

require_firestore()

# ....................... #

from collections.abc import AsyncGenerator, Sequence
from typing import (
    Any,
    ClassVar,
    Literal,
    Never,
    TypeVar,
    final,
    overload,
)
from uuid import UUID

import attrs
from pydantic import BaseModel

from forze.application.contracts.document.value_objects import (
    RowLockMode,
    row_lock_requires_transaction,
)
from forze.application.contracts.querying import (
    AggregatesExpression,
    CursorPaginationExpression,
    QueryExpr,
    QueryFilterExpression,
    QuerySortExpression,
    decode_keyset_v1,
    normalize_sorts_for_keyset,
    resolved_cursor_limit,
)
from forze.application.integrations.crypto.census import decode_cursor_page
from forze.application.integrations.persistence import (
    ReadValidationCodecMixin,
    document_cursor_binding,
    log_non_postgres_lock_degrade,
)
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict
from forze.domain.constants import ID_FIELD

from .base import FirestoreGateway

# ----------------------- #

T = TypeVar("T", bound=BaseModel)
M = TypeVar("M", bound=BaseModel)

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class FirestoreReadGateway[M: BaseModel](
    ReadValidationCodecMixin[M],
    FirestoreGateway[M],
):
    """Read-only Firestore gateway."""

    cursor_sorts_by_id_only: ClassVar[bool] = True
    """A cursor here seeks on ``id`` alone; a read without a limit sorted otherwise runs as one
    query through :meth:`find_many_unbounded`, since Firestore refuses offsets."""

    read_validation: Literal["strict", "trusted"] = attrs.field(
        default="strict",
        kw_only=True,
    )

    def _effective_find_limit(self, limit: int | None) -> int | None:
        """Apply :attr:`~forze_firestore.kernel.gateways.base.FirestoreGateway.find_many_implicit_limit` when *limit* is omitted."""

        if limit is not None:
            return limit

        return self.find_many_implicit_limit

    # ....................... #

    async def get(self, pk: UUID, *, for_update: RowLockMode = False) -> M:
        # One answer from the tenant provider, asked before any read, routes the read and
        # accepts the row: a static collection, once resolved, no longer asks for it.
        tenant_id = self._tenant_id_for_resolve()

        if row_lock_requires_transaction(for_update):
            log_non_postgres_lock_degrade(for_update, backend="firestore")
            self.client.require_transaction()

        raw = await self.client.get_document(
            await self.coll_for(tenant_id),
            self._storage_pk(pk),
        )

        # Firestore cannot combine a by-id fetch with a query filter, so the
        # tenant scope is enforced on the fetched row: a document owned by
        # another tenant reads as not-found, matching the filtered read paths.
        if raw is None or not self._row_matches_tenant(raw, tenant_id):
            raise exc.not_found(f"Record not found: {pk}")

        data = self._from_storage_doc(raw)

        return await self._adecode_row(data)

    # ....................... #

    async def get_many(self, pks: Sequence[UUID]) -> list[M]:
        if not pks:
            return []

        # One answer from the tenant provider, asked before any read, routes the read and
        # accepts the row: a static collection, once resolved, no longer asks for it.
        tenant_id = self._tenant_id_for_resolve()

        # By document name, as `get` reads one: a query on the body's `id` field misses a
        # document written without it. The tenant scope is checked on each fetched row, as
        # `get` checks it, so another tenant's document reads as missing.
        found = await self.client.get_documents(
            await self.coll_for(tenant_id), [self._storage_pk(pk) for pk in pks]
        )
        by_pk = {
            name: self._from_storage_doc(raw)
            for name, raw in found.items()
            if self._row_matches_tenant(raw, tenant_id)
        }

        missing = [pk for pk in pks if self._storage_pk(pk) not in by_pk]

        if missing:
            raise exc.not_found(f"Some records not found: {missing}")

        ordered = [by_pk[self._storage_pk(pk)] for pk in pks]

        return await self._adecode_rows(ordered)

    # ....................... #

    @overload
    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = ...,
        return_model: None = ...,
        return_fields: None = ...,
    ) -> M | None:
        """Find one document matching filters as the gateway model."""

    @overload
    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = ...,
        return_model: type[T],
        return_fields: None = ...,
    ) -> T | None:
        """Find one document matching filters validated against *return_model*."""

    @overload
    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = ...,
        return_model: None = ...,
        return_fields: Sequence[str],
    ) -> JsonDict | None:
        """Find one document matching filters projected to *return_fields*."""

    @overload
    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = ...,
        return_model: type[T],
        return_fields: Sequence[str],
    ) -> Never:
        """Invalid combination; specifying both *return_model* and *return_fields* is unsupported."""

    async def find(
        self,
        filters: QueryFilterExpression,  # type: ignore[valid-type]
        *,
        for_update: RowLockMode = False,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
    ) -> M | T | JsonDict | None:
        if row_lock_requires_transaction(for_update):
            log_non_postgres_lock_degrade(for_update, backend="firestore")
            self.client.require_transaction()

        flt = self.render_filters(filters)
        rows = await self.client.query_stream(await self.coll(), filters=flt, limit=1)

        if not rows:
            return None

        data = self._from_storage_doc(rows[0])

        if return_model is not None:
            return await self._adecode_row(data, model=return_model)

        if return_fields is not None:
            [decrypted] = await self._adecrypt_projection_rows((data,))
            return self.return_subset(decrypted, return_fields)

        return await self._adecode_row(data)

    # ....................... #

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: AggregatesExpression,
        return_model: None = ...,
        return_fields: None = ...,
        parsed: QueryExpr | None = ...,
    ) -> list[JsonDict]:
        """Find aggregate rows as JSON mappings."""

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: AggregatesExpression,
        return_model: type[T],
        return_fields: None = ...,
        parsed: QueryExpr | None = ...,
    ) -> list[T]:
        """Find aggregate rows validated against *return_model*."""

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: None = ...,
        return_model: None = ...,
        return_fields: None = ...,
        parsed: QueryExpr | None = ...,
    ) -> list[M]:
        """Find documents as the gateway model."""

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: None = ...,
        return_model: type[T],
        return_fields: None = ...,
        parsed: QueryExpr | None = ...,
    ) -> list[T]:
        """Find documents validated against *return_model*."""

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: None = ...,
        return_model: None = ...,
        return_fields: Sequence[str],
        parsed: QueryExpr | None = ...,
    ) -> list[JsonDict]:
        """Find documents projected to *return_fields*."""

    @overload
    async def find_many(
        self,
        filters: QueryFilterExpression | None = ...,  # type: ignore[valid-type]
        limit: int | None = ...,
        offset: int | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        aggregates: None = ...,
        return_model: type[T],
        return_fields: Sequence[str],
        parsed: QueryExpr | None = ...,
    ) -> Never:
        """Invalid combination; specifying both *return_model* and *return_fields* is unsupported."""

    async def find_many(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        limit: int | None = None,
        offset: int | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        aggregates: AggregatesExpression | None = None,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
        parsed: QueryExpr | None = None,
    ) -> list[M] | list[T] | list[JsonDict]:
        if aggregates is not None:
            return await self.find_many_aggregates(
                filters=filters,
                limit=limit,
                offset=offset,
                sorts=sorts,
                aggregates=aggregates,
                return_model=return_model,
                return_fields=return_fields,
                parsed=parsed,
            )

        if offset is not None and offset > 0:
            raise exc.precondition(
                "Firestore adapter does not support offset pagination; use cursor pagination"
            )

        return await self._find_rows(
            filters,
            sorts,
            limit=self._effective_find_limit(limit),
            return_model=return_model,
            return_fields=return_fields,
            parsed=parsed,
        )

    # ....................... #

    async def find_many_unbounded(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        sorts: QuerySortExpression | None = None,
        *,
        return_model: type[BaseModel] | None = None,
        return_fields: Sequence[str] | None = None,
        parsed: QueryExpr | None = None,
    ) -> list[Any]:
        """Every matching row, in one query streamed whole, without the implicit cap.

        For a read without a limit that can neither seek (the cursor seeks on ``id`` alone)
        nor page by offset (Firestore refuses one): it would hold every row either way.
        """

        return await self._find_rows(
            filters,
            sorts,
            limit=None,
            return_model=return_model,
            return_fields=return_fields,
            parsed=parsed,
        )

    # ....................... #

    async def _find_rows(
        self,
        filters: QueryFilterExpression | None,  # type: ignore[valid-type]
        sorts: QuerySortExpression | None,
        *,
        limit: int | None,
        return_model: type[BaseModel] | None,
        return_fields: Sequence[str] | None,
        parsed: QueryExpr | None,
    ) -> Any:
        flt = self.render_filters(filters, parsed=parsed)
        rows = await self.client.query_stream(
            await self.coll(),
            filters=flt,
            order_by=self.render_sorts(sorts),
            limit=limit,
        )
        normalized = [self._from_storage_doc(row) for row in rows]

        if return_model is not None:
            return await self._adecode_rows(normalized, model=return_model)

        if return_fields is not None:
            decrypted = await self._adecrypt_projection_rows(normalized)
            return [self.return_subset(row, return_fields) for row in decrypted]

        return await self._adecode_rows(normalized)

    # ....................... #

    @overload
    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        return_model: None = ...,
        return_fields: None = ...,
    ) -> list[M]: ...

    @overload
    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        return_model: type[T],
        return_fields: None = ...,
    ) -> list[T]: ...

    @overload
    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        return_model: None = ...,
        return_fields: Sequence[str],
    ) -> list[JsonDict]: ...

    @overload
    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = ...,
        sorts: QuerySortExpression | None = ...,
        *,
        return_model: type[T],
        return_fields: Sequence[str],
    ) -> Never: ...

    async def find_many_with_cursor(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        cursor: CursorPaginationExpression | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
    ) -> list[M] | list[T] | list[JsonDict]:
        c = dict(cursor or {})

        if c.get("after") and c.get("before"):
            raise exc.validation("Cursor pagination: pass at most one of 'after' or 'before'")

        # Coerced + clamped like the document/search cursor paths: a non-integer is a clean
        # 400 (not a raw ValueError) and an over-large value is clamped to MAX_CURSOR_LIMIT
        # instead of reaching Firestore as an unbounded ``lim + 1`` fetch.
        lim = resolved_cursor_limit(c)

        use_before = c.get("before") is not None
        use_after = c.get("after") is not None
        normalized = normalize_sorts_for_keyset(
            sorts,
            read_fields=self.read_fields,
            model=self.model_type,
            sealed=self.sealed_fields,
        )

        if [k for k, _, _ in normalized] != [ID_FIELD] or len(normalized) != 1:
            raise exc.precondition(
                "Firestore cursor pagination requires sorting only by primary key: "
                "omit sorts or pass a single {id: asc|desc}."
            )

        _id_asc = normalized[0][1] == "asc"
        seek_id: str | None = None

        if use_after or use_before:
            token = str(c["after" if use_after else "before"])
            tk, td, _tn, tv = decode_keyset_v1(
                token, binding=document_cursor_binding(self, filters)
            )

            if tk != [ID_FIELD] or len(td) != 1 or str(td[0]).lower() not in ("asc", "desc"):
                raise exc.validation("Invalid cursor for current sort")

            if str(td[0]).lower() != ("asc" if _id_asc else "desc"):
                raise exc.validation("Cursor does not match current sort order")

            rid = str(tv[0]) if len(tv) == 1 else None

            if not rid:
                raise exc.validation("Invalid cursor for current sort")

            seek_id = rid

        sort_asc = _id_asc

        # A "before" page runs the query in the flipped order with the same
        # strictly-after seek, then re-reverses the rows below — so rows strictly
        # preceding the cursor come back in the requested sort order, mirroring
        # the Mongo adapter's keyset handling.
        if use_before:
            sort_asc = not sort_asc

        order = [(ID_FIELD, "ASCENDING" if sort_asc else "DESCENDING")]
        flt = self.render_filters(filters)
        rows = await self.client.query_stream(
            await self.coll(),
            filters=flt,
            order_by=order,
            limit=lim + 1,
            start_after_id=seek_id,
        )

        if use_before:
            rows = list(reversed(rows))

        raw_normalized = [self._from_storage_doc(row) for row in rows]

        async def decode(page: Sequence[JsonDict]) -> list[Any]:
            if return_model is not None:
                return await self._adecode_rows(page, model=return_model)

            if return_fields is not None:
                decrypted = await self._adecrypt_projection_rows(page)
                return [self.return_subset(row, return_fields) for row in decrypted]

            return await self._adecode_rows(page)

        return await decode_cursor_page(raw_normalized, cursor, decode)

    # ....................... #

    async def find_many_chunked(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        limit: int | None = None,
        offset: int | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        fetch_batch_size: int = 2000,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
    ) -> AsyncGenerator[list[M] | list[T] | list[JsonDict]]:
        """Like :meth:`find_many` but stream validated row batches from the driver.

        Each yielded list has at most ``fetch_batch_size`` rows, so peak memory is one
        batch regardless of how many documents match — the bounded-memory way to read
        past the implicit ``find_many`` cap. Same ``return_model`` / ``return_fields``
        rules as :meth:`find_many`; ``offset`` is unsupported (use cursor pagination).
        """

        if return_model is not None and return_fields is not None:
            raise exc.internal("return_model and return_fields cannot be combined")

        if offset is not None and offset > 0:
            raise exc.precondition(
                "Firestore adapter does not support offset pagination; use cursor pagination"
            )

        flt = self.render_filters(filters)

        async for raw in self.client.query_stream_batched(
            await self.coll(),
            filters=flt,
            order_by=self.render_sorts(sorts),
            limit=limit,
            fetch_batch_size=fetch_batch_size,
        ):
            if not raw:
                continue

            normalized = [self._from_storage_doc(row) for row in raw]

            if return_fields is not None:
                decrypted = await self._adecrypt_projection_rows(normalized)
                yield [self.return_subset(row, return_fields) for row in decrypted]

            elif return_model is not None:
                yield await self._adecode_rows(normalized, model=return_model)

            else:
                yield await self._adecode_rows(normalized)

    # ....................... #

    async def count(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        *,
        parsed: QueryExpr | None = None,
    ) -> int:
        flt = self.render_filters(filters, parsed=parsed)
        return await self.client.count_documents(await self.coll(), filters=flt)

    # ....................... #

    async def find_many_aggregates(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        limit: int | None = None,
        offset: int | None = None,
        sorts: QuerySortExpression | None = None,
        *,
        aggregates: AggregatesExpression,
        return_model: type[T] | None = None,
        return_fields: Sequence[str] | None = None,
        parsed: QueryExpr | None = None,
    ) -> list[T] | list[JsonDict]:
        _ = filters, limit, offset, sorts, return_model, return_fields, parsed
        self.renderer.render_aggregates(aggregates)
        raise exc.internal(
            "Firestore adapter does not support aggregates in MVP"
        )  # pragma: no cover

    # ....................... #

    async def count_aggregates(
        self,
        filters: QueryFilterExpression | None = None,  # type: ignore[valid-type]
        *,
        aggregates: AggregatesExpression,
        parsed: QueryExpr | None = None,
    ) -> int:
        _ = filters, parsed
        self.renderer.render_aggregates(aggregates)
        raise exc.internal(
            "Firestore adapter does not support aggregates in MVP"
        )  # pragma: no cover
