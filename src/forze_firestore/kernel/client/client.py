"""Firestore async client with context-bound transactions."""

import asyncio
import os
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
from ipaddress import ip_address
from typing import Any, Final, final
from urllib.parse import urlsplit

import attrs
from google.cloud.firestore_v1 import (
    AsyncClient,
    AsyncCollectionReference,
    AsyncTransaction,
)
from google.cloud.firestore_v1.base_query import BaseFilter

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.application.execution import WiringFinding
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict
from forze.base.validators import require_bool_flags

from .. import transport
from .._logger import logger
from .errors import exc_interceptor
from .port import FirestoreClientPort

# ----------------------- #
# Per-operation timeouts are deliberately not configured here. The SDK calls
# accept ``timeout=``, but exposing it is not a client-local change: the client
# has no config object, so a timeout would have to thread through
# ``initialize`` → ``FirestoreStartupHook`` → ``firestore_lifecycle_step`` and
# the routed-client credential path, while the transaction lifecycle runs on
# private SDK coroutines that take no deadline. Callers that need a deadline
# bound their operations with ``asyncio.timeout`` today; a config surface can
# be added when a concrete deployment needs per-op deadlines.


_GET_ALL_BATCH = 100
"""Names in one batched get.

Firestore takes requests of up to 10 MiB and streams the answer one document per message, a
document being at most 1 MiB, so neither limit binds a batch of names. The bound is on what one
call holds in flight: at most 100 documents (100 MiB at the document maximum, about 100 KiB
for identity rows), for one more round trip per hundred ids.
"""


INSECURE_EMULATOR_FINDING: Final = WiringFinding(
    source="forze_firestore",
    target="firestore_client",
    rule="reaches an emulator on another host without TLS or credentials",
)
"""What a client constructed with ``allow_insecure_emulator=True`` reports, so a production
posture refuses it unless an ``Exempt`` names ``firestore_client``."""

# ....................... #


def _check_emulator_host(host: str, *, allow_insecure: bool) -> None:
    """Accept a ``FIRESTORE_EMULATOR_HOST`` the SDK may reach without TLS or credentials.

    The SDK reaches whatever host the variable names in plaintext, with anonymous
    credentials, so only a loopback host is accepted on its own; another host needs
    *allow_insecure* and is accepted with a warning.

    :raises CoreException: ``configuration`` for a host that is not loopback, or one that
        does not parse.
    """

    try:
        parts = urlsplit(host if "://" in host else f"//{host}")

    except ValueError:
        # The parser's own message quotes the address, credentials and all.
        raise exc.configuration(
            "FIRESTORE_EMULATOR_HOST is not a valid address.",
            code="firestore_emulator_invalid_host",
        ) from None

    hostname = parts.hostname or ""
    # What a log line or an error may show: the address alone, no credentials, path or query.
    shown = parts.netloc.rpartition("@")[2]

    try:
        loopback = hostname == "localhost" or ip_address(hostname).is_loopback

    except ValueError:
        loopback = False

    if loopback:
        return

    if not allow_insecure:
        raise exc.configuration(
            f"FIRESTORE_EMULATOR_HOST names {shown!r}, which is not a loopback address; the "
            "client would reach it without TLS or credentials. Unset it, or construct "
            "FirestoreClient(allow_insecure_emulator=True) to reach it as an emulator.",
            code="firestore_emulator_cleartext",
            details={"emulator_host": shown},
        )

    logger.warning(
        "firestore.insecure_emulator",
        emulator_host=shown,
        detail=(
            "allow_insecure_emulator is set: FIRESTORE_EMULATOR_HOST is reached without TLS "
            "or credentials; never set it for a real service"
        ),
    )


# ....................... #


def _snapshot_to_dict(snapshot: Any) -> JsonDict:
    data: JsonDict = snapshot.to_dict() or {}
    out = dict(data)
    out["id"] = snapshot.id

    return out


# ----------------------- #
# Private SDK transaction API.
#
# The async Firestore SDK exposes no public begin/commit/rollback on
# ``AsyncTransaction``: its only public transaction entrypoint is the
# ``async_transactional`` decorator, which retries a wrapped coroutine and
# cannot back a context-manager API. The driver-level lifecycle lives in the
# private (but docstring-documented) coroutines ``_begin`` / ``_commit`` /
# ``_rollback``, which we call through the helpers below.
#
# Verified against google-cloud-firestore 2.27.0. A unit test
# (tests/unit/test_forze_firestore/test_firestore_client_tx.py::
# TestPrivateTransactionApiCanary) asserts these attributes still exist on the
# installed SDK so a driver upgrade fails loudly in CI instead of at runtime.

_TX_PRIVATE_API = ("_begin", "_commit", "_rollback")


async def _tx_begin(tx: AsyncTransaction) -> None:
    await tx._begin()  # type: ignore[attr-defined]


async def _tx_commit(tx: AsyncTransaction) -> None:
    await tx._commit()  # type: ignore[attr-defined]


async def _tx_rollback(tx: AsyncTransaction) -> None:
    if tx.in_progress:
        await tx._rollback()  # type: ignore[attr-defined]


@asynccontextmanager
async def _tx_lifecycle(tx: AsyncTransaction) -> AsyncGenerator[AsyncTransaction]:
    """Begin on entry, commit on a clean exit, roll back on any exception.

    Mirrors the eager :meth:`FirestoreClient.transaction` body so a lazily
    materialized scope commits/aborts identically; entered onto the pending
    scope's exit stack, it unwinds with the real exception (commit vs rollback).
    """

    await _tx_begin(tx)

    try:
        yield tx
        await _tx_commit(tx)

    except BaseException:
        await _tx_rollback(tx)
        raise


# ....................... #


@attrs.define(slots=True)
class _PendingFirestoreTx:
    """Lazy transaction state held in a context var until the first operation.

    The :class:`AsyncExitStack` is entered around the scope body; materialization
    pushes the transaction lifecycle (:func:`_tx_lifecycle`) onto it, so it
    unwinds — committing on clean exit, aborting on error — when the body exits.
    """

    stack: AsyncExitStack
    tx: AsyncTransaction | None = None
    lock: asyncio.Lock = attrs.field(factory=asyncio.Lock)
    """Serializes materialization so concurrent first operations in one scope open
    a single transaction (not one each)."""


# ....................... #


@final
@attrs.define(slots=True)
class FirestoreClient(FirestoreClientPort):
    """Firestore client with re-entrant transaction scopes."""

    allow_insecure_emulator: bool = attrs.field(
        default=False, kw_only=True, on_setattr=attrs.setters.frozen
    )
    """Accept a non-loopback ``FIRESTORE_EMULATOR_HOST``, which the SDK reaches without TLS
    or credentials, with a warning at startup. A loopback host is always accepted; another
    one is refused unless this is set, and setting it is a finding a production posture
    refuses (:meth:`posture_findings`). Meant for an emulator on another host, such as a
    compose service."""

    __client: AsyncClient | None = attrs.field(default=None, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard holding the open client's admitted leg."""
    __project_id: str | None = attrs.field(default=None, init=False)
    __database_id: str | None = attrs.field(default=None, init=False)

    __ctx_transaction: ContextVar[AsyncTransaction | None] = attrs.field(
        factory=lambda: ContextVar("firestore_transaction", default=None),
        init=False,
        repr=False,
    )
    __ctx_depth: ContextVar[int] = attrs.field(
        factory=lambda: ContextVar("firestore_tx_depth", default=0),
        init=False,
        repr=False,
    )
    __ctx_pending: ContextVar["_PendingFirestoreTx | None"] = attrs.field(
        factory=lambda: ContextVar("firestore_tx_pending", default=None),
        init=False,
        repr=False,
    )
    """Per-scope lazy-transaction state: set on root scope entry, materialized on
    the first operation. ``None`` outside a lazy root scope (and in eager mode)."""

    __lazy_tx: bool = attrs.field(default=True, init=False)
    """Whether root transaction scopes defer ``_begin`` to the first operation."""

    __init_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_insecure_emulator")

    # ....................... #

    async def initialize(
        self,
        *,
        project_id: str,
        database: str = "(default)",
        lazy_transaction: bool = True,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_firestore:FirestoreClient",
    ) -> None:
        """Initialize the client.

        ``lazy_transaction`` (default ``True``) defers ``_begin`` until the first
        operation inside a transaction scope; set ``False`` to begin eagerly at
        scope entry.

        The leg is admitted before the SDK client is built.

        :param transport_guard: The guard the leg is admitted with; ``None`` reports and never
            refuses. On an open client it judges the leg the client opened, and the call raises
            where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration`` when ``FIRESTORE_EMULATOR_HOST`` names
            a host that is not loopback and :attr:`allow_insecure_emulator` is unset; or,
            code ``core.transport.refused``, when the guard refuses the leg.
        """

        async with self.__init_lock:
            if self.__client is not None:
                # Opened by an earlier call: a guard this one brings judges the open leg too.
                if transport_guard is not None and self.__leg is not None:
                    leg = attrs.evolve(self.__leg, target=transport_target)
                    previous = self.__guard

                    with previous.changing(transport_guard):
                        transport_guard.check(leg)

                        if transport_guard is not previous:
                            previous.forget(id(self))

                        transport_guard.admit(leg, owner=id(self))
                    self.__guard = transport_guard

                return

            # Read by the SDK too, as it builds the client below.
            if (host := os.environ.get("FIRESTORE_EMULATOR_HOST")) is not None:
                _check_emulator_host(host, allow_insecure=self.allow_insecure_emulator)

            leg = transport.leg(host, target=transport_target)
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD

            try:
                guard.admit(leg, owner=id(self))
                self.__leg, self.__guard = leg, guard
                self.__project_id = project_id
                self.__database_id = database
                self.__lazy_tx = lazy_transaction
                self.__client = AsyncClient(project=project_id, database=database)

            except BaseException:
                guard.forget(id(self))
                raise

            logger.trace(
                "Firestore client connected",
                project_id=project_id,
                database=database,
            )

    # ....................... #

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """:data:`INSECURE_EMULATOR_FINDING` when :attr:`allow_insecure_emulator` is set.

        The flag lives on the client rather than its startup arguments so a production
        posture sees it when the deps freeze, before anything starts.
        """

        return (INSECURE_EMULATOR_FINDING,) if self.allow_insecure_emulator else ()

    # ....................... #

    async def close(self) -> None:
        async with self.__init_lock:
            if self.__client is None:
                return

            self.__client.close()  # type: ignore[no-untyped-call]
            self.__client = None
            self.__guard.forget(id(self))
            logger.trace("Firestore client closed")

    # ....................... #

    def __require_client(self) -> AsyncClient:
        if self.__client is None:
            raise exc.internal("Firestore client is not initialized")

        return self.__client

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        try:
            coll = self.__require_client().collection("_forze_health")

            async for _ in coll.limit(1).stream():
                break

            return "ok", True
        except Exception as e:
            return str(e), False

    # ....................... #

    async def collection(
        self,
        name: str,
        *,
        database: str | None = None,
    ) -> AsyncCollectionReference:
        if database is not None and database != self.__database_id:
            raise exc.configuration(
                "forze_firestore does not support per-call database selection; "
                "configure the client's database_id",
                details={
                    "requested_database": database,
                    "configured_database": self.__database_id,
                },
            )

        return self.__require_client().collection(name)

    # ....................... #

    def __current_transaction(self) -> AsyncTransaction | None:
        """Transaction bound to the current context, or ``None``.

        Falls through to a materialized lazy scope's transaction, which is carried
        on the pending object rather than a context var: it is begun during the
        first operation (a different context than the ``transaction()`` generator's
        ``__aexit__``), and a context-var token cannot be reset across contexts.
        """

        bound = self.__ctx_transaction.get()

        if bound is not None:
            return bound

        pending = self.__ctx_pending.get()

        return pending.tx if pending is not None else None

    async def _materialize_pending(self) -> AsyncTransaction:
        """Create + ``_begin`` the transaction for a lazy scope on first use.

        Idempotent within a scope. Enters :func:`_tx_lifecycle` on the pending
        scope's exit stack so the transaction commits on a clean scope exit and
        rolls back on error.

        :raises InfrastructureError: if called with no pending root scope.
        """

        pending = self.__ctx_pending.get()

        if pending is None:
            raise exc.internal("No pending transaction to materialize")

        if pending.tx is not None:
            return pending.tx

        # Double-checked lock: concurrent first operations in one scope serialize
        # here so exactly one creates + begins the transaction; the rest reuse it.
        async with pending.lock:
            if pending.tx is not None:
                return pending.tx

            tx = self.__require_client().transaction()
            # Reachable via __current_transaction through the pending object — NOT
            # bound to __ctx_transaction here: this runs in the first operation's
            # context, and the matching reset would land in the generator's
            # __aexit__ context, which a context-var token forbids.
            await pending.stack.enter_async_context(_tx_lifecycle(tx))
            pending.tx = tx

            return tx

    async def _transaction_for_op(self) -> AsyncTransaction | None:
        """Transaction to attach to an operation, materializing a lazy scope on
        first use; ``None`` when outside any transaction scope."""

        current = self.__current_transaction()

        if current is not None:
            return current

        if self.__ctx_pending.get() is None:
            return None

        return await self._materialize_pending()

    def is_in_transaction(self) -> bool:
        # Depth-based (logical): a lazy scope that has opened but not yet run an
        # operation still counts as in a transaction, so the next operation
        # materializes it. Equivalent to the old ``depth and tx`` test in eager
        # mode, where a non-zero depth always has a bound transaction.
        return self.__ctx_depth.get() > 0

    def require_transaction(self) -> None:
        if not self.is_in_transaction():
            raise exc.internal("Transactional context is required")

    # ....................... #

    @asynccontextmanager
    async def detached(self) -> AsyncGenerator[None]:
        """Scope whose operations never join the ambient transaction.

        Reads and writes inside run direct (or in a transaction of their own) even
        when the calling context has a transaction open or pending — for writes that
        must survive the caller's rollback, such as counter allocation. A
        :meth:`transaction` opened inside the scope starts a fresh root.
        """

        token_tx = self.__ctx_transaction.set(None)
        token_depth = self.__ctx_depth.set(0)
        token_pending = self.__ctx_pending.set(None)

        try:
            yield
        finally:
            self.__ctx_transaction.reset(token_tx)
            self.__ctx_depth.reset(token_depth)
            self.__ctx_pending.reset(token_pending)

    # ....................... #

    @exc_interceptor.asynccontextmanager("firestore.transaction")  # type: ignore[untyped-decorator]
    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[AsyncTransaction | None]:
        depth = self.__ctx_depth.get()
        parent = self.__current_transaction()

        # A nested scope opened inside a lazy root that has not run an operation
        # yet must materialize the root first — a re-entrant scope reuses its tx.
        if depth > 0 and parent is None and self.__ctx_pending.get() is not None:
            parent = await self._materialize_pending()

        if depth > 0 and parent is not None:
            self.__ctx_depth.set(depth + 1)

            try:
                yield parent

            finally:
                self.__ctx_depth.set(depth)

            return

        # Lazy root: register the scope but begin nothing. The first operation
        # materializes the transaction via the exit stack, which unwinds with the
        # real exception on body exit — so an error after materialization rolls
        # back, and a scope that never ran an operation begins/commits nothing.
        if self.__lazy_tx:
            pending = _PendingFirestoreTx(stack=AsyncExitStack())
            token_p = self.__ctx_pending.set(pending)
            token_d = self.__ctx_depth.set(1)

            try:
                async with pending.stack:
                    yield None

            finally:
                self.__ctx_depth.reset(token_d)
                self.__ctx_pending.reset(token_p)

            return

        client = self.__require_client()
        tx = client.transaction()
        token_t = self.__ctx_transaction.set(tx)
        token_d = self.__ctx_depth.set(1)

        try:
            await _tx_begin(tx)
            yield tx
            await _tx_commit(tx)

        except BaseException:
            # Roll back on *any* exit path — including asyncio.CancelledError —
            # so a cancelled scope does not leak an in-progress server-side
            # transaction. CancelledError is re-raised unmapped (the exc
            # interceptor bypasses control-flow exceptions). An ABORTED commit
            # (contention) also lands here: the transaction is rolled back and
            # the error is mapped to the CONCURRENCY kind, which plugs into
            # forze's OCC retry machinery (the whole scope is re-executed with
            # a fresh transaction).
            await _tx_rollback(tx)
            raise

        finally:
            self.__ctx_depth.reset(token_d)
            self.__ctx_transaction.reset(token_t)

    # ....................... #

    @exc_interceptor.coroutine("firestore.get_document")  # type: ignore[untyped-decorator]
    async def get_document(
        self,
        coll: AsyncCollectionReference,
        doc_id: str,
    ) -> JsonDict | None:
        tx = await self._transaction_for_op()
        ref = coll.document(doc_id)
        snap = await ref.get(transaction=tx)  # type: ignore[untyped-call]

        if not snap.exists:
            return None

        return _snapshot_to_dict(snap)

    # ....................... #

    @exc_interceptor.coroutine("firestore.get_documents")  # type: ignore[untyped-decorator]
    async def get_documents(
        self,
        coll: AsyncCollectionReference,
        doc_ids: Sequence[str],
    ) -> dict[str, JsonDict]:
        """The documents named *doc_ids* that exist, keyed by name, read in batched gets.

        Read by name, as :meth:`get_document` reads one, in requests of at most 100 distinct
        names.
        """

        names = list(dict.fromkeys(doc_ids))
        tx = await self._transaction_for_op() if names else None
        found: dict[str, JsonDict] = {}

        for first in range(0, len(names), _GET_ALL_BATCH):
            refs = [coll.document(name) for name in names[first : first + _GET_ALL_BATCH]]

            # Snapshots arrive in no particular order, one per name.
            async for snap in self.__require_client().get_all(refs, transaction=tx):
                if snap.exists:
                    found[snap.id] = _snapshot_to_dict(snap)

        return found

    # ....................... #

    @exc_interceptor.coroutine("firestore.set_document")  # type: ignore[untyped-decorator]
    async def set_document(
        self,
        coll: AsyncCollectionReference,
        doc_id: str,
        data: Mapping[str, Any],
        *,
        merge: bool = False,
    ) -> None:
        tx = await self._transaction_for_op()
        ref = coll.document(doc_id)

        if tx is not None:
            tx.set(  # type: ignore[untyped-call]
                ref,
                dict(data),
                merge=merge,
            )

        else:
            await ref.set(  # type: ignore[untyped-call]
                dict(data),
                merge=merge,
            )

    # ....................... #

    @exc_interceptor.coroutine("firestore.create_document")  # type: ignore[untyped-decorator]
    async def create_document(
        self,
        coll: AsyncCollectionReference,
        doc_id: str,
        data: Mapping[str, Any],
    ) -> None:
        # ``create`` is the fail-closed counterpart of ``set``: Firestore raises
        # ALREADY_EXISTS (mapped to ``conflict``) when the document is already
        # present, so a write that must not clobber an existing id surfaces the
        # collision instead of silently overwriting it.
        tx = await self._transaction_for_op()
        ref = coll.document(doc_id)

        if tx is not None:
            tx.create(ref, dict(data))  # type: ignore[untyped-call]

        else:
            await ref.create(dict(data))  # type: ignore[untyped-call]

    # ....................... #

    @exc_interceptor.coroutine("firestore.delete_document")  # type: ignore[untyped-decorator]
    async def delete_document(
        self,
        coll: AsyncCollectionReference,
        doc_id: str,
    ) -> None:
        tx = await self._transaction_for_op()
        ref = coll.document(doc_id)

        if tx is not None:
            tx.delete(ref)

        else:
            await ref.delete()

    # ....................... #

    async def _build_query(
        self,
        coll: AsyncCollectionReference,
        *,
        filters: BaseFilter | None,
        order_by: Sequence[tuple[str, str]] | None,
        limit: int | None,
        start_after_id: str | None,
    ) -> Any:
        query: Any = coll
        tx = await self._transaction_for_op()

        if filters is not None:
            query = query.where(filter=filters)

        if order_by:
            for field, direction in order_by:
                query = query.order_by(field, direction=direction)

        if start_after_id is not None:
            snap = await coll.document(start_after_id).get(transaction=tx)  # type: ignore[untyped-call]

            if not snap.exists:
                # A missing anchor means the cursor points at a deleted document.
                # Silently ignoring it would restart pagination from the first
                # page, so fail closed as a caller-caused error instead.
                raise exc.precondition(
                    "Cursor references a document that no longer exists; "
                    "restart pagination without a cursor",
                    code="core.document.cursor_stale",
                )

            # The snapshot is passed directly: wrapping it in a list would make
            # the SDK read it as per-order_by field values, which cannot encode
            # a snapshot. The "before" side of cursor pagination is expressed by
            # the caller flipping the sort order (and re-reversing the rows), so
            # this single strictly-after seek serves both directions.
            query = query.start_after(snap)

        if limit is not None:
            query = query.limit(limit)

        return query

    # ....................... #

    @exc_interceptor.coroutine("firestore.query_stream")  # type: ignore[untyped-decorator]
    async def query_stream(
        self,
        coll: AsyncCollectionReference,
        *,
        filters: BaseFilter | None = None,
        order_by: Sequence[tuple[str, str]] | None = None,
        limit: int | None = None,
        start_after_id: str | None = None,
    ) -> list[JsonDict]:
        tx = await self._transaction_for_op()
        query = await self._build_query(
            coll,
            filters=filters,
            order_by=order_by,
            limit=limit,
            start_after_id=start_after_id,
        )
        out: list[JsonDict] = []

        async for snap in query.stream(transaction=tx):
            out.append(_snapshot_to_dict(snap))

        return out

    # ....................... #

    @exc_interceptor.asyncgenerator("firestore.query_stream_batched")  # type: ignore[untyped-decorator]
    async def query_stream_batched(
        self,
        coll: AsyncCollectionReference,
        *,
        filters: BaseFilter | None = None,
        order_by: Sequence[tuple[str, str]] | None = None,
        limit: int | None = None,
        fetch_batch_size: int = 2000,
    ) -> AsyncGenerator[list[JsonDict]]:
        """Stream a query's documents in ``fetch_batch_size`` batches.

        Consumes the native Firestore document stream and yields one batch at a time,
        so peak memory is a single batch regardless of how many documents match —
        unlike :meth:`query_stream`, which materializes the whole result. ``limit``
        still caps the total when set.
        """

        if fetch_batch_size < 1:
            raise exc.internal("fetch_batch_size must be >= 1")

        tx = await self._transaction_for_op()
        query = await self._build_query(
            coll,
            filters=filters,
            order_by=order_by,
            limit=limit,
            start_after_id=None,
        )
        batch: list[JsonDict] = []

        async for snap in query.stream(transaction=tx):
            batch.append(_snapshot_to_dict(snap))

            if len(batch) >= fetch_batch_size:
                yield batch
                batch = []

        if batch:
            yield batch

    # ....................... #

    @exc_interceptor.coroutine("firestore.count_documents")  # type: ignore[untyped-decorator]
    async def count_documents(
        self,
        coll: AsyncCollectionReference,
        *,
        filters: BaseFilter | None = None,
    ) -> int:
        tx = await self._transaction_for_op()
        query = coll

        if filters is not None:
            query = query.where(filter=filters)  # type: ignore[assignment]

        results = await query.count().get(transaction=tx)  # type: ignore[no-untyped-call]
        return int(results[0][0].value)  # type: ignore[arg-type]

    # ....................... #

    @exc_interceptor.coroutine("firestore.insert_many")  # type: ignore[untyped-decorator]
    async def insert_many(
        self,
        coll: AsyncCollectionReference,
        documents: Sequence[tuple[str, Mapping[str, Any]]],
        *,
        batch_size: int = 200,
        create_only: bool = False,
    ) -> None:
        # ``create_only`` selects the fail-closed batch primitive: ``create`` raises
        # ALREADY_EXISTS (→ ``conflict``) for an id that is already present, matching
        # a create's insert semantics. The default (``set``) upserts, which callers
        # writing idempotent snapshots (e.g. history) rely on.
        if not documents:
            return

        tx = await self._transaction_for_op()

        if tx is not None:
            for doc_id, data in documents:
                ref = coll.document(doc_id)

                if create_only:
                    tx.create(ref, dict(data))  # type: ignore[untyped-call]
                else:
                    tx.set(ref, dict(data))  # type: ignore[untyped-call]

            return

        client = self.__require_client()

        for offset in range(0, len(documents), batch_size):
            chunk = documents[offset : offset + batch_size]
            batch = client.batch()

            for doc_id, data in chunk:
                ref = coll.document(doc_id)

                if create_only:
                    batch.create(ref, dict(data))  # type: ignore[untyped-call]
                else:
                    batch.set(ref, dict(data))  # type: ignore[untyped-call]

            await batch.commit()
