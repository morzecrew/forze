"""Shared in-memory state for mock adapters."""

import asyncio
import copy
import threading
from collections import OrderedDict
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, final

import attrs

from forze.application.contracts.cache import (
    CacheInvalidation,
    InvalidationCallback,
    Unsubscribe,
)
from forze.application.contracts.durable.function import DurableRunWake
from forze.base.primitives import AsyncLockTable, PerOwnerAsyncLocks, StripedAsyncLocks

if TYPE_CHECKING:
    from forze.application.contracts.authn import AuthnEvent
    from forze.application.contracts.fleet import MemberState
    from forze.application.integrations.series import SeriesStoreState

# ----------------------- #


def _fresh_default(instance: Any, default: Any) -> Any:
    """A field's declared default, rebuilt if it is a factory.

    ``takes_self`` factories are used elsewhere in this codebase, so calling every factory
    bare would crash a reset the day one appears on this class rather than silently doing
    the wrong thing later.
    """

    factory = getattr(default, "factory", None)

    if factory is None:
        return default

    return factory(instance) if getattr(default, "takes_self", False) else factory()


# ....................... #


def _emptied_in_place(current: Any, fresh: Any) -> bool:
    """Reset *current* to *fresh* without replacing the container; ``False`` if it cannot.

    Identity is the point: an adapter that captured one of these stores keeps writing into
    the object it holds, so replacing it would strand those writes where nothing reads them.
    Refilled rather than merely emptied, because a factory can produce a populated default
    (the identity plane ships its four sub-stores).
    """

    if type(current) is not type(fresh):
        return False

    if isinstance(current, dict) and isinstance(fresh, dict):
        current.clear()  # pyright: ignore[reportUnknownMemberType]
        current.update(fresh)  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]

        return True

    if isinstance(current, set) and isinstance(fresh, set):
        current.clear()  # pyright: ignore[reportUnknownMemberType]
        current.update(fresh)  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]

        return True

    if isinstance(current, list) and isinstance(fresh, list):
        current.clear()  # pyright: ignore[reportUnknownMemberType]
        current.extend(fresh)  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]

        return True

    return False


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class MockTxSnapshot:
    """Deep-copied snapshot of the transaction-participating :class:`MockState` stores.

    Produced by :meth:`MockState.snapshot_tx_stores` and consumed by
    :meth:`MockState.restore_tx_stores`. Restoring re-deep-copies the payload, so a
    snapshot stays pristine and can be held on a savepoint stack.
    """

    documents: dict[str, dict[Any, dict[str, Any]]]
    outbox_rows: dict[str, list[Any]]
    inbox: set[tuple[str, str, str]]
    identity: dict[str, Any]
    hlc_checkpoint: dict[str, int]
    principal_epochs: dict[str, int]
    idempotency: dict[tuple[str, str, str], tuple[str, str, Any | None]]
    """Deep copies of the participating identity sub-stores only (see
    :data:`MockState.TX_IDENTITY_SUBSTORES`)."""


# ....................... #


@final
@attrs.define(slots=True)
class RowLockTable(AsyncLockTable):
    """Who holds each blocking row lock, as ``(namespace, pk) → transaction``, per event loop.

    Filled only under ``MockDepsModule(row_locks="block")`` on a simulation loop. Keyed by loop,
    as :class:`~forze.base.primitives.PerOwnerAsyncLocks` is: a crashed run's loop closes with its
    transactions still holding, and a holder nothing will ever end must not outlive that loop, or
    the next run over the same state would wait on it for good.
    """

    _tables: dict[Any, dict[tuple[str, Any], Any]] = attrs.field(factory=dict, init=False)

    # ....................... #

    def holders(self) -> dict[tuple[str, Any], Any]:
        """The running loop's row-to-holder map, live (a closed loop's map is dropped)."""

        loop = asyncio.get_running_loop()

        for finished in [entry for entry in self._tables if entry.is_closed()]:
            del self._tables[finished]

        return self._tables.setdefault(loop, {})


# ....................... #


@final
@attrs.define(slots=True, eq=False)
class MockInvalidationPush:
    """What Redis ``CLIENT TRACKING`` BCAST is to a Redis cache, for the mock cache ports.

    Each subscriber of a channel (a cache namespace) hears every versioned write and every
    delete there, its own included, inside the write that made it. :attr:`dropping` and
    :meth:`reset` stand in for a broken stream: the first loses events without a word, the
    second is the reconnect that flushes every subscriber. The mock has no clock-based expiry,
    so an expiry broadcasts nothing.
    """

    dropping: bool = False
    """While set, writes reach no subscriber, as on a stream that broke unnoticed."""

    _subscribers: dict[object, tuple[object, InvalidationCallback]] = attrs.field(
        factory=dict[object, tuple[object, InvalidationCallback]],
        init=False,
    )

    # ....................... #

    def subscribe(self, channel: object, callback: InvalidationCallback) -> Unsubscribe:
        """Deliver *channel*'s events to *callback*, starting with the flush a connect sends."""

        token = object()
        self._subscribers[token] = (channel, callback)
        callback(CacheInvalidation(key=None))

        async def _unsubscribe() -> None:
            self._subscribers.pop(token, None)

        return _unsubscribe

    # ....................... #

    def publish(self, channel: object, keys: Sequence[str], *, tenant: str | None) -> None:
        """Tell *channel*'s subscribers that *keys* changed, unless :attr:`dropping`."""

        if self.dropping:
            return

        for subscribed, callback in list(self._subscribers.values()):
            if subscribed == channel:
                for key in keys:
                    callback(CacheInvalidation(key=key, tenant=tenant))

    # ....................... #

    def reset(self) -> None:
        """Flush every subscriber, as a stream reconnecting after a gap does."""

        for _channel, callback in list(self._subscribers.values()):
            callback(CacheInvalidation(key=None))

    # ....................... #

    def end(self) -> None:
        """End every subscription with a last flush marked ``ended``, as a client closing does."""

        subscribers = list(self._subscribers.values())
        self._subscribers.clear()

        for _channel, callback in subscribers:
            callback(CacheInvalidation(key=None, ended=True))


# ....................... #


@final
@attrs.define(slots=True, eq=False)
class MockDurableRunWakes:
    """What ``LISTEN`` on the run store's channel is to Postgres, for the mock run store.

    A :class:`~forze.application.contracts.durable.function.DurableRunWakeSource`: every
    listener hears each run the mock store records, inside the enqueue that recorded it.
    """

    _listeners: dict[object, DurableRunWake] = attrs.field(
        factory=dict[object, DurableRunWake],
        init=False,
    )

    # ....................... #

    async def listen(self, wake: DurableRunWake) -> None:
        """Call *wake* for each recorded run until cancelled, after a ``wake(None)``."""

        token = object()
        self._listeners[token] = wake

        try:
            # Inside, so a callback that fails here is not left registered.
            wake(None)
            await asyncio.Event().wait()

        finally:
            self._listeners.pop(token, None)

    # ....................... #

    def notify(self, name: str) -> None:
        """Tell every listener that a run of *name* is waiting."""

        for wake in list(self._listeners.values()):
            wake(name)


# ....................... #


@final
@attrs.define(slots=True)
class MockSeriesStates(AsyncLockTable):
    """Each series store's engine state, which holds the lock its appends and compactions take.

    A lock table, so :meth:`MockState.clear` keeps it: a reset replacing a lock an append holds
    would let the next caller in beside it.
    """

    states: "dict[str, SeriesStoreState]" = attrs.field(factory=dict)


# ....................... #


@final
@attrs.define(slots=True)
class MockState:
    """Shared in-memory state used by all mock adapters.

    The state uses a process-local :class:`threading.RLock` to protect updates
    across threads and async tasks.

    **Transaction participation.** The strict mock transaction manager
    (:class:`~forze_mock.adapters.tx.MockStrictTxManagerAdapter`) snapshots and
    restores only the stores whose production backends live inside the database
    transaction. Rolling back the rest would make the mock *less* faithful: those
    backends are non-transactional in production, so their effects survive a DB
    rollback (which is exactly the bug class strict mode exists to surface).

    PARTICIPATING (DB-backed in production; rolled back with the transaction):

    - ``documents`` — document rows, per-namespace substores (any history
      substores a document adapter keeps would live here too; the mock document
      adapter currently keeps none)
    - ``outbox_rows`` — transactional-outbox rows (the whole point of the
      pattern is that staging commits with the business write)
    - ``inbox`` — consumer-side dedup marks (DB rows in production; a rolled
      back mark must allow redelivery to re-process)
    - ``identity["authn"|"authz"|"tenants"]`` — identity/tenancy planes that are
      document-backed in production
    - ``hlc_checkpoint`` — the node's HLC high-water mark; the outbox flush advances
      it inside the business transaction (co-located store)
    - ``principal_epochs`` — each principal's epoch, raised in the revoking transaction
    - ``idempotency`` — dedup records for the co-located (transactional) store; the
      Redis variant is non-transactional, but the mock models the transactional path

    NOT participating (non-transactional backends in production; survive rollback):

    - ``document_references`` — which specs reference which, recorded by the adapters
      (metadata about the rows, not rows)
    - ``queues`` / ``queue_pending`` / ``pubsub_logs`` — brokers (RabbitMQ/SQS)
    - ``streams`` / ``stream_ack`` — stream backends
    - ``storage`` / ``storage_bytes`` / ``storage_buckets`` — object storage (S3/GCS)
    - ``cache_kv`` / ``cache_pointers`` / ``cache_bodies`` — cache (Redis)
    - ``counters`` / ``counter_expiry``, ``dlocks`` / ``dlock_fences``, ``fleets``,
      ``revocation_states`` — Redis-backed
    - ``series_rows`` / ``series_quarantine`` / ``series_set_aside`` / ``series_states`` — an
      embedded store
      outside the database transaction
    - ``search_snapshots`` / ``search_snapshot_chunks`` — search engine
      (Meilisearch); search reads in mock project off ``documents`` anyway
    - ``analytics_query_hits`` / ``analytics_ingest_log`` — warehouses
      (ClickHouse/BigQuery)
    - ``graph_vertices`` / ``graph_edges`` — graph databases have their own
      transaction domain, separate from the document scope key
    - ``durable_*`` — durable engines (Temporal/Inngest)
    - ``identity["secrets"]`` — Vault-backed in production
    - ``tx_read_only_calls`` — test observability of transaction attempts
    - ``storage_presigns`` — test observability of issued presigned URLs
    - ``authn_events`` — observability records (production sinks are
      logs/streams, which do not roll back with the database)
    - the internal id sequence — sequences do not roll back in Postgres either
    """

    TX_IDENTITY_SUBSTORES: ClassVar[tuple[str, ...]] = ("authn", "authz", "tenants")
    """Identity sub-stores that participate in strict transactions (``secrets`` is
    Vault-backed in production and therefore excluded)."""

    documents: dict[str, dict[Any, dict[str, Any]]] = attrs.field(factory=dict)
    document_references: dict[
        str, set[tuple[str, str, bool, tuple[str, ...], tuple[str, ...], str, tuple[str, ...]]]
    ] = attrs.field(factory=dict)
    """Referenced spec name → ``(spec, namespace, tenant-scoped, fields, references,
    on_delete, fields a set_null clears)`` for each declared ``Reference`` naming it, recorded
    when the referencing spec's adapter is built and on its writes.

    What a hard delete in :attr:`documents` reads to find the rows its declared ``on_delete``
    reaches. Metadata about the rows rather than rows, so not transactional: an entry recorded
    inside a rolled-back transaction only makes a later delete look in a namespace with nothing
    to find."""
    reference_checks: dict[str, Callable[..., None]] = attrs.field(factory=dict)
    """Referencing spec name → its adapter's guarantee check, recorded with
    :attr:`document_references`: what a ``set_null`` runs on the row it clears. Machinery, not
    data, so a snapshot leaves it out and a restore leaves it alone."""
    counters: dict[tuple[str, str | None], int] = attrs.field(factory=dict)
    counter_expiry: dict[tuple[str, str | None], datetime] = attrs.field(factory=dict)
    """When each counter written with a ``ttl`` lapses, keyed like :attr:`counters`."""
    series_rows: dict[str, dict[tuple[int, int], bytes]] = attrs.field(factory=dict)
    """Series name → ``(tier, at)`` → blob: the rows a series engine stores."""
    series_quarantine: dict[str, dict[tuple[int, int], tuple[bytes, str]]] = attrs.field(
        factory=dict
    )
    """Series name → ``(tier, at)`` → ``(blob, error code)``: rows moved aside unopened."""
    series_set_aside: dict[
        str,
        list[tuple[str, dict[tuple[int, int], bytes], dict[tuple[int, int], tuple[bytes, str]]]],
    ] = attrs.field(factory=dict)
    """Series name → each store set aside: ``(reason, rows, quarantine)``, kept, never deleted."""
    series_states: "MockSeriesStates" = attrs.field(factory=lambda: MockSeriesStates())
    """Series name → the engine's per-store state (probe flag, append lock). Machinery: a reset
    or restore keeps it, and a store whose canary has gone probes again."""
    cache_kv: dict[str, dict[str, Any]] = attrs.field(factory=dict)
    cache_pointers: dict[str, dict[str, str]] = attrs.field(factory=dict)
    cache_bodies: dict[str, dict[tuple[str, str], Any]] = attrs.field(factory=dict)
    idempotency: dict[tuple[str, str, str], tuple[str, str, Any | None]] = attrs.field(factory=dict)
    rotating_credential_locks: StripedAsyncLocks = attrs.field(factory=StripedAsyncLocks)

    write_serialization: PerOwnerAsyncLocks = attrs.field(factory=PerOwnerAsyncLocks)
    """The locks serializing writes per owner (see ``SerializedBy``).

    One lock per key rather than a striped pool: striping collapses distinct owners onto a
    shared lock, and an aggregate declaring this is entitled to have two *different* owners
    proceed at once — a simulation over a striped pool would attest a serialization the
    deployment does not have and hide the contention it does.

    A lock table rather than a plain dict, and that is load-bearing: :meth:`clear` exempts
    synchronisation machinery **by type**, so a reset cannot empty this one while a caller is
    waiting inside it and hand the next caller a different lock for the same owner."""
    """Per-credential single-flight for the rotating-credential store.

    Lives on the state rather than the adapter so that per-scope store instances — the
    shape tenancy needs, since a tenant provider only exists per execution context — still
    serialize the exchange across every scope sharing this state. On the adapter it was a
    per-instance stripe, which is single-flight only for callers holding the *same*
    adapter."""
    inbox: set[tuple[str, str, str]] = attrs.field(factory=set)
    tx_read_only_calls: list[bool] = attrs.field(factory=list)
    """Records the ``read_only`` flag of each mock transaction (test observability)."""
    storage: dict[str, dict[str, Any]] = attrs.field(factory=dict)
    storage_bytes: dict[str, dict[str, bytes]] = attrs.field(factory=dict)
    storage_buckets: set[str] = attrs.field(factory=set)
    """Buckets that have been provisioned — an **absent** container, not an empty one.

    A real object store tells the two apart and callers depend on it: ``list`` raises on a
    missing bucket unless the caller passes ``missing_ok``, which is how the re-encryption
    sweep distinguishes "the bucket vanished" from "nothing left to re-encrypt". Without
    this set the mock reached every container through ``setdefault``, so a bucket existed
    the moment anything asked about it, ``missing_ok`` was a documented no-op, and every
    mock-backed test of that contract passed vacuously. Write paths add to it (object
    stores create on demand); reads never do."""
    storage_multipart: dict[str, dict[str, dict[int, bytes]]] = attrs.field(factory=dict)
    """In-progress multipart upload sessions: bucket → upload_id → {part_number: bytes}.

    Models resumable multipart uploads (the mock equivalent of S3 native
    multipart / GCS compose). ``begin_upload`` registers a session; parts
    accumulate by ``part_number`` (parallel, out-of-order allowed) via the
    :meth:`MockStorageAdapter.deposit_part` test seam; ``complete_upload``
    assembles them in part-number order into ``storage``/``storage_bytes`` and
    drops the session; ``abort_upload`` drops it. Non-transactional (object
    storage survives a DB rollback in production)."""
    storage_multipart_keys: dict[str, dict[str, str]] = attrs.field(factory=dict)
    """The key each open session in :attr:`storage_multipart` targets: bucket → upload_id →
    key. What ``list_uploads`` reads, as S3 ``ListMultipartUploads`` reads the key."""
    storage_presigns: list[dict[str, Any]] = attrs.field(factory=list)
    """Presigned URLs issued by the mock storage adapter (test observability).

    Each record carries ``bucket``, ``key``, ``method`` (``GET``/``PUT``),
    ``expires_at`` and ``content_type`` so tests can assert issuance without
    parsing the fake URLs. For SSE routes a ``sse`` entry (``{mode, key_id}`` or
    ``None``) records the server-side-encryption requested on the (multipart)
    upload PUT. A download presigned with ``response_filename`` carries the
    rendered ``content_disposition``; a create-only upload carries ``create_only``."""
    storage_sse: dict[str, dict[str, dict[str, Any] | None]] = attrs.field(factory=dict)
    """Server-side-encryption requested per stored object: bucket → key → SSE.

    Records what the mock storage adapter was asked to apply at rest (the
    ``{mode, key_id}`` descriptor, or ``None`` when no SSE was requested) on
    every write path — ``upload``, ``copy``/``move``, ``presign_upload``, and
    multipart ``complete_upload``. No real crypto happens; this is pure test
    observability so a test can assert "SSE was requested" without a live
    backend. Non-transactional like ``storage`` itself."""
    queues: dict[str, dict[str, list[Any]]] = attrs.field(factory=dict)
    queue_pending: dict[str, dict[str, dict[str, Any]]] = attrs.field(factory=dict)
    pubsub_logs: dict[str, dict[str, list[Any]]] = attrs.field(factory=dict)
    streams: dict[str, dict[str, list[Any]]] = attrs.field(factory=dict)
    stream_ack: dict[tuple[str, str, str], set[str]] = attrs.field(factory=dict)
    commit_stream_partitions: dict[tuple[str, str], int] = attrs.field(factory=dict)
    """``(namespace, topic)`` → partition count for the offset-log (commit) sub-model,
    set by ``ensure_topic``; a topic never provisioned defaults to a single partition."""
    commit_stream_offsets: dict[tuple[str, str, str, int], int] = attrs.field(
        factory=dict,
    )
    """``(namespace, group, topic, partition)`` → next uncommitted offset (the group's
    committed high-water mark + 1). Advanced by ``commit``, moved by ``reset_offsets``."""
    analytics_query_hits: dict[str, dict[str, list[dict[str, Any]]]] = attrs.field(
        factory=dict,
    )
    analytics_ingest_log: dict[str, list[dict[str, Any]]] = attrs.field(factory=dict)
    outbox_rows: dict[str, list[Any]] = attrs.field(factory=dict)
    hlc_checkpoint: dict[str, int] = attrs.field(factory=dict)
    """Node key → packed HLC high-water mark (the max timestamp a node's outbox clock has
    emitted). Written by :class:`~forze_mock.adapters.hlc_checkpoint.MockHlcCheckpointAdapter`
    on outbox flush and read at startup so a rebuilt clock resumes above its prior
    emissions. Transactional: reverts on rollback under both mock managers — the journal
    manager via an undo thunk, the strict manager via the tx snapshot — like ``idempotency``."""

    dlocks: dict[str, dict[str, tuple[str, float]]] = attrs.field(factory=dict)
    """Route → lock key → (owner, expires_at monotonic)."""

    fleets: dict[tuple[str, str], dict[str, tuple[int, "MemberState", int, str]]] = attrs.field(
        factory=dict
    )
    """(Namespace, fleet name) → member id → (expiry ms, state, since ms, encoded report),
    both instants on the fleet adapter's clock."""

    revocation_states: OrderedDict[tuple[str, str, str], tuple[str, int]] = attrs.field(
        factory=OrderedDict
    )
    """(Namespace, principal id or ``""`` for an API key's state, state key) → (value, expiry ms
    on the states adapter's clock), in write order. Written by
    :class:`~forze_mock.adapters.revocation.MockRevocationStates`, whose writes sweep the
    expired entries from the front."""

    principal_epochs: dict[str, int] = attrs.field(factory=dict)
    """Principal id → epoch. Written by
    :class:`~forze_mock.adapters.revocation.MockPrincipalEpochStore`; transactional, like
    ``hlc_checkpoint``."""

    dlock_fences: dict[str, dict[str, int]] = attrs.field(factory=dict)
    """Route → lock key → last issued fencing token.

    Monotonic across lock generations: survives release and expiry for the
    lifetime of the :class:`MockState` (mirrors the Redis adapter's no-TTL
    fencing counter)."""

    search_snapshots: dict[str, dict[str, Any]] = attrs.field(factory=dict)
    """Route → run_id → meta dict."""

    search_snapshot_chunks: dict[str, dict[tuple[str, int], list[str]]] = attrs.field(
        factory=dict,
    )
    """Route → (run_id, chunk_index) → ordered ids."""

    graph_vertices: dict[str, dict[tuple[str, str], dict[str, Any]]] = attrs.field(
        factory=dict,
    )
    """Namespace → (vertex kind, key) → properties."""

    graph_edges: dict[str, list[dict[str, Any]]] = attrs.field(factory=dict)
    """Namespace → list of edge records (kind, endpoints, properties)."""

    durable_workflows: dict[str, dict[str, Any]] = attrs.field(factory=dict)
    durable_schedules: dict[str, dict[str, Any]] = attrs.field(factory=dict)
    durable_events: dict[str, list[Any]] = attrs.field(factory=dict)
    durable_step_memo: dict[str, Any] = attrs.field(factory=dict)
    durable_runs: dict[str, dict[str, Any]] = attrs.field(factory=dict)
    durable_run_schedules: dict[str, dict[str, Any]] = attrs.field(factory=dict)
    identity: dict[str, Any] = attrs.field(
        factory=lambda: {
            "authn": {},
            "authz": {},
            "tenants": {},
            "secrets": {},
        }
    )
    """Nested in-memory identity plane (authn, authz, tenants, secrets)."""

    authn_events: list["AuthnEvent"] = attrs.field(factory=list)
    """Authn events recorded by :class:`~forze_mock.adapters.events.RecordingAuthnEventSink`
    (test observability; appended in emission order)."""

    mvcc_version: int = attrs.field(default=0)
    """Monotonic commit counter for MVCC (snapshot/serializable) transactions."""

    mvcc_commit_log: list[tuple[int, dict[str, frozenset[Any]]]] = attrs.field(factory=list)
    """Committed write-sets ``(version, {namespace: frozenset[key]})`` for MVCC conflict
    detection. Pruned below the oldest in-flight transaction's begin-version (an entry only
    matters to a transaction that began before it), so it stays bounded across a run."""

    mvcc_active: list[int] = attrs.field(factory=list)
    """Begin-versions of in-flight MVCC transactions (one entry each), for log pruning."""

    row_locks: RowLockTable = attrs.field(factory=RowLockTable)
    """The row locks blocking-mode transactions hold (``MockDepsModule(row_locks="block")``).

    A lock table, so :meth:`clear` leaves it alone: dropping it while a transaction waits on a
    holder would let the next caller take a row that is still held."""

    __lock: threading.RLock = attrs.field(factory=threading.RLock, init=False, repr=False)
    __seq: int = attrs.field(default=0, init=False, repr=False)

    __tx_serializer: asyncio.Lock | None = attrs.field(default=None, init=False, repr=False)
    """Lazily created lock serializing strict root transactions on this state.

    Created on first use so a :class:`MockState` can be built outside an event
    loop; strict transactions expect a single event loop per state."""

    __cache_push: MockInvalidationPush = attrs.field(
        factory=MockInvalidationPush, init=False, repr=False
    )

    __durable_wakes: MockDurableRunWakes = attrs.field(
        factory=MockDurableRunWakes, init=False, repr=False
    )

    # ....................... #

    @property
    def lock(self) -> threading.RLock:
        return self.__lock

    # ....................... #

    @property
    def cache_push(self) -> MockInvalidationPush:
        """The cache ports' invalidation broadcast. Machinery, like the lock: :meth:`clear`
        keeps its subscribers and flushes them, as ``FLUSHALL`` does on Redis."""

        return self.__cache_push

    # ....................... #

    @property
    def durable_wakes(self) -> MockDurableRunWakes:
        """The wake source the mock run store announces recorded runs on. Machinery, like the
        lock: :meth:`clear` keeps its listeners."""

        return self.__durable_wakes

    # ....................... #

    @property
    def tx_serializer(self) -> asyncio.Lock:
        """Per-state :class:`asyncio.Lock` serializing strict root transactions.

        Strict mode restores a *global* snapshot on rollback, so concurrent root
        transactions cannot get per-task isolation; serializing them is the
        honest semantic (real databases serialize conflicting writers anyway).
        """

        with self.__lock:
            if self.__tx_serializer is None:
                self.__tx_serializer = asyncio.Lock()

            return self.__tx_serializer

    # ....................... #

    def snapshot_identity(self) -> dict[str, Any]:
        """Deep-copy the transaction-participating identity substores (for journal rollback).

        Identity records are mutated **in place** (e.g. ``session["revoked_at"] = now``), so
        per-key journaling can't revert them — a deep snapshot is the only faithful undo.
        Restored coarsely (whole-substore) on rollback: unlike the document / outbox / inbox
        per-entry undo, a concurrent transaction's identity write committed in the window is
        also reverted. Acceptable because identity is rarely mutated by concurrent
        transactions; use the strict manager when that matters.
        """

        with self.__lock:
            return {
                key: copy.deepcopy(self.identity.get(key, {})) for key in self.TX_IDENTITY_SUBSTORES
            }

    # ....................... #

    def restore_identity(self, snapshot: dict[str, Any]) -> None:
        """Restore the identity substores from :meth:`snapshot_identity`, in place."""

        with self.__lock:
            for key in self.TX_IDENTITY_SUBSTORES:
                self.identity[key] = copy.deepcopy(snapshot.get(key, {}))

    # ....................... #

    def next_id(self, prefix: str = "mock") -> str:
        with self.__lock:
            self.__seq += 1

            return f"{prefix}-{self.__seq}"

    # ....................... #

    def clear(self) -> None:
        """Empty every store, in place.

        In place because the adapters hold *this* object: rebinding a fresh
        :class:`MockState` would leave every resolved port writing to the old one. Derived
        from the field definitions rather than a written-out list, so a store added later is
        cleared too — a hand-maintained list is exactly the kind that silently goes stale.

        Every public field is restored to its declared default, **including scalar ones**
        like the MVCC commit counter. Skipping those would have left the derivation covering
        only factory-defaulted fields, which is the same silent gap a written-out list has:
        the next counter someone adds would quietly survive a reset.

        **Synchronisation primitives are the exception, and it is not cosmetic.** A lock table
        is machinery, not data: replacing it while a caller waits on one of its locks hands the
        next caller a *different* lock and silently breaks whatever it was serializing —
        single-flight for the striped table, per-owner write ordering for the exact one.
        Detected by the shared :class:`~forze.base.primitives.AsyncLockTable` type rather than
        by name, so a table added later is exempt without anyone remembering to say so.

        The lock, the transaction serializer and the id sequence are private and survive for
        the same reason: a reset empties the data, it does not rebuild the state's machinery
        mid-flight.

        **Containers are emptied in place, not replaced.** Adapters and open transactions
        hold references to these stores, and :meth:`restore_tx_stores` already works this
        way — replacing a container here would leave a rollback writing into a store nothing
        can read any more. What this cannot do is coordinate: a transaction that snapshotted
        before a reset still restores its own rows afterwards, because a reset is a developer
        action against a running server and not a transaction participant.
        """

        with self.__lock:
            for field in attrs.fields(type(self)):
                if field.name.startswith("_") or field.default is attrs.NOTHING:
                    continue

                current = getattr(self, field.name, None)

                if isinstance(current, AsyncLockTable):
                    continue

                fresh = _fresh_default(self, field.default)

                if not _emptied_in_place(current, fresh):
                    setattr(self, field.name, fresh)

        # Every cached value just went: a subscriber keeping copies of them must drop them.
        self.__cache_push.reset()

    # ....................... #

    def snapshot_tx_stores(self) -> MockTxSnapshot:
        """Deep-copy the transaction-participating stores (see class docstring)."""

        with self.__lock:
            return MockTxSnapshot(
                documents=copy.deepcopy(self.documents),
                outbox_rows=copy.deepcopy(self.outbox_rows),
                inbox=set(self.inbox),
                identity={
                    key: copy.deepcopy(self.identity.get(key, {}))
                    for key in self.TX_IDENTITY_SUBSTORES
                },
                # Journal-participating stores with immutable values: a shallow copy of the
                # key→value mapping is a faithful undo (values are ints / immutable tuples).
                hlc_checkpoint=dict(self.hlc_checkpoint),
                principal_epochs=dict(self.principal_epochs),
                idempotency=dict(self.idempotency),
            )

    # ....................... #

    def restore_tx_stores(self, snapshot: MockTxSnapshot) -> None:
        """Restore the participating stores from *snapshot*, in place.

        Non-participating stores are untouched (production-faithful: queues,
        blobs, caches, … do not roll back with the database). The snapshot is
        re-deep-copied so it can be restored more than once.
        """

        with self.__lock:
            self.documents.clear()
            self.documents.update(copy.deepcopy(snapshot.documents))

            self.outbox_rows.clear()
            self.outbox_rows.update(copy.deepcopy(snapshot.outbox_rows))

            self.inbox.clear()
            self.inbox.update(snapshot.inbox)

            self.hlc_checkpoint.clear()
            self.hlc_checkpoint.update(snapshot.hlc_checkpoint)

            self.principal_epochs.clear()
            self.principal_epochs.update(snapshot.principal_epochs)

            self.idempotency.clear()
            self.idempotency.update(snapshot.idempotency)

            for key in self.TX_IDENTITY_SUBSTORES:
                self.identity[key] = copy.deepcopy(snapshot.identity.get(key, {}))
