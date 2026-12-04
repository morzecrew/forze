import weakref
from collections.abc import Callable
from typing import Any, final

import attrs

from forze.application.contracts.analytics import AnalyticsDeps
from forze.application.contracts.authn import AuthnDeps
from forze.application.contracts.authz import AuthzDeps
from forze.application.contracts.cache import CacheDeps
from forze.application.contracts.counter import CounterDeps
from forze.application.contracts.dlock import DistributedLockDeps
from forze.application.contracts.document import DocumentDeps
from forze.application.contracts.domain import DomainDeps
from forze.application.contracts.dynamic_read import DynamicReadDeps
from forze.application.contracts.embeddings import EmbeddingsDeps
from forze.application.contracts.fleet import FleetDeps
from forze.application.contracts.graph import GraphDeps
from forze.application.contracts.http import HttpServiceDeps
from forze.application.contracts.idempotency import IdempotencyDeps
from forze.application.contracts.inbox import InboxDeps
from forze.application.contracts.inference import InferenceDeps
from forze.application.contracts.outbox import OutboxDeps, OutboxStagingContext
from forze.application.contracts.procedure import ProcedureDeps
from forze.application.contracts.rerank import RerankDeps
from forze.application.contracts.resilience import ResilienceDeps
from forze.application.contracts.sandbox import SandboxDeps
from forze.application.contracts.search import SearchDeps
from forze.application.contracts.series import SeriesDeps
from forze.application.contracts.storage import StorageDeps
from forze.application.contracts.stream import StreamDeps
from forze.application.contracts.tenancy import TenancyDeps
from forze.application.contracts.transaction import TransactionDeps, TxLockDeps
from forze.base.primitives import HybridLogicalClock, StrKey

from ..deps import FrozenDeps
from ..tracing import (
    bind_active_deps,
    init_runtime_tracing,
    tx_tracer_from_runtime,
)
from .active_operation import warn_if_constructed_in_operation
from .background import BackgroundOwners
from .drain import OperationDrainGate
from .drainable import Drainables
from .invocation import InvocationContext
from .lifecycle import DrainPhases, LifecycleState
from .transaction import AfterCommitErrorHandler, TransactionContext

# ----------------------- #


def _new_outbox_clock() -> HybridLogicalClock:
    # Lazy import: ``outbox/__init__`` pulls enrichment → context, so importing
    # ``outbox.clock`` at module load would cycle. The factory runs only when a
    # context is built, by which point every module is loaded.
    from ..outbox.clock import new_outbox_clock

    return new_outbox_clock()


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ExecutionContext:
    """Execution context."""

    deps: FrozenDeps
    """Dependencies container."""

    cache_operations: bool = True
    """Whether resolved operations are memoized for this scope (see
    :attr:`~forze.application.execution.runtime.ExecutionRuntime.cache_resolved_operations`)."""

    cache_ports: bool = True
    """Whether resolved dependencies are memoized for this scope — both configurable
    ports and simple deps (see
    :attr:`~forze.application.execution.runtime.ExecutionRuntime.cache_resolved_ports`)."""

    after_commit_error_handler: AfterCommitErrorHandler | None = None
    """Optional out-of-band handler notified when a post-commit callback fails on an
    already-committed transaction. The operation still returns its committed result; this
    only surfaces the failed effect (an idempotency-record write, an eager dispatch) for
    alerting/reconciliation. Must not raise. ``None`` = log only (see
    :class:`~forze.application.execution.context.transaction.AfterCommitError`)."""

    outbox_clock: HybridLogicalClock = attrs.field(factory=_new_outbox_clock)
    """This runtime's node-local HLC for causal outbox ordering. One per context, so a
    multi-runtime simulation gives each node an independent clock; a single-process app
    has the one process clock as before. See
    :mod:`forze.application.execution.outbox.clock`."""

    # ....................... #

    _resolved_op_cache: dict[int, tuple[weakref.ref[Any], dict[StrKey, Any]]] | None = attrs.field(
        default=attrs.Factory(
            lambda self: {} if self.cache_operations else None,
            takes_self=True,
        ),
        init=False,
        repr=False,
        eq=False,
        hash=False,
    )
    """Per-scope resolved-operation memo (``None`` when caching is disabled)."""

    _resolved_port_cache: dict[Any, tuple[Any, Any]] | None = attrs.field(
        default=attrs.Factory(
            lambda self: {} if self.cache_ports else None,
            takes_self=True,
        ),
        init=False,
        repr=False,
        eq=False,
        hash=False,
    )
    """Per-scope resolved-port memo: ``(dep key, route) -> (spec, port)`` (``None`` when
    caching is disabled).

    Has no max size; it stays bounded because ``route`` is a static registered spec name
    and the whole context (this dict included) is discarded when the scope ends. A future
    dynamic / per-tenant route under a long-lived scope would grow this — bound it then."""

    _resolved_simple_cache: dict[Any, Any] | None = attrs.field(
        default=attrs.Factory(
            lambda self: {} if self.cache_ports else None,
            takes_self=True,
        ),
        init=False,
        repr=False,
        eq=False,
        hash=False,
    )
    """Per-scope resolved simple-dependency memo: ``(dep key, route) -> instance``
    (``None`` when caching is disabled).

    Gated by :attr:`cache_ports`, the same flag as configurable ports: a simple dep's
    factory takes only the scope-stable ``ctx`` (no spec) and defers per-request reads to
    call time, so it is built once per scope and reused. Unlike :attr:`_resolved_port_cache`
    there is no spec to validate, so a ``(key, route)`` match alone is sufficient."""

    lifecycle_started: set[StrKey] = attrs.field(
        factory=set,
        init=False,
        repr=False,
        eq=False,
        hash=False,
    )
    """Lifecycle step ids that completed startup and were not yet shut down.

    Managed by the lifecycle runner so each step's shutdown runs at most once per
    successful startup and never without one (e.g. after a partial startup failure). Per
    step; whether startup as a whole finished is ``lifecycle.started`` (see
    :attr:`lifecycle`)."""

    # ....................... #

    tx_ctx: TransactionContext = attrs.field(factory=TransactionContext, init=False)
    """Transaction context."""

    inv_ctx: InvocationContext = attrs.field(factory=InvocationContext, init=False)
    """Invocation context."""

    drain_gate: OperationDrainGate = attrs.field(
        factory=OperationDrainGate,
        init=False,
        repr=False,
    )
    """In-flight operation accounting for graceful shutdown (see
    :mod:`~forze.application.execution.context.drain`)."""

    lifecycle: LifecycleState = attrs.field(factory=LifecycleState, init=False, repr=False)
    """Whether lifecycle startup finished and whether a drain was announced, for lifecycle
    steps to read from their hook's ``ctx`` (see
    :mod:`~forze.application.execution.context.lifecycle`)."""

    drain_phases: DrainPhases = attrs.field(factory=DrainPhases, init=False, repr=False)
    """Work steps register to run between a drain's announcement and teardown, while the
    replica still serves (see :class:`~forze.application.execution.context.lifecycle.DrainPhases`)."""

    background_owners: BackgroundOwners = attrs.field(
        factory=BackgroundOwners,
        init=False,
        repr=False,
    )
    """Registry of detached-background-work owners (e.g. document caches with early-refresh
    tasks), cancelled at shutdown before lifecycle teardown closes their clients (see
    :mod:`~forze.application.execution.context.background`)."""

    drainables: Drainables = attrs.field(
        factory=Drainables,
        init=False,
        repr=False,
    )
    """Registry of background *loops* (relays, consumers, durable pollers), brought to a clean
    stop at shutdown — between units of work, and before lifecycle teardown closes the clients
    a graceful stop may still need (see :mod:`~forze.application.execution.context.drainable`).

    Distinct from :attr:`background_owners`, which cancels detached *helper* work a port
    spawned. These are long-running workers, and cancelling one mid-unit costs an unacked
    message, an uncommitted offset, or a stranded outbox row."""

    outbox_staging: OutboxStagingContext = attrs.field(
        factory=OutboxStagingContext,
        init=False,
    )
    """Outbox staging buffer for the current request."""

    # ....................... #

    outbox: OutboxDeps = attrs.field(factory=OutboxDeps, init=False)
    """Outbox dependencies."""

    document: DocumentDeps = attrs.field(factory=DocumentDeps, init=False)
    """Document dependencies."""

    search: SearchDeps = attrs.field(factory=SearchDeps, init=False)
    """Search dependencies."""

    http: HttpServiceDeps = attrs.field(factory=HttpServiceDeps, init=False)
    """Outbound HTTP service dependencies."""

    analytics: AnalyticsDeps = attrs.field(factory=AnalyticsDeps, init=False)
    """Analytics dependencies."""

    procedure: ProcedureDeps = attrs.field(factory=ProcedureDeps, init=False)
    """Procedure dependencies (governed parametrized commands/compute; command-only)."""

    dynamic_read: DynamicReadDeps = attrs.field(factory=DynamicReadDeps, init=False)
    """Governed dynamic-read dependencies (runtime-authored statements; read-plane)."""

    cache: CacheDeps = attrs.field(factory=CacheDeps, init=False)
    """Cache dependencies."""

    counter: CounterDeps = attrs.field(factory=CounterDeps, init=False)
    """Counter dependencies."""

    series: SeriesDeps = attrs.field(factory=SeriesDeps, init=False)
    """Series dependencies (an app's own numbers over time)."""

    storage: StorageDeps = attrs.field(factory=StorageDeps, init=False)
    """Storage dependencies."""

    graph: GraphDeps = attrs.field(factory=GraphDeps, init=False)
    """Graph database dependencies."""

    embeddings: EmbeddingsDeps = attrs.field(factory=EmbeddingsDeps, init=False)
    """Embeddings dependencies."""

    inference: InferenceDeps = attrs.field(factory=InferenceDeps, init=False)
    """Inference dependencies (typed model invocation; read-plane)."""

    rerank: RerankDeps = attrs.field(factory=RerankDeps, init=False)
    """Rerank dependencies (scoring retrieved texts against a query; read-plane)."""

    sandbox: SandboxDeps = attrs.field(factory=SandboxDeps, init=False)
    """Sandbox dependencies (governed out-of-process execution; command-plane)."""

    dlock: DistributedLockDeps = attrs.field(factory=DistributedLockDeps, init=False)
    """Distributed lock dependencies."""

    fleet: FleetDeps = attrs.field(factory=FleetDeps, init=False)
    """Fleet membership dependencies."""

    stream: StreamDeps = attrs.field(factory=StreamDeps, init=False)
    """Offset-log (commit sub-model) stream dependencies."""

    tenancy: TenancyDeps = attrs.field(factory=TenancyDeps, init=False)
    """Tenancy dependencies."""

    authz: AuthzDeps = attrs.field(factory=AuthzDeps, init=False)
    """Authorization dependencies."""

    authn: AuthnDeps = attrs.field(factory=AuthnDeps, init=False)
    """Authentication dependencies."""

    transaction: TransactionDeps = attrs.field(factory=TransactionDeps, init=False)
    """Transaction dependencies."""

    tx_locks: TxLockDeps = attrs.field(factory=TxLockDeps, init=False)
    """Transaction-scoped lock dependencies, per transaction route."""

    resilience: ResilienceDeps = attrs.field(factory=ResilienceDeps, init=False)
    """Resilience policy pipeline dependencies."""

    idempotency: IdempotencyDeps = attrs.field(factory=IdempotencyDeps, init=False)
    """Idempotency dependencies."""

    domain: DomainDeps = attrs.field(factory=DomainDeps, init=False)
    """Domain-event dispatch dependencies."""

    inbox: InboxDeps = attrs.field(factory=InboxDeps, init=False)
    """Inbox (consumer-side dedup) dependencies."""

    # ....................... #

    @property
    def doc(self) -> DocumentDeps:
        """Document dependencies (alias for :attr:`document`)."""

        return self.document

    # ....................... #

    def cached_operation(self, registry: object, op: StrKey) -> Any | None:
        """Return the operation *registry* resolved for *op* in this scope, or ``None``.

        ``None`` means either a cache miss or caching disabled; callers resolve
        and then call :meth:`store_operation`. Entries are per registry: two
        registries that share an operation key keep separate resolved operations.
        """

        cache = self._resolved_op_cache

        if cache is None:
            return None

        entry = cache.get(id(registry))

        if entry is None or entry[0]() is not registry:
            return None

        return entry[1].get(op)

    # ....................... #

    def store_operation(self, registry: object, op: StrKey, resolved: Any) -> None:
        """Memoize the operation *registry* resolved for *op* (no-op when disabled).

        *registry* is held weakly: once it is collected its entries are dropped, so a
        registry frozen per call does not accumulate in a long-lived scope.
        """

        cache = self._resolved_op_cache

        if cache is None:
            return

        key = id(registry)
        entry = cache.get(key)

        if entry is None or entry[0]() is not registry:

            def _release(ref: weakref.ref[Any], key: int = key) -> None:
                if (current := cache.get(key)) is not None and current[0] is ref:
                    del cache[key]

            entry = (weakref.ref(registry, _release), {})
            cache[key] = entry

        entry[1][op] = resolved

    # ....................... #

    def cached_port(self, key: Any, spec: Any) -> Any | None:
        """Return a memoized port for ``key`` if cached for an *equal* ``spec``.

        Spec match uses an identity fast-path, then value equality — spec types
        are frozen attrs classes, so per-call-constructed but structurally equal
        specs still hit the cache. Returns ``None`` on a miss, a spec mismatch,
        or when caching is disabled; callers resolve and then call
        :meth:`store_port`.
        """

        cache = self._resolved_port_cache

        if cache is None:
            return None

        entry = cache.get(key)

        if entry is not None and (entry[0] is spec or entry[0] == spec):
            return entry[1]

        return None

    # ....................... #

    def store_port(self, key: Any, spec: Any, port: Any) -> None:
        """Memoize a resolved port for this scope (no-op when disabled).

        Stores ``(spec, port)`` keyed by ``(dep key, route)``; a later resolve with a
        non-equal spec on the same key rebuilds and replaces the entry.
        """

        cache = self._resolved_port_cache

        if cache is not None:
            cache[key] = (spec, port)

    # ....................... #

    def cached_simple(self, key: Any) -> Any | None:
        """Return a memoized simple dependency for ``(dep key, route)``, or ``None``.

        ``None`` means a cache miss or caching disabled; callers resolve and then call
        :meth:`store_simple`. Simple deps take no spec, so a key match is sufficient
        (unlike :meth:`cached_port`).
        """

        cache = self._resolved_simple_cache

        return cache.get(key) if cache is not None else None

    # ....................... #

    def store_simple(self, key: Any, value: Any) -> None:
        """Memoize a resolved simple dependency for this scope (no-op when disabled)."""

        cache = self._resolved_simple_cache

        if cache is not None:
            cache[key] = value

    # ....................... #

    def __attrs_post_init__(self) -> None:
        warn_if_constructed_in_operation()

        bind_active_deps(self.deps)
        init_runtime_tracing(self.deps)

        self.outbox.lock(self)
        self.document.lock(self)
        self.search.lock(self)
        self.http.lock(self)
        self.analytics.lock(self)
        self.procedure.lock(self)
        self.dynamic_read.lock(self)
        self.cache.lock(self)
        self.counter.lock(self)
        self.series.lock(self)
        self.storage.lock(self)
        self.graph.lock(self)
        self.embeddings.lock(self)
        self.inference.lock(self)
        self.rerank.lock(self)
        self.sandbox.lock(self)
        self.dlock.lock(self)
        self.fleet.lock(self)
        self.stream.lock(self)
        self.tenancy.lock(self)
        self.authz.lock(self)
        self.authn.lock(self)
        self.transaction.lock(self)
        self.tx_locks.lock(self)
        self.resilience.lock(self)
        self.idempotency.lock(self)
        self.domain.lock(self)
        self.inbox.lock(self)

        self.tx_ctx.lock(
            self.transaction,
            tx_tracer=tx_tracer_from_runtime(self.deps.runtime_tracer),
            after_commit_error_handler=self.after_commit_error_handler,
            outbox_staging=self.outbox_staging,
        )


# ....................... #

ExecutionContextFactory = Callable[[], ExecutionContext]
"""Factory callable for creating :class:`ExecutionContext` instances.

Invoke it once per runtime scope. Context objects own per-instance
:class:`~contextvars.ContextVar` state (e.g. the per-route outbox staging buffers) and
per-scope caches, so creating execution contexts repeatedly — per request, per
operation — is **not** a supported mode: stale per-instance ``ContextVar``s cannot be
cleaned from still-referenced ``Context`` objects. One context per runtime scope; see
:class:`~forze.base.primitives.ContextualBuffer` for the rationale. Enforced as a
tripwire: constructing a context while an operation is executing logs a warning (see
:mod:`forze.application.execution.context.active_operation`).
"""
