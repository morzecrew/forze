"""OpenTelemetry instrumentation for Forze operations.

``instrument_operations`` wraps every operation in a registry with a span + metrics, using
the existing per-operation ``wrap`` middleware seam — no engine changes. OpenTelemetry is a
core dependency (the logging layer already uses it), so this is built in, not an optional
extra. Emits via the global OpenTelemetry providers — configure the SDK + exporter in your
app.
"""

import os
import threading
from collections.abc import Callable, Iterable, Mapping
from time import perf_counter
from typing import TYPE_CHECKING, Any

from forze.application._logger import logger
from forze.application.contracts.crypto import (
    PLAINTEXT_PLANES,
    CryptoKeyringStats,
    plaintext_reads,
)
from forze.application.contracts.execution import (
    Middleware,
    MiddlewareFactory,
    MiddlewareStep,
)
from forze.application.contracts.pools import (
    ConnectionPoolStats,
    SupportsConnectionPoolStats,
)
from forze.application.contracts.tenancy import TenantPoolStats

# OpenTelemetry is imported lazily inside the ``instrument_*`` functions below so that
# merely importing this module (it is re-exported from ``forze.application.execution``)
# does not pull ``opentelemetry`` into the import path of an uninstrumented app.
from forze.base.exceptions import CoreException, exc, is_server_error_kind

from ._process_clock import process_cpu_seconds
from .context.invocation import InvocationSurface
from .operations.registry import OperationRegistry
from .resilience import InProcessResilienceExecutor

if TYPE_CHECKING:
    from opentelemetry.metrics import (
        CallbackOptions,
        Counter,
        Histogram,
        Meter,
    )
    from opentelemetry.trace import Tracer

    from .context import ExecutionContext

# ----------------------- #

_TELEMETRY_STEP_ID = "otel.telemetry"

_TELEMETRY_PRIORITY = -1_000_000
"""Lowest priority → outermost wrap, so the span measures the whole operation."""

OPERATIONS_COUNTER = "forze.operations"
DURATION_HISTOGRAM = "forze.operation.duration"

RESILIENCE_EVENTS_COUNTER = "forze.resilience.events"
BREAKER_STATE_GAUGE = "forze.resilience.breaker.state"
BULKHEAD_QUEUE_GAUGE = "forze.resilience.bulkhead.queue_depth"
BULKHEAD_LIMIT_GAUGE = "forze.resilience.bulkhead.limit"
BULKHEAD_IN_USE_GAUGE = "forze.resilience.bulkhead.in_use"
HEDGE_DELAY_GAUGE = "forze.resilience.hedge.delay"

CRYPTO_DATA_KEYS_GENERATED_COUNTER = "forze.crypto.data_keys.generated"
CRYPTO_DATA_KEYS_UNWRAPPED_COUNTER = "forze.crypto.data_keys.unwrapped"
CRYPTO_CACHE_HITS_COUNTER = "forze.crypto.cache.hits"
CRYPTO_COLD_MISS_COUNTER = "forze.crypto.cold_miss"
CRYPTO_BUDGET_ROTATIONS_COUNTER = "forze.crypto.budget_rotations"
CRYPTO_FENCED_FILLS_COUNTER = "forze.crypto.fenced_fills"
CRYPTO_UNSCOPED_DECRYPTS_COUNTER = "forze.crypto.unscoped_decrypts"
CRYPTO_REVOCATIONS_COUNTER = "forze.crypto.revocations"
CRYPTO_LEGACY_READS_COUNTER = "forze.crypto.legacy_reads"
CRYPTO_PLAINTEXT_REJECTED_COUNTER = "forze.crypto.plaintext_rejected"

TENANT_POOL_SIZE_GAUGE = "forze.tenancy.pool.size"
TENANT_POOL_CAPACITY_GAUGE = "forze.tenancy.pool.capacity"
TENANT_POOL_CREATED_COUNTER = "forze.tenancy.pool.created"
TENANT_POOL_DISPOSED_COUNTER = "forze.tenancy.pool.disposed"
TENANT_POOL_EVICTED_COUNTER = "forze.tenancy.pool.evicted_explicit"

CONNECTION_POOL_IN_USE_GAUGE = "forze.connection_pool.in_use"
CONNECTION_POOL_IDLE_GAUGE = "forze.connection_pool.idle"
CONNECTION_POOL_MAX_GAUGE = "forze.connection_pool.max"
CONNECTION_POOL_WAITING_GAUGE = "forze.connection_pool.waiting"

# OpenTelemetry process semantic-convention names, not ``forze.*``: stock dashboards match.
PROCESS_CPU_TIME_COUNTER = "process.cpu.time"
PROCESS_MEMORY_USAGE_COUNTER = "process.memory.usage"

_PROC_STATM = "/proc/self/statm"
_STATM_ERRORS = (OSError, ValueError, IndexError)
"""Missing (not Linux), unreadable or malformed ``statm``."""

_BREAKER_PHASE_VALUES: dict[str, int] = {
    "breaker_close": 0,
    "breaker_half_open": 1,
    "breaker_open": 2,
}
"""Breaker gauge encoding: 0 = closed, 1 = half-open, 2 = open."""

# ....................... #


def instrument_operations(
    registry: OperationRegistry,
    *,
    tracer: "Tracer | None" = None,
    meter: "Meter | None" = None,
) -> OperationRegistry:
    """Instrument every operation in *registry* with an OpenTelemetry span + metrics.

    Returns a new registry (call before ``.freeze()``). Each operation runs inside a span
    named by its key (attributes: kind, execution/correlation/causation ids, tenant,
    principal), and records a request counter (``forze.operations``) and a duration
    histogram (``forze.operation.duration``, ms), labelled by operation / kind / outcome.

    Emits via the global OTel providers unless *tracer* / *meter* are supplied — configure
    the OTel SDK + exporter in your app. Pair with ``configure_logging(otel_config=...)`` to
    correlate logs to the active span.
    """

    from opentelemetry import metrics, trace

    tracer = tracer or trace.get_tracer("forze")
    meter = meter or metrics.get_meter("forze")

    counter = meter.create_counter(
        OPERATIONS_COUNTER,
        unit="1",
        description="Count of Forze operations executed.",
    )
    duration = meter.create_histogram(
        DURATION_HISTOGRAM,
        unit="ms",
        description="Duration of Forze operations in milliseconds.",
    )

    for op in registry.operation_keys():
        step = MiddlewareStep(
            id=_TELEMETRY_STEP_ID,
            priority=_TELEMETRY_PRIORITY,
            factory=_telemetry_factory(str(op), tracer, counter, duration),
        )
        registry = registry.bind(op).bind_outer().wrap(step).finish(deep=True)

    return registry


# ....................... #


def instrument_resilience(
    executor: InProcessResilienceExecutor,
    *,
    meter: "Meter | None" = None,
) -> InProcessResilienceExecutor:
    """Export the executor's resilience events as always-on OpenTelemetry metrics.

    Attaches a metrics sink to *executor* (returned for chaining) — unlike the
    runtime-trace events, these are **independent of the tracing gate**, so a
    production process with tracing off still reports:

    - ``forze.resilience.events`` (counter): every event, labelled by
      ``forze.event`` / ``forze.policy`` / ``forze.route`` — retry attempts,
      timeouts, rate-limit/bulkhead rejections, budget exhaustion, breaker
      transitions. Note ``breaker_open`` counts the open *transition* and every
      admission rejected while open, so its rate tracks shed load.
    - ``forze.resilience.breaker.state`` (gauge): per policy/route breaker
      phase (0 = closed, 1 = half-open, 2 = open). Reported on transitions and
      on rejected admissions; a breaker that never tripped reports nothing
      (closed by absence).
    - ``forze.resilience.bulkhead.queue_depth`` (observable gauge): calls
      queued behind each bulkhead's semaphore, sampled at collection time.
      State appears lazily once a bulkhead-bearing policy is first used.
    - ``forze.resilience.bulkhead.limit`` (observable gauge): the concurrency
      limit per bulkhead — a fixed bulkhead's cap, or the current AIMD or
      Gradient2 limit (``bulkhead_backoff`` events in the counter mark each
      AIMD multiplicative decrease).
    - ``forze.resilience.bulkhead.in_use`` (observable gauge): calls holding a
      slot in each bulkhead right now, so ``in_use / limit`` is the occupancy
      of every bulkhead kind.
    - ``forze.resilience.hedge.delay`` (observable gauge): the effective
      adaptive hedge delay in seconds — the windowed P² quantile estimate,
      clamped by the strategy's floor/cap. Appears once an adaptive-delay
      hedge policy is first used.

    Emits via the global OTel meter unless *meter* is supplied. Call once at
    assembly time, alongside :func:`instrument_operations`.
    """

    from opentelemetry import metrics
    from opentelemetry.metrics import Observation

    meter = meter or metrics.get_meter("forze")

    events = meter.create_counter(
        RESILIENCE_EVENTS_COUNTER,
        unit="1",
        description="Count of resilience events (retries, rejections, breaker transitions).",
    )
    breaker_state = meter.create_gauge(
        BREAKER_STATE_GAUGE,
        unit="1",
        description="Circuit breaker phase per policy/route (0=closed, 1=half-open, 2=open).",
    )

    def _sink(event: str, policy: str, route: str | None) -> None:
        labels: dict[str, str] = {"forze.policy": policy}

        if route is not None:
            labels["forze.route"] = route

        events.add(1, {**labels, "forze.event": event})

        phase = _BREAKER_PHASE_VALUES.get(event)

        if phase is not None:
            breaker_state.set(phase, labels)

    def _observe_queue_depth(_options: "CallbackOptions") -> Iterable[Observation]:
        for policy, route, waiting in executor.bulkhead_queue_depths():
            labels = {"forze.policy": policy}

            if route is not None:
                labels["forze.route"] = route

            yield Observation(waiting, labels)

    meter.create_observable_gauge(
        BULKHEAD_QUEUE_GAUGE,
        callbacks=[_observe_queue_depth],
        unit="1",
        description="Calls queued behind each bulkhead's semaphore.",
    )

    def _observe_limits(_options: "CallbackOptions") -> Iterable[Observation]:
        for policy, route, _in_use, limit in executor.bulkhead_occupancy():
            labels = {"forze.policy": policy}

            if route is not None:
                labels["forze.route"] = route

            yield Observation(limit, labels)

    meter.create_observable_gauge(
        BULKHEAD_LIMIT_GAUGE,
        callbacks=[_observe_limits],
        unit="1",
        description="Concurrency limit per bulkhead (fixed cap, or current AIMD/Gradient2 limit).",
    )

    def _observe_in_use(_options: "CallbackOptions") -> Iterable[Observation]:
        for policy, route, in_use, _limit in executor.bulkhead_occupancy():
            labels = {"forze.policy": policy}

            if route is not None:
                labels["forze.route"] = route

            yield Observation(in_use, labels)

    meter.create_observable_gauge(
        BULKHEAD_IN_USE_GAUGE,
        callbacks=[_observe_in_use],
        unit="1",
        description="Calls holding a slot in each bulkhead right now.",
    )

    def _observe_hedge_delays(_options: "CallbackOptions") -> Iterable[Observation]:
        for policy, route, delay in executor.hedge_delays():
            labels = {"forze.policy": policy}

            if route is not None:
                labels["forze.route"] = route

            yield Observation(delay, labels)

    meter.create_observable_gauge(
        HEDGE_DELAY_GAUGE,
        callbacks=[_observe_hedge_delays],
        unit="s",
        description="Effective adaptive hedge delay (P² quantile estimate) per policy/route.",
    )

    executor.set_metrics_sink(_sink)

    return executor


# ....................... #


def instrument_tenant_pools(
    pools: dict[str, Any],
    *,
    meter: "Meter | None" = None,
) -> None:
    """Export tenant pool churn counters as OpenTelemetry observable metrics.

    *pools* maps a label (e.g. ``"postgres"``) to anything exposing
    ``pool_stats() -> TenantPoolStats`` — every routed client does. Emits, per
    pool (labelled ``forze.client``):

    - ``forze.tenancy.pool.size`` / ``forze.tenancy.pool.capacity`` (gauges)
    - ``forze.tenancy.pool.created`` / ``….disposed`` /
      ``….evicted_explicit`` (cumulative observable counters)

    The alert that matters: a sustained ``created`` rate while ``size`` sits
    at ``capacity`` is LRU thrash — hot tenants' pools evicted by cold
    one-off traffic, each rebuild paying full connection establishment. That
    signal is what gates any future admission-policy work on the registries.

    Emits via the global OTel meter unless *meter* is supplied. Call once at
    assembly time, alongside the other ``instrument_*`` calls.
    """

    from opentelemetry import metrics
    from opentelemetry.metrics import Observation

    meter = meter or metrics.get_meter("forze")

    def _observe(
        pick: Callable[[TenantPoolStats], int],
    ) -> Callable[["CallbackOptions"], Iterable[Observation]]:
        def callback(_options: "CallbackOptions") -> Iterable[Observation]:
            for label, client in pools.items():
                stats: TenantPoolStats = client.pool_stats()

                yield Observation(pick(stats), {"forze.client": label})

        return callback

    meter.create_observable_gauge(
        TENANT_POOL_SIZE_GAUGE,
        callbacks=[_observe(lambda s: s.size)],
        unit="1",
        description="Live tenant pools per routed client.",
    )
    meter.create_observable_gauge(
        TENANT_POOL_CAPACITY_GAUGE,
        callbacks=[_observe(lambda s: s.capacity)],
        unit="1",
        description="Tenant pool capacity (max_cached_tenants) per routed client.",
    )
    meter.create_observable_counter(
        TENANT_POOL_CREATED_COUNTER,
        callbacks=[_observe(lambda s: s.created)],
        unit="1",
        description="Cumulative tenant pool creations.",
    )
    meter.create_observable_counter(
        TENANT_POOL_DISPOSED_COUNTER,
        callbacks=[_observe(lambda s: s.disposed)],
        unit="1",
        description="Cumulative tenant pool disposals.",
    )
    meter.create_observable_counter(
        TENANT_POOL_EVICTED_COUNTER,
        callbacks=[_observe(lambda s: s.evicted_explicit)],
        unit="1",
        description="Cumulative explicit tenant evictions (rotation signals).",
    )


# ....................... #


def instrument_connection_pools(
    clients: Mapping[str, SupportsConnectionPoolStats],
    *,
    meter: "Meter | None" = None,
) -> None:
    """Export each client's connection pool as OpenTelemetry observable gauges.

    *clients* maps a label you choose (e.g. ``"postgres"``) to a client implementing
    :class:`~forze.application.contracts.pools.SupportsConnectionPoolStats`: ``PostgresClient``,
    ``RedisClient`` or ``MongoClient``. Emits, per client (labelled ``forze.client``):

    - ``forze.connection_pool.in_use``: connections checked out, or being opened;
    - ``forze.connection_pool.idle``: connections in the pool not checked out;
    - ``forze.connection_pool.max``: the configured cap, absent for a pool without one;
    - ``forze.connection_pool.waiting``: callers queued for a connection, where the
      driver exposes it.

    A client with no open pool (before ``initialize``, after ``close``) reports nothing.
    Each gauge takes its own snapshot, so one collection's ``in_use`` and ``idle`` can come
    from moments apart while the pool changes.

    One series per client, never per tenant: a routed client keeps a pool per tenant and
    does not implement the protocol, so its connections are not exported.
    :func:`instrument_tenant_pools` reports only its pool cache (size and churn).

    The alert that matters: ``in_use`` pinned at ``max`` means the pool is exhausted. A pool
    that queues callers (psycopg_pool, pymongo, redis-py's ``BlockingConnectionPool``) lets
    them wait until they time out, while a plain redis-py ``ConnectionPool`` refuses the
    next checkout at once. Where ``waiting`` is exported, above zero across scrapes shows the
    queue itself. ``in_use`` that climbs under steady load and never falls back is a
    connection that is never returned. On Postgres, a database that is down looks the same:
    the pool's reconnect attempts hold ``in_use`` at ``max`` while callers wait, so pair the
    alert with a connectivity signal.

    Emits via the global OTel meter unless *meter* is supplied. Call once at assembly
    time, alongside the other ``instrument_*`` calls.

    :raises CoreException: ``configuration`` when a client does not implement the
        protocol; otherwise every collection would fail on it without a word.
    """

    from opentelemetry import metrics
    from opentelemetry.metrics import Observation

    clients = dict(clients)

    for label, client in clients.items():
        if not isinstance(client, SupportsConnectionPoolStats):
            raise exc.configuration(
                f"Client {label!r} ({type(client).__name__}) does not report connection pool "
                "stats: it has no connection_pool_stats() method.",
            )

    meter = meter or metrics.get_meter("forze")

    def _observe(
        pick: Callable[[ConnectionPoolStats], int | None],
    ) -> Callable[["CallbackOptions"], Iterable[Observation]]:
        def callback(_options: "CallbackOptions") -> Iterable[Observation]:
            for label, client in clients.items():
                stats = client.connection_pool_stats()

                if stats is None:
                    continue

                value = pick(stats)

                if value is not None:
                    yield Observation(value, {"forze.client": label})

        return callback

    meter.create_observable_gauge(
        CONNECTION_POOL_IN_USE_GAUGE,
        callbacks=[_observe(lambda s: s.in_use)],
        unit="1",
        description="Connections checked out of, or being opened by, the client's pool.",
    )
    meter.create_observable_gauge(
        CONNECTION_POOL_IDLE_GAUGE,
        callbacks=[_observe(lambda s: s.idle)],
        unit="1",
        description="Connections in the client's pool not checked out.",
    )
    meter.create_observable_gauge(
        CONNECTION_POOL_MAX_GAUGE,
        callbacks=[_observe(lambda s: s.max_size)],
        unit="1",
        description="Configured cap on the connections in the client's pool.",
    )
    meter.create_observable_gauge(
        CONNECTION_POOL_WAITING_GAUGE,
        callbacks=[_observe(lambda s: s.waiting)],
        unit="1",
        description="Callers queued for a connection from the client's pool.",
    )


# ....................... #


def instrument_process(*, meter: "Meter | None" = None) -> None:
    """Export this process's CPU time and resident memory as OpenTelemetry metrics.

    Names follow OpenTelemetry's process semantic conventions:

    - ``process.cpu.time`` (observable counter, ``s``, labelled ``cpu.mode`` —
      ``user`` / ``system``): cumulative CPU time from :func:`os.times`, so ``rate()``
      gives the cores this process uses.
    - ``process.memory.usage`` (observable up-down counter, ``By``): resident memory,
      ``/proc/self/statm``'s resident pages times the page size. **Linux only**: elsewhere
      the standard library has only the peak (``ru_maxrss``), so the instrument is not
      registered rather than exporting a peak as the current value. A ``statm`` that is
      missing or malformed at registration skips it too; one that fails later yields no
      point and logs one warning.

    Each collection costs one syscall and a small ``/proc`` read, no subprocess. The OTel
    Prometheus exporter renders them as ``process_cpu_time_seconds_total`` and
    ``process_memory_usage_bytes``.
    For more (open files, threads, I/O), use ``opentelemetry-instrumentation-system-metrics``.

    Emits via the global OTel meter unless *meter* is supplied. Call once per process,
    alongside the other ``instrument_*`` calls; a repeat on the same meter adds nothing,
    as the SDK keeps the first instruments and drops the new callbacks.
    """

    from opentelemetry import metrics
    from opentelemetry.metrics import Observation

    meter = meter or metrics.get_meter("forze")

    def _observe_cpu(_options: "CallbackOptions") -> Iterable[Observation]:
        user, system = process_cpu_seconds()

        yield Observation(user, {"cpu.mode": "user"})
        yield Observation(system, {"cpu.mode": "system"})

    meter.create_observable_counter(
        PROCESS_CPU_TIME_COUNTER,
        callbacks=[_observe_cpu],
        unit="s",
        description="CPU time consumed by this process, per mode.",
    )

    try:
        _resident_pages()
        page_size = os.sysconf("SC_PAGE_SIZE")

    except _STATM_ERRORS:
        return

    # Never released: the first reader to fail warns, even with several readers collecting.
    warned = threading.Lock()

    def _observe_memory(_options: "CallbackOptions") -> Iterable[Observation]:
        try:
            resident = _resident_pages() * page_size

        except _STATM_ERRORS as error:
            if warned.acquire(blocking=False):
                logger.warning("Cannot read %s for process.memory.usage: %s", _PROC_STATM, error)

            return

        yield Observation(resident)

    meter.create_observable_up_down_counter(
        PROCESS_MEMORY_USAGE_COUNTER,
        callbacks=[_observe_memory],
        unit="By",
        description="Resident memory of this process.",
    )


# ....................... #


def _resident_pages() -> int:
    with open(_PROC_STATM, "rb") as statm:
        return int(statm.read().split()[1])


# ....................... #


def instrument_crypto(
    keyrings: dict[str, Any],
    *,
    meter: "Meter | None" = None,
) -> None:
    """Export each keyring's KMS + cache counters as OpenTelemetry observable metrics.

    *keyrings* maps a label (e.g. ``"default"``) to anything exposing
    ``stats() -> CryptoKeyringStats`` — every ``Keyring`` does. Emits, per keyring
    (labelled ``forze.keyring``):

    - ``forze.crypto.data_keys.generated`` / ``….unwrapped`` (observable counters):
      KMS round-trips on the encrypt / decrypt paths (cache misses — DEK wraps / unwraps).
    - ``forze.crypto.cache.hits`` (observable counter, labelled ``forze.crypto.path``
      ∈ ``encrypt`` / ``decrypt``): data keys reused without a KMS call. Hit ratio is
      ``hits / (hits + the matching generated|unwrapped)`` — composed downstream, never
      precomputed, so it aggregates correctly across processes.
    - ``forze.crypto.cold_miss`` (observable counter): synchronous (en|de)crypts that hit
      a cold cache and raised ``cipher_not_warm`` (a missing async pre-pass). The alert
      that matters — it should sit at ~0; a sustained rate means a gateway read/write path
      is skipping ``warm`` / ``ensure_unwrapped``.
    - ``forze.crypto.budget_rotations`` (observable counter): active data keys retired by
      their use bound, byte bound or TTL.
    - ``forze.crypto.fenced_fills`` (observable counter): fills kept out of the cache because
      a purge or revocation ran while their KMS call was out.
    - ``forze.crypto.unscoped_decrypts`` (observable counter): decrypts that named no scope
      (``decrypt_unscoped``), so no key id was authorized.
    - ``forze.crypto.revocations`` (observable counter): keyring revocations, a forked
      child's included.

    And for the process as a whole, labelled ``forze.crypto.plane`` alone (``fields``,
    ``storage``, ``outbox``, …), one series per plane:

    - ``forze.crypto.legacy_reads`` (observable counter): values that were not ciphertext and
      that an encrypting source tolerated. It stops rising on a plane once its legacy data is
      re-sealed: its rate sits at 0, while the count keeps what was read before.
    - ``forze.crypto.plaintext_rejected`` (observable counter): such values a source refused.

    Emits via the global OTel meter unless *meter* is supplied. Call once at assembly
    time, alongside the other ``instrument_*`` calls.
    """

    from opentelemetry import metrics
    from opentelemetry.metrics import Observation

    meter = meter or metrics.get_meter("forze")

    def _observe(
        pick: Callable[[CryptoKeyringStats], int],
    ) -> Callable[["CallbackOptions"], Iterable[Observation]]:
        def callback(_options: "CallbackOptions") -> Iterable[Observation]:
            for label, keyring in keyrings.items():
                stats: CryptoKeyringStats = keyring.stats()

                yield Observation(pick(stats), {"forze.keyring": label})

        return callback

    meter.create_observable_counter(
        CRYPTO_DATA_KEYS_GENERATED_COUNTER,
        callbacks=[_observe(lambda s: s.data_keys_generated)],
        unit="1",
        description="Cumulative KMS data-key generations (encrypt-path cache misses).",
    )
    meter.create_observable_counter(
        CRYPTO_DATA_KEYS_UNWRAPPED_COUNTER,
        callbacks=[_observe(lambda s: s.data_keys_unwrapped)],
        unit="1",
        description="Cumulative KMS data-key unwraps (decrypt-path cache misses).",
    )

    def _observe_hits(_options: "CallbackOptions") -> Iterable[Observation]:
        for label, keyring in keyrings.items():
            stats: CryptoKeyringStats = keyring.stats()

            yield Observation(
                stats.encrypt_cache_hits,
                {"forze.keyring": label, "forze.crypto.path": "encrypt"},
            )
            yield Observation(
                stats.decrypt_cache_hits,
                {"forze.keyring": label, "forze.crypto.path": "decrypt"},
            )

    meter.create_observable_counter(
        CRYPTO_CACHE_HITS_COUNTER,
        callbacks=[_observe_hits],
        unit="1",
        description="Cumulative data-key cache hits (no KMS call), per encrypt/decrypt path.",
    )
    meter.create_observable_counter(
        CRYPTO_COLD_MISS_COUNTER,
        callbacks=[_observe(lambda s: s.cold_misses)],
        unit="1",
        description="Cumulative synchronous cipher cold misses (cipher_not_warm).",
    )
    meter.create_observable_counter(
        CRYPTO_BUDGET_ROTATIONS_COUNTER,
        callbacks=[_observe(lambda s: s.budget_rotations)],
        unit="1",
        description="Cumulative active data keys retired by their use bound, byte bound or TTL.",
    )
    meter.create_observable_counter(
        CRYPTO_FENCED_FILLS_COUNTER,
        callbacks=[_observe(lambda s: s.fenced_fills)],
        unit="1",
        description="Cumulative fills kept out of the cache by a purge or revocation.",
    )
    meter.create_observable_counter(
        CRYPTO_UNSCOPED_DECRYPTS_COUNTER,
        callbacks=[_observe(lambda s: s.unscoped_decrypts)],
        unit="1",
        description="Cumulative decrypts that named no scope (no key id authorized).",
    )
    meter.create_observable_counter(
        CRYPTO_REVOCATIONS_COUNTER,
        callbacks=[_observe(lambda s: s.revocations)],
        unit="1",
        description="Cumulative keyring revocations.",
    )

    def _observe_plaintext(
        pick: Callable[[tuple[Mapping[str, int], Mapping[str, int]]], Mapping[str, int]],
    ) -> Callable[["CallbackOptions"], Iterable[Observation]]:
        def callback(_options: "CallbackOptions") -> Iterable[Observation]:
            counts = pick(plaintext_reads())

            for plane in sorted(PLAINTEXT_PLANES):
                yield Observation(counts.get(plane, 0), {"forze.crypto.plane": plane})

        return callback

    meter.create_observable_counter(
        CRYPTO_LEGACY_READS_COUNTER,
        callbacks=[_observe_plaintext(lambda c: c[0])],
        unit="1",
        description="Cumulative values that were not ciphertext and that a source tolerated.",
    )
    meter.create_observable_counter(
        CRYPTO_PLAINTEXT_REJECTED_COUNTER,
        callbacks=[_observe_plaintext(lambda c: c[1])],
        unit="1",
        description="Cumulative values that were not ciphertext and that a source refused.",
    )


# ....................... #


def _telemetry_factory(
    op_name: str,
    tracer: "Tracer",
    counter: "Counter",
    duration: "Histogram",
) -> MiddlewareFactory:
    from opentelemetry import context as otel_context
    from opentelemetry.trace import Status, StatusCode, set_span_in_context

    # Built once per operation, not per call: the metric labels of each kind and outcome.
    labels = {
        kind: {
            outcome: {
                "forze.operation": op_name,
                "forze.operation.kind": kind,
                "forze.outcome": outcome,
            }
            for outcome in ("success", "failed", "error")
        }
        for kind in ("query", "command")
    }

    def factory(ctx: "ExecutionContext") -> Middleware[Any, Any]:
        async def middleware(
            next: Any,
            args: Any,
        ) -> Any:
            kind = "query" if ctx.inv_ctx.is_read_only() else "command"

            start = perf_counter()
            outcome = "success"

            # What ``start_as_current_span`` does, without its two generator context managers.
            span = tracer.start_span(
                op_name,
                attributes=_span_attributes(ctx, op_name, kind),
                # Classified below, as the port spans do: OTel's own handling would mark
                # every failure an error and record a server error's exception twice.
                record_exception=False,
                set_status_on_exception=False,
            )
            token = otel_context.attach(set_span_in_context(span))

            try:
                return await next(args)

            except BaseException as exc:
                # Classify like the port spans: a client-class domain failure
                # (validation, not-found, conflict, precondition — a 4xx kind the
                # caller may handle) is an *expected* outcome recorded as ``failed``
                # with a clean span, so error-rate alerting on
                # ``forze.operations{forze.outcome="error"}`` tracks genuine faults.
                # A 5xx CoreException (but ``unavailable``, an operator-chosen
                # state) or any other exception paints the span red.
                if isinstance(exc, CoreException) and not is_server_error_kind(exc.kind):
                    outcome = "failed"

                else:
                    outcome = "error"
                    span.record_exception(exc)
                    span.set_status(Status(StatusCode.ERROR))

                raise

            finally:
                try:
                    elapsed_ms = (perf_counter() - start) * 1000.0
                    out = labels[kind][outcome]
                    # Recorded while the span is current, so a trace-based exemplar filter
                    # still links the points to it.
                    counter.add(1, out)
                    duration.record(elapsed_ms, out)

                finally:
                    otel_context.detach(token)
                    span.end()

        return middleware

    return factory


# ....................... #


def _span_attributes(ctx: "ExecutionContext", op_name: str, kind: str) -> dict[str, str]:
    attributes: dict[str, str] = {
        "forze.operation": op_name,
        "forze.operation.kind": kind,
    }

    metadata = ctx.inv_ctx.get_metadata()

    if metadata is None:
        attributes["forze.invocation_surface"] = InvocationSurface.UNKNOWN.value

    else:
        attributes["forze.invocation_surface"] = metadata.surface
        attributes["forze.execution_id"] = str(metadata.execution_id)
        attributes["forze.correlation_id"] = str(metadata.correlation_id)

        if metadata.causation_id is not None:
            attributes["forze.causation_id"] = str(metadata.causation_id)

    tenant = ctx.inv_ctx.get_tenant()

    if tenant is not None:
        attributes["forze.tenant_id"] = str(tenant.tenant_id)

    authn = ctx.inv_ctx.get_authn()

    if authn is not None:
        attributes["forze.principal_id"] = str(authn.principal_id)

    return attributes
