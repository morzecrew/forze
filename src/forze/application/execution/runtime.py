"""Execution runtime for scoped dependency and lifecycle management."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AbstractContextManager, asynccontextmanager, nullcontext
from datetime import timedelta
from enum import StrEnum
from typing import final

import attrs

from forze.application._logger import logger
from forze.application.contracts.crypto import (
    CryptoEvidenceDepKey,
    CryptoPolicy,
    CryptoPolicyDepKey,
)
from forze.application.contracts.inventory import (
    FrozenSpecRegistry,
    InventoryRouteGuard,
    inventory_route_guard,
    reconcile_specs,
)
from forze.application.contracts.querying import (
    CursorTokenCipher,
    CursorTokenSigner,
    hold_cursor_cipher,
    hold_cursor_signer,
)
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportEvidence,
    TransportGuard,
    TransportGuardDepKey,
    TransportPolicy,
    url_leg,
)
from forze.base.exceptions import CoreException, DenialPosture, bind_denial_posture, exc
from forze.base.primitives import (
    CpuExecutor,
    OnceCell,
    ProcessPoolCpuExecutor,
    RuntimeVar,
    ThreadPoolCpuExecutor,
    cpu_executor_bound,
    hold_cpu_executor,
    hold_isolated_cpu_executor,
    isolated_cpu_executor_bound,
)
from forze.base.telemetry import otlp_endpoints
from forze.base.validators import require_bool_flags

from .context import ExecutionContext
from .context.lifecycle import scope_readiness
from .context.transaction import AfterCommitErrorHandler
from .crypto.floor import settle_security_floor_after
from .deps import FrozenDepsRegistry
from .deps.shared_secrets import SHARED_REUSE_CODE, shared_crypto_secret_reuse
from .lifecycle import FrozenLifecyclePlan
from .lifecycle.builtin.transport_reprobe import transport_reprobe_lifecycle_step
from .lifecycle.run import DRAIN_PHASE_CANCEL_GRACE_SECONDS, run_drain_phases
from .posture import ProductionPosture, WiringFinding

# ----------------------- #


def _refuse_shared_crypto_secrets(
    deps: FrozenDepsRegistry,
    posture: ProductionPosture | None,
) -> None:
    """Refuse evidence reporting a secret shared across purposes, unless a policy judges it.

    A record is delegated only when an enforcing policy judges and rejects it for
    ``shared_with: none`` and a production posture will enforce that finding. Every other
    shared record is a configuration error here.
    """

    shared = shared_crypto_secret_reuse(
        deps.crypto_assessment,
        deps.store.plain_deps.get(CryptoPolicyDepKey),
        posture,
    )

    if not shared:
        return

    pairs = "; ".join(
        f"{component} shares its secret with {others}" for component, others in shared
    )

    raise exc.configuration(
        f"Secrets must serve one purpose each: {pairs}. Give each purpose its own secret.",
        code=SHARED_REUSE_CODE,
    )


class DeploymentProfile(StrEnum):
    """Declared deployment posture, consulted by assembly-time validation.

    ``FLEET`` states the app runs as N replicas behind a load balancer: a
    lifecycle step declared ``mutates_shared_state`` must be
    ``singleton_guarded`` (e.g. wrapped in ``forze_kits``'
    ``singleton_lifecycle_step``), or runtime assembly fails — N replicas
    stampeding a migration is a deploy-time mistake, caught at composition.

    ``SERVERLESS`` states the app runs as a function that freezes between
    invocations (Lambda, Cloud Functions, …): a lifecycle step declared
    ``requires_long_running`` fails runtime assembly — a frozen host cannot keep
    a background poller/relay/scheduler alive. It also drops the graceful-drain
    default to zero (see :func:`~forze.application.execution.assemble.build_runtime`),
    since there is no drain window between a response and a freeze. For warm
    containers, hold one ``scope()`` open across invocations (module-level, like
    the FastAPI/MCP ``runtime_lifespan``) so the per-scope caches stay warm.
    It also covers any one-shot process that hosts no long-running step and has
    no drain window, such as a ``forze ops call`` or a Kubernetes Job.

    Advisory by design: both markers are declared by the step author, not
    detected structurally.
    """

    SINGLE_PROCESS = "single_process"
    FLEET = "fleet"
    SERVERLESS = "serverless"


# ....................... #


def _positive_cpu_workers(
    _instance: object,
    attribute: "attrs.Attribute[int | None]",
    value: int | None,
) -> None:
    """Reject a non-positive worker count at construction, not later on first offload."""

    if value is not None and value < 1:
        raise exc.configuration(
            f"{attribute.name} must be a positive integer when set (got {value!r}); "
            "leave it None for default sizing.",
            code=f"core.runtime.{attribute.name}_invalid",
        )


# ....................... #


_OTLP_TARGETS = {"traces": "forze:OTLPSpanExporter", "metrics": "forze:OTLPMetricExporter"}
"""What each signal's OTLP leg is exempted and declared local under."""


def _admit_otlp_legs(guard: TransportGuard) -> None:
    """Judge the leg of each OTLP exporter the telemetry bootstrap installed.

    The exporter sends over ``requests``, which verifies the chain and the hostname, negotiates
    TLS 1.2 and up, and takes no context forze builds. An empty certificate variable leaves that
    undetermined: some exporter versions pass it to requests, which then verifies nothing. The
    exporter was built before any posture, so the policy fills nothing, and it may have exported
    before the runtime judged it.
    """

    for signal, endpoint in otlp_endpoints().items():
        leg = url_leg(
            endpoint.url,
            target=_OTLP_TARGETS[signal],
            kind="telemetry",
            policy=TransportPolicy(),
        )
        leg = attrs.evolve(leg, accepts_context=False)

        if leg.encrypted and endpoint.certificate == "":
            leg = attrs.evolve(leg, verifies_chain=None, verifies_hostname=None)

        guard.admit(leg)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ExecutionRuntime:
    """Runnable scope combining deps registry, lifecycle plan, and execution context.

    Use :meth:`scope` as an async context manager to create a context, run
    startup hooks, yield, then run shutdown hooks and reset. The context is
    stored in a :class:`RuntimeVar` for per-request or per-task access.
    """

    deps: FrozenDepsRegistry = attrs.field(factory=FrozenDepsRegistry)
    """Registry for building and freezing dependency providers."""

    _lifecycle: FrozenLifecyclePlan = attrs.field(factory=FrozenLifecyclePlan, alias="lifecycle")
    """Plan for startup and shutdown hooks, as passed; :attr:`lifecycle` reads it with the steps
    the deps modules contribute."""

    cache_resolved_operations: bool = True
    """Memoize resolved operations per scope (build once per op, then reuse).

    Safe by default: the scope's :class:`ExecutionContext` is created once and is
    immutable, and operation hook/handler factories defer every per-request read
    (identity/tenant/tx) to execution time, so a resolved operation is a pure
    function of its key within a scope. Disable only if you wire a *stateful*
    handler or hook factory that must rebuild on every invocation.
    """

    deployment: DeploymentProfile = DeploymentProfile.SINGLE_PROCESS
    """Declared deployment posture (see :class:`DeploymentProfile`).

    ``FLEET`` enables assembly-time validation: a lifecycle step declared
    ``mutates_shared_state`` must be ``singleton_guarded`` or construction fails.
    """

    spec_registry: FrozenSpecRegistry | None = None
    """This application's spec inventory — what it binds, and what an export may do with it.

    When set, it is **reconciled against the wired dependencies at construction**: a spec
    catalogued but never bound, or a route bound but never catalogued, fails assembly. The
    second direction is the one that earns its keep — most of an app's specs are not written
    by its author (``forze_identity`` alone binds nineteen document specs it inherits), so
    "did I forget one?" is a question no author can answer by eye.

    ``None`` (default) skips the check entirely. Portable export refuses to run without an
    inventory: it cannot export what it cannot enumerate. Deps modules that add startup steps
    are given it (see :class:`~forze.application.execution.LifecycleContributor`), beside the
    framework specs the deps registry collected, which are never reconciled.

    Declaring one also installs the **resolve-time guard**: every configurable resolution
    of an inventoried plane must name a catalogued route, whatever the provider's shape —
    the routeless-provider blind spot registration-time reconciliation cannot see
    (see :func:`~forze.application.contracts.inventory.inventory_route_guard`).
    """

    allow_unregistered: bool = False
    """Downgrade "bound but not catalogued" from a failure to a logged warning.

    For adopting the inventory incrementally: switch it on, start the runtime, read the list
    of what you are missing, fix it. It does not soften the other checks — a catalogued spec
    nothing binds is a plain wiring bug either way.
    """

    drain_timeout: timedelta = timedelta(seconds=10)
    """Bounded wait for in-flight operations during :meth:`shutdown`.

    Shutdown first flips the scope's drain gate — new top-level invocations
    fail with a retryable ``UNAVAILABLE`` (``code="draining"``) — then waits up
    to this long for in-flight operations to finish before running lifecycle
    teardown (which closes the clients they depend on). ``0.0`` skips the
    wait (still rejects new work); expiry proceeds with a logged warning, it
    never blocks shutdown indefinitely. No in-flight work exits immediately.
    """

    drain_budget: timedelta = timedelta(seconds=10)
    """The budget :meth:`shutdown` gives :meth:`drain` when nothing drained the scope first.

    It is shared by every registered drain phase, and spent before :attr:`drain_timeout`
    starts: readiness is withdrawn, the phases run while operations are still admitted, and
    only then does the gate close. With no phase registered a drain costs nothing. A phase
    that ignores its cancellation can stretch it by up to one second.
    """

    shutdown_step_timeout: timedelta = timedelta(seconds=10)
    """Bounded wait for each lifecycle shutdown hook during :meth:`shutdown`.

    The drain window bounds in-flight *work*; this bounds the *teardown* that
    follows it. Each shutdown hook (client ``close()``, broker flush, poller
    stop) gets this long to finish; a hook that exceeds it is abandoned with a
    logged error and teardown moves on to the next step — so one wedged hook
    (a connection that will not drain, a flush that never returns) can never
    hang process exit. Raise it for hooks with legitimately long flushes; a
    very large value effectively restores unbounded teardown.
    """

    cache_resolved_ports: bool = True
    """Memoize resolved configurable ports (document/search/cache/storage/... adapters)
    per scope, so each ``ctx.<x>.query(spec)`` reuses one gateway/adapter (and its codecs,
    filter renderers, key codecs) instead of rebuilding it on every call.

    Safe by default for the same reason as :attr:`cache_resolved_operations`: port
    factories are synchronous, scope-stable builders that capture only scope-stable
    deps (clients/config) and defer every per-request read (tenant via the bound
    ``inv_ctx.get_tenant``, the DB connection via the client at call time) to execution
    time. Keyed by ``(dep key, route)`` and validated against the presented spec, so a
    different spec on the same route rebuilds. Bypassed automatically while resolution
    tracing is enabled (to keep per-task resolution traces complete). Disable only for a
    *stateful* port factory that must rebuild per call.
    """

    cpu_executor: CpuExecutor | None = None
    """CPU-offload executor to bind for this scope (see :func:`~forze.base.primitives.run_cpu`).

    ``None`` (default): unless an executor is already bound in the surrounding context,
    the runtime creates a scope-lifetime :class:`ThreadPoolCpuExecutor`, binds it for
    startup/body/shutdown, and **closes it on scope exit** — a bounded pool this runtime
    owns and releases with the rest of its resources, not a shared process-global one
    (size it with :attr:`cpu_workers`). Pass an executor to inject your own instead; the
    runtime then binds but never closes it (you own its lifecycle). An executor already
    bound around the scope (e.g. a simulation's) is always respected, never overridden;
    with no runtime scope active at all, ``run_cpu`` runs inline.

    The scope also holds the pool it owns, or the injected executor, process-wide while open,
    so code running outside the scope's task — a request an ASGI server runs while the lifespan
    holds the scope — offloads to it too; with several scopes open, to the oldest one's. An
    executor it deferred to stays in the scope's own task.
    """

    cpu_workers: int | None = attrs.field(default=None, validator=_positive_cpu_workers)
    """Worker count for the runtime-owned CPU pool (ignored when :attr:`cpu_executor` is set).

    ``None`` uses the default sizing (``min(32, os.cpu_count() + 4)``), letting you size the
    pool without constructing and owning a :class:`ThreadPoolCpuExecutor` yourself. Must be a
    positive integer when set (validated at construction).
    """

    isolated_cpu_executor: CpuExecutor | None = None
    """Executor for ``run_cpu(..., isolated=True)``, bound beside :attr:`cpu_executor`.

    ``None`` (default): unless one is already bound in the surrounding context, the runtime
    creates a scope-lifetime :class:`ProcessPoolCpuExecutor`, binds it, and **closes it on
    scope exit**, terminating workers still running abandoned calls (size it with
    :attr:`isolated_cpu_workers`). The pool starts no process until the first isolated call.
    Pass an executor (e.g. an :class:`~forze.base.primitives.InterpreterPoolCpuExecutor`) to
    inject your own; the runtime binds but never closes it. One already bound around the
    scope (e.g. a simulation's) is respected, never overridden.

    Held process-wide like :attr:`cpu_executor` — the owned pool or the injected executor,
    never one bound around the scope — so an ASGI request outside the scope's task reaches it.
    """

    isolated_cpu_workers: int | None = attrs.field(
        default=None,
        validator=_positive_cpu_workers,
    )
    """Worker count for the runtime-owned isolated pool (ignored when
    :attr:`isolated_cpu_executor` is set).

    ``None`` uses the default sizing (``os.process_cpu_count()``). Must be a positive integer
    when set (validated at construction).
    """

    cursor_token_signer: CursorTokenSigner | None = None
    """Optional HMAC signer for keyset cursor tokens. When set, the runtime binds it per scope
    (context-scoped, auto-restored on scope exit — so two runtimes in one process sign with
    their own signer), so every keyset cursor token is signed and verification rejects any
    unsigned or tampered token — opt-in, hard cutover. ``None`` (default) leaves tokens
    unsigned, unless a signer is bound around the scope.

    The scope also holds this signer (``None``: "unsigned") process-wide, for code outside the
    scope's task — a request an ASGI server runs while the lifespan holds the scope; a signer
    bound around the scope is never held. There, while open scopes hold unequal signers (or one
    holds none), minting and verifying are refused rather than guessed. See
    :func:`~forze.application.contracts.querying.hold_cursor_signer`."""

    cursor_token_cipher: CursorTokenCipher | None = None
    """Optional AEAD cipher for keyset cursor tokens. When set, the runtime binds it per scope,
    so every keyset cursor token is encrypted (payload hidden, tag-authenticated) and
    verification rejects any unencrypted or tampered token — opt-in, hard cutover. A cipher
    **supersedes** :attr:`cursor_token_signer` (AEAD already authenticates). ``None`` (default)
    leaves confidentiality off. Held process-wide like :attr:`cursor_token_signer`. See
    :func:`~forze.application.contracts.querying.hold_cursor_cipher`."""

    after_commit_error_handler: AfterCommitErrorHandler | None = None
    """Optional out-of-band handler notified when a non-fatal post-commit callback fails
    on an already-committed transaction (an idempotency-record write, an eager dispatch).

    Passed to the scope's :class:`ExecutionContext` (see
    :attr:`ExecutionContext.after_commit_error_handler`), so every operation in the scope
    reports through it. The operation still returns its committed result; the handler only
    surfaces the failed effect (an
    :class:`~forze.application.execution.context.transaction.AfterCommitError`) for
    alerting/reconciliation. Must not raise. ``None`` (default) = log only."""

    denial_posture: DenialPosture | None = None
    """Optional :class:`~forze.base.exceptions.DenialPosture` — how a denial about a resource
    renders to clients. Set process-wide while :meth:`scope` is entered (every transport renders
    errors in its own request task) and the previous posture restored when the last runtime
    holding it exits; a scope whose posture differs from one already held is refused. ``None``
    (default) leaves the process's posture alone, which is ``standard`` unless configured."""

    posture: ProductionPosture | None = None
    """Optional :class:`~forze.application.execution.ProductionPosture`, evaluated when the runtime
    is constructed — together with the deps modules' own safety findings and the startup checks
    they expect that no lifecycle step covers — and refusing it on any finding. The floor under :func:`~forze.application.execution.check_wiring`, which an
    application may never call. ``None`` (default) checks nothing."""

    # ....................... #

    __ctx: RuntimeVar[ExecutionContext] = attrs.field(
        factory=lambda: RuntimeVar("execution_context"),
        repr=False,
        init=False,
    )
    """Per-scope execution context."""

    __scope_deps: OnceCell[FrozenDepsRegistry] = attrs.field(
        factory=OnceCell,
        repr=False,
        init=False,
        eq=False,
    )
    """The deps registry scopes resolve from (see :attr:`scope_deps`), set at construction.
    A cell, not a rebound field: the runtime is frozen."""

    __plan: FrozenLifecyclePlan = attrs.field(
        default=attrs.Factory(lambda self: self._contributed_plan(), takes_self=True),
        repr=False,
        init=False,
        eq=False,
    )
    """The lifecycle plan with the steps the deps modules contribute (see :attr:`lifecycle`)."""

    __unmet: tuple[WiringFinding, ...] = attrs.field(
        default=attrs.Factory(lambda self: self._unmet_expectations(), takes_self=True),
        repr=False,
        init=False,
        eq=False,
    )
    """The deps modules' startup expectations no step of :attr:`lifecycle` covers."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_unregistered")

        _refuse_shared_crypto_secrets(self.deps, self.posture)

        findings = (*self.deps.posture_findings, *self.__unmet)

        # First: a deployment the posture refuses should not get as far as the lifecycle checks.
        if self.posture is not None:
            self.posture.enforce(findings)

        if self.__unmet and (self.posture is None or not self.posture.is_production):
            logger.warning(
                "Startup leaves %s check(s) unwired, which a production posture refuses:\n%s",
                len(self.__unmet),
                "\n".join(f"  - {finding.render()}" for finding in self.__unmet),
            )

        if self.deployment is DeploymentProfile.FLEET:
            if offending := sorted(
                str(step.id)
                for step in self.lifecycle.graph.steps.values()
                if step.mutates_shared_state and not step.singleton_guarded
            ):
                raise exc.configuration(
                    "FLEET deployment forbids unguarded shared-state-mutating "
                    "lifecycle steps (N replicas would stampede them at startup): "
                    + ", ".join(offending)
                    + ". Wrap each in a singleton guard (e.g. forze_kits "
                    "singleton_lifecycle_step) or run it as a deploy step instead.",
                )

        elif self.deployment is DeploymentProfile.SERVERLESS and (
            offending := sorted(
                str(step.id)
                for step in self.lifecycle.graph.steps.values()
                if step.requires_long_running
            )
        ):
            raise exc.configuration(
                "SERVERLESS deployment forbids lifecycle steps that require a "
                "long-running host (background pollers/relays/schedulers cannot "
                "survive a function freeze between invocations): "
                + ", ".join(offending)
                + ". Run each as a separate long-running worker instead.",
            )

        guard = self._reconcile_spec_registry()
        scope_deps = self._with_transport_guard(self.deps)

        if guard is not None:
            scope_deps = attrs.evolve(scope_deps, inventory_guard=guard)

        if self.__unmet:
            # Carried to every scope's deps, where check_wiring reads module findings.
            scope_deps = attrs.evolve(scope_deps, posture_findings=findings)

        self.__scope_deps.set(scope_deps)

    # ....................... #

    def _with_transport_guard(self, deps: FrozenDepsRegistry) -> FrozenDepsRegistry:
        """*deps* with the transport guard this runtime's posture implies bound, for every
        client its scopes create to admit its legs with. Without a posture nothing is bound,
        and a client admits with the default guard, which reports and never refuses."""

        if deps.store.exists(TransportGuardDepKey):
            raise exc.configuration(
                f"{TransportGuardDepKey.name} is bound by the runtime from its posture; set "
                "ProductionPosture.transport instead of registering a guard.",
            )

        posture = self.posture

        if posture is None:
            _admit_otlp_legs(DEFAULT_TRANSPORT_GUARD)

            return deps

        ledger = deps.store.plain_deps.get(CryptoEvidenceDepKey)
        crypto = deps.store.plain_deps.get(CryptoPolicyDepKey)
        transport_guard = TransportGuard(
            policy=posture.transport,
            production=posture.is_production,
            exempt=frozenset(entry.target for entry in posture.exempt),
            # Key-exchange evidence goes to the ledger a crypto policy registers, and nowhere
            # without one.
            evidence=(
                TransportEvidence(ledger=ledger, policy=crypto)
                if isinstance(crypto, CryptoPolicy) and ledger is not None
                else None
            ),
        )
        # Strict key exchange on a runtime that cannot hold a context to groups would refuse
        # every strict leg it opens: refused here, once, naming the runtime.
        transport_guard.require_kex_runtime()
        _admit_otlp_legs(transport_guard)
        store = attrs.evolve(
            deps.store,
            plain_deps={**deps.store.plain_deps, TransportGuardDepKey: transport_guard},
        )

        return attrs.evolve(deps, store=store)

    # ....................... #

    def _contributed_plan(self) -> FrozenLifecyclePlan:
        """The plan passed, with each contributing deps module's steps added, and the step that
        renews key-exchange evidence where the runtime's guard records it. The security floor is
        ordered after every merged step outside the reader-floor gate."""

        reprobe = (
            (transport_reprobe_lifecycle_step(),)
            if self.posture is not None and self.deps.store.exists(CryptoEvidenceDepKey)
            else ()
        )
        contributed = (
            *(
                step
                for contributor in self.deps.lifecycle_contributors
                for step in contributor.lifecycle_steps(
                    self.spec_registry, self._lifecycle, self.deps.framework_specs
                )
            ),
            *reprobe,
        )
        ordered = settle_security_floor_after(
            self._lifecycle.graph.steps.values(),
            contributed,
        )

        return self._lifecycle.with_steps(*ordered)

    def _unmet_expectations(self) -> tuple[WiringFinding, ...]:
        """Each contributing module's findings for the plan with every contributed step."""

        unmet: dict[tuple[str, str], WiringFinding] = {}

        for contributor in self.deps.lifecycle_contributors:
            for finding in contributor.startup_expectations(
                self.spec_registry, self.__plan, self.deps.framework_specs
            ):
                unmet.setdefault((finding.target, finding.rule), finding)

        return tuple(unmet.values())

    # ....................... #

    @property
    def lifecycle(self) -> FrozenLifecyclePlan:
        """Plan for startup and shutdown hooks: the plan passed, with the steps the deps modules
        contribute (see :class:`~forze.application.execution.LifecycleContributor`)."""

        return self.__plan

    @property
    def scope_deps(self) -> FrozenDepsRegistry:
        """The deps registry every scope resolves from: :attr:`deps`, with the inventory guard
        when :attr:`spec_registry` is declared, and with the startup checks no lifecycle step
        provides among its findings.

        Resolve this one for a :func:`~forze.application.execution.check_wiring` context, so the
        check reports what a scope would see.
        """

        return self.__scope_deps.peek() or self.deps

    # ....................... #

    def _reconcile_spec_registry(self) -> InventoryRouteGuard | None:
        """Check the declared inventory against what is actually bound.

        Runs at construction because this is the only place that holds both halves: the frozen
        deps know every ``(key, route)`` the app wired, and the inventory knows every spec it
        declared, and neither can see the other anywhere else. (The operation registry — what
        ``check_wiring`` inspects — is a separate object the runtime never receives, which is
        why that diagnostic cannot be automatic and this one can.)
        """

        if self.spec_registry is None:
            return None

        warnings = reconcile_specs(
            self.spec_registry,
            self.deps.store.registered_frames(),
            allow_unregistered=self.allow_unregistered,
        )

        for warning in warnings:
            logger.warning("Bound route missing from the spec inventory:%s", warning)

        # The resolve-time half: registration-time reconciliation cannot see per-route
        # completeness through a plain (routeless) provider, so the guard checks every
        # configurable resolution's route against the inventory instead. Attached to the
        # scope deps at construction — the one place holding both halves — so every scope
        # this runtime mints resolves guarded.
        return inventory_route_guard(self.spec_registry, allow_unregistered=self.allow_unregistered)

    # ....................... #

    @property
    def draining(self) -> bool:
        """Whether the scope is on its way down: a drain was announced, or the drain gate
        closed.

        ``False`` outside a scope. Operations are refused only once the gate closes — read
        ``ctx.drain_gate.draining`` for that; this turns true at the announcement, while
        operations are still admitted.
        """

        ctx = self._active_context()

        return ctx is not None and scope_readiness(ctx) == "draining"

    # ....................... #

    @property
    def ready(self) -> bool:
        """Readiness probe payload: a scope is active, its lifecycle startup finished, and it
        is not draining (no drain announced, drain gate open)."""

        ctx = self._active_context()

        return ctx is not None and scope_readiness(ctx) == "ready"

    # ....................... #

    def _active_context(self) -> ExecutionContext | None:
        """The current scope's context, or ``None`` outside a scope."""

        try:
            return self.__ctx.get()

        except CoreException:
            return None

    # ....................... #

    def begin_draining(self) -> None:
        """Announce a drain: withdraw readiness while operations are still admitted.

        :attr:`ready` turns false and :attr:`draining` true at once, so a load balancer
        stops routing new work here, while the drain gate stays open and work already routed
        finishes normally — the gate closes only in :meth:`shutdown`. Steps see it as
        ``ctx.lifecycle.announced``. Idempotent; a no-op outside a scope.
        """

        ctx = self._active_context()

        if ctx is not None and ctx.lifecycle.announce():
            logger.info("Drain announced: readiness withdrawn, operations still admitted")

    # ....................... #

    async def drain(
        self,
        budget: timedelta,
        *,
        announce_delay: timedelta = timedelta(0),
    ) -> None:
        """Announce a drain, then run the scope's drain phases within *budget*.

        In order: :meth:`begin_draining`; a wait of *announce_delay*, so the load balancer
        notices readiness failing before anything starts closing; then every phase
        registered in ``ctx.drain_phases``, in ascending order. Each phase may take
        ``min(max_duration, budget left)`` and is told that figure; one that overruns it is
        cancelled, one that ignores the cancellation is abandoned after a second, and one
        left under 100 ms is skipped — each logged. So this returns within
        ``announce_delay + budget`` plus that second. Every phase runs in a copy of the
        context lifecycle startup finished in, whichever task called this.

        Runs at most once per scope. A call while a drain is running waits for it; a call
        after it returns at once. A drain cancelled before its first phase started — an
        admin request whose client hung up — gives the claim back, so the next drain, or
        :meth:`shutdown`, still runs the phases. Before lifecycle startup finished, or
        outside a scope, there is nothing to drain yet and nothing is claimed: the call
        logs and returns, and :meth:`shutdown` still drains once startup completes. The
        drain gate is not touched — operations are admitted until :meth:`shutdown` closes
        it.

        :param budget: Shared by every phase.
        :param announce_delay: How long readiness fails before the first phase starts.
        """

        ctx = self._active_context()

        if ctx is None or not ctx.lifecycle.started:
            logger.info("Drain requested before lifecycle startup finished; nothing to drain")
            return

        phases = ctx.drain_phases

        while not phases.claim():
            if phases.done:
                return

            # Another task's drain is running: wait for it to end, then either its phases
            # ran, or it was cancelled before they started and the claim is free again.
            await phases.wait()

        ran = False

        try:
            self.begin_draining()

            if announce_delay > timedelta(0):
                await asyncio.sleep(announce_delay.total_seconds())

            ran = True
            # In the scope's own context, not the caller's: a drain asked for from a request
            # handler, or from a signal that interrupted one, must not hand its bindings on.
            await run_drain_phases(
                phases.phases,
                budget=budget.total_seconds(),
                context=ctx.lifecycle.started_in,
            )

        finally:
            phases.finish(ran=ran)

    # ....................... #

    def get_context(self) -> ExecutionContext:
        """Return the current execution context.

        :returns: Context for the active scope.
        :raises RuntimeError: If no context has been created (e.g. outside scope).
        """

        return self.__ctx.get()

    # ....................... #

    def create_context(self) -> None:
        """Create and set the execution context from the deps registry.

        Freezes the registry when needed, resolves per-scope deps, and stores
        the context. Idempotent within a scope; raises if context already exists.
        """

        logger.info("Creating execution context")

        resolved_deps = self.scope_deps.resolve()

        ctx = ExecutionContext(
            deps=resolved_deps,
            cache_operations=self.cache_resolved_operations,
            cache_ports=self.cache_resolved_ports,
            after_commit_error_handler=self.after_commit_error_handler,
        )
        self.__ctx.set_once(ctx)

        logger.info("Execution context created")

    # ....................... #

    async def startup(self) -> None:
        """Run lifecycle startup hooks with the current context.

        Once every hook has returned, ``ctx.lifecycle.started`` is set and :attr:`ready` can
        turn true; a startup that raises leaves it unset.
        """

        logger.info("Starting execution runtime")

        ctx = self.__ctx.get()
        await self.lifecycle.startup(ctx)
        ctx.lifecycle.mark_started()

        logger.info("Execution runtime startup completed")

    # ....................... #

    async def shutdown(self) -> None:
        """Drain in-flight operations, run lifecycle shutdown hooks, reset the context.

        When lifecycle startup finished and nobody drained the scope yet, :meth:`drain` runs
        first, with :attr:`drain_budget`: the drain phases get their window while the gate
        is still open. After a partial startup failure, rollback has already shut the steps
        down, so no phase runs against closed resources.

        Draining in-flight work comes next (see :attr:`drain_timeout`): the scope stops
        admitting new top-level invocations and gives in-flight operations a
        bounded window to finish before lifecycle teardown closes the clients
        they depend on. A drain-timeout expiry is logged and shutdown proceeds.

        Shutdown runs in reverse wave order, each hook bounded by
        :attr:`shutdown_step_timeout` so a wedged hook cannot hang process
        exit. Context is reset in a ``finally`` block so it is cleared even if
        shutdown raises.

        Only steps whose startup completed and that were not already shut down
        (e.g. rolled back after a partial startup failure) are shut down, so each
        step's shutdown runs at most once per successful startup.
        """

        logger.info("Shutting down execution runtime")

        try:
            ctx = self.__ctx.get()

            interrupted: asyncio.CancelledError | None = None

            if ctx.lifecycle.started:
                try:
                    await self.drain(self.drain_budget)

                except asyncio.CancelledError as error:
                    # Interrupted mid-phase — a second Ctrl+C. The running phase is cancelled,
                    # but the gate, the loops and every shutdown hook still get their turn, and
                    # the cancellation is raised again once they have had it.
                    interrupted = error
                    logger.warning("Drain interrupted; tearing down before letting it through")

                    owner = ctx.drain_phases.owner

                    if owner is not None and owner is not asyncio.current_task():
                        # The drain was another task's — an admin endpoint's — and this one
                        # only waited for it. Stop it too, and let its phase unwind, before
                        # teardown closes the clients that phase is using.
                        owner.cancel()
                        await asyncio.wait({owner}, timeout=DRAIN_PHASE_CANCEL_GRACE_SECONDS)

                except Exception:
                    # Teardown must still run: a drain is best-effort, the shutdown is not.
                    logger.exception("Drain failed; shutting down without it")

            try:
                drained = False

                try:
                    drained = await ctx.drain_gate.drain(self.drain_timeout.total_seconds())

                except asyncio.CancelledError as error:
                    # A second signal during draining must not skip teardown: record it and
                    # let the remaining shutdown run before raising it from the finally block.
                    interrupted = interrupted or error
                    logger.warning(
                        "Shutdown interrupted during drain; cancelling in-flight operations "
                        "before letting it through"
                    )

                if not drained:
                    # Drain expired (or was interrupted) with work still running. Cancel the
                    # stragglers and let them unwind (rollback, release connections) *before*
                    # lifecycle teardown closes the clients they hold — otherwise they run on
                    # against closing resources.
                    # Shield the bounded cancellation from a second signal so it finishes
                    # unwinding before teardown; the cancellation is recorded and re-raised.
                    cancel_task = asyncio.ensure_future(
                        ctx.drain_gate.cancel_in_flight(
                            grace=self.shutdown_step_timeout.total_seconds()
                        )
                    )

                    while not cancel_task.done():
                        try:
                            await asyncio.shield(cancel_task)
                        except asyncio.CancelledError as error:
                            interrupted = interrupted or error
                            logger.warning(
                                "Shutdown interrupted while cancelling in-flight operations; "
                                "awaiting the bounded cancellation before teardown"
                            )

                    cancelled = cancel_task.result()
                    logger.warning(
                        "Drain %s with %d operation(s) still in flight; cancelled them "
                        "before lifecycle shutdown",
                        "interrupted" if interrupted is not None else "timed out",
                        cancelled,
                    )

                # Bring the background loops (relays, consumers, durable pollers) to a stop
                # *between units of work*, before anything is torn down. Two reasons this is here
                # and not left to each step's shutdown hook: cancelling a loop mid-unit costs an
                # unacked message, an uncommitted offset or a stranded outbox row; and a loop whose
                # graceful stop needs its database — the relay draining its outbox — still has an
                # open pool at this point, which reverse-wave hook ordering cannot guarantee.
                # Shield the bounded stop from a second signal so loops finish stopping
                # before teardown; the cancellation is recorded and re-raised.
                stop_task = asyncio.ensure_future(
                    ctx.drainables.stop_all(grace=self.shutdown_step_timeout.total_seconds())
                )

                while not stop_task.done():
                    try:
                        await asyncio.shield(stop_task)
                    except asyncio.CancelledError as error:
                        interrupted = interrupted or error
                        logger.warning(
                            "Shutdown interrupted while stopping background loops; "
                            "awaiting the bounded stop before teardown"
                        )

                stopped = stop_task.result()
                clean_ids = {id(loop) for loop in stopped.clean}
                non_clean = [
                    loop.loop_name for loop in ctx.drainables.loops if id(loop) not in clean_ids
                ]
                logger.info(
                    "Background loops stopped",
                    clean=stopped.count,
                    total=stopped.total,
                    non_clean=non_clean,
                )

                # Cancel detached background work (e.g. document-cache early refreshes) before
                # teardown closes the clients it uses — a straggler would otherwise run on
                # against a closing cache/gateway. Always runs, drain-timeout or not. A
                # committed-write eviction that outlived the grace gets one more bounded
                # window to finish before lifecycle teardown closes its backing client.
                # Shield the bounded close+drain from a cancellation so it finishes before
                # teardown; the cancellation is recorded and re-raised after teardown.
                close_task = asyncio.ensure_future(
                    ctx.background_owners.close(
                        grace=self.shutdown_step_timeout.total_seconds(),
                        eviction_drain_timeout=self.shutdown_step_timeout.total_seconds(),
                    )
                )

                while not close_task.done():
                    try:
                        await asyncio.shield(close_task)

                    except asyncio.CancelledError as error:
                        interrupted = interrupted or error
                        logger.warning(
                            "Shutdown interrupted while closing background owners; awaiting "
                            "the bounded close and eviction drain before teardown"
                        )

                close_task.result()

                await self.lifecycle.shutdown(
                    ctx, step_timeout=self.shutdown_step_timeout.total_seconds()
                )

            finally:
                # Outranks anything teardown raised: the cancellation is the outcome.
                if interrupted is not None:
                    raise interrupted

        finally:
            self.__ctx.reset()

        logger.info("Execution runtime shutdown completed")

    # ....................... #

    @asynccontextmanager
    async def scope(self) -> AsyncGenerator[None]:
        """Enter an execution scope: create context, startup, yield, shutdown.

        Use as an async context manager. On entry: create context, run startup.
        On exit: run shutdown, reset context.
        """

        logger.info("Entering execution runtime scope")

        # A CPU-offload executor for startup, body, and shutdown, by priority:
        #   1. an injected executor     -> held, caller-owned (never closed here);
        #   2. one already bound upstack -> deferred to, never overridden (e.g. a
        #      simulation's inline executor — overriding it would break determinism),
        #      and never held: an inherited binding stays in this task;
        #   3. nothing bound            -> a scope-lifetime pool this runtime owns,
        #      held, created now and closed on exit (no shared process-global pool).
        owned_pool: ThreadPoolCpuExecutor | None = None
        cpu_hold: AbstractContextManager[None]

        if self.cpu_executor is not None:
            cpu_hold = hold_cpu_executor(self.cpu_executor)
        elif cpu_executor_bound():
            cpu_hold = nullcontext()
        else:
            owned_pool = (
                ThreadPoolCpuExecutor(max_workers=self.cpu_workers)
                if self.cpu_workers is not None
                else ThreadPoolCpuExecutor()
            )
            cpu_hold = hold_cpu_executor(owned_pool)

        # The isolated executor for run_cpu(..., isolated=True), by the same priority and held
        # the same way. The owned process pool is lazy: a scope that never isolates starts no
        # process.
        owned_isolated: ProcessPoolCpuExecutor | None = None
        isolated_hold: AbstractContextManager[None]

        if self.isolated_cpu_executor is not None:
            isolated_hold = hold_isolated_cpu_executor(self.isolated_cpu_executor)
        elif isolated_cpu_executor_bound():
            isolated_hold = nullcontext()
        else:
            owned_isolated = (
                ProcessPoolCpuExecutor(max_workers=self.isolated_cpu_workers)
                if self.isolated_cpu_workers is not None
                else ProcessPoolCpuExecutor()
            )
            isolated_hold = hold_isolated_cpu_executor(owned_isolated)

        posture_bind: AbstractContextManager[None] = (
            bind_denial_posture(self.denial_posture)
            if self.denial_posture is not None
            else nullcontext()
        )

        try:
            # Bound in this task's context and held process-wide: an ASGI server runs the
            # lifespan holding this scope in a task of its own and creates every request task
            # from its own context, which the binding alone never reaches. Only what this
            # runtime was given is held, never a binding inherited from around the scope.
            # Opt-in cursor signing and encryption (a cipher supersedes the signer) fail
            # closed there when two open scopes disagree.
            with (
                cpu_hold,
                isolated_hold,
                hold_cursor_signer(self.cursor_token_signer),
                hold_cursor_cipher(self.cursor_token_cipher),
                posture_bind,
            ):
                # Inside the binds, so one that refuses (a conflicting denial posture) leaves no
                # context behind for the next scope to trip over.
                self.create_context()

                try:
                    await self.startup()

                    yield

                finally:
                    logger.info("Leaving execution runtime scope")
                    await self.shutdown()

        finally:
            if owned_pool is not None:
                owned_pool.close()

            if owned_isolated is not None:
                owned_isolated.close()

        logger.info("Execution runtime scope exited")
