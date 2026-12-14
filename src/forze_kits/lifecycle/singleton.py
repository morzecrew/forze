"""Fleet-safe lifecycle helpers."""

import functools
from typing import final

import attrs

from forze.application.contracts.dlock import DistributedLockSpec
from forze.application.contracts.execution import LifecycleStep
from forze.application.contracts.tenancy import require_tenant_global
from forze.application.execution.context import ExecutionContext
from forze_kits.lifecycle._logger import logger

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class _SingletonGuard:
    """Per-process leadership state shared by the wrapped startup/shutdown."""

    spec: DistributedLockSpec
    key: str
    owner: str
    inner: LifecycleStep

    _leader: bool = attrs.field(default=False, init=False)

    # ....................... #

    async def startup(self, ctx: ExecutionContext) -> None:
        # Resolve the lock port from the live context, not at wiring time —
        # the adapter only exists once the scope's deps are bound.
        cmd = ctx.dlock.command(self.spec)
        require_tenant_global(cmd, what=f"Singleton lifecycle step {self.inner.id!r}")
        acquired = await cmd.acquire(self.key, self.owner)

        if acquired is None:
            logger.info(
                "Singleton lifecycle step %s: another replica holds %s; skipping",
                self.inner.id,
                self.key,
            )
            return

        self._leader = True

        try:
            await self.inner.startup(ctx)

        finally:
            await cmd.release(self.key, self.owner)

    # ....................... #

    async def shutdown(self, ctx: ExecutionContext) -> None:
        # Only the replica that actually ran the startup tears it down.
        if self._leader:
            await self.inner.shutdown(ctx)


# ....................... #


def singleton_lifecycle_step(
    step: LifecycleStep,
    *,
    spec: DistributedLockSpec,
    owner: str,
    key: str | None = None,
) -> LifecycleStep:
    """Guard *step* so one replica runs its startup; the others skip it.

    The thundering-herd fix for shared-state-mutating startup work (ensure
    indexes, declare queues, seed data): the first replica to acquire the
    distributed lock runs the step and releases the lock; replicas that find
    it held **skip** — the holder is doing the work. The step must therefore
    be *idempotent* ("ensure"-style): a replica that starts after the holder
    released will acquire and run it again. Run-exactly-once needs a
    completion marker in your own storage; one-shot work like migrations is
    better run as a deploy step, not a runtime step.

    This guards **startup only** — the lock is released the moment startup
    returns. Do **not** use it for a step whose startup launches long-lived
    background work (a poller, relay, or scheduler): after release another
    replica acquires the lock and launches a *duplicate*. A fleet-wide
    *lifetime* singleton needs the lock held across the step's whole life with
    a renewing lease, which this helper does not provide — run such work behind
    :func:`~forze_kits.lifecycle.leadership_lifecycle_step` instead.

    The lock command port is resolved from the execution context at startup
    time (``ctx.dlock.command(spec)``) — you pass the *spec*, not a live port,
    so the guard composes into a lifecycle plan before any scope exists. Startup
    runs with no tenant bound, so the lock route must be tenant-global: a
    tenant-aware route, or one on a client routed per tenant with no tenant to
    route by, fails startup with a ``configuration`` error
    (``tenant_global_required``).

    Size the lock's ``spec.ttl`` to comfortably exceed the step's duration —
    no extend heartbeat runs here. Shutdown runs only on the replica whose
    startup actually executed.

    Returns the step marked ``singleton_guarded`` (and ``mutates_shared_state``),
    satisfying the ``FLEET`` deployment validation.

    :param step: The lifecycle step to guard.
    :param spec: Distributed lock spec resolved against the scope's deps.
    :param owner: Lock owner identity, unique per replica (e.g. pod name).
    :param key: Lock key; defaults to ``lifecycle:<step id>``.
    """

    guard = _SingletonGuard(
        spec=spec,
        key=key if key is not None else f"lifecycle:{step.id}",
        owner=owner,
        inner=step,
    )

    async def startup(ctx: ExecutionContext) -> None:
        await guard.startup(ctx)

    # Whoever reads the plan for the hook this step runs still finds it, through inspect.unwrap.
    functools.update_wrapper(startup, step.startup, assigned=(), updated=())

    return attrs.evolve(
        step,
        startup=startup,
        shutdown=guard.shutdown,
        mutates_shared_state=True,
        singleton_guarded=True,
    )
