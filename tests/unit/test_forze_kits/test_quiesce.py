"""Unit tests for the quiesce sweep and the outbox admin (observability) port.

# covers: forze_kits.integrations.quiesce.quiesce
# covers: forze.application.contracts.outbox.OutboxAdminPort

Quiesce stops the runtime admitting work, then waits for each operational plane to come to
rest. The outbox plane is only observable at all because of the admin port: emptiness used to
be visible solely through ``claim_pending``, which *claims* — so asking the question changed
the answer.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from pydantic import BaseModel

from forze.application.contracts.inventory import SpecRegistry
from forze.application.contracts.outbox import OutboxSpec, OutboxStatus
from forze.application.execution import Deps, DepsRegistry, ExecutionRuntime
from forze.application.execution.background import BackgroundLoopControl
from forze.base.exceptions import CoreException
from forze.base.serialization import PydanticModelCodec
from forze_kits.integrations.quiesce import QuiesceReport, quiesce
from forze_mock import MockDepsModule, MockStateDepKey
from forze_mock.adapters import MockState
from forze_mock.adapters.outbox import MockOutboxRow

# ----------------------- #


class _Payload(BaseModel):
    x: int


_T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)

OUTBOX = OutboxSpec(name="events", codec=PydanticModelCodec(_Payload))


def _row(
    *,
    index: int = 0,
    status: OutboxStatus = OutboxStatus.PENDING,
    available_at: datetime | None = None,
    created_at: datetime | None = None,
) -> MockOutboxRow:
    return MockOutboxRow(
        id=uuid4(),
        outbox_route="events",
        event_id=uuid4(),
        event_type="job.requested",
        payload={"x": index},
        status=status,
        tenant_id=None,
        execution_id=None,
        correlation_id=None,
        causation_id=None,
        occurred_at=_T0,
        created_at=created_at or _T0 + timedelta(microseconds=index),
        attempts=0,
        available_at=available_at,
    )


def _runtime(*extra_specs: Any) -> ExecutionRuntime:
    # Carries its inventory: a runtime without one can no longer attest (its operational
    # surface cannot be enumerated), which is exactly what these tests need it to do.
    # Every spec a test resolves must be catalogued — the resolve-time inventory guard
    # refuses uncatalogued routes on inventoried planes (the routeless-provider fix).
    registry = SpecRegistry().register(OUTBOX)

    for spec in extra_specs:
        registry.register(spec)

    return ExecutionRuntime(
        deps=DepsRegistry.from_modules(MockDepsModule()).freeze(),
        spec_registry=registry.freeze(),
    )


async def _quiesce(rows: list[MockOutboxRow], **kwargs: Any) -> QuiesceReport:
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.deps.provide(MockStateDepKey).outbox_rows["events"] = rows

        return await quiesce(
            runtime,
            outboxes=[OUTBOX],
            timeout=timedelta(milliseconds=150),
            poll=timedelta(milliseconds=10),
            **kwargs,
        )


# ----------------------- #
# The admin port


@pytest.mark.asyncio
async def test_depth_counts_undrained_buckets_and_ignores_published() -> None:
    # `published` is deliberately absent from the depth: nothing prunes it, so counting it
    # would grow with every event the app has ever emitted — and a published row is gone.
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.deps.provide(MockStateDepKey).outbox_rows["events"] = [
            _row(index=0),
            _row(index=1),
            _row(index=2, status=OutboxStatus.PROCESSING),
            _row(index=3, status=OutboxStatus.FAILED),
            _row(index=4, status=OutboxStatus.PUBLISHED),
            _row(index=5, status=OutboxStatus.PUBLISHED),
        ]

        depth = await ctx.outbox.admin(OUTBOX).depth()

    assert (depth.pending, depth.processing, depth.failed) == (2, 1, 1)
    assert depth.undrained == 3  # failed is not on its way out
    assert not depth.is_empty


@pytest.mark.asyncio
async def test_pending_counts_rows_parked_for_a_future_retry() -> None:
    # Unlike claim_pending, which hides them. A row backing off is still undelivered work, so
    # a quiesce that ignored it would attest an empty outbox with events still queued.
    future = datetime.now(tz=UTC) + timedelta(hours=1)
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.deps.provide(MockStateDepKey).outbox_rows["events"] = [_row(available_at=future)]

        admin = ctx.outbox.admin(OUTBOX)

        assert await admin.has_undrained() is True
        assert (await admin.depth()).pending == 1
        # ...while the claim path cannot see it at all:
        assert await ctx.outbox.query(OUTBOX).claim_pending() == []


@pytest.mark.asyncio
async def test_has_undrained_is_false_once_everything_is_published() -> None:
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.deps.provide(MockStateDepKey).outbox_rows["events"] = [
            _row(index=0, status=OutboxStatus.PUBLISHED),
            _row(index=1, status=OutboxStatus.FAILED),  # terminal, never drains on its own
        ]

        admin = ctx.outbox.admin(OUTBOX)

        assert await admin.has_undrained() is False
        assert (await admin.depth()).is_empty


@pytest.mark.asyncio
async def test_oldest_pending_age_reports_the_head_of_the_backlog() -> None:
    now = datetime.now(tz=UTC)
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.deps.provide(MockStateDepKey).outbox_rows["events"] = [
            _row(index=0, created_at=now - timedelta(seconds=30)),
            _row(index=1, created_at=now - timedelta(seconds=90)),  # the oldest
        ]

        age = await ctx.outbox.admin(OUTBOX).oldest_pending_age()

    assert age is not None
    assert timedelta(seconds=85) < age < timedelta(seconds=95)


@pytest.mark.asyncio
async def test_oldest_pending_age_is_none_on_an_empty_route() -> None:
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()

        assert await ctx.outbox.admin(OUTBOX).oldest_pending_age() is None


# ----------------------- #
# The quiesce sweep


@pytest.mark.asyncio
async def test_quiesce_attests_when_every_plane_is_at_rest_and_the_gate_is_shut() -> None:
    report = await _quiesce([_row(status=OutboxStatus.PUBLISHED)])

    assert report.settled
    assert report.admission_held
    assert report.attested
    assert report.unsettled == ()
    report.raise_if_unattested()  # must not raise


@pytest.mark.asyncio
async def test_quiesce_refuses_to_attest_an_outbox_that_never_drains() -> None:
    # Nothing is relaying, so the backlog stays. Quiesce waits for a relay; it does not relay
    # itself — and it must say so rather than quietly attesting a runtime holding un-emitted
    # events, which an export would then write out as if they had never existed.
    report = await _quiesce([_row(index=0), _row(index=1)])

    assert not report.attested

    (plane,) = report.unsettled
    assert plane.name == "outbox:events"
    assert plane.state == "residual"
    assert "2 pending" in plane.detail
    assert "oldest pending" in plane.detail  # names the cause: nothing is draining it

    with pytest.raises(CoreException, match="not quiesced"):
        report.raise_if_unattested()


@pytest.mark.asyncio
async def test_quiesce_settles_once_the_backlog_clears() -> None:
    # The realistic shape: a relay is running, so the rows drain while quiesce watches.
    rows = [_row(index=0), _row(index=1)]
    runtime = _runtime()

    async def _relay_after(delay: float) -> None:
        await asyncio.sleep(delay)

        for row in rows:
            row.status = OutboxStatus.PUBLISHED

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.deps.provide(MockStateDepKey).outbox_rows["events"] = rows

        relay = asyncio.create_task(_relay_after(0.05))
        report = await quiesce(
            runtime,
            outboxes=[OUTBOX],
            timeout=timedelta(seconds=2),
            poll=timedelta(milliseconds=10),
        )
        await relay

    assert report.attested


@pytest.mark.asyncio
async def test_quiesce_closes_the_gate_so_no_new_work_is_admitted() -> None:
    # The phase that makes every other plane finite: until commands stop being admitted, a
    # handler can commit and stage another row behind the sweep's back. It is one-way.
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()

        assert not ctx.drain_gate.draining

        report = await quiesce(runtime, timeout=timedelta(milliseconds=50))

        assert ctx.drain_gate.draining
        assert report.admission_held

        with pytest.raises(CoreException, match="drain"):
            ctx.drain_gate.admit("some.op")


@pytest.mark.asyncio
async def test_observe_mode_leaves_the_scope_serving() -> None:
    # Looking must not brick the runtime: closing the gate is one-way, so a caller who only
    # wants to know the state of the planes must be able to ask without paying for a restart.
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()

        await quiesce(runtime, close_gate=False, timeout=timedelta(milliseconds=50))

        assert not ctx.drain_gate.draining
        ctx.drain_gate.admit("some.op")  # still serving
        ctx.drain_gate.release()


@pytest.mark.asyncio
async def test_observe_mode_can_settle_but_never_attests() -> None:
    # The distinction the report exists to make. Every plane was at rest — but nothing was
    # holding the door, so it could have been filled the moment the sweep looked away. That
    # reading is fine for a health check and unsafe to build an export on.
    report = await _quiesce([_row(status=OutboxStatus.PUBLISHED)], close_gate=False)

    assert report.settled
    assert not report.admission_held
    assert not report.attested

    with pytest.raises(CoreException, match="admission was never closed"):
        report.raise_if_unattested()


@pytest.mark.asyncio
async def test_quiesce_reports_absent_planes_without_holding_them_against_it() -> None:
    # A runtime that genuinely has no durable plane (no run store wired). "Nothing to
    # settle" and "settled" are different facts and the report keeps them apart — but a
    # truly absent plane does not block attestation.
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_deps(Deps.plain({MockStateDepKey: MockState()})).freeze(),
        spec_registry=SpecRegistry().freeze(),
    )

    async with runtime.scope():
        report = await quiesce(runtime, outboxes=(), timeout=timedelta(milliseconds=50))

    states = {plane.name: plane.state for plane in report.planes}

    assert states["durable"] == "not_wired"
    assert report.attested


@pytest.mark.asyncio
async def test_a_named_outbox_with_no_admin_read_is_unobserved_and_blocks() -> None:
    # The outbox EXISTS (the caller or the inventory named it) but nothing can read its
    # depth: unreadable is not empty, so the plane is unobserved and attestation refused.
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_deps(Deps.plain({MockStateDepKey: MockState()})).freeze(),
        spec_registry=SpecRegistry().freeze(),
    )

    async with runtime.scope():
        report = await quiesce(runtime, outboxes=[OUTBOX], timeout=timedelta(milliseconds=50))

    plane = next(p for p in report.planes if p.name == "outbox:events")

    assert plane.state == "unobserved"
    assert not report.attested

    with pytest.raises(CoreException, match="unobserved"):
        report.raise_if_unattested()


@pytest.mark.asyncio
async def test_a_runtime_without_an_inventory_never_attests() -> None:
    # Zero probed routes must never add up to an attested report: without an inventory the
    # sweep cannot enumerate the outbox/queue/stream/lock surface at all.
    runtime = ExecutionRuntime(deps=DepsRegistry.from_modules(MockDepsModule()).freeze())

    async with runtime.scope():
        report = await quiesce(runtime, timeout=timedelta(milliseconds=50))

    plane = next(p for p in report.planes if p.name == "inventory")

    assert plane.state == "unobserved"
    assert not report.attested


@pytest.mark.asyncio
async def test_catalogued_queues_locks_and_uncovered_streams_are_unobserved() -> None:
    # Catalogued planes the sweep has no probe for must weigh against attestation, not
    # vanish: a queued message, a held lock, or an unwatched consumer group is pending work.
    from forze.application.contracts.dlock import DistributedLockSpec
    from forze.application.contracts.queue import QueueSpec
    from forze.application.contracts.stream import StreamSpec

    registry = (
        SpecRegistry()
        .register(QueueSpec(name="jobs", codec=PydanticModelCodec(_Payload)))
        .register(DistributedLockSpec(name="leases"))
        .register(StreamSpec(name="firehose", codec=PydanticModelCodec(_Payload)))
    )
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_modules(MockDepsModule()).freeze(),
        spec_registry=registry.freeze(),
    )

    async with runtime.scope():
        report = await quiesce(runtime, outboxes=(), timeout=timedelta(milliseconds=50))

    states = {plane.name: plane.state for plane in report.planes}

    assert states["queue:jobs"] == "unobserved"
    assert states["dlock:leases"] == "unobserved"
    assert states["stream:firehose"] == "unobserved"
    assert not report.attested


@pytest.mark.asyncio
async def test_quiesce_discovers_its_outboxes_from_the_spec_inventory() -> None:
    # The wart the inventory removes. A sweep handed its routes by the caller can only watch
    # the ones the caller remembered — and the easiest routes to forget are the ones nobody
    # wrote (a kit's `<search>_sync` relay mints an outbox out of one line of declaration).
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_modules(MockDepsModule()).freeze(),
        spec_registry=SpecRegistry().register(OUTBOX).freeze(),
    )

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.deps.provide(MockStateDepKey).outbox_rows["events"] = [_row(), _row(index=1)]

        # No `outboxes=` argument at all.
        report = await quiesce(
            runtime, timeout=timedelta(milliseconds=100), poll=timedelta(milliseconds=10)
        )

    (plane,) = report.unsettled

    assert plane.name == "outbox:events"  # found it on its own
    assert "2 pending" in plane.detail


@pytest.mark.asyncio
async def test_quiesce_settles_the_durable_plane_when_no_runs_are_outstanding() -> None:
    # The mock does wire the durable-run admin, so this plane is genuinely observed — not
    # skipped. An unfinished run (pending *or* running) would hold it open.
    report = await _quiesce([])

    durable = next(plane for plane in report.planes if plane.name == "durable")

    assert durable.state == "settled"


@pytest.mark.asyncio
async def test_a_quarantined_run_holds_the_durable_plane() -> None:
    # Recovery never claims a quarantined run, so it does not settle by waiting; a sweep that
    # passed it over would attest the plane with a run still owing work in the store.
    from forze_mock.adapters.durable import MockDurableRunStore

    runtime = _runtime()

    async with runtime.scope():
        state = runtime.get_context().deps.provide(MockStateDepKey)
        run = await MockDurableRunStore(state=state).enqueue("fn", input_json=None)
        state.durable_runs[run.run_id]["status"] = "quarantined"

        report = await quiesce(
            runtime, timeout=timedelta(milliseconds=100), poll=timedelta(milliseconds=10)
        )

    durable = next(plane for plane in report.planes if plane.name == "durable")

    assert (durable.state, durable.detail) == ("residual", "runs still quarantined")


# ----------------------- #
# ack-stream plane (the realtime gateway's consumer-group model)


async def test_ack_stream_plane_settles_when_group_is_at_rest() -> None:
    from forze.application.contracts.stream import (
        AckStreamGroupAdminDepKey,
    )
    from forze_kits.integrations.realtime import realtime_stream_spec

    spec = realtime_stream_spec()
    runtime = _runtime(spec)

    async with runtime.scope():
        ctx = runtime.get_context()
        admin = ctx.deps.resolve_configurable(ctx, AckStreamGroupAdminDepKey, spec, route=spec.name)
        await admin.ensure_group("gw", str(spec.name), start_id="0")

        report = await quiesce(
            runtime,
            outboxes=(),
            ack_streams=[(spec, "gw")],
            timeout=timedelta(milliseconds=150),
            poll=timedelta(milliseconds=10),
            close_gate=False,
        )

    plane = next(p for p in report.planes if p.name == f"ack-stream:{spec.name}/gw")
    assert plane.state == "settled"


async def test_ack_stream_plane_reports_undelivered_backlog_as_residual() -> None:
    from forze.application.contracts.realtime import Audience, RealtimeSignal
    from forze.application.contracts.stream import (
        AckStreamGroupAdminDepKey,
        StreamCommandDepKey,
    )
    from forze_kits.integrations.realtime import realtime_stream_spec

    spec = realtime_stream_spec()
    runtime = _runtime(spec)

    async with runtime.scope():
        ctx = runtime.get_context()
        admin = ctx.deps.resolve_configurable(ctx, AckStreamGroupAdminDepKey, spec, route=spec.name)
        await admin.ensure_group("gw", str(spec.name), start_id="0")

        command = ctx.deps.resolve_configurable(ctx, StreamCommandDepKey, spec, route=spec.name)
        signal = RealtimeSignal.of(Audience.topic("t"), "e", {})
        await command.append(str(spec.name), signal)  # appended, never consumed

        report = await quiesce(
            runtime,
            outboxes=(),
            ack_streams=[(spec, "gw")],
            timeout=timedelta(milliseconds=120),
            poll=timedelta(milliseconds=20),
            close_gate=False,
        )

    plane = next(p for p in report.planes if p.name == f"ack-stream:{spec.name}/gw")
    assert plane.state == "residual"
    assert "1 undelivered" in (plane.detail or "")


async def test_ack_stream_plane_probes_each_tenant() -> None:
    from uuid import UUID

    from forze.application.contracts.realtime import Audience, RealtimeSignal
    from forze.application.contracts.stream import (
        AckStreamGroupAdminDepKey,
        StreamCommandDepKey,
    )
    from forze.application.contracts.tenancy import TenantIdentity
    from forze_kits.integrations.realtime import realtime_stream_spec
    from forze_mock import MockRouteConfig

    spec = realtime_stream_spec()
    idle, busy = UUID(int=1), UUID(int=2)
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_modules(
            MockDepsModule(routes={str(spec.name): MockRouteConfig(tenant_aware=True)})
        ).freeze()
    )

    async with runtime.scope():
        ctx = runtime.get_context()

        for tenant in (idle, busy):
            with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
                admin = ctx.deps.resolve_configurable(
                    ctx, AckStreamGroupAdminDepKey, spec, route=spec.name
                )
                await admin.ensure_group("gw", str(spec.name), start_id="0")

        # only the busy tenant's per-tenant stream key holds an undelivered signal
        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=busy)):
            command = ctx.deps.resolve_configurable(ctx, StreamCommandDepKey, spec, route=spec.name)
            await command.append(str(spec.name), RealtimeSignal.of(Audience.topic("t"), "e", {}))

        report = await quiesce(
            runtime,
            outboxes=(),
            ack_streams=[(spec, "gw")],
            tenants=[idle, busy],
            timeout=timedelta(milliseconds=120),
            poll=timedelta(milliseconds=20),
            close_gate=False,
        )

    plane = next(p for p in report.planes if p.name == f"ack-stream:{spec.name}/gw")
    # the busy tenant keeps the plane residual, and the detail names it — the idle one passed
    assert plane.state == "residual"
    assert f"(tenant {busy})" in (plane.detail or "")
    assert f"(tenant {idle})" not in (plane.detail or "")


async def test_ack_stream_plane_not_wired_and_trimmed_unknown_details() -> None:
    from forze.application.contracts.deps import Deps
    from forze.application.contracts.realtime import Audience, RealtimeSignal
    from forze.application.contracts.stream import (
        AckStreamGroupAdminDepKey,
        StreamCommandDepKey,
    )
    from forze_kits.integrations.realtime import realtime_stream_spec
    from forze_mock import MockRouteConfig

    spec = realtime_stream_spec()

    # a runtime with no ack admin registration at all → the plane reports not_wired
    bare = ExecutionRuntime(deps=DepsRegistry.from_modules(lambda: Deps.plain({})).freeze())
    async with bare.scope():
        report = await quiesce(
            bare,
            outboxes=(),
            ack_streams=[(spec, "gw")],
            timeout=timedelta(milliseconds=50),
            close_gate=False,
        )
    plane = next(p for p in report.planes if p.name.startswith("ack-stream"))
    # named but unreadable: the admin is not wired, so the group cannot pass for settled
    assert plane.state == "unobserved"

    # a capped route that evicted undelivered entries → residual with the unknown marker
    capped = ExecutionRuntime(
        deps=DepsRegistry.from_modules(
            MockDepsModule(routes={str(spec.name): MockRouteConfig(stream_retention_max_entries=1)})
        ).freeze()
    )
    async with capped.scope():
        ctx = capped.get_context()
        admin = ctx.deps.resolve_configurable(ctx, AckStreamGroupAdminDepKey, spec, route=spec.name)
        await admin.ensure_group("gw", str(spec.name), start_id="0")

        command = ctx.deps.resolve_configurable(ctx, StreamCommandDepKey, spec, route=spec.name)
        for _ in range(3):  # cap 1 → two undelivered entries evicted past the idle group
            await command.append(str(spec.name), RealtimeSignal.of(Audience.topic("t"), "e", {}))

        report = await quiesce(
            capped,
            outboxes=(),
            ack_streams=[(spec, "gw")],
            timeout=timedelta(milliseconds=80),
            poll=timedelta(milliseconds=20),
            close_gate=False,
        )

    plane = next(p for p in report.planes if p.name.startswith("ack-stream"))
    assert plane.state == "residual"
    assert "backlog unknown" in (plane.detail or "")  # never attested as empty


@pytest.mark.asyncio
async def test_a_catalogued_outbox_excluded_from_the_sweep_is_unobserved() -> None:
    # Narrowing outboxes= narrows the probing, never the attestation: a catalogued route
    # left out of the sweep may still hold pending events, so it must weigh against it.
    other = OutboxSpec(name="audit", codec=PydanticModelCodec(_Payload))
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_modules(MockDepsModule()).freeze(),
        spec_registry=SpecRegistry().register(OUTBOX).register(other).freeze(),
    )

    async with runtime.scope():
        report = await quiesce(runtime, outboxes=[OUTBOX], timeout=timedelta(milliseconds=50))

    states = {plane.name: plane.state for plane in report.planes}

    assert states["outbox:events"] == "settled"  # probed
    assert states["outbox:audit"] == "unobserved"  # excluded — never assumed empty
    assert not report.attested

    async with runtime.scope():
        skipped_all = await quiesce(runtime, outboxes=(), timeout=timedelta(milliseconds=50))

    assert {p.name for p in skipped_all.unsettled} == {"outbox:events", "outbox:audit"}
    assert not skipped_all.attested


@pytest.mark.asyncio
async def test_observe_mode_reports_in_flight_operations_as_residual() -> None:
    # close_gate=False takes the instantaneous reading: work in flight is residual — and
    # since nothing holds the door, the reading can never attest either way.
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.drain_gate.admit("op.slow")

        try:
            report = await quiesce(
                runtime, outboxes=(), close_gate=False, timeout=timedelta(milliseconds=50)
            )

        finally:
            ctx.drain_gate.release()

    operations = next(plane for plane in report.planes if plane.name == "operations")

    assert operations.state == "residual"
    assert "in flight" in operations.detail
    assert not report.attested


@pytest.mark.asyncio
async def test_an_operation_that_never_finishes_leaves_the_gate_residual() -> None:
    # The drain waits out its budget, then reports what is still holding — never settles
    # around work that has not finished.
    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.drain_gate.admit("op.stuck")

        try:
            report = await quiesce(
                runtime,
                outboxes=(),
                timeout=timedelta(milliseconds=60),
                poll=timedelta(milliseconds=10),
            )

        finally:
            ctx.drain_gate.release()

    operations = next(plane for plane in report.planes if plane.name == "operations")

    assert operations.state == "residual"
    assert "still in flight" in operations.detail
    assert not report.attested


@pytest.mark.asyncio
async def test_a_commit_stream_group_named_in_streams_is_probed() -> None:
    # The commit-stream (offset-lag) plane, driven through the caller-named group: the
    # mock wires the commit admin plainly, and a group with no committed lag settles.
    from forze.application.contracts.stream import StreamSpec

    spec = StreamSpec(name="firehose", codec=PydanticModelCodec(_Payload))
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_modules(MockDepsModule()).freeze(),
        spec_registry=SpecRegistry().register(OUTBOX).register(spec).freeze(),
    )

    async with runtime.scope():
        report = await quiesce(
            runtime,
            outboxes=(),
            streams=[(spec, "etl")],
            timeout=timedelta(milliseconds=80),
            poll=timedelta(milliseconds=10),
            close_gate=False,
        )

    plane = next(p for p in report.planes if p.name == "stream:firehose/etl")

    assert plane.state == "settled"


@pytest.mark.asyncio
async def test_a_durable_plane_with_no_admin_read_is_unobserved() -> None:
    # A run store is wired, so durable runs exist somewhere — an admin read that is not
    # opted in means they cannot be SEEN, which is not the same as none existing.
    from forze.application.contracts.durable.function.deps import DurableRunStoreDepKey

    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_deps(
            Deps.plain({MockStateDepKey: MockState(), DurableRunStoreDepKey: object()})
        ).freeze(),
        spec_registry=SpecRegistry().freeze(),
    )

    async with runtime.scope():
        report = await quiesce(runtime, outboxes=(), timeout=timedelta(milliseconds=50))

    durable = next(plane for plane in report.planes if plane.name == "durable")

    assert durable.state == "unobserved"
    assert not report.attested


@pytest.mark.asyncio
async def test_a_named_commit_stream_group_with_no_admin_is_unobserved() -> None:
    from forze.application.contracts.stream import StreamSpec

    spec = StreamSpec(name="firehose", codec=PydanticModelCodec(_Payload))
    runtime = ExecutionRuntime(
        deps=DepsRegistry.from_deps(Deps.plain({MockStateDepKey: MockState()})).freeze(),
        spec_registry=SpecRegistry().freeze(),
    )

    async with runtime.scope():
        report = await quiesce(
            runtime,
            outboxes=(),
            streams=[(spec, "etl")],
            timeout=timedelta(milliseconds=50),
            close_gate=False,
        )

    plane = next(p for p in report.planes if p.name == "stream:firehose/etl")

    assert plane.state == "unobserved"
    assert not report.attested


@pytest.mark.asyncio
async def test_quiesce_flushes_the_in_process_relay_it_stopped() -> None:
    # The realistic default wiring, un-faked: a background relay step with
    # ``drain_on_shutdown`` at its default (off) and a tick interval far past the
    # sweep budget. Quiesce stops the loop before watching — which ends its ticks —
    # so without the explicit flush the sweep would poll a depth nothing drains,
    # burn its whole budget, and report residual on a backlog the relay it halted
    # would have delivered.
    from forze.application.contracts.queue import QueueSpec
    from forze_kits.integrations.outbox import outbox_relay_background_lifecycle_step

    codec = PydanticModelCodec(_Payload)
    jobs = QueueSpec(name="jobs", codec=codec)
    step = outbox_relay_background_lifecycle_step(
        outbox_spec=OUTBOX,
        queue_spec=jobs,
        interval=timedelta(hours=1),  # never ticks on its own within the sweep
    )
    rows = [_row(index=0), _row(index=1)]
    runtime = _runtime(jobs)

    async with runtime.scope():
        ctx = runtime.get_context()
        await step.startup(ctx)
        await asyncio.sleep(0.02)

        ctx.deps.provide(MockStateDepKey).outbox_rows["events"] = rows

        report = await quiesce(
            runtime,
            outboxes=[OUTBOX],
            timeout=timedelta(seconds=2),
            poll=timedelta(milliseconds=10),
        )

    assert [row.status for row in rows] == [OutboxStatus.PUBLISHED] * 2

    # The flush is what the test proves: the outbox plane settles instead of burning
    # the budget on a depth nothing drains. With the queue honestly catalogued (the
    # resolve-time inventory guard requires it), the flushed messages now sitting in
    # ``jobs`` weigh against attestation as an unobserved plane — which is correct:
    # they are pending work this process no longer delivers.
    outbox_plane = next(p for p in report.planes if p.name == "outbox:events")
    assert outbox_plane.state == "settled"

    jobs_plane = next(p for p in report.planes if p.name.startswith("queue:jobs"))
    assert jobs_plane.state == "unobserved"
    assert not report.attested


@pytest.mark.asyncio
async def test_a_loop_that_did_not_stop_cleanly_is_not_flushed() -> None:
    # The flush drains rows on the assumption that nothing else in this process is
    # claiming the route; a loop that timed out or refused to stop may still be
    # mid-unit, and flushing it would race its own tick for the same rows. Only a
    # CONFIRMED clean stop earns a flush — the wedged loop's plane goes residual.
    flushed: list[str] = []

    class _Loop:
        def __init__(self, name: str, *, stops_cleanly: bool) -> None:
            self._name = name
            self._clean = stops_cleanly

        @property
        def loop_name(self) -> str:
            return self._name

        async def stop(self, *, deadline: float) -> bool:
            del deadline
            return self._clean

        async def flush(self, *, deadline: float) -> None:
            del deadline
            flushed.append(self._name)

    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.drainables.register(_Loop("clean", stops_cleanly=True))
        ctx.drainables.register(_Loop("wedged", stops_cleanly=False))

        await quiesce(
            runtime,
            outboxes=[OUTBOX],
            timeout=timedelta(milliseconds=150),
            poll=timedelta(milliseconds=10),
        )

    assert flushed == ["clean"]


@pytest.mark.asyncio
async def test_retrying_quiesce_after_a_cancelled_stop_does_not_attest() -> None:
    # A loop cancelled on the first quiesce never stopped cleanly. A second quiesce in the
    # same scope must still report it residual and must not flush it: stop()'s retry reports
    # the historical outcome, not a fresh clean.
    flushed: list[str] = []
    control = BackgroundLoopControl(name="stuck", stop_grace=timedelta(seconds=5))
    control.arm()
    control.task = asyncio.create_task(asyncio.sleep(30))

    class _Loop:
        @property
        def loop_name(self) -> str:
            return control.loop_name

        async def stop(self, *, deadline: float) -> bool:
            return await control.stop(deadline=deadline)

        async def flush(self, *, deadline: float) -> None:
            del deadline
            flushed.append(self.loop_name)

    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.drainables.register(_Loop())

        await quiesce(
            runtime,
            outboxes=[OUTBOX],
            timeout=timedelta(milliseconds=150),
            poll=timedelta(milliseconds=10),
        )
        report = await quiesce(
            runtime,
            outboxes=[OUTBOX],
            timeout=timedelta(milliseconds=150),
            poll=timedelta(milliseconds=10),
        )

    loops = next(plane for plane in report.planes if plane.name == "loops")

    assert control.task is not None and control.task.cancelled()
    assert loops.state == "residual"
    assert loops.detail == "did not stop cleanly: stuck"
    assert not report.attested
    assert flushed == []


@pytest.mark.asyncio
async def test_a_failing_flush_is_isolated_and_flushless_loops_are_skipped() -> None:
    # One loop has no flush (a consumer), one's flush raises, one flushes fine:
    # the failure is logged, not raised — the sweep must go on to report the plane
    # residual — and the healthy loop still gets its flush.
    flushed: list[str] = []

    class _Loop:
        def __init__(self, name: str) -> None:
            self._name = name

        @property
        def loop_name(self) -> str:
            return self._name

        async def stop(self, *, deadline: float) -> bool:
            del deadline
            return True

    class _Broken(_Loop):
        async def flush(self, *, deadline: float) -> None:
            del deadline
            raise RuntimeError("store down")

    class _Good(_Loop):
        async def flush(self, *, deadline: float) -> None:
            del deadline
            flushed.append(self.loop_name)

    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.drainables.register(_Loop("flushless"))
        ctx.drainables.register(_Broken("broken"))
        ctx.drainables.register(_Good("good"))

        report = await quiesce(
            runtime,
            outboxes=[OUTBOX],
            timeout=timedelta(milliseconds=150),
            poll=timedelta(milliseconds=10),
        )

    assert flushed == ["good"]
    assert report.attested  # nothing was pending, so the failed flush cost nothing


@pytest.mark.asyncio
async def test_a_cancelled_flush_propagates_instead_of_being_swallowed() -> None:
    # Cancellation is the caller tearing quiesce down — it must not be absorbed
    # into the "failed flush" log-and-continue path.
    class _Cancelled:
        @property
        def loop_name(self) -> str:
            return "cancelled"

        async def stop(self, *, deadline: float) -> bool:
            del deadline
            return True

        async def flush(self, *, deadline: float) -> None:
            del deadline
            raise asyncio.CancelledError

    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.drainables.register(_Cancelled())

        with pytest.raises(asyncio.CancelledError):
            await quiesce(
                runtime,
                outboxes=[OUTBOX],
                timeout=timedelta(milliseconds=150),
                poll=timedelta(milliseconds=10),
            )


@pytest.mark.asyncio
async def test_a_loop_that_did_not_stop_cleanly_blocks_attestation() -> None:
    # Quiesce cannot attest a standstill while a stopped-in-name-only loop is still
    # running: the residual "loops" plane names it and blocks attestation.
    class _Loop:
        def __init__(self, name: str, *, clean: bool) -> None:
            self._name = name
            self._clean = clean

        @property
        def loop_name(self) -> str:
            return self._name

        async def stop(self, *, deadline: float) -> bool:
            del deadline
            return self._clean

    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.drainables.register(_Loop("clean", clean=True))
        ctx.drainables.register(_Loop("wedged", clean=False))

        report = await quiesce(
            runtime,
            outboxes=[OUTBOX],
            timeout=timedelta(milliseconds=150),
            poll=timedelta(milliseconds=10),
        )

    loops = next(plane for plane in report.planes if plane.name == "loops")

    assert loops.state == "residual"
    assert loops.detail == "did not stop cleanly: wedged"
    assert not report.attested

    with pytest.raises(CoreException, match="loops"):
        report.raise_if_unattested()


@pytest.mark.asyncio
async def test_a_cleanly_stopped_loop_settles_the_loops_plane() -> None:
    # All loops stopped cleanly: the loops plane is settled and existing attestation
    # semantics stay unchanged.
    class _Loop:
        @property
        def loop_name(self) -> str:
            return "clean"

        async def stop(self, *, deadline: float) -> bool:
            del deadline
            return True

    runtime = _runtime()

    async with runtime.scope():
        ctx = runtime.get_context()
        ctx.drainables.register(_Loop())

        report = await quiesce(
            runtime,
            outboxes=[OUTBOX],
            timeout=timedelta(milliseconds=150),
            poll=timedelta(milliseconds=10),
        )

    loops = next(plane for plane in report.planes if plane.name == "loops")

    assert loops.state == "settled"
    assert report.attested
