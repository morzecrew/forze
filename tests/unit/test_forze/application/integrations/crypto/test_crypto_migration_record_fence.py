"""#1243: kit record writes fenced by the durable run attempt."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.durable.function import (
    DurableRunContext,
    bind_durable_run,
    reset_durable_run,
)
from forze.application.contracts.resilience import BackoffStrategy, RetryStrategy
from forze.application.execution import CryptoDepsModule
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import utcnow
from forze.testing import context_from_deps
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationDriver,
    CryptoMigrationRecordCreate,
    CryptoMigrationStartRequestDTO,
    DocumentSurface,
    MigrationRecordStore,
    crypto_migration_record_spec,
)
from forze_kits.integrations.durable import (
    DurableFunctionRegistry,
    DurableFunctionRunner,
    DurableKitsDepsModule,
    DurableScheduler,
    resolve_durable_run_store,
)
from forze_mock import MockDepsModule, MockKeyManagement, MockState
from tests.support.crypto_migration_conformance import (
    WHOLE,
    PersonCreate,
    mock_documents,
    to_update,
)

NEW = KeyRef(key_id="new")
OLD = KeyRef(key_id="old")
RECORD_SPEC = crypto_migration_record_spec()


def _crypto(current: KeyRef, previous: KeyRef | None = None) -> Any:
    return CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(current, previous_key_ref=previous),
    )()


def _ctx(state: MockState, durable: Any = None) -> Any:
    deps = [MockDepsModule(state=state)()]
    if durable is not None:
        deps.append(durable)
    return context_from_deps(*deps)


def _driver(surfaces: list[Any]) -> CryptoMigrationDriver:
    return CryptoMigrationDriver(
        surfaces=tuple(surfaces),
        suites=frozenset({WHOLE}),
        key=NEW,
        record_spec=RECORD_SPEC,
        max_concurrency=2,
        retry=RetryStrategy(
            max_attempts=2,
            backoff=BackoffStrategy(
                base=timedelta(milliseconds=1),
                max=timedelta(milliseconds=2),
                jitter="none",
            ),
            retry_on=frozenset({ExceptionKind.THROTTLED}),
        ),
    )


def _durable_stack() -> tuple[DurableFunctionRegistry, DurableFunctionRunner, Any]:
    registry = DurableFunctionRegistry()
    runner = DurableFunctionRunner(registry=registry)
    scheduler = DurableScheduler()
    return registry, runner, DurableKitsDepsModule(runner=runner, scheduler=scheduler)()


def _store(ctx: Any) -> MigrationRecordStore:
    return MigrationRecordStore(
        query=ctx.document.query(RECORD_SPEC),
        command=ctx.document.command(RECORD_SPEC),
    )


async def _seed_old(state: MockState, count: int = 2) -> None:
    old_people = mock_documents(state, crypto=_crypto(OLD))
    for n in range(count):
        await old_people.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))


class _FailsUpdate:
    def __init__(self, inner: Any) -> None:
        self.inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def update(self, *a: Any, **kw: Any) -> Any:
        raise exc.infrastructure("boom")


# ....................... #


async def test_poc_b_stale_attempt_cannot_land_a_record_write() -> None:
    """#1243: a stale durable attempt cannot write the migration record after reclaim."""

    state = MockState()
    await _seed_old(state)
    new_people = mock_documents(state, crypto=_crypto(NEW, OLD))
    registry, _runner, durable_deps = _durable_stack()
    ctx = _ctx(state, durable_deps)
    driver = _driver(
        [
            DocumentSurface(
                name="people",
                query=new_people,
                command=new_people,
                to_update=to_update,
                chunk_size=10,
            )
        ]
    )
    driver.register(registry)
    store = _store(ctx)
    await store.create_migration(
        CryptoMigrationRecordCreate(
            kind="migration",
            migration_id="poc-b",
            status="running",
            reason="rotation",
            target_suite=WHOLE,
            target_key_id=NEW.key_id,
            surfaces=[{"name": "people", "surface_class": "rewrite"}],
            updated_at=datetime.now(UTC),
        )
    )
    run_store = resolve_durable_run_store(ctx)
    run = await run_store.enqueue(
        "crypto_migration.execute",
        input_json={"migration_id": "poc-b"},
        idempotency_key="crypto_migration:poc-b",
    )
    claimed = await run_store.begin(run.run_id, lease_for=timedelta(minutes=1))
    assert claimed is not None and claimed.attempts == 1
    state.durable_runs[run.run_id]["leased_until"] = utcnow() - timedelta(seconds=1)
    reclaimed = await run_store.claim_abandoned(limit=1, lease_for=timedelta(minutes=1))
    assert reclaimed and reclaimed[0].attempts == 2

    token = bind_durable_run(
        DurableRunContext(run_id=run.run_id, name="crypto_migration.execute", attempt=1)
    )
    landed = True
    try:
        await driver.execute(ctx, "poc-b")
    except CoreException:
        landed = False
    finally:
        reset_durable_run(token)

    assert not landed, "stale attempt landed a record write after reclaim"
    row = await store.find_migration("poc-b")
    assert row is not None
    assert row.status != "completed"
    assert row.surfaces[0].rewritten == 0


# ....................... #
# #1243 stale attempt and concurrent reclaim


async def test_a4_stale_attempt_is_refused_on_every_record_write() -> None:
    from forze_kits.aggregates.crypto_migration.records import DurableRunFence

    state = MockState()
    await _seed_old(state, 1)
    registry, _runner, durable_deps = _durable_stack()
    ctx = _ctx(state, durable_deps)
    run_store = resolve_durable_run_store(ctx)
    run = await run_store.enqueue(
        "crypto_migration.execute",
        input_json={"migration_id": "stale-store"},
        idempotency_key="crypto_migration:stale-store",
    )
    claimed = await run_store.begin(run.run_id, lease_for=timedelta(minutes=1))
    assert claimed is not None and claimed.attempts == 1
    state.durable_runs[run.run_id]["leased_until"] = utcnow() - timedelta(seconds=1)
    reclaimed = await run_store.claim_abandoned(limit=1, lease_for=timedelta(minutes=1))
    assert reclaimed and reclaimed[0].attempts == 2

    store = _store(ctx)
    row = await store.create_migration(
        CryptoMigrationRecordCreate(
            kind="migration",
            migration_id="stale-store",
            status="running",
            target_suite=WHOLE,
            target_key_id=NEW.key_id,
            surfaces=[{"name": "people", "surface_class": "rewrite"}],
            updated_at=datetime.now(UTC),
        )
    )
    fenced = MigrationRecordStore(
        query=store.query,
        command=store.command,
        fence=DurableRunFence(store=run_store, run_id=run.run_id, attempt=1),
    )

    with pytest.raises(CoreException) as caught:
        await fenced.patch(row, {"status": "completed", "updated_at": datetime.now(UTC)})
    assert caught.value.code == "crypto_migration.durable_run_fence_lost"

    with pytest.raises(CoreException) as caught_mutate:
        await fenced.mutate_migration(
            "stale-store", lambda current: {"status": "completed", "updated_at": utcnow()}
        )
    assert caught_mutate.value.code == "crypto_migration.durable_run_fence_lost"

    fresh = await store.find_migration("stale-store")
    assert fresh is not None and fresh.status == "running"


async def test_a4_concurrent_reclaim_blocks_stale_checkpoint_and_new_attempt_resumes() -> None:
    state = MockState()
    await _seed_old(state, 2)
    new_people = mock_documents(state, crypto=_crypto(NEW, OLD))
    registry, _runner, durable_deps = _durable_stack()
    ctx = _ctx(state, durable_deps)
    store = _store(ctx)
    await store.create_migration(
        CryptoMigrationRecordCreate(
            kind="migration",
            migration_id="interleave",
            status="running",
            reason="rotation",
            target_suite=WHOLE,
            target_key_id=NEW.key_id,
            surfaces=[{"name": "people", "surface_class": "rewrite"}],
            updated_at=datetime.now(UTC),
        )
    )
    run_store = resolve_durable_run_store(ctx)
    run = await run_store.enqueue(
        "crypto_migration.execute",
        input_json={"migration_id": "interleave"},
        idempotency_key="crypto_migration:interleave",
    )
    claimed = await run_store.begin(run.run_id, lease_for=timedelta(minutes=1))
    assert claimed is not None and claimed.attempts == 1

    gate = asyncio.Event()
    reached = asyncio.Event()

    class _GatedQuery:
        def __getattr__(self, name: str) -> Any:
            return getattr(new_people, name)

        async def find_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            stream = new_people.find_stream(*args, **kwargs)
            first = True
            async for batch in stream:
                if not first:
                    reached.set()
                    await gate.wait()
                first = False
                yield batch

    driver = _driver(
        [
            DocumentSurface(
                name="people",
                query=_GatedQuery(),
                command=new_people,
                to_update=to_update,
                chunk_size=1,
            )
        ]
    )
    token = bind_durable_run(
        DurableRunContext(run_id=run.run_id, name="crypto_migration.execute", attempt=1)
    )
    task = asyncio.ensure_future(driver.execute(ctx, "interleave"))
    try:
        await asyncio.wait_for(reached.wait(), timeout=5)
        mid = await store.find_migration("interleave")
        assert mid is not None and mid.surfaces[0].rewritten == 1

        state.durable_runs[run.run_id]["leased_until"] = utcnow() - timedelta(seconds=1)
        reclaimed = await run_store.claim_abandoned(limit=1, lease_for=timedelta(minutes=1))
        assert reclaimed and reclaimed[0].attempts == 2

        gate.set()
        with pytest.raises(CoreException) as caught:
            await task
        assert caught.value.code == "crypto_migration.durable_run_fence_lost"
    finally:
        gate.set()
        if not task.done():
            task.cancel()
            try:
                await task
            except BaseException:
                pass
        reset_durable_run(token)

    stale = await store.find_migration("interleave")
    assert stale is not None
    assert stale.surfaces[0].rewritten == 1
    assert stale.status != "completed"

    token2 = bind_durable_run(
        DurableRunContext(run_id=run.run_id, name="crypto_migration.execute", attempt=2)
    )
    try:
        await driver.execute(ctx, "interleave")
    finally:
        reset_durable_run(token2)

    final = await store.find_migration("interleave")
    assert final is not None and final.status == "completed"
    assert final.surfaces[0].rewritten == 2
